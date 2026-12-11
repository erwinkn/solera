"""PostgresStore: shared mutable tables (§3, §4). Reads are not pinned: a
ref names a table partition, and a load reads what it holds now.

The version check (D196, docs/tracking-design.md §8): one row per table and
partition (`VERSIONS_TABLE`) holds the newest attempt version that has
written it. Every write transaction raises it to its own version first, or is
refused whole, so a writer the engine gave up on can change nothing once a
newer attempt has written. Today's `fenced` path also takes it before an
attempt reads (`acquire`).

`psycopg` is imported lazily so project files can declare the store without a
driver installed; only `store`/`load` need it (in the worker).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from solera.sdk import KEYS, Output, Ref, TableRef
from solera.sdk import _ident as _quoted
from solera.stores import (
    MISSING,
    Changed,
    Commits,
    KeyedWrite,
    Keys,
    Opaque,
    Patch,
    Prepared,
    Read,
    StoreError,
    WriteContext,
    WriteError,
    Written,
    by_key_type,
    frames,
    resolve_env,
    takes,
)

log = logging.getLogger("solera.postgres")

LEDGER_TABLE = "public.solera_migration_ledger"  # (relation, name): what ran on which table
# Per table (by name) and partition: the version check (`generation`, `worker_id`) and the
# version whose write last changed it (`written`). A table made by an older version may have
# more columns (`published`, `builds`, `pending`), nullable or with a default: nothing reads them.
VERSIONS_TABLE = "public.solera_versions"
VERSIONS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {VERSIONS_TABLE} (rel text NOT NULL, part text NOT NULL, "
    "generation bigint NOT NULL, worker_id text NOT NULL, written bigint, PRIMARY KEY (rel, part))"
)
BUILD_SCHEMA = "solera_build"  # a full run's build of a partition, beside the table (`_aim`)
COMMIT_COLUMN = "_commit"
SEQ_COLUMN = "_seq"
VERSION_COLUMN = "_version"  # every row's version: the generation of the attempt that wrote it
KEY_CHUNK = 100_000  # keys per chunk `keys` reads
SAVEPOINT = "solera_write"  # a per-key batch's write, after its first round trip (`_store`)


class _Spool:
    """Keys spooled to a temporary file, NUL after each (text holds no NUL):
    replayed from the start a chunk at a time, by every iteration."""

    def __init__(self):
        import tempfile

        self.file = tempfile.TemporaryFile()

    def add(self, keys: Iterable[str]) -> None:
        self.file.write(b"".join(k.encode() + b"\0" for k in keys))

    def __iter__(self):
        import os

        self.file.flush()
        offset, rest, chunk = 0, b"", []
        while data := os.pread(self.file.fileno(), 1 << 20, offset):
            offset += len(data)
            *done, rest = (rest + data).split(b"\0")
            for key in done:
                chunk.append(key.decode())
                if len(chunk) == KEY_CHUNK:
                    yield chunk
                    chunk = []
        if chunk:
            yield chunk


_STATE = """
SELECT r.oid IS NOT NULL AS present,
  coalesce((SELECT jsonb_object_agg(a.attname, format_type(CASE WHEN t.typtype = 'd' THEN t.typbasetype
      ELSE a.atttypid END, NULL)) FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
    WHERE a.attrelid = r.oid AND a.attnum > 0 AND NOT a.attisdropped), '{}') AS columns,
  coalesce((SELECT array_agg(a.attname::text ORDER BY k.i) FROM pg_constraint c
    CROSS JOIN unnest(c.conkey) WITH ORDINALITY AS k(n, i)
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.n
    WHERE c.conrelid = r.oid AND c.contype = 'p'), '{}') AS pk,
  coalesce((SELECT array_agg(i.relname::text) FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
    WHERE x.indrelid = r.oid), '{}') AS indexes,
  coalesce((SELECT array_agg(g.rolname::text) FROM pg_roles g WHERE g.rolname = ANY(%(grants)s)
    AND NOT (r.oid IS NOT NULL AND has_table_privilege(g.oid, r.oid, 'SELECT'))), '{}') AS ungranted,
  to_regclass(%(build)s) IS NOT NULL AS building,
  CASE WHEN row_security_active(r.oid) THEN current_user::text END AS hidden_from
FROM (SELECT (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = %(schema)s AND c.relname = %(name)s AND c.relkind IN ('r', 'p', 'v', 'f')) AS oid) AS r
"""


def _build(table: str, partition: str) -> str:
    """The table a full run of `partition` builds in, beside `table`: one per
    table and partition, named from both. A table's builds share the first
    half of the name (`_builds`)."""

    return _qname(BUILD_SCHEMA, f"{_builds(table)}{_digest(partition)}")


def _builds(table: str) -> str:
    return f"b_{_digest(table)}_"


def _digest(text: str) -> str:
    import hashlib

    return hashlib.md5(text.encode()).hexdigest()[:12]


def _at(cur, handle: dict) -> str:
    """Where a ref's rows are read: the build a full run under way wrote
    them in, while it is there, else its table. A build that is gone was
    published, and its rows are the table's."""

    build = handle.get("build")
    if build and cur.execute("SELECT to_regclass(%s) IS NOT NULL AS open", (build,)).fetchone()["open"]:
        return build
    return handle.get("table") or _qname(handle.get("schema", "public"), handle["name"])


def _hidden(table: str, role: str, act: str) -> StoreError:
    """The refusal of a table whose row security applies to our role: a
    delete removes only the rows the role sees, and the hidden ones stay."""

    return StoreError(
        f"{table}: row security applies to role {role}, so {act} would delete only the rows it "
        "can see. Connect as a role that bypasses it: the table's owner, if the table does not "
        "FORCE ROW LEVEL SECURITY, or a role with BYPASSRLS"
    )


def _assigned_commit(context: WriteContext, prior: Ref | None) -> int:
    if context.commit_number is not None:
        return context.commit_number
    last = (prior.handle or {}).get("commit_number") if prior is not None else None
    return int(last) + 1 if last is not None else 0


def _ident(name: str) -> str:
    """A column's (index's, role's) name, quoted: any name Postgres holds,
    with no `%` in the text (`solera.sdk._ident`). A name it refuses fails
    the write as a `StoreError`: no try would do better."""

    try:
        return _quoted(name)
    except ValueError as e:
        raise StoreError(str(e)) from None


def _qname(schema: str, table: str) -> str:
    """A table's name, `"schema"."table"`. Both parts stay plain names
    (letters, digits, `_`): the name is also a value — the versions table's
    `rel`, an argument to `to_regclass`, what `_split` parses back."""

    for part in (schema, table):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(part)):
            raise StoreError(f"Unsafe identifier: {part!r}")
    return f'"{schema}"."{table}"'


def _index_name(*parts: str) -> str:
    """An index's name: its parts joined by `_`, cut to the 63 bytes Postgres
    keeps, never inside a character."""

    return "_".join(parts).encode()[:63].decode(errors="ignore")


def _split(qualified: str) -> tuple[str, str]:
    """`"schema"."table"`, as `_qname` makes it: its schema and table."""

    found = re.fullmatch(r'"([^"]+)"\."([^"]+)"', qualified)
    if found is None:
        raise StoreError(f"not a table this store names: {qualified}")
    return found.group(1), found.group(2)


@dataclass(frozen=True)
class Sql(Opaque):
    """Materialize a query — a SELECT, VALUES or TABLE — into the output's
    table (§4), in the database: the worker never sees its rows. It is
    never run as a statement: UPDATE, DELETE and DDL are refused; a table
    changes through a `Migration`."""

    stmt: str


def _dsn_password(dsn: str) -> bool:
    """Whether a DSN — a URL or `key=value` pairs — names a password."""

    if "://" in dsn:
        from urllib.parse import urlsplit

        parts = urlsplit(dsn)
        return bool(parts.password) or "password=" in (parts.query or "")
    return any(pair.split("=", 1)[0].strip() == "password" for pair in dsn.split())


class PostgresStore:
    version = "1"
    ref_type = TableRef
    shared_table = True

    def __init__(self, dsn: str, grants: list[str] | tuple = (), sql_read_only: bool = False):
        """`grants`: roles given SELECT on every table the store creates.
        `sql_read_only`: a `Sql` query runs in a READ ONLY transaction of its
        own, so not even a function it calls can write; its rows stream
        through the worker, from one connection's COPY into the other's."""

        self.dsn, self.grants, self.sql_read_only = dsn, tuple(grants), sql_read_only
        self._versions_ready = False

    def describe(self) -> dict | None:
        """`{class, config}` (FileStore.describe), refusing a DSN that holds a
        password: it would sit in the manifest, journal and API. A DSN
        without one (local development) passes; `env:NAME` is resolved in the
        worker."""

        if type(self) is not PostgresStore:
            return None
        if not self.dsn.startswith("env:") and _dsn_password(self.dsn):
            raise ValueError("the dsn holds a password: pass dsn='env:NAME' and set NAME to the DSN")
        config = {"dsn": self.dsn, "grants": list(self.grants), "sql_read_only": self.sql_read_only}
        return {"class": "PostgresStore", "config": config}

    # -- registration -------------------------------------------------------

    def can_load(self, t, selection) -> bool:
        if t is None:
            return selection is None
        inner = by_key_type(t)
        if inner is not MISSING:  # dict[str, T]: a keyed read, each key's group as T (per-key §5)
            return selection is not None and inner is not None and self.can_load(inner, selection)
        if frames.is_frame_type(t) or frames.is_table_type(t):
            return True
        import typing

        if typing.get_origin(t) is list and typing.get_args(t) == (dict,):
            return True
        if t is list or t is dict:
            return True
        if isinstance(t, type) and issubclass(t, Ref):
            return issubclass(self.ref_type, t)
        return False

    def can_store(self, t, output) -> bool:
        if output.is_dynamic_partitions or output.key == KEYS:
            return False  # dynamic partitions and dict outputs live on the default store
        return t is Sql or takes(t, output, frames=True, values=False)  # rows, DataFrames, Arrow

    # -- plumbing -----------------------------------------------------------

    def _connect(self):
        import psycopg
        from psycopg.rows import dict_row

        conn = psycopg.connect(resolve_env(self.dsn), row_factory=dict_row, autocommit=False)
        conn.isolation_level = (
            psycopg.IsolationLevel.READ_COMMITTED
        )  # each check reads the catalog as it is now
        return conn

    def _table(self, output: Output, prior: Ref | None = None) -> str:
        """Where the output's content lives: the committed head's table, so
        every ref to it stays readable (§2); the declaration's (`schema`,
        `table`, else the output's name: one table for every partition) only
        for a first write."""

        committed = (prior.handle or {}).get("table") if prior is not None else None
        if committed:
            return (committed, *_split(committed))
        schema = output.config.get("schema", "public")
        table = output.config.get("table", output.name)
        return _qname(schema, table), schema, table

    def _declared_shape(self, output: Output) -> tuple[dict, list]:
        """The columns and primary key the declaration pins down (§4). Row-inferred
        columns are creation-only and never part of the drift check."""

        columns = dict(output.config.get("columns") or {})
        partition_col = output.config.get("partition_column")
        if partition_col:
            columns.setdefault(partition_col, "text")
        commit_mode = output.incremental and output.key is None
        if commit_mode:
            columns.setdefault(COMMIT_COLUMN, "integer")
            columns.setdefault(SEQ_COLUMN, "integer")
        # A key names a group of rows, not one: it is never a primary key by itself.
        pk = list(output.config.get("primary_key") or [])
        if partition_col and partition_col not in pk and (pk or commit_mode):
            pk = [*pk, partition_col]
        if commit_mode:
            for c in (COMMIT_COLUMN, SEQ_COLUMN):
                if c not in pk:
                    pk = [*pk, c]
        return columns, pk

    def _ensure(
        self,
        cur,
        output: Output,
        table: str,
        state: dict,
        rows: Callable[[], Iterable[dict]] | None = None,
        inferred: dict | None = None,
        kinds: Mapping[str, str | None] | None = None,
    ) -> tuple[str, dict[str, str]]:
        """The user's table, made if missing: where a write goes (the build,
        during a full run, else the table) and its columns' types. It runs
        after the version check (`_begin`), from the catalog state `_begin`
        read under it, and
        changes the catalog only where that state says something is missing:
        `IF NOT EXISTS` DDL takes its lock even when the object exists, and
        would queue behind another partition's open write (probes P1, P1c).
        A table the write
        creates takes the declared columns, then those of a `Sql` SELECT
        (`inferred`), then the write's: each column's kind as its reader
        knows it (`kinds`: a DataFrame's dtypes, an Arrow schema), else the
        kind of every value not null in it (`rows()`, read only then).
        Inferred columns are logged, once. What a column does to a value is
        the database's: the declared columns are the user's contract
        (docs/versions.md §4)."""

        schema, table_name = _split(table)
        build = state.get("build")  # a full run's rows go beside the table, which keeps its shape
        declared, pk = self._declared_shape(output)
        declared = {**(inferred or {}), **declared}
        if not state["present"]:
            # Partitions write one table at once: its first writers take turns.
            state = self._locked_state(cur, table)
        if state["present"]:
            self._check_drift(output, table, state, declared, pk)
        else:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {_ident(schema)}")
            columns = dict(declared)
            if rows is not None:
                known = {
                    c: _COLUMNS[k] for c, k in (kinds or {}).items() if k is not None and c not in declared
                }
                untyped = kinds is None or any(k is None for c, k in kinds.items() if c not in declared)
                found = _column_types(output.name, rows(), {**declared, **known}) if untyped else {}
                columns = {**known, **found, **declared}
                if guessed := {c: t for c, t in columns.items() if c not in declared}:
                    log.warning(
                        "%s: creating %s with inferred columns %s; declare them to keep them: "
                        "Output(..., columns={...})",
                        output.name,
                        table,
                        guessed,
                    )
            columns.pop(VERSION_COLUMN, None)
            defs = [f"{_ident(c)} {_sql_type(t)}" for c, t in (columns or {"value": "jsonb"}).items()]
            defs.append(f"{_ident(VERSION_COLUMN)} bigint")
            if pk:
                defs.append(f"PRIMARY KEY ({', '.join(_ident(c) for c in pk)})")
            cur.execute(f"CREATE TABLE {table} ({', '.join(defs)})")
            state = self._state(cur, table)
        wanted = self._wanted(output, table_name, state)
        if any(name not in state["indexes"] for name in wanted) or state["ungranted"]:
            state = self._locked_state(cur, table)
            for name, on in wanted.items():
                if name not in state["indexes"]:
                    cur.execute(f"CREATE INDEX IF NOT EXISTS {_ident(name)} ON {table} ({on})")
            # Grants are deployment sugar: a role this database lacks is never asked for.
            for role in state["ungranted"]:
                cur.execute(f"GRANT SELECT ON {table} TO {_ident(role)}")
        return build or table, state["columns"]

    def _wanted(self, output: Output, table_name: str, state: dict) -> dict[str, str]:
        """The indexes the table must have, by name: the declared ones, one on
        the key column, and, for a key that is not text, one on the key as
        text, which reads and patches name (`key::text = ANY(...)`)."""

        wanted = {
            _index_name(table_name, *index): ", ".join(_ident(c) for c in index)
            for index in self._indexes(output)
        }
        kind = state["columns"].get(output.key) if output.key is not None else None
        if kind is not None and kind not in ("text", "character varying", "character"):
            wanted[_index_name(table_name, output.key, "text")] = f"({_ident(output.key)}::text)"
        return wanted

    def _check_drift(self, output: Output, table: str, state: dict, declared: dict, pk: list) -> None:
        """A pre-existing table must already match the declaration; evolving
        shape is a migration's job, never a silent ALTER (§4). Every row it
        holds carries its version."""

        live = state["columns"]
        drift = []
        if declared or pk:
            if missing := [c for c in declared if c not in live]:
                drift.append(f"missing columns {missing}")
            if set(state["pk"]) != set(pk):
                drift.append(f"primary key {list(state['pk']) or 'none'} != declared {pk or 'none'}")
        if drift:
            raise StoreError(
                f"{output.name}: live table {table} does not match the declaration "
                f"({'; '.join(drift)}); reconcile it with a Migration"
            )
        if live.get(VERSION_COLUMN) != "bigint":
            raise StoreError(
                f"{output.name}: table {table} has no {VERSION_COLUMN} bigint column, which every row of a "
                "table this store writes carries: the table was made before rows carried their "
                "version. Drop it, or name a new table for the output (Output(..., table=...))"
            )

    # -- the version check (D196) and the catalog ---------------------------------

    def _ready(self) -> None:
        """The versions table, made once per store: two first writers making
        it at once would collide, so they take turns."""

        if self._versions_ready:
            return
        with self._connect() as conn, conn.cursor() as cur:
            if cur.execute("SELECT to_regclass(%s) IS NULL AS missing", (VERSIONS_TABLE,)).fetchone()[
                "missing"
            ]:
                cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (VERSIONS_TABLE,))
                cur.execute(VERSIONS_DDL)
        self._versions_ready = True

    def _check_sql(self, table: str, context: WriteContext, write: bool) -> tuple[str, tuple]:
        """The version check: raise the partition's row to the attempt's
        version, inserting it, or change nothing when a newer version (or
        another worker of this one) holds it. Postgres locks the conflicting
        row even when the `WHERE` refuses the update, so a newer check waits
        for an older writer's open transaction, after which that writer can
        change nothing. A `write` also marks the partition written by its
        version. It returns the row's generation when taken, and no row when
        refused."""

        written = ", written = EXCLUDED.written" if write else ""
        return (
            f"INSERT INTO {VERSIONS_TABLE} AS v (rel, part, generation, worker_id, written) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (rel, part) DO UPDATE SET "
            f"generation = EXCLUDED.generation, worker_id = EXCLUDED.worker_id{written} "
            "WHERE v.generation < EXCLUDED.generation "
            "OR (v.generation = EXCLUDED.generation AND v.worker_id = EXCLUDED.worker_id) "
            "RETURNING v.generation",
            (
                table,
                context.partition,
                context.generation,
                context.worker_id or "",
                context.generation if write else None,
            ),
        )

    def _checked(self, taken: dict | None, context: WriteContext) -> dict:
        if taken is None:
            raise StoreError(
                f"{context.output.name}: a newer attempt has written this slice (generation "
                f"{context.generation} of {context.worker_id} refused)"
            )
        return taken

    def _check(self, cur, table: str, context: WriteContext, write: bool = True) -> dict:
        """The version check in `cur`'s transaction, held until it ends."""

        self._ready()
        return self._checked(cur.execute(*self._check_sql(table, context, write)).fetchone(), context)

    def _begin(
        self, conn, table: str, context: WriteContext | None, write: bool = True
    ) -> tuple[dict | None, dict]:
        """A write transaction's first round trip, before it changes the
        catalog: the table's write domain, the version check (its row; None
        outside an attempt) and what the catalog holds of the table
        (`_STATE`), read after the check's lock is held, never before: a
        lookup made before a wait does not see what the transaction it
        waited for did (probes P3, P4, R10, R11). The three statements go
        in one pipeline, and a per-key batch's write (`context.each`) adds
        a fourth, the savepoint a write the table refuses rolls back to
        (`_store`).

        A table whose row security applies to our role is refused: a
        delete would remove only the rows the role sees, and the hidden
        ones would stay beside the new. The refusal rolls the check back."""

        fenced = context is not None and context.generation is not None
        if fenced:
            self._ready()
        domain, check, state = conn.cursor(), conn.cursor(), conn.cursor()
        with conn.pipeline():
            self._domain(domain, table)
            if fenced:
                check.execute(*self._check_sql(table, context, write))
            state.execute(_STATE, self._state_params(table, context.partition if context else ""))
            if write and context is not None and context.each:
                domain.execute(f"SAVEPOINT {SAVEPOINT}")
            taken, found = (check.fetchone() if fenced else None), state.fetchone()
        if found["hidden_from"] is not None:
            raise _hidden(table, found["hidden_from"], "a write")
        return (self._checked(taken, context) if fenced else None), found

    def _state_params(self, table: str, partition: str = "") -> dict:
        schema, name = _split(table)
        return {
            "schema": schema,
            "name": name,
            "grants": list(self.grants),
            "build": _build(table, partition),  # whether a full run of the partition builds beside
        }

    def _state(self, cur, table: str) -> dict:
        return cur.execute(_STATE, self._state_params(table)).fetchone()

    def _locked_state(self, cur, table: str) -> dict:
        """The catalog state under the table's DDL lock: a writer that finds
        something missing takes turns with the others, then reads again what
        the one before it made."""

        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (table,))
        return self._state(cur, table)

    def _domain(self, cur, table: str, exclusive: bool = False) -> None:
        """The table's write domain, until the transaction ends: shared by
        every writer's transaction — acquisitions and writes — and
        exclusive for a migration and a cleanup, which so run between
        writers of every partition, never under one. Always the first lock a
        transaction takes, so the order is the same everywhere: the domain,
        then the partition's version check, then the catalog."""

        lock = "pg_advisory_xact_lock" if exclusive else "pg_advisory_xact_lock_shared"
        cur.execute(f"SELECT {lock}(hashtext(%s))", (f"solera-domain:{table}",))

    async def cleanup(self, output, *, partition=None, key=None, generation=None, before=None) -> None:
        """Delete what the pattern matches (docs/stores.md § Cleanup). A
        partition is matched by its version row's last write, not by its rows'
        versions: its rows go only if that write matches — exactly
        `generation`, or older than `before` — and the whole output's table
        is dropped only when no partition of it is newer: a later life of the
        same name in the same table keeps what it wrote. `key` narrows it to
        that key's rows. Idempotent."""

        await asyncio.to_thread(self._cleanup, output, partition, key, generation, before)

    def _cleanup(self, output, partition, key, generation, before) -> None:
        table, _, _ = self._table(output)
        column = output.config.get("partition_column")
        self._ready()
        alone = partition is not None and bool(column)  # a partition's rows are its own
        with self._connect() as conn, conn.cursor() as cur:
            self._domain(cur, table, exclusive=not alone)
            placed = None
            if alone:  # a row to lock before the partition's first check: its first writer waits for it
                placed = cur.execute(
                    f"INSERT INTO {VERSIONS_TABLE} (rel, part, generation, worker_id) VALUES (%s, %s, 0, '') "
                    "ON CONFLICT DO NOTHING RETURNING 1",
                    (table, partition),
                ).fetchone()
            only = " AND part = %s FOR UPDATE" if alone else ""
            written = {
                r["part"]: r["written"]
                for r in cur.execute(
                    f"SELECT part, written FROM {VERSIONS_TABLE} WHERE rel = %s{only}",
                    (table, partition) if alone else (table,),
                )
            }
            # Whether the table is there, and whether its row security hides rows from our role:
            # a DELETE would then leave them (`_begin`). A DROP TABLE takes them all regardless.
            found = cur.execute(
                "SELECT r IS NOT NULL AS ok, CASE WHEN row_security_active(r) THEN current_user::text "
                "END AS hidden_from FROM (SELECT to_regclass(%s) AS r) AS t",
                (table,),
            ).fetchone()
            present = found["ok"]

            def due(part) -> bool:
                g = written.get(part)
                return (generation is None or g == generation) and (before is None or g is None or g < before)

            parts = list(written) if partition is None else [partition]
            taken = [p for p in parts if due(p)]
            if not column and set(written) - set(taken):
                return  # unpartitioned, partitions share the rows: a newer one keeps them
            if partition is None and key is None and len(taken) == len(written):
                cur.execute(f"DROP TABLE IF EXISTS {table}")
                self._drop_builds(cur, table)
                self._forget(cur, table, list(written))
            else:
                if taken and found["hidden_from"] is not None:  # rolls back the version row placed
                    raise _hidden(table, found["hidden_from"], "a cleanup")
                for part in taken:
                    where = {column: part} if column else {}
                    sql, params = self._where_sql(where), [where[k] for k in sorted(where)]
                    if key is None:
                        if present:
                            cur.execute(f"DELETE FROM {table} WHERE {sql}", params)
                        self._drop_builds(cur, table, [part])
                        self._forget(cur, table, [part])
                        continue
                    keyed = _ident(COMMIT_COLUMN if output.key is None else output.key)
                    if present:
                        cur.execute(
                            f"DELETE FROM {table} WHERE {sql} AND {keyed}::text = %s", [*params, str(key)]
                        )
            if placed:
                cur.execute(f"DELETE FROM {VERSIONS_TABLE} WHERE rel = %s AND part = %s", (table, partition))

    def _forget(self, cur, table: str, parts: list[str]) -> None:
        """The version rows of partitions a cleanup deleted. A row whose check
        an attempt took after the partition's last write stays, emptied: it
        fences out every older attempt, which deleting it would let write
        again (a late writer of the version cleaned up, under a repair that
        already listed what that version left)."""

        cur.execute(
            f"DELETE FROM {VERSIONS_TABLE} WHERE rel = %s AND part = ANY(%s) AND generation = written",
            (table, parts),
        )
        cur.execute(
            f"UPDATE {VERSIONS_TABLE} SET written = NULL WHERE rel = %s AND part = ANY(%s)",
            (table, parts),
        )

    def _indexes(self, output: Output) -> list[list[str]]:
        """The table's indexes: the declared ones, and one on the key column."""

        _, pk = self._declared_shape(output)
        keyed = [[output.key]] if output.key and output.key not in pk[:1] else []
        return keyed + [list(i) for i in output.config.get("indexes") or []]

    # -- dead writers (D196) ----------------------------------------------------

    async def written_at(self, versions, prior: Ref | None, context: WriteContext):
        """The keys the partition holds at any of `versions` — attempts that
        wrote and ended without a commit — sorted by their bytes, a chunk at
        a time (D196, rule 2). It first
        takes the version check for `context`, the attempt that repairs,
        in a transaction of its own that it reads in: no dead or late writer
        can add a row after (rule 3). The engine deletes the keys the log
        lacks and redoes the others. An unkeyed output yields none: its next
        write replaces what a dead one left, a value whole and a commit by
        its number."""

        return await asyncio.to_thread(self._written_at, list(versions), prior, context)

    def _written_at(self, versions: list[int], prior: Ref | None, context: WriteContext) -> _Spool:
        output, spool = context.output, _Spool()
        table, _, _ = self._table(output, prior)
        with self._connect() as conn, conn.cursor() as cur:
            _, state = self._begin(conn, table, context, write=False)
            if output.key is None or not state["present"]:
                return spool
            column = output.config.get("partition_column")
            where = {column: context.partition} if column else {}
            source = _at(cur, prior.handle or {}) if prior is not None else table
            return self._held(cur, source, output.key, where, versions)

    # -- writes ---------------------------------------------------------------

    async def store(self, write, prior: Ref | None, context: WriteContext) -> Written:
        """The write, in one transaction on a thread of its own: the worker's
        event loop goes on meanwhile. Canceled, the transaction still ends as
        it would have — under its fence, and counted as `writing` until then.

        Rows the table refuses (SQLSTATE class 22, a value it cannot take, or
        23, a constraint they break) fail the write with a `WriteError`: no
        try of the same rows would do better. A per-key batch's write
        (`context.each`) instead writes the keys the table takes and reports
        the others (`Written.refused`)."""

        import psycopg

        try:
            return await asyncio.to_thread(self._store, write, prior, context)
        except (psycopg.DataError, psycopg.IntegrityError) as e:
            raise WriteError(f"{context.output.name}: {e}") from e

    def _store(self, write, prior: Ref | None, context: WriteContext) -> Written:
        """One transaction. A per-key batch's runs under a savepoint taken in
        its first round trip (`_begin`): refused, it rolls back to it and is
        written again key by key, each key under a savepoint of its own, the
        keys the table refuses left out."""

        import psycopg

        table, _, _ = self._table(context.output, prior)  # where it is, even when a full run starts it over
        if context.reset:
            prior = None  # a full run keeps nothing of the content
        with self._connect() as conn, conn.cursor() as cur:
            _, state = self._begin(conn, table, context)
            try:
                return self._write(cur, write, prior, context, table, state)
            except (psycopg.DataError, psycopg.IntegrityError):
                if not context.each:
                    raise
                cur.execute(f"ROLLBACK TO SAVEPOINT {SAVEPOINT}")
            return self._write(cur, write, prior, context, table, state, apart=True)

    def _write(self, cur, write, prior, context, table, state, apart: bool = False) -> Written:
        """The write's statements, after its first round trip: `apart`, a
        per-key batch's keys one at a time (`_apply_keyed`)."""

        output = context.output
        partition_col = output.config.get("partition_column")
        slice_where = {partition_col: context.partition} if partition_col else {}
        build = self._aim(cur, output, table, context, state, slice_where)
        state = {**state, "build": build}  # where the write's rows go (`_ensure`)

        commit_number = _assigned_commit(context, prior) if output.incremental else None
        keys = changed = None
        refused = {}
        made = True
        if isinstance(write, Sql):
            target = self._apply_sql(cur, output, write, context, table, state, slice_where)
            if output.key:  # the keys it wrote, read in its own transaction: no later write's
                keys = self._held(cur, target, output.key, slice_where)
                changed = Changed(keys, whole=True)
        elif output.key is not None:
            if isinstance(write, Patch) and not output.incremental:
                raise WriteError(f"{output.name}: Patch requires an incremental output")
            write = KeyedWrite.of(self, write, output, prior)
            changed = write.changed()
            # Nothing to write, and no table: none to make (a remove finds no row).
            made = bool(
                state["present"]
                or (write.reset and output.config.get("columns"))
                or write.upserts
                or len(write.prepared.rows)
            )
            if made:
                refused = self._apply_keyed(cur, output, write, context, table, state, slice_where, apart)
        elif isinstance(write, Patch):
            made = self._apply_commit(
                cur, output, write, context, table, state, slice_where, prior, commit_number
            )
        else:
            if output.incremental:
                raise WriteError(f"{output.name}: an unkeyed incremental output only accepts Patch writes")
            self._apply_replace(cur, output, write, context, table, state, slice_where)
        if build is not None and context.final:  # the run's last write: outsiders get its rows now
            self._publish(cur, table, build, slice_where)
            build = None
        if not made:
            return Written(prior if output.key is None else None, changed=changed)
        commit_mode = output.key is None and output.incremental
        handle = {
            "table": table,
            "where": slice_where,
            "key": COMMIT_COLUMN if commit_mode else output.key,
            "commit_number": commit_number if commit_mode else None,
        }
        if build is not None:
            handle["build"] = build  # Solera reads the run's rows there until its last write
        return Written(
            TableRef(output=output.name, store="", handle=handle, partition=context.partition),
            keys,
            changed,
            refused,
        )

    def _aim(self, cur, output, table, context, state, slice_where) -> str | None:
        """Where a write's rows go: the partition's build, or None for the
        table itself (STO-8). A full run in several batches must not show
        whoever reads the table a partition half rebuilt, so:

        - its first write (`reset`, not `final`) makes the build, a table of
          the same shape beside the user's, if the partition holds rows. With
          no rows there is nothing to keep for outsiders, and it writes in
          place;
        - its later writes (`building`) go to the build, if there is one;
        - its last write (`final`) is followed, in the same transaction, by
          the switch (`_publish`).

        Any other write is in place, and drops a build it finds: one a first
        write made and never committed, which nothing in the log names. A
        full run of one batch is in place too: its write replaces the
        partition in one transaction already.

        Whether a build is open is read from the catalog with the write's
        first round trip (`_begin`), under the partition's version check: the
        check keeps every other writer of the partition out until this
        transaction ends."""

        if context.generation is None:  # outside an attempt, nothing says where a run stands
            return None
        build, found = _build(table, context.partition), state["building"]
        if context.reset and not context.final and state["present"]:
            where, params = self._where_sql(slice_where), [slice_where[k] for k in sorted(slice_where)]
            if cur.execute(f"SELECT EXISTS (SELECT FROM {table} WHERE {where}) AS held", params).fetchone()[
                "held"
            ]:
                self._open(cur, output, table, build)
                return build
        elif context.building and not context.reset and found:
            return build
        if found:
            cur.execute(f"DROP TABLE {build}")
        return None

    def _open(self, cur, output, table: str, build: str) -> None:
        """A fresh build: the user's table's columns, defaults and CHECK
        constraints, so a row that breaks one fails the batch that writes it,
        as in place. Its unique indexes are checked by the switch, which
        fails as a whole if the run's rows break one."""

        if not cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (BUILD_SCHEMA,)).fetchone():
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (BUILD_SCHEMA,))  # made once
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {_ident(BUILD_SCHEMA)}")
        cur.execute(f"DROP TABLE IF EXISTS {build}")
        cur.execute(
            f"CREATE TABLE {build} (LIKE {table} INCLUDING DEFAULTS INCLUDING CONSTRAINTS "
            "INCLUDING GENERATED INCLUDING IDENTITY)"
        )
        if output.key is not None:
            cur.execute(f"CREATE INDEX ON {build} (({_ident(output.key)}::text))")

    def _publish(self, cur, table: str, build: str, slice_where: dict) -> None:
        """The switch: the partition's rows in the user's table are replaced
        by the build's, and the build goes, in the transaction of the run's
        last write. A reader of the table sees every old row, then every new
        one. If the rows break a constraint only the table can check (a
        unique index across partitions), the transaction fails with that last
        write: the old rows stay, and so does the build. The table computes
        its own generated and identity columns."""

        columns = ", ".join(
            _ident(r["attname"])
            for r in cur.execute(
                "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 "
                "AND NOT attisdropped AND attgenerated = '' AND attidentity = '' ORDER BY attnum",
                (table,),
            )
        )
        self._delete_slice(cur, table, slice_where)
        cur.execute(f"INSERT INTO {table} ({columns}) SELECT {columns} FROM {build}")
        cur.execute(f"DROP TABLE {build}")

    def _drop_builds(self, cur, table: str, partitions: list[str] | None = None) -> None:
        """Drop the builds of a table's `partitions`, or all of them: a
        cleanup of their rows, or a change of the table's shape, which a
        build made before it does not have."""

        if partitions is not None:
            for partition in partitions:
                cur.execute(f"DROP TABLE IF EXISTS {_build(table, partition)}")
            return
        like = _builds(table).replace("_", "\\_") + "%"
        found = cur.execute(
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relname LIKE %s",
            (BUILD_SCHEMA, like),
        ).fetchall()
        for r in found:
            cur.execute(f"DROP TABLE IF EXISTS {_qname(BUILD_SCHEMA, r['relname'])}")

    def _apply_replace(self, cur, output, write, context, table, state, slice_where) -> None:
        """An unkeyed output's whole content."""

        rows = frames.rows_of(write, output.name)
        kinds = frames.frame_kinds(write) if frames.is_frame(write) else None
        target, types = self._ensure(cur, output, table, state, lambda: rows, kinds=kinds)
        self._delete_slice(cur, target, slice_where)
        self._insert(cur, output, target, types, rows, self._stamps(output, context))

    def _apply_commit(
        self, cur, output, write: Patch, context, table, state, slice_where, prior, commit_number
    ):
        """An unkeyed incremental output's commit: its rows stamped with the
        commit columns, in place of this commit's (a retry's) — or, with no
        prior (a first write, or a reset), of every commit."""

        if not output.incremental:
            raise WriteError(f"{output.name}: Patch requires an incremental output")
        if write.remove:
            raise WriteError(f"{output.name}: remove is not allowed on an unkeyed incremental output")
        rows = frames.rows_of(write.rows, output.name)
        if not rows and (prior is not None or not (state["present"] or output.config.get("columns"))):
            return False  # nothing to write; with no table and no declared columns, no shape to make one
        rows = [{**row, SEQ_COLUMN: i} for i, row in enumerate(rows)]
        target, types = self._ensure(cur, output, table, state, lambda: rows)
        self._delete_slice(
            cur, target, slice_where if prior is None else {**slice_where, COMMIT_COLUMN: commit_number}
        )
        self._insert(
            cur, output, target, types, rows, {**self._stamps(output, context), COMMIT_COLUMN: commit_number}
        )
        return True

    def _apply_keyed(
        self, cur, output, write: KeyedWrite, context, table, state, slice_where, apart=False
    ) -> dict[str, str]:
        """Every key is the group of rows that carry it. A whole write is the
        partition's content: cleared, then written; otherwise only the keys it
        writes change — their rows replaced by their groups, a page at a
        time — and its removes go, every other row untouched. A write of
        nothing still runs its version check: the first attempt after one
        that ended without a commit writes, even nothing, so the late writer
        is locked out (D196, rule 3; docs/versions.md §5).

        `apart`: a group at a time (`context.groups`; a key it does not name
        is a group of its own), each under a savepoint: its keys' rows, and
        the removals it names. A group the table refuses any of is rolled
        back to it and left out whole. Returns its keys, each with the
        table's message."""

        target, types = self._ensure(
            cur, output, table, state, lambda: write.prepared.take(None), kinds=write.prepared.kinds
        )
        stamps = self._stamps(output, context)
        if write.reset:
            self._delete_slice(cur, target, slice_where)
        if apart:
            return self._apply_groups(cur, output, write, context, target, types, slice_where, stamps)
        for chunk in write.iter_chunks():
            if not write.reset:
                self._delete_keys(cur, output, target, slice_where, chunk.keys)
            self._insert(cur, output, target, types, chunk.rows, stamps)
            self._check_keys(cur, output, target, slice_where, chunk.keys)
        if write.removes and not write.reset:
            self._delete_keys(cur, output, target, slice_where, sorted(write.removes))
        return {}

    def _apply_groups(
        self, cur, output, write, context, target, types, slice_where, stamps
    ) -> dict[str, str]:
        """A per-key batch's write a group at a time, each under a savepoint
        (`_apply_keyed`, `apart`). A removal no group names comes after, as
        a write's removals do. It gathers the whole batch's rows by group
        before writing, where a plain write streams a chunk at a time: a
        group's rows may sit in any chunk. Its memory follows the batch (a
        batch of 10,000 keys holds their rows once)."""

        import psycopg

        groups = context.groups or {}
        by: dict[tuple, tuple[list, list]] = {}
        for chunk in write.iter_chunks():
            for key, rows in chunk.groups():
                by.setdefault(("g", groups[key]) if key in groups else ("k", key), ([], []))[0].append(
                    (key, rows)
                )
        alone = []
        for key in sorted(write.removes) if not write.reset else ():
            if key in groups:
                by.setdefault(("g", groups[key]), ([], []))[1].append(key)
            else:
                alone.append(key)
        refused = {}
        for written, gone in by.values():
            keys = [key for key, _ in written]
            cur.execute("SAVEPOINT solera_key")
            try:
                if keys and not write.reset:
                    self._delete_keys(cur, output, target, slice_where, keys)
                for _, rows in written:
                    self._insert(cur, output, target, types, rows, stamps)
                if keys:
                    self._check_keys(cur, output, target, slice_where, keys)
                if gone:
                    self._delete_keys(cur, output, target, slice_where, gone)
            except (psycopg.DataError, psycopg.IntegrityError) as error:
                cur.execute("ROLLBACK TO SAVEPOINT solera_key")
                message = f"{type(error).__name__}: {error}"
                refused.update(dict.fromkeys([*keys, *gone], message))
        if alone:
            self._delete_keys(cur, output, target, slice_where, alone)
        return refused

    def _check_keys(self, cur, output, table, slice_where, keys: list[str]) -> None:
        """Every key written is stored as itself: the key column's text of its
        rows is the key the index holds. A column may change any other value
        — round it, pad it — but a key it changed (`"01"` in a bigint
        column, stored as `1`) would leave the index naming rows no read or
        delete finds (docs/versions.md §4)."""

        if not keys:
            return
        key = _ident(output.key)
        found = cur.execute(
            f"SELECT count(DISTINCT {key}::text) AS n FROM {table} "
            f"WHERE {self._where_sql(slice_where)} AND {key}::text = ANY(%s)",
            [slice_where[k] for k in sorted(slice_where)] + [keys],
        ).fetchone()["n"]
        if found != len(keys):
            stored = {
                r["k"]
                for r in cur.execute(
                    f"SELECT DISTINCT {key}::text AS k FROM {table} "
                    f"WHERE {self._where_sql(slice_where)} AND {key}::text = ANY(%s)",
                    [slice_where[k] for k in sorted(slice_where)] + [keys],
                )
            }
            lost = next(k for k in keys if k not in stored)
            raise WriteError(
                f"{output.name}: key {lost!r} would be stored as another key in column {output.key!r}"
            )

    def _stamps(self, output, context) -> dict:
        """The columns the store sets on every row: the partition's, and the
        writing attempt's version (None outside an attempt)."""

        column = output.config.get("partition_column")
        return {**({column: context.partition} if column else {}), VERSION_COLUMN: context.generation}

    def _delete_keys(self, cur, output, table, slice_where, keys: list[str]) -> None:
        cur.execute(
            f"DELETE FROM {table} WHERE {self._where_sql(slice_where)} AND {_ident(output.key)}::text = ANY(%s)",
            [slice_where[k] for k in sorted(slice_where)] + [keys],
        )

    def _apply_sql(self, cur, output, write: Sql, context, table, state, slice_where) -> str:
        """Materialize a query into the partition. The query is never a statement
        of its own: the store embeds it in one, `INSERT INTO t SELECT … FROM
        (<query>) _src`, prepared (the extended protocol), so UPDATE, DELETE,
        DDL and data-modifying CTEs do not parse, and a second statement is
        refused. What remains is a function the query calls, which must not
        write; `sql_read_only` makes sure. The worker never sees these rows:
        a keyed output reports the partition's keys (§6, §9)."""

        import psycopg
        from psycopg import sql

        # On a line of its own: a trailing `--` comment ends with the query.
        query = f"(\n{write.stmt}\n) _src"
        partition_col = output.config.get("partition_column")
        with contextlib.ExitStack() as stack:
            source = cur
            if self.sql_read_only:  # the query reads at its own snapshot, writing nothing
                reader = stack.enter_context(psycopg.connect(resolve_env(self.dsn)))
                reader.read_only, reader.isolation_level = True, psycopg.IsolationLevel.REPEATABLE_READ
                source = stack.enter_context(reader.cursor())
            try:
                probe = source.execute(f"SELECT * FROM {query} LIMIT 0", prepare=True)
            except (psycopg.errors.SyntaxError, psycopg.errors.FeatureNotSupported) as e:
                raise WriteError(
                    f"{output.name}: a Sql write is one query — a SELECT, VALUES or TABLE — the store "
                    f"materializes; change rows through the output's writes, the table through a "
                    f"Migration ({str(e).splitlines()[0]})"
                ) from e
            described = [(d.name, d.type_code) for d in probe.description]
            columns = [name for name, _ in described if name not in (partition_col, VERSION_COLUMN)]
            # The query's own column types, for a table it creates; declared ones win.
            types = {
                r["oid"]: r["t"]
                for r in cur.execute(
                    "SELECT oid, format_type(oid, NULL) AS t FROM pg_type WHERE oid = ANY(%s)",
                    ([oid for _, oid in described],),
                )
            }
            inferred = {name: _inferred(types.get(oid)) for name, oid in described}
            table, _ = self._ensure(cur, output, table, state, inferred=inferred)
            self._delete_slice(cur, table, slice_where)
            selected = ", ".join(_ident(c) for c in columns)
            stamped = [*([partition_col] if partition_col else []), VERSION_COLUMN]
            into = ", ".join(_ident(c) for c in [*columns, *stamped])
            values = [*([context.partition] if partition_col else []), context.generation]
            stamp = "".join(f", {sql.Literal(v).as_string(source)}" for v in values)
            if not self.sql_read_only:
                cur.execute(
                    f"INSERT INTO {table} ({into}) SELECT {selected}{stamp} FROM {query}", prepare=True
                )
            else:
                try:
                    with (
                        source.copy(f"COPY (SELECT {selected}{stamp} FROM {query}) TO STDOUT") as rows,
                        cur.copy(f"COPY {table} ({into}) FROM STDIN") as copy,
                    ):
                        for data in rows:
                            copy.write(data)
                except psycopg.errors.ReadOnlySqlTransaction as e:
                    raise WriteError(
                        f"{output.name}: a Sql query must not write, nor any function it calls "
                        f"({str(e).splitlines()[0]})"
                    ) from e
        return table

    def prepare(self, write, output: Output) -> Prepared:
        """A keyed write of plain Python, DataFrames or Arrow (`frames`)."""

        return frames.prepare(write, output)

    def keys(self, ref: Ref, among: list[str] | None = None):
        """The keys `ref`'s partition holds — among `among`, or all of them —
        sorted by their bytes, a chunk at a time: never a value
        (docs/versions.md §5)."""

        handle = ref.handle or {}
        return self._keys(ref, handle["key"], dict(handle.get("where") or {}), among)

    def _held(self, cur, table, key_column: str, where: dict, versions: list[int] | None = None) -> _Spool:
        """The keys (as text) the partition holds as `cur`'s transaction sees
        it — those of rows at one of `versions`, if given — sorted by their
        bytes: read through a server-side cursor and spooled to a file, so a
        write of 100 million keys holds a chunk of them in memory at a time."""

        key, spool = _ident(key_column), _Spool()
        params, only = [where[k] for k in sorted(where)], ""
        if versions is not None:
            params, only = [*params, versions], f" AND {_ident(VERSION_COLUMN)} = ANY(%s)"
        with cur.connection.cursor(name="solera_held") as held:
            held.execute(
                f"SELECT DISTINCT {key}::text AS k, convert_to({key}::text, 'UTF8') AS b FROM {table} "
                f"WHERE {self._where_sql(where)}{only} ORDER BY 2",
                params,
            )
            while chunk := held.fetchmany(KEY_CHUNK):
                spool.add(r["k"] for r in chunk)
        return spool

    def _keys(self, ref: Ref, key_column: str, where: dict, among: list[str] | None):
        """The partition's keys (as text) sorted by their bytes, a chunk at a time
        from a server-side cursor, read once the iteration starts — after a
        write has committed."""

        from psycopg.rows import tuple_row

        key = _ident(key_column)
        params = [where[k] for k in sorted(where)]
        only = ""
        if among is not None:
            only, params = f" AND {key}::text = ANY(%s)", [*params, sorted(among)]
        with self._connect() as conn, conn.cursor() as found:
            table = _at(found, ref.handle or {})
        query = (
            f"SELECT DISTINCT {key}::text, convert_to({key}::text, 'UTF8') FROM {table} "
            f"WHERE {self._where_sql(where)}{only} ORDER BY 2"
        )
        with self._connect() as conn, conn.cursor(name="solera_keys", row_factory=tuple_row) as cur:
            cur.execute(query, params)
            while chunk := cur.fetchmany(KEY_CHUNK):
                yield [k for k, _ in chunk]

    # -- migrations (§4) --------------------------------------------------------

    def _ensure_ledger(self, cur):
        """The migrations ledger, made once: two first migrations making it
        at once would collide (`CREATE TABLE IF NOT EXISTS` does not take
        turns), so they do, and the second finds it there."""

        if not cur.execute("SELECT to_regclass(%s) IS NULL AS missing", (LEDGER_TABLE,)).fetchone()[
            "missing"
        ]:
            return
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (LEDGER_TABLE,))
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {LEDGER_TABLE} ("
            "relation text NOT NULL, name text NOT NULL, "
            "at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (relation, name))"
        )

    async def migrate(
        self, output: Output, migrations, context: WriteContext | None = None, prior: Ref | None = None
    ) -> list[str]:
        """Apply pending migrations in declared order; each migration and its
        ledger row commit in one transaction under the table's locks, so
        concurrent attempts apply each exactly once (§4). The
        ledger and the lock are keyed by the schema-qualified table a
        migration changes, never by the output's name: two projects, or a
        staging and a production namespace, writing `orders` into schemas of
        their own each get it applied.

        A migration changes the whole table, so it holds the table's write
        domain exclusively (`_domain`): it waits for every partition's open
        write transaction, a partition's first included, and holds off new
        ones until it commits. Before it changes anything it takes the
        attempt's own partition, so an older attempt's migration is refused
        (docs/lifecycle.md §9.7). An operator's migration (no partition) only
        takes its turn. The table is the committed head's (`prior`), else the
        declaration's."""

        return await asyncio.to_thread(self._migrate, output, migrations, context, prior)

    def _migrate(
        self, output: Output, migrations, context: WriteContext | None, prior: Ref | None
    ) -> list[str]:

        applied = []
        table, _, _ = self._table(output, prior)
        self._ready()
        # What already ran, read with no lock: an attempt that finds nothing pending takes no
        # exclusive domain, so it never waits out another partition's write.
        with self._connect() as conn, conn.cursor() as cur:
            self._ensure_ledger(cur)
            ran = {
                r["name"]
                for r in cur.execute(f"SELECT name FROM {LEDGER_TABLE} WHERE relation = %s", (table,))
            }
        for migration in migrations:
            if migration.name in ran:
                applied.append(migration.name)
                continue
            with self._connect() as conn, conn.cursor() as cur:
                # The table's write domain, then the table lock, as a writer takes them
                # (`_store`, `_ensure`): the exclusive domain also serializes migrations.
                self._domain(cur, table, exclusive=True)
                cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (table,))
                done = cur.execute(
                    f"SELECT 1 FROM {LEDGER_TABLE} WHERE relation = %s AND name = %s",
                    (table, migration.name),
                ).fetchone()
                if done:
                    applied.append(migration.name)
                    continue
                if context is not None and context.generation is not None:
                    self._check(cur, table, context, write=False)
                # A build has the shape the table had: a migration is a change of the asset's
                # definition, so the run that made it starts over and builds again.
                self._drop_builds(cur, table)
                if isinstance(migration.payload, str):
                    cur.execute(migration.payload)
                elif callable(migration.payload):
                    migration.payload(cur)
                else:
                    raise StoreError(
                        f"{output.name}: migration {migration.name!r} payload must be "
                        "a SQL string or a callable taking a cursor"
                    )
                cur.execute(
                    f"INSERT INTO {LEDGER_TABLE} (relation, name) VALUES (%s, %s)",
                    (table, migration.name),
                )
                applied.append(migration.name)
        return applied

    # -- reads ----------------------------------------------------------------

    def can_serve(self, source) -> bool:
        """A source this store can read: any table, and for a keyed one the
        `version_column` that says each row's version."""

        return source.key is None or bool(source.handle.get("version_column"))

    async def serve(self, source, keys, ctx):
        """A source read from a table this store does not write: `Source("orders",
        store="pg", key="id", schema="sales", version_column="updated_at")`
        (docs/stores.md, "Sources: how data is loaded"). The table is found as
        an output's is: `schema` (default `public`) and the source's name, or
        `table`, which may be qualified and may name `{partition}`. Keyed,
        each asked key's row at the version its `version_column` holds, read
        in one snapshot; unkeyed, every row, at the column's greatest value
        (none without the column). The answer carries the columns' kinds
        (`Loaded(…, kinds=…)`), so a consumer gets the table's types, as from
        an output's load."""

        return await asyncio.to_thread(self._serve, source, keys, ctx)

    def _serve(self, source, keys, ctx):
        from solera.sdk import Loaded

        named = str(source.handle.get("table", source.name)).format(partition=ctx.partition)
        if named.startswith('"'):  # quoted already: "schema"."table"
            table = _qname(*_split(named))
        else:
            schema, _, name = named.rpartition(".")
            table = _qname(schema or source.handle.get("schema", "public"), name)
        version, clauses, params = source.handle.get("version_column"), [], []
        for column, value in (source.handle.get("where") or {}).items():  # a fixed filter on the table
            clauses.append(f"{_ident(column)} = %s")
            params.append(value)
        if source.key is not None and keys is not None:
            clauses.append(f"{_ident(source.key)}::text = ANY(%s)")
            params.append(list(keys))
        where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as conn, conn.cursor() as cur:
            conn.read_only = True
            found = cur.execute(f"SELECT * FROM {table}{where}", params)
            rows = found.fetchall()
            kinds = {d.name: _kind(d) for d in found.description or ()}
        if source.key is None:
            newest = max((str(r[version]) for r in rows if r.get(version) is not None), default=None)
            return Loaded(rows, version=newest if version else None, kinds=kinds)
        return Loaded({str(r[source.key]): Loaded(r, version=str(r[version])) for r in rows}, kinds=kinds)

    async def load(self, ref: Ref, t, selection: Keys | Commits | None) -> Any:
        return (await self.read(ref, t, selection)).value

    async def read(self, ref: Ref, t, selection: Keys | Commits | None) -> Read:
        """`load`, and the versions it read, from each row's version column
        (docs/stores.md, "What a write and a load say"): a table holds its
        rows as they are now, so a key read may be at another version than
        planned, or absent (None)."""

        if isinstance(t, type) and issubclass(t, Ref):
            return Read(ref)
        return await asyncio.to_thread(self._read, ref, t, selection)

    @contextlib.asynccontextmanager
    async def reads(self):
        """An attempt's reads of this store, at one moment (docs/stores.md,
        "What a read sees"): every load of the reader runs in one REPEATABLE
        READ, READ ONLY transaction, and returns with the generation whose
        write last changed its partition, read in the same snapshot."""

        import psycopg

        conn = await asyncio.to_thread(self._connect)
        conn.read_only, conn.isolation_level = True, psycopg.IsolationLevel.REPEATABLE_READ
        try:
            yield _Reader(self, conn)
        finally:
            await asyncio.to_thread(conn.close)

    def _written(self, cur, ref: Ref) -> int | None:
        """The generation whose write transaction last changed `ref`'s partition,
        as the transaction's snapshot sees it; None if none was fenced."""

        if not cur.execute("SELECT to_regclass(%s) IS NOT NULL AS ok", (VERSIONS_TABLE,)).fetchone()["ok"]:
            return None
        found = cur.execute(
            f"SELECT written FROM {VERSIONS_TABLE} WHERE rel = %s AND part = %s",
            ((ref.handle or {}).get("table"), ref.partition),
        ).fetchone()
        return None if found is None or found["written"] is None else int(found["written"])

    def _load(self, ref: Ref, t, selection: Keys | Commits | None, conn=None) -> Any:
        return self._read(ref, t, selection, conn).value

    def _read(self, ref: Ref, t, selection: Keys | Commits | None, conn=None) -> Read:
        handle = ref.handle or {}
        with contextlib.nullcontext(conn) if conn else self._connect() as conn, conn.cursor() as cur:
            table = _at(cur, handle)
            where = dict(handle.get("where") or {})
            sql, params = f"SELECT * FROM {table}", []
            clauses = [f"{_ident(k)} = %s" for k in sorted(where)]
            params += [where[k] for k in sorted(where)]
            if handle.get("commit_number") is not None:
                clauses.append(f"{_ident(COMMIT_COLUMN)} <= %s")
                params.append(handle["commit_number"])
            if isinstance(selection, Commits):
                clauses.append(f"{_ident(COMMIT_COLUMN)} BETWEEN %s AND %s")
                params += [selection.lo, selection.hi]
            elif selection is not None:
                key_col = handle.get("key")
                if not key_col:
                    raise StoreError(f"{ref.output}: no key column for a Keys selection")
                clauses.append(f"{_ident(key_col)}::text = ANY(%s)")
                params.append(sorted(selection.generations))
            if clauses:
                sql += " WHERE " + " AND ".join(clauses)
            found = cur.execute(sql, params)
            rows = found.fetchall()
            internal = set()
            if handle.get("commit_number") is not None:
                internal = {COMMIT_COLUMN, SEQ_COLUMN}
                rows = [{k: v for k, v in r.items() if k not in internal} for r in rows]
            internal.add(VERSION_COLUMN)  # taken off each row below
            kinds = {d.name: _kind(d) for d in found.description or () if d.name not in internal}
        # Every row's version, taken off it: a key's rows share theirs (one write wrote them).
        keyed = bool(handle.get("key")) and handle.get("commit_number") is None
        versions: dict[str, Any] | None = {} if keyed else None
        newest = None
        for row in rows:
            version = row.pop(VERSION_COLUMN, None)
            if versions is not None:
                versions[str(row[handle["key"]])] = version
            elif version is not None and (newest is None or version > newest):
                newest = version
        if versions is not None and isinstance(selection, Keys):
            versions = {k: versions.get(k) for k in selection.generations}
        inner = by_key_type(t)
        if inner is not MISSING and isinstance(selection, Keys):
            # Each selected key's group: a key with no rows does not exist (per-key §6).
            groups: dict[str, list] = {}
            for row in rows:
                groups.setdefault(str(row[handle["key"]]), []).append(row)
            return Read(frames.materialize_groups(groups, inner, kinds), versions)
        return Read(frames.materialize(rows, t, kinds), versions, newest)

    # -- row helpers ----------------------------------------------------------

    def _where_sql(self, where: dict) -> str:
        if not where:
            return "TRUE"
        return " AND ".join(f"{_ident(k)} = %s" for k in sorted(where))

    def _delete_slice(self, cur, table, where: dict):
        params = [where[k] for k in sorted(where)]
        cur.execute(f"DELETE FROM {table} WHERE {self._where_sql(where)}", params)

    def _insert(self, cur, output, table, types: Mapping[str, str], rows: list[dict], stamps: dict):
        """Rows, by `COPY`: every column any row has, missing ones null, and
        the `stamps` the store sets on every row. By the table's column types
        (`types`): a dict, list, tuple or bool bound for a JSON column is
        dumped as JSON (psycopg writes any other value as it always has: a
        number, text that is JSON text, a `Jsonb`); a missing value
        (`frames.is_missing`) is NULL, never the text `nan` — but a NaN bound
        for a float column, where it is a value."""

        from psycopg.types.json import Jsonb

        if not rows:
            return
        for column, value in stamps.items():
            if any(column in row and str(row[column]) != str(value) for row in rows):
                raise WriteError(f"{output.name}: a row's {column} disagrees with {value!r}")
        columns = sorted({c for r in rows for c in r} - set(stamps))
        constant = list(stamps.values())
        names = ", ".join(_ident(c) for c in [*columns, *stamps])
        json = {i for i, c in enumerate(columns) if types.get(c) in ("json", "jsonb")}
        floats = {i for i, c in enumerate(columns) if types.get(c) in _NAN_TYPES}  # NaN is a value there
        with cur.copy(f"COPY {table} ({names}) FROM STDIN") as copy:
            for row in rows:
                values = [row.get(c) for c in columns]
                for i, value in enumerate(values):
                    if value is None or type(value) in _PLAIN:
                        continue
                    if frames.is_missing(value) and not (i in floats and isinstance(value, float)):
                        values[i] = None
                    elif i in json and isinstance(value, dict | list | tuple | bool):
                        values[i] = Jsonb(value)
                try:
                    copy.write_row(values + constant)
                except TypeError as e:  # a JSON column's value json cannot dump: a date in a dict
                    raise WriteError(f"{output.name}: {e}") from None


# The column a table the write creates gives each kind.
_COLUMNS = {
    "boolean": "boolean",
    "integer": "bigint",
    "float": "double precision",
    "decimal": "numeric",
    "text": "text",
    "instant": "timestamptz",
    "timestamp": "timestamp",
    "date": "date",
    "time": "time",
    "interval": "interval",
    "bytes": "bytea",
}

# Values `_insert` writes as psycopg does, missing or JSON never: most of every row.
_PLAIN = frozenset({str, int})
# The columns a float NaN is written to as itself; anywhere else it is a missing value (`_insert`).
_NAN_TYPES = ("double precision", "real", "numeric")


# The kind of a column a load reads, by its type's name: of every type psycopg gives a kind's
# values for. A column of nulls says no more than this.
_KINDS = {
    "bool": "boolean",
    "int2": "integer",
    "int4": "integer",
    "int8": "integer",
    "float4": "float",
    "float8": "float",
    "numeric": "decimal",
    "text": "text",
    "varchar": "text",
    "bpchar": "text",
    "name": "text",
    "timestamptz": "instant",
    "timestamp": "timestamp",
    "date": "date",
    "time": "time",
    "interval": "interval",
    "bytea": "bytes",
}


def _kind(column) -> str | None:
    """A result column's kind, from its type (a domain's is its base type's);
    None for a type of no kind: JSON, an array, an enum, `timetz`, any type
    psycopg does not know by name, and a `numeric` of no declared scale,
    whose values each have their own."""

    import psycopg

    oid = column.type_code
    info = psycopg.postgres.types.get(oid)  # an array's OID finds its element's type: not its kind
    kind = _KINDS.get(info.name) if info is not None and info.oid == oid else None
    return None if kind == "decimal" and column.scale is None else kind


def _column_types(name: str, rows: Iterable[dict], declared: dict) -> dict[str, str]:
    """The columns a table the write creates gets for the undeclared ones:
    each from the one kind every value it holds has, a missing one (None,
    pandas' NA, a NaN) counting for none (`frames.column_kind`). Two kinds
    in one column, or none at all (only missing values), want a
    declaration."""

    values: dict[str, list] = {}
    for row in rows:
        for column, value in row.items():
            if column not in declared:
                values.setdefault(column, []).append(value)
    columns = {}
    for column, found in values.items():
        kind = frames.column_kind(found)
        if kind is None:
            kinds = frames.value_kinds(found)
            what = "only nulls" if not kinds else " and ".join(sorted(k or "untyped" for k in kinds))
            raise WriteError(
                f"{name}: column {column!r} holds {what}: declare its type, "
                f"Output(..., columns={{{column!r}: ...}})"
            )
        columns[column] = _COLUMNS[kind]
    return columns


def _inferred(sql_type: str | None) -> str:
    """A column a SELECT produced, as a table declares it: its own type; a
    literal Postgres never typed (`unknown`), text."""

    return "text" if sql_type in (None, "unknown") else sql_type


class _Reader:
    """`PostgresStore.reads()`: loads in one snapshot, one at a time."""

    def __init__(self, store: PostgresStore, conn):
        self.store, self.conn, self.lock = store, conn, asyncio.Lock()

    async def load(self, ref: Ref, t, selection: Keys | Commits | None) -> tuple[Any, int | None]:
        if isinstance(t, type) and issubclass(t, Ref):
            return ref, None  # nothing read: the producer reads it itself

        def work():
            with self.conn.cursor() as cur:
                written = self.store._written(cur, ref)
            return self.store._load(ref, t, selection, self.conn), written

        async with self.lock:
            return await asyncio.to_thread(work)


def _sql_type(decl: str) -> str:
    return re.sub(r"\bstring\b", "text", str(decl))
