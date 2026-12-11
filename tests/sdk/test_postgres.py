"""§3/§4: PostgresStore — Patch, batch snapshots, partition partitions,
Sql writes, and the version check that locks out late and dead writers
(D196). Skips unless SOLERA_TEST_DATABASE_URL points at a scratch database."""

import asyncio
import dataclasses
import os
import tempfile
import threading
import time
import uuid
from decimal import Decimal as D

import pytest
from solera.sdk import Migration, Output
from solera.stores import KeyedWrite, Keys, Patch, StoreError, WriteContext, WriteError, prepare_for
from solera_postgres import Sql

from tests.conftest import context

pytestmark = pytest.mark.postgres

DSN = os.environ.get("SOLERA_TEST_DATABASE_URL")


@pytest.fixture
def store():
    if not DSN:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    from solera_postgres import PostgresStore

    return PostgresStore(DSN)


def output(name=None, **config):
    return Output(name or f"t_{uuid.uuid4().hex[:12]}", store="postgres", **config)


async def test_bare_replace(store):
    """§3: a bare write replaces the partition: the table keeps its place."""

    out = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}, {"id": "b", "v": "1"}], None, context(out))
    second = await store.store([{"id": "a", "v": "2"}], first.ref, context(out))
    assert second.ref == first.ref  # the same table and partition: its generation is the worker's
    assert await store.load(second.ref, list[dict], None) == [{"id": "a", "v": "2"}]


async def test_patch_upsert_and_remove(store):
    """§3/§4: Patch upserts keys and removes others; with no prior it is the
    whole content. The store reports no keys: the worker derives them."""

    out = output(key="id", primary_key=["id"])
    first = await store.store(Patch([{"id": "a", "v": "1"}, {"id": "b", "v": "1"}]), None, context(out))
    assert first.keys is None
    second = await store.store(
        Patch([{"id": "b", "v": "2"}, {"id": "c", "v": "9"}], remove=["a"]),
        first.ref,
        context(out),
    )
    rows = await store.load(second.ref, list[dict], None)
    assert sorted((r["id"], r["v"]) for r in rows) == [("b", "2"), ("c", "9")]
    with pytest.raises(WriteError):
        await store.store(
            Patch([{"id": "x", "v": "1"}, {"id": "x", "v": "1"}]),
            second.ref,
            context(out),
        )
    reset = await store.store(Patch([{"id": "z", "v": "1"}]), None, context(out))
    assert [r["id"] for r in await store.load(reset.ref, list[dict], None)] == ["z"]


async def test_patch_replaces_each_keys_rows(store):
    """§6: every key is the group of rows that carry it. A patch replaces all
    of a key's rows; keys it does not name keep theirs."""

    out = output(key="path")
    first = await store.store(
        Patch(
            [
                {"path": "a.csv", "v": "1", "n": 1},
                {"path": "a.csv", "v": "1", "n": 2},
                {"path": "b.csv", "v": "1", "n": 1},
            ]
        ),
        None,
        context(out),
    )
    second = await store.store(Patch([{"path": "a.csv", "v": "2", "n": 3}]), first.ref, context(out))
    rows = await store.load(second.ref, list[dict], None)
    assert sorted((r["path"], r["n"]) for r in rows) == [("a.csv", 3), ("b.csv", 1)]


async def test_a_lost_commit_does_not_stick_the_slice(store):
    """§8: an attempt whose write landed but whose commit was lost leaves the
    table ahead of the head. The next write, from the older prior, goes
    through; reads get what the partition holds now."""

    out = output(key="id", primary_key=["id"])
    first = await store.store([{"id": "a", "v": "1"}], None, context(out))
    await store.store([{"id": "a", "v": "2"}], first.ref, context(out))  # its commit is lost
    again = await store.store([{"id": "a", "v": "3"}], first.ref, context(out))
    assert (await store.load(first.ref, list[dict], None))[0]["v"] == "3"
    assert (await store.load(again.ref, list[dict], None))[0]["v"] == "3"


async def test_partition_column_stamping(store):
    """§4: partition_column is stamped from the partition; disagreeing rows are rejected."""

    out = output(key="id", primary_key=["id"], partition_column="site")
    with pytest.raises(WriteError):
        await store.store([{"id": "a", "v": "1", "site": "Perth"}], None, context(out, partition="Richmond"))
    written = await store.store([{"id": "a", "v": "1"}], None, context(out, partition="Richmond"))
    assert written.ref.where == {"site": "Richmond"}
    rows = await store.load(written.ref, list[dict], None)
    assert rows == [{"id": "a", "v": "1", "site": "Richmond"}]


async def test_sql_materializes_select(store):
    """§4: Sql with a SELECT materializes into {schema}.{table} and returns a
    loadable TableRef."""

    source = output(key="id", primary_key=["id"])
    written = await store.store([{"id": "a", "v": "1"}, {"id": "b", "v": "2"}], None, context(source))
    derived = output()
    sql_ref = await store.store(Sql(f"SELECT id, v FROM {written.ref.table}"), None, context(derived))
    assert derived.name in sql_ref.ref.table
    rows = await store.load(sql_ref.ref, list[dict], None)
    assert sorted(r["id"] for r in rows) == ["a", "b"]
    assert sql_ref.keys is None  # unkeyed: nothing to report


async def test_keyed_sql_reports_its_keys(store):
    """§6/§9: the worker never sees rows a Sql write materializes, so the
    store reports the keys the partition holds, sorted, each once."""

    source = output(key="id")
    rows = [{"id": "b", "v": "2"}, {"id": "a", "v": "1"}, {"id": "b", "v": "3"}]
    written = await store.store(rows, None, context(source))
    sql = await store.store(Sql(f"SELECT id, v FROM {written.ref.table}"), None, context(output(key="id")))
    assert [key for chunk in sql.keys for key in chunk] == ["a", "b"]


async def test_a_renamed_output_keeps_its_table(store):
    """§2: the committed head says where an output's content is, so an
    output renamed through its asset's aliases keeps writing — acquiring,
    migrating — its table, and every ref to it, the old ones included,
    stays readable. The declaration names a table only for a first write."""

    from solera.sdk import Migration

    old = output(key="id", primary_key=["id"])
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(old, 1))
    new = output(key="id", primary_key=["id"])
    await store.written_at([], first.ref, fenced(new, 2))
    moved = await store.store(Patch([{"id": "b", "v": "1"}]), first.ref, fenced(new, 2))
    assert moved.ref.table == first.ref.table and new.name not in moved.ref.table
    assert sorted(r["id"] for r in await store.load(moved.ref, list[dict], None)) == ["a", "b"]
    # An older ref still reads its table — as it is now: a fenced store keeps one copy.
    assert sorted(r["id"] for r in await store.load(first.ref, list[dict], None)) == ["a", "b"]
    migrated = Output(
        new.name,
        store="postgres",
        key="id",
        primary_key=["id"],
        migrations=[
            Migration("add_n", lambda cur: cur.execute(f"ALTER TABLE {first.ref.table} ADD COLUMN n bigint"))
        ],
    )
    assert await store.migrate(migrated, migrated.migrations, fenced(migrated, 3), prior=moved.ref) == [
        "add_n"
    ]
    with store._connect() as conn:
        missing = conn.execute("SELECT to_regclass(%s) AS t", (f'public."{new.name}"',)).fetchone()["t"]
    assert missing is None  # nothing was created, or renamed, under the new name


async def test_batch_snapshot_at_pinned_version(store):
    """§3/§2.1: an unkeyed incremental ref's load returns rows up to the
    pinned batch, even after later writes."""

    out = output(incremental=True, partition_column="site")
    first = await store.store(Patch([{"e": 1}]), None, context(out, partition="s1", commit_number=0))
    second = await store.store(Patch([{"e": 2}]), first.ref, context(out, partition="s1", commit_number=1))
    assert first.ref.handle["commit_number"] == 0 and second.ref.handle["commit_number"] == 1
    at_first = await store.load(first.ref, list[dict], None)
    assert [r["e"] for r in at_first] == [1]
    at_second = await store.load(second.ref, list[dict], None)
    assert [r["e"] for r in at_second] == [1, 2]


async def test_keys_selection(store):
    """§4: load under Keys returns only the selected keys."""

    out = output(key="id", primary_key=["id"])
    written = await store.store([{"id": "a", "v": "1"}, {"id": "b", "v": "2"}], None, context(out))
    rows = await store.load(written.ref, list[dict], Keys({"b": 1}))
    assert [r["id"] for r in rows] == ["b"]


async def test_dataframe_round_trip(store):
    """§4: PostgresStore accepts and produces DataFrames."""

    pd = pytest.importorskip("pandas")
    out = output(key="id", primary_key=["id"])
    frame = pd.DataFrame([{"id": "a", "v": "1"}])
    written = await store.store(frame, None, context(out))
    loaded = await store.load(written.ref, pd.DataFrame, None)
    assert list(loaded["id"]) == ["a"]


async def test_arrow_table_loads(store):
    """An input annotated `pa.Table` loads as one, whole or by key; an empty
    group keeps its columns."""

    pa = pytest.importorskip("pyarrow")
    out = output(key="id", primary_key=["id"])
    written = await store.store([{"id": "a", "v": "1"}, {"id": "b", "v": "2"}], None, context(out))
    assert store.can_load(pa.Table, None) and store.can_load(dict[str, pa.Table], Keys)
    loaded = await store.load(written.ref, pa.Table, None)
    assert sorted(loaded.column("id").to_pylist()) == ["a", "b"]
    groups = await store.load(written.ref, dict[str, pa.Table], Keys({"a": (b"", 0)}))
    assert [r["v"] for r in groups["a"].to_pylist()] == ["1"]


def _ledger(store, output):
    """The migrations the ledger says ran on `output`'s table."""

    with store._connect() as conn, conn.cursor() as cur:
        rows = cur.execute(
            "SELECT name FROM public.solera_migration_ledger WHERE relation = %s ORDER BY at, name",
            (store._table(output)[0],),
        ).fetchall()
        return [r["name"] for r in rows]


async def test_migrations_apply_in_order_and_record(store):
    """§4: pending migrations apply in declared order and land in the
    solera_migration_ledger."""
    from solera.sdk import Migration

    out = output()
    table = out.name
    out.migrations = (
        Migration("m1", f'CREATE TABLE IF NOT EXISTS "{table}_m1" (id text)'),
        Migration("m2", lambda cur: cur.execute(f'CREATE TABLE "{table}_m2" (id text)')),
    )
    applied = await store.migrate(out, out.migrations)
    assert applied == ["m1", "m2"]
    assert _ledger(store, out) == ["m1", "m2"]
    second = await store.migrate(out, out.migrations)
    assert second == ["m1", "m2"]  # ledger names; nothing re-applied


async def test_concurrent_migrate_applies_each_once(store):
    """§4: two concurrent migrate calls apply each migration exactly once
    (advisory lock + ledger re-read inside it)."""
    import asyncio

    from solera.sdk import Migration

    out = output()
    runs = f'"{out.name}_runs"'

    def bump(cur):
        cur.execute(f"CREATE TABLE IF NOT EXISTS {runs} (n int)")
        cur.execute(f"INSERT INTO {runs} VALUES (1)")
        cur.execute("SELECT pg_sleep(0.05)")  # widen the lock window

    migrations = [Migration("once", bump)]
    await asyncio.gather(
        asyncio.to_thread(asyncio.run, store.migrate(out, migrations)),
        asyncio.to_thread(asyncio.run, store.migrate(out, migrations)),
    )
    with store._connect() as conn, conn.cursor() as cur:
        n = cur.execute(f"SELECT count(*) AS c FROM {runs}").fetchone()["c"]
    assert n == 1
    assert _ledger(store, out) == ["once"]


async def test_failed_migration_leaves_no_ledger_row(store):
    """§4: a failing migration rolls back its work and writes no ledger row."""
    from solera.sdk import Migration

    out = output()
    table = f'"{out.name}_ghost"'

    def boom(cur):
        cur.execute(f"CREATE TABLE {table} (id text)")
        raise RuntimeError("nope")

    with pytest.raises(RuntimeError, match="nope"):
        await store.migrate(out, [Migration("bad", boom)])
    with store._connect() as conn, conn.cursor() as cur:
        ghost = cur.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = %s",
            (f"{out.name}_ghost",),
        ).fetchone()
    assert ghost is None
    assert _ledger(store, out) == []


async def test_schema_drift_fails_the_write(store):
    """§4: a live table whose shape differs from the declaration fails the
    write non-retryably and names the difference."""

    out = output(key="id", primary_key=["id"])
    with store._connect() as conn, conn.cursor() as cur:
        cur.execute(f'CREATE TABLE "{out.name}" (id text, v text, PRIMARY KEY (v))')
    with pytest.raises(StoreError, match="does not match the declaration"):
        await store.store([{"id": "a", "v": "1"}], None, context(out))
    assert StoreError.retryable is False


async def test_migration_can_reconcile_drift(store):
    """§4: a migration that brings the live table in line lets the write pass."""
    from solera.sdk import Migration

    out = output(key="id", primary_key=["id"])
    with store._connect() as conn, conn.cursor() as cur:
        cur.execute(f'CREATE TABLE "{out.name}" (id text, v text, _version bigint, PRIMARY KEY (v))')
    with pytest.raises(StoreError, match="does not match"):
        await store.store([{"id": "a", "v": "1"}], None, context(out))
    out.migrations = (
        Migration(
            "fix_pk",
            f'ALTER TABLE "{out.name}" DROP CONSTRAINT "{out.name}_pkey", ADD PRIMARY KEY (id)',
        ),
    )
    assert await store.migrate(out, out.migrations) == ["fix_pk"]
    written = await store.store([{"id": "a", "v": "1"}], None, context(out))
    assert await store.load(written.ref, list[dict], None) == [{"id": "a", "v": "1"}]


def _versions(store, table) -> list[tuple]:
    with store._connect() as conn, conn.cursor() as cur:
        return [tuple(r.values()) for r in cur.execute(f"SELECT id, _version FROM {table} ORDER BY id")]


async def test_every_row_carries_the_version_that_wrote_it(store):
    """docs/stores.md, "What a write and a load say": every write path sets
    each row's `_version` to its attempt's generation — rows, a patch, a
    `Sql` query, even one copying `_version` from another table — and a
    load takes the column off the rows it returns."""

    out = output(key="id", incremental=True)
    first = await store.store([{"id": "a", "v": "1"}, {"id": "b", "v": "1"}], None, fenced(out, 3))
    table = first.ref.handle["table"]
    second = await store.store(Patch([{"id": "b", "v": "2"}]), first.ref, fenced(out, 5))
    assert _versions(store, table) == [("a", 3), ("b", 5)]
    assert await store.load(second.ref, list[dict], None) == [{"id": "a", "v": "1"}, {"id": "b", "v": "2"}]
    copied = output(key="id")
    sql = await store.store(Sql(f"SELECT * FROM {table}"), None, fenced(copied, 8))
    assert _versions(store, sql.ref.handle["table"]) == [("a", 8), ("b", 8)]
    commits = output(incremental=True)
    batch = await store.store(Patch([{"e": 1}]), None, fenced(commits, 4))
    with store._connect() as conn, conn.cursor() as cur:
        found = cur.execute(f"SELECT _version FROM {batch.ref.handle['table']}").fetchall()
    assert [r["_version"] for r in found] == [4]


async def test_a_table_made_before_versions_is_refused(store):
    """A table without the version column was made before rows carried their
    version: a write to it is refused, saying to drop it or name another.
    No backfill: Solera starts fresh at the switch."""

    for version in ("", ", _version text"):  # none, or one a version is not
        out = output(key="id")
        with store._connect() as conn, conn.cursor() as cur:
            cur.execute(f'CREATE TABLE "{out.name}" (id text, v text{version})')
        with pytest.raises(StoreError, match="no _version bigint column.*Drop it, or name a new table"):
            await store.store([{"id": "a", "v": "1"}], None, context(out))


async def test_a_sql_write_says_only_the_keys_it_wrote(store):
    """A `Sql` write's keys are read in its own transaction: pulled after a
    later write replaced the partition, they are still the keys it wrote."""

    out = output(key="id")
    first = await store.store(Sql("SELECT 'a'::text AS id, '1' AS v"), None, fenced(out, 5))
    await store.store(Sql("SELECT 'b'::text AS id, '1' AS v"), first.ref, fenced(out, 9))
    assert [k for chunk in first.changed.wrote for k in chunk] == ["a"]
    assert [k for chunk in first.keys for k in chunk] == ["a"]


def fenced(out, generation, worker_id="i", partition=""):
    return context(out, partition, generation=generation, worker_id=worker_id)


async def test_a_newer_generation_fences_older_writers(store):
    """docs/lifecycle.md §9.7: once a newer attempt acquired a partition, an older
    one can change nothing; another worker of the same generation can't
    either, while the same worker acquiring again is its own retry."""

    out = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 5))
    await store.written_at([], None, fenced(out, 7))
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store([{"id": "a", "v": "0"}], first.ref, fenced(out, 5))
    with pytest.raises(StoreError, match="newer attempt"):
        await store.written_at([], None, fenced(out, 7, "a duplicate"))
    await store.written_at([], None, fenced(out, 7))
    written = await store.store([{"id": "a", "v": "2"}], first.ref, fenced(out, 7))
    assert await store.load(written.ref, list[dict], None) == [{"id": "a", "v": "2"}]


async def test_a_repair_writing_no_rows_still_marks_the_slice_written(store):
    """docs/versions.md §5, break 1: the store is given an empty write only by
    a repair, which must still run its transaction — the partition then reads as
    written by the repairing generation, not by the dead attempt it repaired,
    which no commit has."""

    out = output(key="id", incremental=True)
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 12))
    await store.written_at([], first.ref, fenced(out, 15))
    nothing = KeyedWrite(prepare_for(store, Patch([]), out), None, frozenset())
    repaired = await store.store(nothing, first.ref, fenced(out, 15))
    async with store.reads() as reader:
        rows, generation = await reader.load(repaired.ref, list[dict], None)
    assert (rows, generation) == ([{"id": "a", "v": "1"}], 15)


async def test_a_takeover_waits_for_an_older_writers_transaction(store):
    """The older writer's transaction is open, holding the partition: the newer
    acquisition waits for it to end, and from then on the older writer's
    next transaction is refused."""

    import asyncio
    import threading

    out = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 5))
    table, _, _ = store._table(out)
    conn = store._connect()
    cur = conn.cursor()
    store._check(cur, table, fenced(out, 5))  # the older writer's open transaction
    acquired = threading.Event()

    def take():
        asyncio.run(store.written_at([], None, fenced(out, 9)))
        acquired.set()

    thread = threading.Thread(target=take)
    thread.start()
    assert not acquired.wait(0.5)  # waiting behind it
    cur.execute(f"UPDATE {table} SET v = 'old' WHERE id = 'a'")
    conn.commit()  # its write lands before the takeover
    assert acquired.wait(5)
    thread.join()
    conn.close()
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store([{"id": "a", "v": "late"}], first.ref, fenced(out, 5))
    assert await store.load(first.ref, list[dict], None) == [{"id": "a", "v": "old"}]


async def test_the_first_write_creates_and_acquires(store):
    """A table that does not exist yet is acquired by the write that creates
    it, in the same transaction; a stale writer arriving later is refused."""

    out = output(key="id")
    await store.written_at([], None, fenced(out, 3))  # no table yet: the check is taken all the same
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 3))
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store([{"id": "a", "v": "0"}], first.ref, fenced(out, 2))
    await store.store([{"id": "a", "v": "2"}], first.ref, fenced(out, 3))


async def test_a_migration_that_replaces_the_table_keeps_its_fence(store):
    """A migration that recreates the relation gives it a new OID; the version
    check is keyed by the table's name, so a stale writer is still refused."""

    from solera.sdk import Migration

    name = f"t_{uuid.uuid4().hex[:12]}"
    out = output(name, key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 4))
    swap = (
        f'CREATE TABLE public."{name}_new" AS SELECT * FROM public."{name}"; '
        f'DROP TABLE public."{name}"; ALTER TABLE public."{name}_new" RENAME TO "{name}"'
    )
    await store.migrate(out, [Migration("swap", swap)])
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store([{"id": "a", "v": "0"}], first.ref, fenced(out, 3))
    await store.store([{"id": "a", "v": "2"}], first.ref, fenced(out, 4))


async def test_a_patch_refuses_requested_keys_it_does_not_hold(store):
    """A key the worker asks the store to write must be in the write: a
    missing one is an error, never a silent skip."""

    out = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, context(out))
    with pytest.raises(StoreError, match="does not hold"):
        patch = prepare_for(store, Patch([{"id": "a", "v": "2"}]), out)
        await store.store(KeyedWrite(patch, frozenset(["a", "zzz"])), first.ref, context(out))


def in_thread(coroutine) -> tuple:
    """Run `coroutine` on a thread of its own; returns (thread, done, errors)."""

    import asyncio
    import threading

    done, errors = threading.Event(), []

    def run():
        try:
            asyncio.run(coroutine)
        except Exception as error:
            errors.append(error)
        done.set()

    thread = threading.Thread(target=run)
    thread.start()
    return thread, done, errors


async def test_a_migration_runs_between_acquisitions_never_under_one(store):
    """Review P1-1: attempt 5 is inside its migration when attempt 9
    acquires. The acquisition waits for the migration to commit, so 9's
    repair reads never precede 5's last change; then 5 is refused."""

    import threading

    from solera.sdk import Migration

    out = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 5))
    table, _, _ = store._table(out)
    inside, go = threading.Event(), threading.Event()

    def backfill(cur):
        inside.set()
        assert go.wait(10)
        cur.execute(f"UPDATE {table} SET v = 'migrated'")

    migrating, migrated, errors = in_thread(
        store.migrate(out, [Migration("backfill", backfill)], fenced(out, 5))
    )
    assert inside.wait(10)
    acquiring, acquired, _ = in_thread(store.written_at([], None, fenced(out, 9)))
    assert not acquired.wait(0.5)  # waits behind the migration
    go.set()
    assert migrated.wait(10) and acquired.wait(10) and not errors
    migrating.join()
    acquiring.join()
    assert await store.load(first.ref, list[dict], None) == [{"id": "a", "v": "migrated"}]
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store([{"id": "a", "v": "late"}], first.ref, fenced(out, 5))


async def test_an_older_attempts_migration_is_refused(store):
    """Once attempt 9 holds the partition, attempt 5's migration changes nothing
    and records nothing."""

    from solera.sdk import Migration

    out = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 5))
    table, _, _ = store._table(out)
    await store.written_at([], None, fenced(out, 9))
    with pytest.raises(StoreError, match="newer attempt"):
        await store.migrate(out, [Migration("stale", f"UPDATE {table} SET v = 'stale'")], fenced(out, 5))
    assert await store.load(first.ref, list[dict], None) == [{"id": "a", "v": "1"}]
    assert await store.migrate(
        out, [Migration("stale", f"UPDATE {table} SET v = 'new'")], fenced(out, 9)
    ) == ["stale"]


async def test_a_migration_waits_for_every_slices_open_writer(store):
    """A migration changes every partition's rows: it waits for an open
    write transaction of another partition's partition, not just its own."""

    from solera.sdk import Migration

    out = output(key="id", partition_column="site")
    first = await store.store(
        [{"id": "a", "v": "1"}], None, context(out, partition="p1", generation=4, worker_id="i")
    )
    await store.store(
        [{"id": "b", "v": "1"}], None, context(out, partition="p2", generation=3, worker_id="i")
    )
    table, _, _ = store._table(out)
    conn = store._connect()
    cur = conn.cursor()
    store._domain(cur, table)  # p2's writer, open: as every write transaction begins
    store._check(cur, table, context(out, partition="p2", generation=3, worker_id="i"))
    p1 = context(out, partition="p1", generation=4, worker_id="i")
    migrating, migrated, errors = in_thread(
        store.migrate(out, [Migration("all", f"UPDATE {table} SET v = 'm'")], p1)
    )
    assert not migrated.wait(0.5)
    cur.execute(f"UPDATE {table} SET v = '2' WHERE id = 'b'")
    conn.commit()
    assert migrated.wait(10) and not errors
    migrating.join()
    conn.close()
    assert await store.load(first.ref, list[dict], None) == [{"id": "a", "v": "m", "site": "p1"}]


async def test_a_sql_write_is_a_query_never_a_statement(store):
    """A `Sql` write is embedded in the store's own statement, prepared, so
    UPDATE, DELETE, DDL, a data-modifying CTE and a second statement are all
    refused before anything changes; another partition's rows, and the
    table itself, stay as they were. A query of any shape — a CTE, VALUES,
    a trailing comment — is materialized."""

    name = f"t_{uuid.uuid4().hex[:12]}"
    out = output(name, key="id", partition_column="part")
    other = await store.store([{"id": "b", "v": "9"}], None, fenced(out, 9, partition="b"))
    first = await store.store([{"id": "a", "v": "1"}], None, fenced(out, 4, partition="a"))
    table, _, _ = store._table(out)
    with store._connect() as conn, conn.cursor() as cur:
        relid = cur.execute("SELECT to_regclass(%s)::oid AS r", (table,)).fetchone()["r"]
    refused = [
        f"UPDATE {table} SET v = 'stale'",
        f"DELETE FROM {table}",
        f"DROP TABLE {table}",
        f"WITH gone AS (DELETE FROM {table} RETURNING *) SELECT id, v FROM gone",
        f"SELECT 'a' AS id, '2' AS v) q; UPDATE {table} SET v = 'stale'; SELECT * FROM (SELECT 1",
        f"SELECT 'a' AS id, '2' AS v; UPDATE {table} SET v = 'stale'",
    ]
    for stmt in refused:
        with pytest.raises(WriteError, match="one query"):
            await store.store(Sql(stmt), first.ref, fenced(out, 5, partition="a"))
    with store._connect() as conn, conn.cursor() as cur:
        assert cur.execute("SELECT to_regclass(%s)::oid AS r", (table,)).fetchone()["r"] == relid
    assert await store.load(other.ref, list[dict], None) == [{"id": "b", "v": "9", "part": "b"}]
    assert await store.load(first.ref, list[dict], None) == [{"id": "a", "v": "1", "part": "a"}]
    for query in [
        "WITH x AS (SELECT 'a'::text AS id, '2'::text AS v) SELECT * FROM x",
        "VALUES ('a'::text, '2'::text)",
        "SELECT 'a'::text AS id, '2'::text AS v -- the newest",
    ]:
        if query.startswith("VALUES"):
            query = f"SELECT column1 AS id, column2 AS v FROM ({query}) t"
        written = await store.store(Sql(query), first.ref, fenced(out, 5, partition="a"))
        assert await store.load(written.ref, list[dict], None) == [{"id": "a", "v": "2", "part": "a"}]


async def test_a_read_only_sql_store_refuses_a_query_whose_function_writes():
    """A function the query calls is the one way left for it to write;
    `sql_read_only` reads the query in a READ ONLY transaction of its own,
    which no function can turn back (not even through `SET ROLE`), and
    streams its rows into the partition."""

    if not DSN:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    from solera_postgres import PostgresStore

    store = PostgresStore(DSN, sql_read_only=True)
    out = output(key="id", partition_column="part")
    victim = output(key="id")
    first = await store.store([{"id": "a", "v": "1"}], None, context(victim))
    table = first.ref.table
    fn = f"writes_{uuid.uuid4().hex[:8]}"
    with store._connect() as conn:
        conn.execute(
            f"CREATE FUNCTION {fn}() RETURNS text LANGUAGE plpgsql AS "
            f"$$ BEGIN UPDATE {table} SET v = 'stale'; RETURN 'x'; END $$"
        )
    with pytest.raises(WriteError, match="must not write"):
        await store.store(Sql(f"SELECT 'k'::text AS id, {fn}() AS v"), None, context(out))
    assert await store.load(first.ref, list[dict], None) == [{"id": "a", "v": "1"}]
    written = await store.store(Sql(f"SELECT id, v FROM {table}"), None, context(out, partition="p"))
    assert await store.load(written.ref, list[dict], None) == [{"id": "a", "v": "1", "part": "p"}]


async def test_by_key_patch_stamps_keys_and_removes_keys_given_no_rows(store):
    """docs/per-key-processing.md §6: `Patch({key: rows})` stamps the key
    column; a key given no rows does not exist — it is removed; a keyed load
    hands each selected key that has rows its group."""

    import pandas as pd

    out = output(key="path")
    first = await store.store(
        Patch({"a.csv": pd.DataFrame({"n": [1, 2]}), "b.csv": pd.DataFrame({"n": [3]})}), None, context(out)
    )
    patch = Patch({"b.csv": pd.DataFrame({"n": []}), "c.csv": [{"n": 4}]}, remove=["a.csv"])
    second = await store.store(
        KeyedWrite(prepare_for(store, patch, out), {"c.csv": b""}, frozenset({"a.csv", "b.csv"})),
        first.ref,
        context(out),
    )
    rows = await store.load(second.ref, list[dict], None)
    assert sorted((r["path"], r["n"]) for r in rows) == [("c.csv", 4)]
    selection = Keys({k: (b"", 0) for k in ("b.csv", "c.csv")})
    groups = await store.load(second.ref, dict[str, pd.DataFrame], selection)
    assert list(groups) == ["c.csv"]
    assert groups["c.csv"]["n"].tolist() == [4]
    assert patch_removes(store, patch, out) == ("a.csv", "b.csv")
    with pytest.raises(WriteError, match="carries"):
        await store.store(Patch({"d.csv": [{"path": "other", "n": 1}]}), second.ref, context(out))
    assert store.can_load(dict[str, pd.DataFrame], Keys) and not store.can_load(dict[str, pd.DataFrame], None)


async def test_a_partitions_first_write_waits_for_a_migration(store):
    """Astra review 2, P1-1: a migration has copied the table and is about
    to swap it in when a partition no attempt has written yet acquires and
    writes. The write waits for the migration, then lands in the new table:
    the swap cannot drop it."""

    import threading

    from solera.sdk import Migration

    name = f"t_{uuid.uuid4().hex[:12]}"
    out = output(name, key="id", partition_column="site")
    await store.store(
        [{"id": "a", "v": "1"}], None, context(out, partition="p1", generation=4, worker_id="i")
    )
    copied, go = threading.Event(), threading.Event()

    def swap(cur):
        cur.execute(f'CREATE TABLE public."{name}_new" AS SELECT * FROM public."{name}"')
        copied.set()
        assert go.wait(10)
        cur.execute(f'DROP TABLE public."{name}"; ALTER TABLE public."{name}_new" RENAME TO "{name}"')

    p1 = context(out, partition="p1", generation=4, worker_id="i")
    migrating, migrated, errors = in_thread(store.migrate(out, [Migration("swap", swap)], p1))
    assert copied.wait(10)
    p2 = context(out, partition="p2", generation=5, worker_id="i")

    async def first_write():
        await store.written_at([], None, p2)
        return await store.store([{"id": "b", "v": "1"}], None, p2)

    writing, written, write_errors = in_thread(first_write())
    assert not written.wait(0.5)  # waits for the migration
    go.set()
    assert migrated.wait(10) and written.wait(10) and not errors and not write_errors
    migrating.join()
    writing.join()
    table, _, _ = store._table(out)
    with store._connect() as conn, conn.cursor() as cur:
        rows = cur.execute(f"SELECT id, site FROM {table} ORDER BY id").fetchall()
    assert [(r["id"], r["site"]) for r in rows] == [("a", "p1"), ("b", "p2")]


async def test_a_missing_grant_role_is_skipped_without_aborting_the_write(store):
    """§4: grants are deployment sugar. A role this database lacks is skipped
    before its GRANT could abort the write's transaction; one it has is granted."""

    import psycopg

    role = f"r_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f'CREATE ROLE "{role}"')
    try:
        from solera_postgres import PostgresStore

        granting = PostgresStore(DSN, grants=[f"missing_{role}", role])
        out = output(key="id")
        written = await granting.store([{"id": "a", "n": 1}], None, context(out))
        assert await granting.load(written.ref, list[dict], None) == [{"id": "a", "n": 1}]
        with psycopg.connect(DSN) as conn:
            allowed = conn.execute(
                "SELECT has_table_privilege(%s, %s, 'SELECT')", (role, out.name)
            ).fetchone()
        assert allowed == (True,)
    finally:
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(f'DROP OWNED BY "{role}"')
            conn.execute(f'DROP ROLE "{role}"')


async def test_a_replacement_writes_only_the_keys_it_is_asked_to(store):
    """§4: with a selection, a replacement changes only the selected keys —
    content and key events never disagree; with none, it is the whole partition."""

    out = output(key="id")
    first = await store.store(
        [{"id": "a", "r": "1", "v": 10}, {"id": "b", "r": "1", "v": 20}, {"id": "c", "r": "1", "v": 30}],
        None,
        context(out),
    )
    later = [{"id": "a", "r": "1", "v": 999}, {"id": "b", "r": "2", "v": 21}]
    selected = KeyedWrite(prepare_for(store, later, out), frozenset({"b"}), frozenset({"c"}))
    written = await store.store(selected, first.ref, context(out))
    got = sorted((r["id"], r["v"]) for r in await store.load(written.ref, list[dict], None))
    assert got == [("a", 10), ("b", 21)]  # `a` was not selected: its row stays
    whole = await store.store(later, written.ref, context(out))
    assert sorted((r["id"], r["v"]) for r in await store.load(whole.ref, list[dict], None)) == [
        ("a", 999),
        ("b", 21),
    ]


async def test_a_sql_table_keeps_the_select_s_column_types(store):
    """§4: a table a Sql SELECT creates takes the SELECT's column types, so
    its rows read back as the values they were: 42, not "42". The
    declaration is not changed by it."""

    out = output(key="id")
    written = await store.store(
        Sql("SELECT 'a'::text AS id, 42::bigint AS n, 1.5::numeric AS x, 'w' AS w"), None, context(out)
    )
    assert [key for chunk in written.keys for key in chunk] == ["a"]
    assert await store.load(written.ref, list[dict], None) == [{"id": "a", "n": 42, "x": D("1.5"), "w": "w"}]
    assert "columns" not in out.config


async def test_rows_first_written_keep_their_types(store):
    """A table a Python write creates takes column types that read its
    values back as they were: decimals, timestamps, dates, bytes."""

    import datetime as dt

    out = output(key="id")
    row = {
        "id": "a",
        "d": D("1.25"),
        "at": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        "on": dt.date(2026, 1, 2),
        "b": b"\x00\x01",
    }
    written = await store.store([row], None, context(out))
    [back] = await store.load(written.ref, list[dict], None)
    assert {k: back[k] for k in row} == {**row, "b": back["b"]} and bytes(back["b"]) == row["b"]


def patch_removes(store, patch, out):
    return prepare_for(store, patch, out).removes


async def test_a_column_s_type_is_every_value_s_not_the_first(store):
    """§4: a table the write creates types each column by every value not
    null in it, so a null then 42 is a bigint holding 42. Two kinds in one
    column, or only nulls, want a declaration. What a declared column does
    with a value is the database's: 42 in a text column is "42"."""

    out = output(key="id")
    rows = [{"id": "a", "n": None}, {"id": "b", "n": 42}]
    written = await store.store(rows, None, context(out))
    back = sorted(await store.load(written.ref, list[dict], None), key=lambda r: r["id"])
    assert back == rows
    with pytest.raises(WriteError, match="declare its type"):
        await store.store([{"id": "a", "n": 1}, {"id": "b", "n": "x"}], None, context(output(key="id")))
    with pytest.raises(WriteError, match="only nulls"):
        await store.store([{"id": "a", "n": None}], None, context(output(key="id")))
    declared = output(key="id", columns={"n": "text"})
    written = await store.store([{"id": "a", "n": 42}], None, context(declared))
    assert await store.load(written.ref, list[dict], None) == [{"id": "a", "n": "42"}]


async def test_a_write_waits_on_a_thread_not_on_the_event_loop(store):
    """A store call's transaction runs on a thread of its own: while the
    database works, the worker's event loop goes on (cancellation, logs,
    async producers)."""

    import asyncio
    import time

    out = output(key="id")
    late = []

    async def tick():
        start = time.perf_counter()
        await asyncio.sleep(0.02)
        late.append(time.perf_counter() - start)

    ticking = asyncio.create_task(tick())
    await asyncio.sleep(0)  # the tick is asleep before the write starts
    await store.store(Sql("SELECT 'a'::text AS id, pg_sleep(0.4)::text AS slept"), None, context(out))
    await ticking
    assert late[0] < 0.2, late


async def test_a_dataframe_s_table_is_typed_by_its_dtypes_and_logged(store, caplog):
    """A table a DataFrame creates takes its columns' types from its schema
    (pyarrow's, when installed, else pandas' dtypes): a float column of NaN
    alone is still a float column. The inferred columns are logged once,
    with the hint to declare them."""

    import logging
    import math

    import pandas as pd

    out = output(key="id")
    frame = pd.DataFrame({"id": ["a", "b"], "x": [math.nan, math.nan], "n": [1, 2]})
    with caplog.at_level(logging.WARNING, logger="solera.postgres"):
        written = await store.store(frame, None, context(out))
    [warning] = [r for r in caplog.records if r.name == "solera.postgres"]
    assert "inferred columns" in warning.getMessage() and "columns=" in warning.getMessage()
    later = pd.DataFrame({"id": ["c"], "x": [1.5], "n": [3]})
    written = await store.store(later, written.ref, context(out))
    assert await store.load(written.ref, list[dict], None) == [{"id": "c", "x": 1.5, "n": 3}]


async def test_a_dataframe_s_arrow_dates_and_durations_are_stored(store):
    """An Arrow-backed date column (`date32[day][pyarrow]`) has the kind of
    a timestamp in pandas and no time of day: it is stored as a date, a
    duration as an interval, a missing value of either as NULL."""

    import datetime as dt

    import pandas as pd
    import pyarrow as pa

    out = output(key="id")
    frame = pd.DataFrame(
        {
            "id": ["a", "b"],
            "day": pd.array([dt.date(2026, 11, 5), None], dtype=pd.ArrowDtype(pa.date32())),
            "took": pd.array(
                [dt.timedelta(hours=45, minutes=50, seconds=10), None], dtype=pd.ArrowDtype(pa.duration("us"))
            ),
            "at": pd.array(
                [dt.datetime(2026, 11, 5, 17, 34, 59), None], dtype=pd.ArrowDtype(pa.timestamp("us"))
            ),
        }
    )
    written = await store.store(frame, None, context(out))
    rows = sorted(await store.load(written.ref, list[dict], None), key=lambda r: r["id"])
    assert rows == [
        {
            "id": "a",
            "day": dt.date(2026, 11, 5),
            "took": dt.timedelta(hours=45, minutes=50, seconds=10),
            "at": dt.datetime(2026, 11, 5, 17, 34, 59),
        },
        {"id": "b", "day": None, "took": None, "at": None},
    ]


async def test_a_key_is_stored_as_itself(store):
    """docs/versions.md §4: a column may change a value — round a decimal,
    narrow a real, cut a timestamp's precision — and the store takes it as
    the database does. But a key its column changes (`"01"` in a bigint
    column, stored as `1`) is refused: the index would name a key no read,
    delete or repair finds. A key the column keeps as itself is taken."""

    import datetime as dt

    out = output(key="id", columns={"d": "numeric(6,2)", "r": "real", "at": "timestamp(3)"})
    lossy = [
        {"id": "a", "d": D("1.234"), "r": 1.234567890123, "at": dt.datetime(2026, 1, 1, 0, 0, 0, 123400)}
    ]
    written = await store.store(lossy, None, context(out))
    [back] = await store.load(written.ref, list[dict], None)
    assert back["d"] == D("1.23")  # the database's to round
    numbered = output(key="id", columns={"id": "bigint", "v": "text"})
    written = await store.store([{"id": 1, "v": "x"}, {"id": "2", "v": "y"}], None, context(numbered))
    assert sorted(r["id"] for r in await store.load(written.ref, list[dict], None)) == [1, 2]
    for bad in ("01", " 3", "+4"):
        with pytest.raises(WriteError, match="stored as another key"):
            await store.store([{"id": bad, "v": "x"}], None, context(numbered))
    with pytest.raises(WriteError, match="stored as another key"):  # in a patch too
        await store.store(Patch([{"id": "05", "v": "x"}]), written.ref, context(numbered))
    assert sorted(r["id"] for r in await store.load(written.ref, list[dict], None)) == [1, 2]


async def test_an_integer_key_is_read_through_an_index(store):
    """Review round 5 #6: reads and patches name keys as text; an integer
    key's table gets an index on its key as text, so reading one key is an
    index scan, not a scan of the table."""

    out = output(key="id", columns={"id": "bigint", "v": "text"})
    written = await store.store([{"id": i, "v": "x"} for i in range(5000)], None, context(out))
    with store._connect() as conn:
        conn.execute(f"ANALYZE {written.ref.table}")
        plan = "\n".join(
            r["QUERY PLAN"]
            for r in conn.execute(
                f"EXPLAIN SELECT * FROM {written.ref.table} WHERE id::text = ANY(%s)", (["42"],)
            )
        )
    assert "Index" in plan and "Seq Scan" not in plan, plan
    assert await store.load(written.ref, list[dict], Keys({"42": 0})) == [{"id": 42, "v": "x"}]


async def test_a_migration_it_cannot_run_is_refused_when_it_runs(store):
    """A migration's payload is the store's business: PostgresStore runs SQL
    text or a callable taking a cursor, and refuses anything else as it
    runs — registration does not type it."""

    from solera.sdk import Migration

    out = output(key="id", migrations=[Migration("odd", 42)])
    with pytest.raises(StoreError, match="SQL string or a callable"):
        await store.migrate(out, out.migrations)


async def test_a_migration_applies_to_each_schemas_table_of_one_name(store):
    """F18: two projects (or a staging and a production namespace) on one
    database each write an output `orders`, in schemas of their own. A
    migration applied to the first table is applied to the second too: the
    ledger knows which table it changed."""

    from solera.sdk import Migration

    name, tables = f"t_{uuid.uuid4().hex[:12]}", []
    for side in ("a", "b"):
        schema = f"{name}_{side}"
        with store._connect() as conn, conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA "{schema}"')
        out = Output(name, key="id", store="postgres", schema=schema, columns={"id": "text", "v": "text"})
        written = await store.store([{"id": "x", "v": "1"}], None, context(out))
        out.migrations = (Migration("note", f'ALTER TABLE "{schema}"."{name}" ADD COLUMN note text'),)
        assert await store.migrate(out, out.migrations, prior=written.ref) == ["note"]
        tables.append(schema)
    with store._connect() as conn, conn.cursor() as cur:
        for schema in tables:
            columns = cur.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
                (schema, name),
            ).fetchall()
            assert "note" in {r["column_name"] for r in columns}, schema


# -- the version check (D196): helpers ----------------------------------------------------


def keyed_output(name=None, **config) -> Output:
    config.setdefault("key", "id")
    return output(name, **config)


def at(out, generation, *, reset=False, partition="", worker="w") -> WriteContext:
    """A write context of the attempt at version `generation`."""

    return WriteContext(
        output=out,
        partition=partition,
        attempt=f"a{generation}",
        generation=generation,
        worker_id=worker,
        reset=reset,
    )


def rows(**values) -> list[dict]:
    return [{"id": k, "v": v} for k, v in values.items()]


def sql(statement, params=()):
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as conn:
        found = conn.execute(statement, params)
        return found.fetchall() if found.description else None


def outside(store, out, partition=None) -> dict:
    """What a program reading the table outside Solera sees."""

    table, _, _ = store._table(out)
    column = out.config.get("partition_column")
    where, params = (f" WHERE {column} = %s", (partition,)) if partition is not None else ("", ())
    return {r[0]: r[1] for r in sql(f"SELECT id, v FROM {table}{where}", params)}


async def solera(store, ref) -> dict:
    """What Solera reads through a commit's ref."""

    return {r["id"]: r["v"] for r in await store.load(ref, list[dict], None)}


def registry(store, out, partition="") -> tuple | None:
    """The partition's version row: (generation, written)."""

    from solera_postgres import VERSIONS_TABLE

    table, _, _ = store._table(out)
    found = sql(
        f"SELECT generation, written FROM {VERSIONS_TABLE} WHERE rel = %s AND part = %s", (table, partition)
    )
    return tuple(found[0]) if found else None


def open_write(store, out, partition):
    """A write of the partition in progress, held open: the write domain, the
    partition's version row, and its rows deleted (ROW EXCLUSIVE on the
    user's table), as a full run's first write holds them."""

    from solera_postgres import VERSIONS_TABLE

    table, _, _ = store._table(out)
    conn = store._connect()
    cur = conn.cursor()
    store._domain(cur, table)
    cur.execute(f"SELECT 1 FROM {VERSIONS_TABLE} WHERE rel = %s AND part = %s FOR UPDATE", (table, partition))
    column = out.config.get("partition_column")
    cur.execute(
        f"DELETE FROM {table} WHERE {column} = %s" if column else f"DELETE FROM {table}",
        (partition,) if column else (),
    )
    return conn


def make_trigger(table, function, body, when="BEFORE INSERT", each="ROW"):
    sql(f"CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {body} END $$")
    sql(f"CREATE OR REPLACE TRIGGER mark {when} ON {table} FOR EACH {each} EXECUTE FUNCTION {function}()")


# -- late and dead writers (review F1) -------------------------------------------------------


async def test_a_late_insert_of_a_removed_key_is_refused(store):
    """F1's first reproduction. The table holds k2 at 2. Attempt 6 plans k2 and
    stalls; the engine gives up on it. Its retry 7 removes k2 and commits.
    Attempt 6's write lands late: there is no row to compare with, but the
    partition's version check is 7, so the write is refused whole."""

    out = keyed_output(incremental=True)
    first = await store.store(rows(k1="1", k2="2"), None, at(out, 2))
    retry = await store.store(Patch([], remove=["k2"]), first.ref, at(out, 7))
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store(Patch(rows(k2="late")), first.ref, at(out, 6))
    assert outside(store, out) == {"k1": "1"}
    assert await solera(store, retry.ref) == {"k1": "1"}


async def test_a_late_insert_of_a_key_never_held_is_refused(store):
    """F1's second reproduction. feed adds k6; attempt 6 plans it and stalls;
    feed removes k6 again, so the retry 7 has nothing to write for it. The
    first attempt after one that ended without committing writes all the
    same, even nothing (D196, rule 3): attempt 6's insert of k6 is refused."""

    out = keyed_output(incremental=True)
    first = await store.store(rows(k1="1"), None, at(out, 2))
    await store.store(Patch([]), first.ref, at(out, 7))  # the retry's write of nothing
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store(Patch(rows(k6="late")), first.ref, at(out, 6))
    assert outside(store, out) == {"k1": "1"}


async def test_a_first_write_of_nothing_takes_the_check_before_any_table_exists(store):
    """The check is keyed by the table's name, so the first attempt after a
    dead one locks it out even when no table exists yet, and creates none."""

    out = keyed_output(incremental=True)
    await store.store(Patch([]), None, at(out, 7))
    assert registry(store, out)[0] == 7
    assert sql("SELECT to_regclass(%s)", (store._table(out)[0],)) == [(None,)]
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store(rows(k6="late"), None, at(out, 6))


async def test_a_repair_lists_a_dead_attempts_keys_by_version(store):
    """Repair by version (D196, rule 2): attempt 5 wrote b and c, then attempt
    6 rewrote c, and both died without a commit. Attempt 9 asks which keys
    the partition holds at version 5: b alone. Asking takes the version
    check first (rule 3), so attempt 5 can add nothing after the list."""

    out = keyed_output(incremental=True)
    first = await store.store(rows(a="1"), None, at(out, 1))
    await store.store(Patch(rows(b="1", c="1")), first.ref, at(out, 5))
    await store.store(Patch(rows(c="2")), first.ref, at(out, 6))
    listed = [k for chunk in await store.written_at([5], first.ref, at(out, 9)) for k in chunk]
    assert listed == ["b"]
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store(Patch(rows(d="late")), first.ref, at(out, 5))
    assert sorted(k for chunk in await store.written_at([5, 6], first.ref, at(out, 9)) for k in chunk) == [
        "b",
        "c",
    ]


async def test_an_unkeyed_output_lists_no_keys(store):
    out = keyed_output(key=None)
    first = await store.store([{"v": "1"}], None, at(out, 1))
    assert [k for chunk in await store.written_at([1], first.ref, at(out, 2)) for k in chunk] == []


# -- cleanup ---------------------------------------------------------------------------------


async def test_a_cleanup_never_erases_a_newer_attempts_check(store):
    """Attempt 5 wrote a dead `a`; repair 6 listed it, taking the check. A
    cleanup of version 5 deletes its rows but keeps the check: late attempt
    5 still cannot add `b` behind the repair's list (Sol, B8 round 1, F1)."""

    out = keyed_output(incremental=True)
    first = await store.store(rows(a="committed"), None, at(out, 1))
    await store.store(Patch(rows(a="dead")), first.ref, at(out, 5))
    assert [k for chunk in await store.written_at([5], first.ref, at(out, 6)) for k in chunk] == ["a"]
    await store.cleanup(out, partition="", generation=5)
    assert registry(store, out) == (6, None)
    with pytest.raises(StoreError, match="newer attempt"):
        await store.store(Patch(rows(b="late")), first.ref, at(out, 5))
    repair = await store.store(Patch(rows(a="repaired")), first.ref, at(out, 6))
    assert await solera(store, repair.ref) == outside(store, out) == {"a": "repaired"}


async def test_a_cleanup_deletes_rows_written_with_no_version(store):
    """Astra A4 (B8 round 1): a write with no attempt's version leaves no
    version row, and its partition's cleanup deletes its rows, as on main."""

    out = keyed_output()
    written = await store.store(rows(a="old"), None, at(out, None))
    await store.cleanup(out, partition="", key="a")
    assert await solera(store, written.ref) == {}
    written = await store.store(rows(a="old"), None, at(out, None))
    await store.cleanup(out, partition="")
    assert outside(store, out) == {}


async def test_a_key_cleanup_of_an_unkeyed_commit_names_its_commit(store):
    """Sol F6 (restarted round 1, also on main): an unkeyed incremental
    output's key is its commit number."""

    out = keyed_output(key=None, incremental=True)
    written = await store.store(Patch([{"v": "first"}]), None, at(out, 5))
    await store.cleanup(out, partition="", key=0, generation=5)
    assert await store.load(written.ref, list[dict], None) == []


async def test_a_partition_cleanup_holds_off_the_partitions_first_writer(store, monkeypatch):
    """Sol R2-1: a cleanup of a partition no version row lists yet locks a
    row of its own for it, so the partition's first writer waits for the
    cleanup to commit, and the cleanup never deletes what that writer
    wrote."""

    out = keyed_output(incremental=True, partition_column="site")
    await store.store(rows(z="other"), None, at(out, 1, partition="p2"))
    entered, release = threading.Event(), threading.Event()
    forget = store._forget

    def paused(cur, table, parts):
        if "p1" in parts:
            entered.set()
            assert release.wait(10)
        return forget(cur, table, parts)

    monkeypatch.setattr(store, "_forget", paused)
    cleanup = in_thread(store.cleanup(out, partition="p1", before=5))
    assert entered.wait(10)
    writer = in_thread(store.store(rows(a="new-life"), None, at(out, 10, partition="p1")))
    assert not writer[1].wait(1)
    release.set()
    for thread, done, errors in (cleanup, writer):
        thread.join(10)
        assert done.is_set() and not errors, errors
    assert outside(store, out, "p1") == {"a": "new-life"} and registry(store, out, "p1") == (10, 10)


# -- the table -------------------------------------------------------------------------------


async def test_a_remove_with_no_table_writes_nothing(store):
    """Fable R2-10: a Patch of removes alone, with no table and no declared
    columns, has no row to remove and no shape to make a table from."""

    from solera.sdk import TableRef

    out = keyed_output(incremental=True)
    prior = TableRef(
        output=out.name, store="", handle={"table": store._table(out)[0], "where": {}, "key": "id"}
    )
    written = await store.store(Patch([], remove=["a"]), prior, at(out, 3))
    assert written.ref is None and sql("SELECT to_regclass(%s)", (store._table(out)[0],)) == [(None,)]


async def test_an_empty_first_write_with_declared_columns_makes_the_table(store):
    """A whole write of nothing with declared columns makes the table and
    names it; with no declared columns and no table it makes none."""

    out = keyed_output(columns={"id": "text", "v": "text"})
    written = await store.store([], None, WriteContext(output=out, partition="", generation=1, worker_id="w"))
    assert written.ref is not None and outside(store, out) == {}
    bare = keyed_output()
    written = await store.store(
        [], None, WriteContext(output=bare, partition="", generation=1, worker_id="w")
    )
    assert written.ref is None


async def test_a_version_column_of_a_domain_over_bigint_is_written(store):
    """Sol F4 (restarted round 1): a column's type is its domain's base type,
    as main read it."""

    out = keyed_output(incremental=True)
    table, _, _ = store._table(out)
    sql(f"CREATE DOMAIN public.{out.name}_v AS bigint")
    sql(f"CREATE TABLE {table} (id text, v text, _version public.{out.name}_v)")
    first = await store.store(rows(a="1"), None, at(out, 1))
    run = await store.store(rows(a="5"), first.ref, at(out, 5, reset=True))
    assert await solera(store, run.ref) == {"a": "5"}


@pytest.mark.xfail(
    strict=True,
    reason="ERW-32, also on main: an in-place reset trusts its DELETE (Sol, B8 restarted round 2)",
)
async def test_an_in_place_reset_leaves_no_row_an_inheriting_tables_trigger_kept(store):
    """Sol F5 (restarted rounds 1 and 2, also on main): DELETE recurses into a
    table that inherits from the output's, and that table's BEFORE DELETE
    trigger can keep an old row, which Solera then reads beside the reset's.
    The store does not check for survivors yet."""

    out = keyed_output(incremental=True)
    table, _, _ = store._table(out)
    child = f'"public"."{out.name}_child"'
    sql(f"CREATE TABLE {table} (id text, v text, _version bigint)")
    sql(f"CREATE TABLE {child} () INHERITS ({table})")
    old = await store.store(rows(a="old"), None, at(out, 1))
    sql(f"INSERT INTO {child} SELECT * FROM ONLY {table}")
    sql(f"DELETE FROM ONLY {table}")
    make_trigger(child, f"public.{out.name}_mark", "RETURN NULL;", "BEFORE DELETE")
    written = await store.store(rows(b="new"), old.ref, at(out, 5, reset=True))
    assert await solera(store, written.ref) == {"b": "new"}


@pytest.mark.xfail(
    strict=True, reason="ERW-51, also on main: a partition's version row is keyed by its text (Astra A7, B8)"
)
async def test_two_spellings_of_one_partition_share_its_version_check(store):
    """Astra A7 (B8 round 1, also on main): with a bigint partition column,
    '1' and '01' name the same rows but different version rows, so an
    older attempt writing '01' replaces a newer one's '1'."""

    out = keyed_output(incremental=True, partition_column="site", columns={"id": "text", "site": "bigint"})
    newer = await store.store([{"id": "a"}], None, at(out, 10, partition="1"))
    with pytest.raises(StoreError):
        await store.store([{"id": "old"}], None, at(out, 5, partition="01"))
    assert [r["id"] for r in await store.load(newer.ref, list[dict], None)] == ["a"]


async def test_an_empty_arrow_patch_removes_its_keys(store):
    """Sol (B8, the delta on main a377d13): a Patch of an empty Arrow table
    panicked in the chunk lookup rather than remove its keys; fixed on main
    by #56."""

    import pyarrow as pa

    out = keyed_output(incremental=True)
    first = await store.store(rows(a="old"), None, at(out, 1))
    empty = pa.table({"id": pa.array([], type=pa.string()), "v": pa.array([], type=pa.string())})
    written = await store.store(Patch(empty, remove=["a"]), first.ref, at(out, 2))
    assert await solera(store, written.ref) == {}


# -- lock order and the catalog (probes P1, P1c, R7, R8) -------------------------------------


async def test_a_write_does_not_wait_for_an_open_write_of_another_partition(store):
    """P1, P1c: an open write holds ROW EXCLUSIVE on the user's table, for
    minutes at 100M rows. A write of another partition changes the catalog
    only when it lacks something (CREATE INDEX IF NOT EXISTS takes SHARE
    even when the index exists, and would queue behind the open write): it
    does not wait."""

    out = keyed_output(incremental=True, partition_column="site", indexes=[["v"]])
    await store.store(rows(a="1"), None, at(out, 1, partition="p1"))
    p2 = await store.store(rows(b="1"), None, at(out, 2, partition="p2"))
    writing = open_write(store, out, "p1")
    try:
        started = time.monotonic()
        await asyncio.wait_for(store.store(Patch(rows(b="3")), p2.ref, at(out, 3, partition="p2")), 5)
        assert time.monotonic() - started < 2
    finally:
        writing.rollback()
        writing.close()


async def test_a_migration_with_nothing_pending_does_not_wait_out_an_open_write(store):
    """R7: an attempt of an output with migrations reads the ledger with no
    lock; only a pending migration takes the write domain exclusively."""

    out = keyed_output(incremental=True)
    first = await store.store(rows(a="1"), None, at(out, 1))
    applied = Migration("noop", "SELECT 1")
    await store.migrate(out, [applied], at(out, 2), first.ref)
    writing = open_write(store, out, "")
    try:
        await asyncio.wait_for(store.migrate(out, [applied], at(out, 3), first.ref), 3)
    finally:
        writing.rollback()
        writing.close()


async def test_a_partition_cleanup_does_not_wait_for_an_open_write_of_another(store):
    """L3: a partitioned table's cleanup of one partition takes the shared
    domain and that partition's version row, so it runs beside an open
    write of another, and holds no writer of a third."""

    out = keyed_output(incremental=True, partition_column="site")
    refs = {p: (await store.store(rows(a=p), None, at(out, 1, partition=p))).ref for p in ("p1", "p2", "p3")}
    writing = open_write(store, out, "p1")
    try:
        await asyncio.wait_for(store.cleanup(out, partition="p3"), 5)
        await asyncio.wait_for(store.store(Patch(rows(b="2")), refs["p2"], at(out, 2, partition="p2")), 5)
    finally:
        writing.rollback()
        writing.close()
    assert outside(store, out, "p3") == {} and outside(store, out, "p2") == {"a": "p2", "b": "2"}


async def test_first_writers_with_grants_do_not_collide(store):
    """R8: every writer used to GRANT; two at once collided ("tuple
    concurrently updated"). A grant is given only when missing."""

    role = "solera_b8_reader"
    if not sql("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)):
        sql(f"CREATE ROLE {role}")
    from solera_postgres import PostgresStore

    granting = PostgresStore(DSN, grants=[role])
    out = keyed_output(incremental=True, partition_column="site")
    await granting.store(rows(a="0"), None, at(out, 1, partition="p0"))
    await asyncio.gather(
        *(granting.store(rows(a=str(i)), None, at(out, 10 + i, partition=f"p{i}")) for i in range(1, 9))
    )
    table, _, _ = granting._table(out)
    assert sql("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, table)) == [(True,)]


# -- the cost: one statement, no extra round trip ------------------------------------------


def round_trips(store, monkeypatch) -> list:
    """Record what the next write sends, as the statements of each round trip."""

    import psycopg

    connect, traces = store._connect, []

    def traced():
        conn = connect()
        trace = tempfile.TemporaryFile("w+")
        conn.pgconn.trace(trace.fileno())
        conn.pgconn.set_trace_flags(psycopg.pq.Trace.SUPPRESS_TIMESTAMPS)
        traces.append(trace)
        return conn

    monkeypatch.setattr(store, "_connect", traced)
    return traces


def trips_of(trace) -> list[list[str]]:
    trace.seek(0)
    trips, current = [], []
    for line in trace.read().splitlines():
        parts = line.split("\t")
        if len(parts) < 3 or parts[0] != "F":
            continue
        kind = parts[2].split(" ")[0]
        if kind in ("Parse", "Query"):
            current.append(" ".join(parts[2:]))
        if kind in ("Sync", "Query", "CopyDone", "CopyFail"):
            trips.append(current)
            current = []
    return [t for t in trips if t]


async def test_the_version_check_is_one_statement_in_the_writes_first_round_trip(store, monkeypatch):
    """The check is one statement per write transaction, sent in one pipeline
    with the write domain's lock and the catalog lookup, so it adds no round
    trip to the write. A per-key batch's savepoint goes in the same pipeline."""

    out = keyed_output(incremental=True)
    first = await store.store(rows(a="1", b="1"), None, at(out, 1))
    ref = (await store.store(Patch(rows(a="2")), first.ref, at(out, 2))).ref
    traces = round_trips(store, monkeypatch)
    await store.store(Patch(rows(b="3")), ref, at(out, 3))
    assert len(traces) == 1
    trips = trips_of(traces[0])
    versions = [s for trip in trips for s in trip if "solera_versions" in s]
    assert len(versions) == 1
    first_trip = next(trip for trip in trips if any("solera_versions" in s for s in trip))
    assert len(first_trip) == 3 and "pg_advisory_xact_lock_shared" in first_trip[0]
    assert "solera_versions" in first_trip[1]  # the third is the catalog lookup (_STATE), on lines of its own
    assert len(trips) <= 6  # BEGIN, that pipeline, the DELETE, the COPY, the key check, COMMIT
    traces.clear()
    await store.store(Patch(rows(b="4")), ref, dataclasses.replace(at(out, 4), each=True))
    trips = trips_of(traces[0])
    first_trip = next(trip for trip in trips if any("solera_versions" in s for s in trip))
    assert len(first_trip) == 4 and "SAVEPOINT solera_write" in first_trip[3]
    assert len(trips) <= 6


# -- a per-key batch writes the keys the table takes, and reports the others --------------

REFUSED = {  # b's rows, each refused by the table, and the class of what it says
    "wrong type": ([{"id": "b", "sample": "s1", "n": "n/a"}], "InvalidTextRepresentation"),
    "check": ([{"id": "b", "sample": "s1", "n": -1.0}], "CheckViolation"),
    "duplicate primary key": (
        [{"id": "b", "sample": "s1", "n": 2.0}, {"id": "b", "sample": "s1", "n": 3.0}],
        "UniqueViolation",
    ),
    "nul byte": ([{"id": "b", "sample": "s\x00", "n": 2.0}], "DataError"),  # refused by psycopg itself
}


def sheets() -> Output:
    """Each key a sheet of samples, `n` positive (a CHECK the test adds)."""

    return keyed_output(
        incremental=True, columns={"id": "text", "sample": "text", "n": "float"}, primary_key=["id", "sample"]
    )


def samples(**n) -> list[dict]:
    return [{"id": k, "sample": "s1", "n": v} for k, v in n.items()]


def each(context: WriteContext) -> WriteContext:
    """A per-key batch's write: one output, each key its own call's."""

    return dataclasses.replace(context, each=True)


def held(store, out) -> dict:
    """Each key's rows as the table holds them: (sample, n, version)."""

    table, _, _ = store._table(out)
    found = {}
    for key, sample, n, version in sql(f"SELECT id, sample, n, _version FROM {table} ORDER BY id, sample"):
        found.setdefault(key, []).append((sample, n, version))
    return found


@pytest.mark.parametrize("case", sorted(REFUSED))
async def test_a_per_key_batch_writes_the_keys_the_table_takes(store, case):
    """a, b and c hold a sample each. A per-key batch writes all three, and
    the table refuses b's rows: a and c are written, b keeps its old row,
    and the write reports b with the table's message. The partition's
    version moves once, to the batch's."""

    out = sheets()
    first = await store.store(samples(a=1.0, b=1.0, c=1.0), None, at(out, 1))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ADD CHECK (n > 0)")
    bad, says = REFUSED[case]
    write = Patch([*samples(a=2.0), *bad, *samples(c=2.0)])
    written = await store.store(write, first.ref, each(at(out, 2)))
    assert list(written.refused) == ["b"] and written.refused["b"].startswith(f"{says}: ")
    assert held(store, out) == {"a": [("s1", 2.0, 2)], "b": [("s1", 1.0, 1)], "c": [("s1", 2.0, 2)]}
    assert registry(store, out) == (2, 2)


@pytest.mark.parametrize("case", sorted(REFUSED))
async def test_a_write_that_is_not_per_key_fails_whole_on_rows_the_table_refuses(store, case):
    """The same write of an ordinary keyed output: no key to blame, so it
    fails as a `WriteError`, which is not retried, and writes nothing."""

    out = sheets()
    first = await store.store(samples(a=1.0, b=1.0, c=1.0), None, at(out, 1))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ADD CHECK (n > 0)")
    bad, says = REFUSED[case]
    with pytest.raises(WriteError, match=out.name) as failed:
        await store.store(Patch([*samples(a=2.0), *bad, *samples(c=2.0)]), first.ref, at(out, 2))
    assert type(failed.value.__cause__).__name__ == says
    assert held(store, out) == {k: [("s1", 1.0, 1)] for k in "abc"}
    assert registry(store, out) == (1, 1)


async def test_a_full_run_built_beside_the_table_leaves_out_the_keys_it_refuses(store):
    """A full run of a per-key batch in two batches, each with a key the
    table refuses: the others go to the build, and the last batch switches
    it in. A refused key has no rows in the run, like a key whose call
    raised: the run starts the content over."""

    out = sheets()
    old = await store.store(samples(a=1.0, b=1.0, c=1.0), None, at(out, 1))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ADD CHECK (n > 0)")
    one = await store.store(Patch(samples(a=2.0, b=-1.0)), old.ref, each(batch(out, 2, first=True)))
    assert list(one.refused) == ["b"] and "build" in one.ref.handle
    assert held(store, out) == {k: [("s1", 1.0, 1)] for k in "abc"}, "outsiders keep the old rows"
    two = await store.store(Patch(samples(c=3.0, d="n/a")), one.ref, each(batch(out, 3, last=True)))
    assert list(two.refused) == ["d"] and "build" not in two.ref.handle
    assert held(store, out) == {"a": [("s1", 2.0, 2)], "c": [("s1", 3.0, 3)]}
    assert builds_of(store, out) == []


async def test_a_per_key_batch_still_fails_whole_on_an_error_that_is_not_its_rows(store):
    """b's insert fails for a reason that is not its rows': a lock it could
    not take (SQLSTATE 55P03, raised here by a trigger). No key is to blame:
    the write fails whole and changes nothing."""

    import psycopg

    out = sheets()
    first = await store.store(samples(a=1.0, b=1.0, c=1.0), None, at(out, 1))
    table, _, _ = store._table(out)
    name = table.split(".")[1].strip('"')
    sql(f"""CREATE FUNCTION {name}_busy() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.id = 'b' THEN RAISE EXCEPTION 'busy' USING ERRCODE = 'lock_not_available'; END IF;
        RETURN NEW; END $$""")  # fmt: skip
    sql(f"CREATE TRIGGER busy BEFORE INSERT ON {table} FOR EACH ROW EXECUTE FUNCTION {name}_busy()")
    with pytest.raises(psycopg.errors.LockNotAvailable):
        await store.store(Patch(samples(a=2.0, b=2.0, c=2.0)), first.ref, each(at(out, 2)))
    assert held(store, out) == {k: [("s1", 1.0, 1)] for k in "abc"}
    assert registry(store, out) == (1, 1)


# -- a full run in several batches builds beside the table, and switches once (STO-8) ------


def batch(out, generation, *, first=False, last=False, partition="") -> WriteContext:
    """The write of one batch of a full run in several: its `first` starts
    the content over, the others follow an earlier batch that committed, and
    its `last` ends the run."""

    return WriteContext(
        output=out,
        partition=partition,
        attempt=f"a{generation}",
        generation=generation,
        worker_id="w",
        reset=first,
        building=not first,
        final=last,
    )


def builds() -> list[str]:
    return [r[0] for r in sql("SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                              "WHERE n.nspname = 'solera_build' AND c.relkind = 'r'")]  # fmt: skip


async def test_a_full_run_in_batches_keeps_the_old_rows_for_outsiders_until_its_last(store):
    """`copy` holds k1 to k4. Its full run writes k1 and k2, then k4 and k5:
    a query of the table reads the four old rows until the last batch, then
    the four new ones, and never a mix. Solera reads the run's rows as they
    are written, through each batch's ref."""

    out = keyed_output()
    old = await store.store(rows(k1="1", k2="1", k3="1", k4="1"), None, at(out, 1))
    one = await store.store(Patch(rows(k1="2", k2="2")), old.ref, batch(out, 2, first=True))
    assert outside(store, out) == {"k1": "1", "k2": "1", "k3": "1", "k4": "1"}
    assert await solera(store, one.ref) == {"k1": "2", "k2": "2"}
    two = await store.store(Patch(rows(k4="3", k5="3")), one.ref, batch(out, 3, last=True))
    assert outside(store, out) == {"k1": "2", "k2": "2", "k4": "3", "k5": "3"}
    assert await solera(store, two.ref) == outside(store, out) == await solera(store, one.ref)
    assert "build" not in two.ref.handle
    table, _, _ = store._table(out)
    assert not sql("SELECT to_regclass(%s)", (one.ref.handle["build"],))[0][0], "the build is gone"
    versions = dict(sql(f"SELECT id, _version FROM {table}"))
    assert versions == {"k1": 2, "k2": 2, "k4": 3, "k5": 3}


async def test_a_full_run_into_an_empty_partition_or_of_one_batch_writes_in_place(store):
    """With no old rows there is nothing to keep for outsiders: the run's
    first batch fills the table as it goes. A full run of one batch
    replaces the partition in its one transaction."""

    out = keyed_output(columns={"id": "text", "v": "text"})
    one = await store.store(Patch(rows(a="1")), None, batch(out, 1, first=True))
    assert outside(store, out) == {"a": "1"} and "build" not in one.ref.handle
    two = await store.store(Patch(rows(b="2")), one.ref, batch(out, 2, last=True))
    assert outside(store, out) == {"a": "1", "b": "2"}
    whole = await store.store(rows(c="3"), two.ref, batch(out, 3, first=True, last=True))
    assert outside(store, out) == {"c": "3"} and "build" not in whole.ref.handle


async def test_a_first_batch_that_never_committed_leaves_nothing_behind(store):
    """A run's first batch opens the build and its attempt dies. The next
    write of the partition, of no full run, is in place and drops the build;
    a full run started again builds afresh."""

    out = keyed_output()
    old = await store.store(rows(a="1", b="1"), None, at(out, 1))
    dead = await store.store(Patch(rows(a="2")), old.ref, batch(out, 2, first=True))
    assert dead.ref.handle["build"].split(".")[1].strip('"') in builds()
    again = await store.store(Patch(rows(c="3")), old.ref, batch(out, 3, first=True))
    assert await solera(store, again.ref) == {"c": "3"}, "nothing of the dead attempt's build"
    plain = await store.store(Patch(rows(b="4")), old.ref, at(out, 4))
    assert outside(store, out) == {"a": "1", "b": "4"} == await solera(store, plain.ref)
    assert dead.ref.handle["build"].split(".")[1].strip('"') not in builds()


async def test_a_switch_the_table_refuses_fails_the_last_batch_and_keeps_the_old_rows(store):
    """Two partitions share a table with a unique index on `v`. A full run
    of one writes a value the other holds: only the switch can tell, and it
    fails with the run's last write. Outsiders keep the old rows, and the
    run's rows stay in its build."""

    out = keyed_output(partition_column="site", columns={"site": "text", "id": "text", "v": "text"})
    await store.store(rows(a="1"), None, at(out, 1, partition="x"))
    old = await store.store(rows(b="2"), None, at(out, 2, partition="y"))
    table, _, _ = store._table(out)
    sql(f"CREATE UNIQUE INDEX ON {table} (v)")
    one = await store.store(Patch(rows(b="1")), old.ref, batch(out, 3, first=True, partition="y"))
    with pytest.raises(WriteError):
        await store.store(Patch(rows(c="5")), one.ref, batch(out, 4, last=True, partition="y"))
    assert outside(store, out, "y") == {"b": "2"} and outside(store, out, "x") == {"a": "1"}
    assert await solera(store, one.ref) == {"b": "1"}


async def test_a_switch_publishes_only_its_partition_and_the_table_computes_its_own_columns(store):
    """The switch replaces one partition's rows. The table's identity and
    generated columns are its own: the build's values of them are not
    copied."""

    out = keyed_output(partition_column="site", columns={"site": "text", "id": "text", "v": "text"})
    await store.store(rows(a="1"), None, at(out, 1, partition="x"))
    old = await store.store(rows(b="1", c="1"), None, at(out, 2, partition="y"))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ADD COLUMN n bigint GENERATED ALWAYS AS IDENTITY, "
        "ADD COLUMN shout text GENERATED ALWAYS AS (upper(v)) STORED")  # fmt: skip
    one = await store.store(Patch(rows(b="two")), old.ref, batch(out, 3, first=True, partition="y"))
    await store.store(Patch(rows(d="four")), one.ref, batch(out, 4, last=True, partition="y"))
    assert outside(store, out, "x") == {"a": "1"}
    found = sql(f"SELECT id, shout, n FROM {table} WHERE site = 'y' ORDER BY id")
    assert [(r[0], r[1]) for r in found] == [("b", "TWO"), ("d", "FOUR")]
    assert len({r[2] for r in sql(f"SELECT id, shout, n FROM {table}")}) == 3, "identities stay unique"


async def test_a_cleanup_and_a_migration_take_the_builds_with_them(store):
    out = keyed_output(partition_column="site", columns={"site": "text", "id": "text", "v": "text"})
    old = await store.store(rows(a="1"), None, at(out, 1, partition="x"))
    await store.store(Patch(rows(a="2")), old.ref, batch(out, 2, first=True, partition="x"))
    assert len(builds_of(store, out)) == 1
    await store.cleanup(out, partition="x")
    assert builds_of(store, out) == []
    old = await store.store(rows(a="1"), None, at(out, 3, partition="x"))
    await store.store(Patch(rows(a="2")), old.ref, batch(out, 4, first=True, partition="x"))
    table, _, _ = store._table(out)
    migration = Migration("add-note", f"ALTER TABLE {table} ADD COLUMN note text")
    await store.migrate(out, [migration], at(out, 5, partition="x"), old.ref)
    assert builds_of(store, out) == []


def builds_of(store, out) -> list[str]:
    from solera_postgres import _builds

    table, _, _ = store._table(out)
    return [name for name in builds() if name.startswith(_builds(table))]


async def test_a_log_s_full_run_in_batches_switches_once_too(store):
    """An unkeyed incremental output: its commits go to the build with their
    numbers, and the table gets them at the last batch."""

    out = output(incremental=True, columns={"n": "integer"})
    table, _, _ = store._table(out)
    old = await store.store(Patch([{"n": 1}]), None, context(out, commit_number=0))
    one = await store.store(
        Patch([{"n": 10}]),
        old.ref,
        WriteContext(out, "", commit_number=1, generation=2, worker_id="w", reset=True, final=False),
    )
    assert [r[0] for r in sql(f"SELECT n FROM {table}")] == [1]
    two = await store.store(
        Patch([{"n": 20}]),
        one.ref,
        WriteContext(out, "", commit_number=2, generation=3, worker_id="w", building=True),
    )
    assert sorted(sql(f"SELECT n, _commit FROM {table}")) == [(10, 1), (20, 2)]
    assert [r["n"] for r in await store.load(two.ref, list[dict], None)] == [10, 20]


async def test_a_build_a_failed_switch_left_is_continued_by_the_runs_next_write(store):
    """The last batch's switch fails and leaves the build (above). The run's
    next write, that batch again once the conflict is gone, writes to the
    build and switches: the table gets the first batch's rows and its own."""

    out = keyed_output(partition_column="site", columns={"site": "text", "id": "text", "v": "text"})
    await store.store(rows(a="1"), None, at(out, 1, partition="x"))
    old = await store.store(rows(b="2"), None, at(out, 2, partition="y"))
    table, _, _ = store._table(out)
    sql(f"CREATE UNIQUE INDEX {out.name}_v ON {table} (v)")
    one = await store.store(Patch(rows(b="1")), old.ref, batch(out, 3, first=True, partition="y"))
    with pytest.raises(WriteError):
        await store.store(Patch(rows(c="5")), one.ref, batch(out, 4, last=True, partition="y"))
    sql(f"DROP INDEX public.{out.name}_v")
    again = await store.store(Patch(rows(c="5")), one.ref, batch(out, 5, last=True, partition="y"))
    assert outside(store, out, "y") == {"b": "1", "c": "5"} == await solera(store, again.ref)
    assert builds_of(store, out) == []


# -- row security ----------------------------------------------------------------------------


@pytest.fixture
def owner():
    """A store connected as a plain role that is a member of the tables'
    owner, so the tables are its own: a superuser, as the tests connect,
    bypasses row security even when a table forces it."""

    import psycopg
    from solera_postgres import PostgresStore

    role = f"solera_rls_{uuid.uuid4().hex[:8]}"
    sql(f"CREATE ROLE {role} IN ROLE {sql('SELECT current_user')[0][0]}")
    yield PostgresStore(psycopg.conninfo.make_conninfo(DSN, options=f"-c role={role}")), role
    sql(f"DROP ROLE {role}")


async def test_a_write_is_refused_when_row_security_applies_to_its_role(store, owner):
    """With row security on our role, a delete removes only the rows the
    role sees, and the hidden ones would stay beside the new. The write is
    refused before it changes anything: its version check is rolled back."""

    plain, role = owner
    out = keyed_output(incremental=True)
    first = await store.store(rows(a="1", b="1"), None, at(out, 1))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY")
    sql(f"CREATE POLICY hide_b ON {table} USING (id <> 'b')")  # a reset would keep b
    with pytest.raises(StoreError, match=f"row security applies to role {role}") as refused:
        await plain.store(rows(c="2"), first.ref, at(out, 2, reset=True))
    assert table in str(refused.value) and "BYPASSRLS" in str(refused.value)
    assert outside(store, out) == {"a": "1", "b": "1"} and registry(store, out) == (1, 1)


async def test_a_partitions_cleanup_is_refused_when_row_security_applies_to_its_role(store, owner):
    """A cleanup of partition x would delete a and leave b, which the role
    does not see. It is refused, and changes nothing: neither x's rows nor
    its version row."""

    plain, role = owner
    out = keyed_output(partition_column="site", columns={"site": "text", "id": "text", "v": "text"})
    await store.store(rows(a="1", b="1"), None, at(out, 1, partition="x"))
    await store.store(rows(c="1"), None, at(out, 2, partition="y"))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY")
    sql(f"CREATE POLICY hide_b ON {table} USING (id <> 'b')")
    with pytest.raises(StoreError, match=f"row security applies to role {role}, so a cleanup"):
        await plain.cleanup(out, partition="x")
    assert outside(store, out) == {"a": "1", "b": "1", "c": "1"}
    assert registry(store, out, "x") == (1, 1)


async def test_a_keys_cleanup_is_refused_when_row_security_applies_to_its_role(store, owner):
    """A cleanup of key a would delete none of a's rows, which the role does
    not see, and say nothing. It is refused instead."""

    plain, role = owner
    out = keyed_output(incremental=True)
    await store.store(rows(a="1", b="1"), None, at(out, 1))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY")
    sql(f"CREATE POLICY hide_a ON {table} USING (id <> 'a')")
    with pytest.raises(StoreError, match=f"row security applies to role {role}, so a cleanup"):
        await plain.cleanup(out, partition="", key="a")
    assert outside(store, out) == {"a": "1", "b": "1"} and registry(store, out) == (1, 1)


async def test_a_write_is_not_refused_when_row_security_does_not_apply_to_its_role(store, owner):
    """Row security enabled but not forced does not apply to the table's
    owner: with no policy it would hide every row from anyone else."""

    plain, _ = owner
    out = keyed_output(incremental=True)
    first = await store.store(rows(a="1", b="1"), None, at(out, 1))
    table, _, _ = store._table(out)
    sql(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
    written = await plain.store(Patch(rows(b="2")), first.ref, at(out, 2))
    assert outside(store, out) == {"a": "1", "b": "2"} == await solera(plain, written.ref)
    assert registry(store, out) == (2, 2)


# -- a column may be named anything Postgres can hold --------------------------------------

# Names from the first project's tables: a `%` (psycopg's placeholder), a `"`, brackets, a
# slash, a space, a capital (quoted, so kept), a letter outside ASCII.
ODD = ["p/p0", "as(bet)", "No", "CaO_wt%", 'a "quoted" name', "sélection", "with space"]


def odd_rows(*keys: str, n: float = 1.0) -> list[dict]:
    """A row per key, every column named as in `ODD`; the key in `CaO_wt%`."""

    return [
        {
            "p/p0": n,
            "as(bet)": f"bet {k}",
            "No": i,
            "CaO_wt%": k,
            'a "quoted" name': 'say "hi"',
            "sélection": "é",
            "with space": "50%",
        }
        for i, k in enumerate(keys)
    ]


async def test_an_unkeyed_output_takes_any_column_name_postgres_holds(store):
    """Written from a DataFrame, then from rows, which replace them; read back
    as a DataFrame, an Arrow table and rows, each column by its own name."""

    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    out = output()
    first = await store.store(pd.DataFrame(odd_rows("a", "b")), None, at(out, 1))
    assert await store.load(first.ref, list[dict], None) == odd_rows("a", "b")
    second = await store.store(odd_rows("c", n=2.0), first.ref, at(out, 2))
    assert await store.load(second.ref, list[dict], None) == odd_rows("c", n=2.0)
    frame = await store.load(second.ref, pd.DataFrame, None)
    assert list(frame.columns) == ODD and frame.to_dict("records") == odd_rows("c", n=2.0)
    table = await store.load(second.ref, pa.Table, None)
    assert table.column_names == ODD and table.to_pylist() == odd_rows("c", n=2.0)


async def test_a_keyed_output_takes_any_column_name_postgres_holds(store):
    """Every place a keyed write names a column: the key, a declared column,
    the primary key, an index, the partition column, the keys read back. A
    second write updates one key and removes another; a per-key batch whose
    one key the table refuses (`No` is a bigint) writes the other."""

    pd = pytest.importorskip("pandas")
    out = keyed_output(
        key="CaO_wt%",
        incremental=True,
        columns={"CaO_wt%": "text", "No": "bigint"},
        primary_key=["CaO_wt%", "No"],
        indexes=[["p/p0", "as(bet)"]],
        partition_column="part %s",
    )
    first = await store.store(pd.DataFrame(odd_rows("a", "b", "c")), None, at(out, 1, partition="P%"))
    second = await store.store(
        Patch(odd_rows("a", n=2.0), remove=["b"]), first.ref, at(out, 2, partition="P%")
    )
    stamped = {"part %s": "P%"}
    loaded = sorted(await store.load(second.ref, list[dict], None), key=lambda r: r["CaO_wt%"])
    assert loaded == [{**odd_rows("a", n=2.0)[0], **stamped}, {**odd_rows("a", "b", "c")[2], **stamped}]
    frame = await store.load(second.ref, pd.DataFrame, Keys({"c": 1}))
    assert frame.to_dict("records") == [{**odd_rows("a", "b", "c")[2], **stamped}]
    assert [k for chunk in store.keys(second.ref) for k in chunk] == ["a", "c"]

    refused = [*odd_rows("a", n=3.0), {**odd_rows("c")[0], "CaO_wt%": "c", "No": "n/a"}]
    third = await store.store(Patch(refused), second.ref, each(at(out, 3, partition="P%")))
    assert list(third.refused) == ["c"] and third.refused["c"].startswith("InvalidTextRepresentation: ")
    loaded = {r["CaO_wt%"]: r["p/p0"] for r in await store.load(third.ref, list[dict], None)}
    assert loaded == {"a": 3.0, "c": 1.0}


async def test_arrow_and_sql_writes_take_any_column_name_postgres_holds(store):
    """A table made from an Arrow table's schema, and one a `Sql` query
    makes from its columns, in place and through COPY (`sql_read_only`)."""

    pa = pytest.importorskip("pyarrow")
    from solera_postgres import PostgresStore

    written = await store.store(pa.Table.from_pylist(odd_rows("a", "b")), None, at(output(), 1))
    assert await store.load(written.ref, list[dict], None) == odd_rows("a", "b")
    for each_store in (store, PostgresStore(DSN, sql_read_only=True)):
        query = Sql(f'SELECT "CaO_wt%", U&"as\\0028bet)" AS "%s%%", \'%s\' AS "No" FROM {written.ref.table}')
        made = await each_store.store(query, None, at(keyed_output(key="CaO_wt%"), 1))
        assert [k for chunk in made.keys for k in chunk] == ["a", "b"]
        loaded = await each_store.load(made.ref, list[dict], None)
        assert sorted(loaded, key=lambda r: r["CaO_wt%"]) == [
            {"CaO_wt%": k, "%s%%": f"bet {k}", "No": "%s"} for k in ("a", "b")
        ]


@pytest.mark.parametrize(
    "name, says",
    [("", "is empty"), ("a\0b", "holds a NUL"), ("é" * 32, "is 64 bytes in UTF-8")],
)
async def test_a_column_name_postgres_cannot_hold_is_refused(store, name, says):
    """Postgres holds no empty name nor a NUL, and cuts a name past 63 bytes
    short, so two columns could collide: such a column fails the write and
    is named in what it says. 63 bytes is fine."""

    with pytest.raises(StoreError, match=says) as refused:
        await store.store([{"id": "a", name: 1}], None, at(output(), 1))
    assert repr(name) in str(refused.value)
    longest = "é" * 31 + "x"
    written = await store.store([{longest: 1}], None, at(output(), 1))
    assert await store.load(written.ref, list[dict], None) == [{longest: 1}]


# -- a source's table: `schema=` and its name, or `table=` ------------------------------------


@pytest.fixture
def source_tables():
    """`<schema>.samples_<id>` and `public.samples_<id>_p1`, each with its rows."""

    name, schema = f"samples_{uuid.uuid4().hex[:8]}", f"s_{uuid.uuid4().hex[:8]}"
    sql(f"CREATE SCHEMA {schema}")
    sql(f"CREATE TABLE {schema}.{name} (id text, v int, at bigint)")
    sql(f"INSERT INTO {schema}.{name} VALUES ('a', 1, 10), ('b', 2, 20)")
    sql(f"CREATE TABLE public.{name}_p1 (id text, v int, at bigint)")
    sql(f"INSERT INTO public.{name}_p1 VALUES ('c', 3, 30)")
    yield name, schema
    sql(f"DROP SCHEMA {schema} CASCADE")
    sql(f"DROP TABLE public.{name}_p1")


async def test_a_source_reads_its_schemas_table_of_its_name_or_the_table_it_names(store, source_tables):
    """`Source(name, schema=…)` reads `<schema>.<name>`, as an output's table
    is found; `table=` names it, qualified or not, `{partition}` and all."""

    from solera.sdk import Source
    from solera_worker.sources import SourceContext

    name, schema = source_tables
    ctx = SourceContext(name, "p1")
    by_name = Source(name, store="postgres", schema=schema, version_column="at")
    assert store.can_serve(by_name)
    served = await store.serve(by_name, None, ctx)
    assert sorted(r["id"] for r in served.value) == ["a", "b"] and served.version == "20"
    assert served.kinds == {"id": "text", "v": "integer", "at": "integer"}  # its columns' types
    keyed = Source(name, store="postgres", key="id", schema=schema, version_column="at")
    answer = await store.serve(keyed, ["b"], ctx)  # the kinds said once, on the whole answer
    assert {k: v.version for k, v in answer.value.items()} == {"b": "20"} and answer.kinds["v"] == "integer"
    for table in (f"{name}_{{partition}}", f"public.{name}_{{partition}}"):
        named = Source("anything", store="postgres", table=table)
        assert [r["id"] for r in (await store.serve(named, None, ctx)).value] == ["c"]
    assert not store.can_serve(Source(name, store="postgres", key="id", schema=schema))


# -- a source's rows arrive as the type the parameter asks for ---------------------------------


async def test_an_unkeyed_source_arrives_as_the_type_asked_and_a_keyed_one_as_before(store, source_tables):
    """The worker's read of a table source (`SourceLoader`): unkeyed and
    whole, as a DataFrame, an Arrow table or rows, as a store's own output
    loads; keyed, by key, as rows or each key's group, as before."""

    pd = pytest.importorskip("pandas")
    pa = pytest.importorskip("pyarrow")
    from solera.sdk import Ref, Source
    from solera_worker.sources import SourceLoader

    name, schema = source_tables
    ref = Ref(name, "postgres", {}, "")
    whole = SourceLoader(Source(name, store="postgres", schema=schema, version_column="at"), store)
    expected = [{"id": "a", "v": 1, "at": 10}, {"id": "b", "v": 2, "at": 20}]
    frame = await whole.load(ref, pd.DataFrame, None)
    assert isinstance(frame, pd.DataFrame) and frame.sort_values("id").to_dict("records") == expected
    table = await whole.load(ref, pa.Table, None)
    assert isinstance(table, pa.Table) and sorted(table.to_pylist(), key=lambda r: r["id"]) == expected
    for t in (list[dict], list, None):
        assert sorted(await whole.load(ref, t, None), key=lambda r: r["id"]) == expected

    keyed = SourceLoader(Source(name, store="postgres", key="id", schema=schema, version_column="at"), store)
    assert await keyed.load(ref, list[dict], Keys({"b": 1, "z": 1})) == [expected[1]]
    groups = await keyed.load(ref, dict[str, pd.DataFrame], Keys({"a": 1, "b": 1}))
    assert {k: g.to_dict("records") for k, g in groups.items()} == {"a": [expected[0]], "b": [expected[1]]}
    assert dict(keyed.served.items()) == {"a": "10", "b": "20", "z": None}


# -- a table read as a DataFrame keeps its column types, and is written back as it was ---------

# Every type a table's column takes from a kind (`_COLUMNS`), a few more of the same kinds, and
# JSON: a value of it, and the pandas dtype a DataFrame holds it in.
TYPED = {
    "big": ("bigint", 2, "Int64"),
    "small": ("smallint", 1, "Int64"),
    "flag": ("boolean", True, "boolean"),
    "x": ("double precision", 1.5, "float64"),
    "dec": ("numeric", D("1.50"), "object"),
    "s": ("text", "a", "str"),
    "vc": ("varchar(8)", "b", "str"),
    "at": ("timestamptz", None, "datetime64[us, UTC]"),
    "naive": ("timestamp", None, "datetime64[us]"),
    "day": ("date", None, "date32[day][pyarrow]"),
    "clock": ("time", None, "time64[us][pyarrow]"),
    "took": ("interval", None, "timedelta64[us]"),
    "raw": ("bytea", b"\x00r", "binary[pyarrow]"),
    "doc": ("jsonb", {"k": [1, "two"]}, "object"),
}


def _typed_rows():
    import datetime as dt

    values = {
        **{c: v for c, (_, v, _) in TYPED.items()},
        "at": dt.datetime(2026, 1, 1, 12, tzinfo=dt.timezone(dt.timedelta(hours=1))),
        "naive": dt.datetime(2026, 1, 1, 12, 30),
        "day": dt.date(2026, 1, 1),
        "clock": dt.time(12, 30, 1),
        "took": dt.timedelta(days=2, seconds=5),
    }
    # each column with a value, a NULL, and its twin `none_…` NULL in every row
    return [
        {"id": "a", **values, **{f"none_{c}": None for c in TYPED}},
        {"id": "b", **dict.fromkeys(TYPED), **{f"none_{c}": None for c in TYPED}},
    ]


def _column_types(store, out) -> dict[str, str]:
    schema, name = out.config.get("schema", "public"), out.name
    with store._connect() as conn, conn.cursor() as cur:
        found = cur.execute(
            "SELECT a.attname, format_type(a.atttypid, NULL) AS type FROM pg_attribute a "
            "WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped",
            (f'"{schema}"."{name}"',),
        ).fetchall()
    return {r["attname"]: r["type"] for r in found if r["attname"] != "_version"}


async def test_a_dataframe_read_keeps_every_column_type_and_is_written_back_as_it_was(store):
    """A table read as a DataFrame: each column of its type's dtype — an int
    with NULLs `Int64`, not float64 (`2.0, NaN`); a column of NULLs alone of
    its type, not `object` of None. Written back unchanged, to its table or
    to a new one, every row is what it was, and a new table takes the types
    the read had, but for what no dtype says: a decimal or JSON column of
    NULLs alone (declared)."""

    import pandas as pd

    columns = {"id": "text", **{c: t for c, (t, _, _) in TYPED.items()}}
    columns |= {f"none_{c}": t for c, (t, _, _) in TYPED.items()}
    out = output(key="id", columns=columns)
    written = await store.store(_typed_rows(), None, at(out, 1))
    rows = sorted(await store.load(written.ref, list[dict], None), key=lambda r: r["id"])

    frame = (await store.load(written.ref, pd.DataFrame, None)).sort_values("id", ignore_index=True)
    dtypes = {c: str(t) for c, t in frame.dtypes.items()}
    assert dtypes == {"id": "str", **{c: d for c, (_, _, d) in TYPED.items()}} | {
        f"none_{c}": d for c, (_, _, d) in TYPED.items()
    }
    assert frame["big"].tolist() == [2, pd.NA] and frame["none_big"].isna().all()

    again = await store.store(frame, written.ref, at(out, 2))  # the table it was read from
    assert sorted(await store.load(again.ref, list[dict], None), key=lambda r: r["id"]) == rows

    copy = output(key="id", columns={"none_dec": "numeric", "doc": "jsonb", "none_doc": "jsonb"})
    copied = await store.store(frame, None, at(copy, 1))  # a new table, its types from the frame's
    assert sorted(await store.load(copied.ref, list[dict], None), key=lambda r: r["id"]) == rows
    widened = {"smallint": "bigint", "character varying": "text"}  # each kind's one type
    source = _column_types(store, out)
    assert _column_types(store, copy) == {c: widened.get(t, t) for c, t in source.items()}


async def test_a_key_s_group_of_nulls_keeps_its_types(store):
    """Each key's group as a DataFrame or an Arrow table (`dict[str, T]`):
    a column NULL in every row of the group is still of its type."""

    import pandas as pd
    import pyarrow as pa

    out = output(key="id", columns={"id": "text", "n": "bigint", "flag": "boolean"})
    written = await store.store(
        [{"id": "a", "n": 1, "flag": True}, {"id": "b", "n": None, "flag": None}], None, at(out, 1)
    )
    groups = await store.load(written.ref, dict[str, pd.DataFrame], Keys({"a": 1, "b": 1}))
    assert {c: str(t) for c, t in groups["b"].dtypes.items()} == {
        "id": "str",
        "n": "Int64",
        "flag": "boolean",
    }
    tables = await store.load(written.ref, dict[str, pa.Table], Keys({"b": 1}))
    assert (
        tables["b"].schema.field("n").type == pa.int64()
        and tables["b"].schema.field("flag").type == pa.bool_()
    )
    empty = await store.load(written.ref, pd.DataFrame, Keys({"z": 1}))
    assert {c: str(t) for c, t in empty.dtypes.items()} == {"id": "str", "n": "Int64", "flag": "boolean"}


async def test_a_domain_column_is_read_as_its_base_type(store):
    """Postgres describes a column of a domain by its base type."""

    import pandas as pd

    domain = f"d_{uuid.uuid4().hex[:8]}"
    with store._connect() as conn, conn.cursor() as cur:
        cur.execute(f"CREATE DOMAIN {domain} AS bigint")
        conn.commit()
    out = output(key="id", columns={"id": "text", "n": domain})
    written = await store.store([{"id": "a", "n": None}], None, at(out, 1))
    assert str((await store.load(written.ref, pd.DataFrame, None))["n"].dtype) == "Int64"


async def test_types_of_no_kind_stay_python_objects_and_are_written_back(store):
    """`timetz`, arrays and JSON have no kind: their columns are Python
    objects whatever their values — a `timetz` keeps its offset, an array of
    NULLs alone is not taken for its element's type, a JSON column is not
    typed by what it holds — and each writes back: JSON arrays, numbers,
    booleans and lists of objects too."""

    import datetime as dt

    import pandas as pd

    columns = {"id": "text", "clock": "timetz", "tags": "int[]", "none_tags": "text[]", "doc": "jsonb"}
    out = output(key="id", columns=columns)
    plus2 = dt.timezone(dt.timedelta(hours=2))
    written = await store.store(
        [
            {
                "id": "a",
                "clock": dt.time(12, tzinfo=plus2),
                "tags": [1, 2],
                "none_tags": None,
                "doc": [{"k": 1}],
            },
            {"id": "b", "clock": None, "tags": None, "none_tags": None, "doc": 3},
            {"id": "c", "clock": None, "tags": None, "none_tags": None, "doc": True},
            {"id": "d", "clock": None, "tags": None, "none_tags": None, "doc": [1, "x", None]},
        ],
        None,
        at(out, 1),
    )
    rows = sorted(await store.load(written.ref, list[dict], None), key=lambda r: r["id"])
    frame = (await store.load(written.ref, pd.DataFrame, None)).sort_values("id", ignore_index=True)
    assert {c: str(t) for c, t in frame.dtypes.items() if c != "id"} == dict.fromkeys(
        columns.keys() - {"id"}, "object"
    )
    assert frame["clock"][0].utcoffset() == dt.timedelta(hours=2) and frame["doc"].tolist()[1:3] == [3, True]
    again = await store.store(frame, written.ref, at(out, 2))
    assert sorted(await store.load(again.ref, list[dict], None), key=lambda r: r["id"]) == rows


async def test_an_instant_arrives_in_utc_whatever_the_session_s_time_zone(store):
    import datetime as dt

    import pandas as pd
    from psycopg.conninfo import make_conninfo
    from solera_postgres import PostgresStore

    tokyo = PostgresStore(make_conninfo(DSN, options="-c TimeZone=Asia/Tokyo"))
    out = output(key="id", columns={"id": "text", "at": "timestamptz"})
    instant = dt.datetime(2026, 1, 1, 12, tzinfo=dt.UTC)
    written = await tokyo.store([{"id": "a", "at": instant}, {"id": "b", "at": None}], None, at(out, 1))
    [row, _] = sorted(await tokyo.load(written.ref, list[dict], None), key=lambda r: r["id"])
    assert row["at"].utcoffset() == dt.timedelta(hours=9)  # psycopg's, in the session's zone
    frame = (await tokyo.load(written.ref, pd.DataFrame, None)).sort_values("id", ignore_index=True)
    assert str(frame["at"].dtype) == "datetime64[us, UTC]" and frame["at"][0] == pd.Timestamp(instant)
    again = await tokyo.store(frame, written.ref, at(out, 2))
    assert sorted(r["at"] for r in await tokyo.load(again.ref, list[dict], None) if r["at"]) == [instant]


@pytest.fixture
def typed_source():
    """A table a source reads, its `n` NULL in every row; and one beside it
    with a JSON column, a type of no kind."""

    name = f"src_{uuid.uuid4().hex[:8]}"
    sql(f"CREATE TABLE public.{name} (id text, n bigint, flag boolean, at bigint)")
    sql(f"INSERT INTO public.{name} VALUES ('a', NULL, NULL, 10), ('b', NULL, true, 20)")
    sql(f"CREATE TABLE public.{name}_doc (id text, n bigint, doc jsonb, at bigint)")
    sql(f"""INSERT INTO public.{name}_doc VALUES ('a', NULL, '{{"k": 1}}', 10), ('b', NULL, NULL, 20)""")
    yield name
    sql(f"DROP TABLE public.{name}, public.{name}_doc")


async def test_a_postgres_source_keeps_its_table_s_types_keyed_or_not(store, typed_source):
    """A table read as a source arrives as an output's load does: its column
    of NULLs alone `Int64`, unkeyed, keyed, and each key's group. Rows,
    unannotated or `list[dict]`, are the rows they were."""

    import pandas as pd
    from solera.sdk import Ref, Source
    from solera_worker.sources import SourceLoader

    name = typed_source
    ref = Ref(name, "postgres", {}, "")
    expected = [
        {"id": "a", "n": None, "flag": None, "at": 10},
        {"id": "b", "n": None, "flag": True, "at": 20},
    ]
    whole = SourceLoader(Source(name, store="postgres", version_column="at"), store)
    frame = (await whole.load(ref, pd.DataFrame, None)).sort_values("id", ignore_index=True)
    assert frame.dtypes.astype(str).to_dict() == {"id": "str", "n": "Int64", "flag": "boolean", "at": "Int64"}
    for t in (list[dict], None):
        assert sorted(await whole.load(ref, t, None), key=lambda r: r["id"]) == expected

    keyed = SourceLoader(Source(name, store="postgres", key="id", version_column="at"), store)
    keys = Keys({"a": 1, "b": 1, "z": 1})
    frame = await keyed.load(ref, pd.DataFrame, keys)
    assert frame["n"].dtype == "Int64" and frame["id"].tolist() == ["a", "b"]
    groups = await keyed.load(ref, dict[str, pd.DataFrame], keys)
    assert {k: str(g["n"].dtype) for k, g in groups.items()} == {"a": "Int64", "b": "Int64"}
    assert await keyed.load(ref, list[dict], keys) == expected
    assert dict(keyed.served.items()) == {"a": "10", "b": "20", "z": None}

    with_doc = SourceLoader(Source(f"{name}_doc", store="postgres", key="id", version_column="at"), store)
    rows = await with_doc.load(Ref(f"{name}_doc", "postgres", {}, ""), pd.DataFrame, Keys({"a": 1, "b": 1}))
    assert str(rows["n"].dtype) == "Int64" and rows["doc"].tolist() == [{"k": 1}, None]


async def test_a_source_s_rows_reach_a_list_as_psycopg_read_them(store, typed_source):
    """Kinds go beside a source's rows, never through Arrow: a list (or any
    annotation that is not a DataFrame or a table) gets psycopg's rows, a
    `timestamptz` in the session's zone, a uuid as a `UUID`."""

    import datetime as dt
    import typing
    import uuid as uuids
    from collections.abc import Sequence

    from psycopg.conninfo import make_conninfo
    from solera.sdk import Ref, Source
    from solera_postgres import PostgresStore
    from solera_worker.sources import SourceLoader

    name = f"{typed_source}_u"
    sql(f"CREATE TABLE public.{name} (id uuid, at timestamptz, ver bigint)")
    sql(
        f"INSERT INTO public.{name} VALUES ('00000000-0000-0000-0000-000000000001', '2026-01-01 12:00+00', 1)"
    )
    tokyo = PostgresStore(make_conninfo(DSN, options="-c TimeZone=Asia/Tokyo"))
    try:
        loader = SourceLoader(Source(name, store="postgres", version_column="ver"), tokyo)
        for t in (list[dict], Sequence[dict], typing.Any, None):
            [row] = await loader.load(Ref(name, "postgres", {}, ""), t, None)
            assert isinstance(row["id"], uuids.UUID) and row["at"].utcoffset() == dt.timedelta(hours=9)
    finally:
        sql(f"DROP TABLE public.{name}")


async def test_a_function_source_passes_its_kinds_beside_its_rows():
    """`Loaded(rows, version=…, kinds=…)`, keyed `Loaded({key: Loaded(row,
    version=…)}, kinds=…)`: a column of NULLs keeps its kind, and an empty
    answer has the columns typed. A function's kind holds only where its
    rows agree (1.5 said to be an integer stays 1.5); a name that is not a
    kind fails the load, naming the source."""

    import pandas as pd
    from solera.sdk import Loaded, Ref, source
    from solera_worker.sources import SourceLoader

    kinds = {"id": "text", "n": "integer", "x": "integer"}

    @source
    async def whole(keys, ctx):
        return Loaded([{"id": "a", "n": None, "x": 1.5}], version="1", kinds=kinds)

    @source(key="id")
    async def keyed(keys, ctx):
        return Loaded(
            {k: Loaded({"id": k, "n": None, "x": None}, version="1") for k in keys if k != "z"}, kinds=kinds
        )

    @source
    async def typo(keys, ctx):
        return Loaded([{"n": 1}], kinds={"n": "int"})

    frame = await SourceLoader(whole).load(Ref("whole", "", {}, ""), pd.DataFrame, None)
    assert frame.dtypes.astype(str).to_dict() == {"id": "str", "n": "Int64", "x": "float64"}
    assert frame["x"].tolist() == [1.5]
    groups = await SourceLoader(keyed).load(
        Ref("keyed", "", {}, ""), dict[str, pd.DataFrame], Keys({"a": 1, "b": 1})
    )
    assert {k: str(g["n"].dtype) for k, g in groups.items()} == {"a": "Int64", "b": "Int64"}
    empty = await SourceLoader(keyed).load(Ref("keyed", "", {}, ""), pd.DataFrame, Keys({"z": 1}))
    assert empty.dtypes.astype(str).to_dict() == {"id": "str", "n": "Int64", "x": "Int64"} and len(empty) == 0
    with pytest.raises(StoreError, match="source 'typo': its kinds name 'int', which is not a kind"):
        await SourceLoader(typo).load(Ref("typo", "", {}, ""), pd.DataFrame, None)


async def test_json_and_missing_values_are_written_by_the_column_s_type(store):
    """A str bound for JSON is JSON text (`"12"` stores 12), `Jsonb("12")`
    the string, a `Decimal` a number; a date in a dict fails the write. A
    float NaN, pandas' NA or NaT bound for a column that is not a float's is
    NULL; NaN bound for a float column stays NaN."""

    import datetime as dt
    import math

    import pandas as pd
    from psycopg.types.json import Jsonb

    out = output(key="id", columns={"id": "text", "doc": "jsonb", "s": "text", "x": "double precision"})
    rows = [
        {"id": "a", "doc": "12", "s": math.nan, "x": math.nan},
        {"id": "b", "doc": Jsonb("12"), "s": pd.NA, "x": 1.5},
        {"id": "c", "doc": D("1.5"), "s": pd.NaT, "x": None},
    ]
    written = await store.store(rows, None, at(out, 1))
    got = {r["id"]: r for r in await store.load(written.ref, list[dict], None)}
    assert [got[k]["doc"] for k in "abc"] == [12, "12", D("1.5")]
    assert [got[k]["s"] for k in "abc"] == [None, None, None]
    assert math.isnan(got["a"]["x"]) and got["b"]["x"] == 1.5
    with pytest.raises(WriteError, match="not JSON serializable"):
        await store.store([{"id": "d", "doc": {"at": dt.date(2026, 1, 1)}}], written.ref, at(out, 2))


async def test_a_new_table_never_takes_an_aware_time_for_a_time(store):
    """An aware time (a `timetz`'s) has no kind: a table it would create
    wants the column declared, from rows or from a DataFrame."""

    import datetime as dt

    import pandas as pd

    aware = dt.time(12, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    for write in ([{"id": "a", "t": aware}], pd.DataFrame({"id": ["a"], "t": [aware]})):
        with pytest.raises(WriteError, match="declare its type"):
            await store.store(write, None, at(output(key="id"), 1))


async def test_missing_values_in_rows_neither_type_a_new_table_nor_write_nan(store):
    """A new table's columns are typed by the values not missing: NA among
    ints is a bigint, NaN among strings text; and none is written as `nan`
    (NumPy's NaN too). A NumPy scalar bound for JSON is written as it was."""

    import numpy as np
    import pandas as pd

    out = output(key="id")
    rows = [
        {"id": "a", "n": pd.NA, "s": float("nan"), "t": np.float64("nan")},
        {"id": "b", "n": 2, "s": "x", "t": "y"},
    ]
    written = await store.store(rows, None, at(out, 1))
    got = sorted(await store.load(written.ref, list[dict], None), key=lambda r: r["id"])
    assert got == [{"id": "a", "n": None, "s": None, "t": None}, {"id": "b", "n": 2, "s": "x", "t": "y"}]
    doc = output(key="id", columns={"id": "text", "doc": "jsonb"})
    written = await store.store([{"id": "a", "doc": np.int64(3)}, {"id": "b", "doc": True}], None, at(doc, 1))
    assert {r["id"]: r["doc"] for r in await store.load(written.ref, list[dict], None)} == {"a": 3, "b": True}


async def test_an_empty_keyed_source_answer_has_its_columns_typed(store, typed_source):
    import pandas as pd
    from solera.sdk import Ref, Source
    from solera_worker.sources import SourceLoader

    keyed = SourceLoader(Source(typed_source, store="postgres", key="id", version_column="at"), store)
    empty = await keyed.load(Ref(typed_source, "postgres", {}, ""), pd.DataFrame, Keys({"zz": 1}))
    assert len(empty) == 0
    assert empty.dtypes.astype(str).to_dict() == {"id": "str", "n": "Int64", "flag": "boolean", "at": "Int64"}
