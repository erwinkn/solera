# Writing a store

A store is where an asset's outputs live: files, a bucket, a database. The
engine never touches its data; workers call the store, and the engine
records what they committed. This page is the contract a store implements,
the invariants it must hold, recipes for common backends, and the
scenarios — runnable, in `solera.testing.stores` — that check them.

If you are implementing a store: read **The contract**, pick a **kind**,
follow its **recipe**, then make the **conformance kit** pass.

## The problem a store solves

An attempt W1 can still write after the engine gave up on it: it lost its
connection but runs on, it paused (GC, a VM migration), a request it sent
is still queued at the backend, or it was started twice. Meanwhile its
retry W2 commits. If W1's late write lands, the store holds something the
engine never committed — a key regressed to older rows, a deleted key
back, a commit replaced.

Waiting longer only makes that less likely. So every store guarantees it
cannot happen, in one of two ways:

| How it writes | How a late writer is made harmless | A read sees |
|---|---|---|
| Every object under a name of its own, by the version that wrote it (files) | A late write creates an object nothing references; the engine has it deleted later. | exactly the pinned version |
| In place (a table, a key-value store) | Every write transaction first raises the partition's version to its attempt's, or is refused whole if a newer attempt already wrote. Nothing is taken before a read. | the current rows |

A store declares no kind. One that writes in place implements
`written_at`, which says what a dead writer left for the next attempt to
repair, and having that method is what tells the engine (`stores.in_place`).
Older text below still says `immutable` for the first and `fenced` for the
second.

Registration refuses a store that lacks `store`, `load`, `read` or
`cleanup`.

## The contract

```python
class Store(Protocol):
    version: str = "1"             # bump when the stored format changes
    ref_type: type[Ref] = Ref

    def can_load(self, t, selection) -> bool: ...           # at registration
    def can_store(self, t, output) -> bool: ...             # at registration
    async def store(self, write, prior, context) -> Written: ...   # Written.changed: what a keyed write changed
    async def load(self, ref, t, selection) -> Any: ...
    async def read(self, ref, t, selection) -> Read: ...       # load, and the versions it read

    async def cleanup(self, output, *, home=None, partition=None, key=None,
                      generation=None, before=None) -> None: ...
    def keys(self, ref, among) -> Iterable[list[str]]: ...      # fenced
    async def written_at(self, versions, prior, context): ...  # fenced: a dead writer's keys, for the repair
    async def migrate(self, output, migrations, context=None, prior=None) -> list[str]: ...  # optional
    def prepare(self, write, output) -> Prepared: ...          # optional: types of its own
    def reads(self) -> AsyncContextManager[Reader]: ...       # optional: a store of current rows

class Reader(Protocol):                                        # what `reads()` yields
    async def load(self, ref, t, selection) -> tuple[Any, int | None]: ...  # value, generation written
```

**`WriteContext`** — what a write belongs to:

| Field | Meaning |
|---|---|
| `output` | the `Output` declaration: `name`, `key`, `incremental`, `config` |
| `partition` | the partition key, `""` for an unpartitioned output |
| `commit_number` | for an incremental output, the commit number the engine assigned |
| `home` | the name the output's life began under: where a first write puts every partition of it, renamed or not (K25); `None` is the output's name |
| `reset` | the write starts the content over (a `full` run): keep nothing of `prior` |
| `attempt` | the writing attempt's id |
| `generation` | a number the engine assigns each attempt on a partition, larger for every later attempt; `None` outside an attempt |
| `worker_id` | which process runs the attempt: an attempt started twice has one generation and two workers, and only the one that owns it may write |
| `each` | a per-key asset's batch of one output: each key's rows are its own call's, so the store may leave out a key the table refuses (`Written.refused`) |
| `groups` | with `each`, the keys written or removed that must go together, each mapped to its group's number: a re-keyed output's keys computed from inputs they share (per-key §17). A key it does not name is a group of its own; `None`, every key is |

**`store(write, prior, context) -> Written(ref)`** applies a write and
returns a ref to the new content; the worker stamps the ref with the
attempt's generation, its version (`versions.md`). A store that wrote
nothing returns `prior`. `prior` is the committed head: where the content is — a
renamed output's objects, or table, stay where they were, so every ref to
them stays readable; the declaration names the place only of a first
write — and what the write builds on, unless `context.reset`, when nothing
of it is kept. `None` is a first write. `acquire` and `migrate` get it
too, to find the same place. A first write's place comes from
`context.home`, the name the output's life began under, not its name
now: one life keeps every partition in one place, so `copy` renamed
`mirror` writes a new partition under `copy/` too, and its whole-output
cleanup is one place (K25).

- An unkeyed, non-incremental output's write is a value: replace it.
- An unkeyed incremental output's write is a `Patch` of rows, one commit.
  A store that writes in place appends it as commit
  `context.commit_number`, each row stamped with it, or, reset, starts the
  commits over at it. A store of files is never given one: the engine
  keeps those rows itself, packed in the same layer files as its key
  index, and reads them back by commit.
- A keyed output's write arrives as a `KeyedWrite`, already resolved
  against the engine's key index. A store reads it three ways: `reset` —
  the write is the partition's entire content, so clear the partition first;
  `chunks()` — the keys to write, a `Chunk` of them at a time (`iter_chunks()`
  for a store writing on a thread of its own); and `removes` — the keys to
  delete. A chunk is read as columns, each taken from the write only when
  the store asks: `keys`, sorted; `rows`, every key's rows, a key's after
  the previous key's; `indices`, where those rows are in what the write was
  read from (a `range` when they are a run), for a store that writes the
  producer's Arrow table as it is; and `groups()`, each `(key, rows)`, for
  a store that writes one object per key. A store writing rows reads
  `keys` and `rows` and pays nothing per key in Python. Each is taken
  on the thread that asks, so an async store asks on a thread of its own
  (`asyncio.to_thread`), as FileStore does for `groups()`.
  Every other key stays as it is. An immutable store writes a key at
  most once per generation (a retried call, the same bytes): the
  generation names its object. A key with zero rows
  does not exist. Plain values (a list of rows, a `Patch`) may also arrive
  outside the engine: `KeyedWrite.of(store, write, output, prior)` turns
  them into one. A store reading values of its own type defines
  `prepare(write, output)`.

**`prepare(write, output)`** (optional) reads a keyed write of the types
the store takes — see **Values a store takes** below. Without it, the
store takes plain Python.

**`load(ref, t, selection)`** materializes `t` (`list[dict]`, a DataFrame,
an Arrow table, …: see **Values a store takes**). `selection` is `None` (everything), `Keys` (key → the generation that
last wrote it: only those keys) or `Commits(lo, hi)`. An immutable store
needs `Keys` to find a keyed output's objects, which it names by those
generations. With `Keys`, `t` may be `dict[str, T]`
(`solera.stores.by_key_type(t)` is `T`): each key's rows on their own, as
`T` — how per-key incremental reads a batch — and a key with no rows absent, since it
does not exist. `can_load` says which `t` a store loads, by key or not;
say only what `load` does.

### Cleanup

**`cleanup(output, *, home, partition, key, generation, before)`** deletes
every object of the output the pattern matches. A stored object is named
by identity: its output life (`home`, the name it began under, else the
output's own; see `WriteContext.home`), its `partition`, its `key` (an
unkeyed incremental output's commit number; a value has none) and the
`generation` that wrote it, which is also a key's version. Any field left
out matches anything, not only trailing ones, so it is a pattern, not a
prefix; `before=G` matches every generation older than `G`:

| Call | Deletes | When the engine asks |
|---|---|---|
| `cleanup(o, home=h, before=G)` | the whole output life | it was removed, or moved to another store; `G` is the first generation after, so a later life of the same name in the same store is never touched |
| `cleanup(o, partition=p)` | a partition | a removed dynamic partition |
| `cleanup(o, partition=p, key=k, generation=g)` | one superseded version | a commit replaced it |
| `cleanup(o, partition=p, generation=g)` | all an attempt wrote | it ended without committing, or wrote after it ended |

A store may declare `cleanup_after`, how long a whole output's data stays
once the output is removed, moved to another store, or renamed without
`aliases=`, before a cleanup task deletes it: a week by default, on every
store, so an undeclared rename can be undone (an output may override it,
`Output(cleanup_after=…)`). What a live output lets go of — superseded
versions, an abandoned attempt's writes — goes as soon as no reader pins
it.
A built-in store's class and config enter the manifest, so that task can
rebuild it once the project no longer declares it; registration refuses
a secret written in them — a DSN with a password, S3 keys — naming the
field: pass `env:NAME` instead, resolved in the worker. A store of your
own carries nothing: its cleanup uses the project's store of that name,
and is stuck, saying so, once that is gone.

The engine asks only for what no reader pins; the store just deletes,
idempotently — twice, or what was never written, is harmless. Each
store satisfies a pattern as it can: FileStore and S3Store by name (the
exact name when the pattern gives it, else a listing filtered by the
name's last two components), PostgresStore by `DELETE … WHERE`, or `DROP
TABLE` for the whole output. It matches a partition by its fence
row's last write, not by its rows' versions: its rows go only if that
matches, and the table is dropped only when no partition of it is
newer.

**`written_at(versions, prior, context)`** (fenced) yields, in chunks
sorted by their bytes, the keys the partition holds at any of `versions`:
attempts that wrote, perhaps, and ended without a commit. It first takes
the version check for `context.generation` and `context.worker_id`, in a
transaction of its own, so no older writer can add a row afterwards. The
output's next attempt calls it before it writes, deletes the keys the
output's log lacks, and leaves the others for their producer to write
again. Nothing else is asked of a store before a write: an attempt reads
without taking anything.

**`keys(ref, among)`** (fenced) yields the keys `ref`'s partition holds now —
among `among`, or all of them for None — in sorted chunks, by their
bytes; never a value. A repair asks it after a dead writer (which of the
keys it meant to change landed), and so does the reconciliation of an
opaque write that died (every key the partition holds), `versions.md` §5.

**`written_at(versions, prior, context)`** (fenced, the new core) yields
the keys the partition holds at any of `versions` — attempts that wrote
and ended without a commit, in sorted chunks. It first takes `context`'s version check, so no dead or
late writer adds a row after the list is read (D196, rules 2 and 3).

**Errors.** Raise `WriteError` for a malformed write (duplicate keys, a
wrong shape), `StoreError` for anything else the store refuses. A store
call that raises after the attempt began writing leaves its write
`writing`: the next attempt repairs them (fenced stores keep the
attempt's intents for that).

**One namespace per root** (F43, D167). A store's names carry no
namespace, and generations restart with each, so two namespaces writing
one root would each clean up the other's objects as its own. A store
with a root (FileStore, S3Store) therefore belongs to the namespace that
first writes it: `claim(namespace, at)` creates `.solera-owner.json` at
the root if absent — the namespace, and `at`, where its state is — and
refuses a root another namespace owns, naming both: `s3://acme-solera/data
belongs to namespace prod (at s3://acme-solera/orchestrator); this engine
serves namespace staging`. Workers claim every root an attempt writes or
cleans up, and `solera migrate` before it migrates. Moving a root is
explicit: `solera adopt-store STORE` gives it to the namespace the
command runs in, refused while the namespace that owns it is live (its
journal written in the last 15 minutes). A store of the project's own
may define the same three methods (`claim`, `owner`, `adopt`); one
without them claims nothing.

## What a write and a load say

The new tracking core (`tracking-design.md` §8, D184) builds every
commit from what a write says it changed, and records what a load says it
read. Every store answers both now, beside the calls above: today's engine
does not read the answers; the core will. Late and
dead writers on tables (the version check per partition, repair by
version, anomalies: D196) are not part of this section.

**A write says which keys it wrote and removed.** `store` returns
`Written(ref, changed=Changed(wrote, removed, whole))` for a keyed
output; `changed` is None for an unkeyed one.

| Field | Meaning |
|---|---|
| `wrote` | every key the write wrote, all at the attempt's version (`context.generation`) |
| `removed` | every key it removed; one the partition did not hold changed nothing, and the engine's index says which did |
| `whole` | the write was the partition's entire content: every key not in `wrote` is gone as well. The engine finds those in its index, so `removed` may leave them out |

`wrote` and `removed` are sorted by their UTF-8 bytes, in chunks (lists
of keys), pulled once after `store` returned, so a write of 100 million
keys never lists them at once. A store that writes a `KeyedWrite` as
given answers `write.changed()`, which says exactly that: `upserts` or
every key of the write, its `removes`, and `whole` for a reset. An
`Opaque` write (PostgresStore's `Sql`) replaces the partition: `wrote`
is every key the partition holds after it, and `whole` is set.

```
partition holds a@3 b@3 c@3; attempt 7 writes:
Patch([a, d], remove=[b])  → Changed(wrote=[[a, d]], removed=[[b]])          a@7 c@3 d@7
[a, d] (a replacement)     → Changed(wrote=[[a, d]], whole=True)            a@7 d@7
```

**A per-key batch's write may leave out the keys the table refuses.**
A per-key asset of one output (`WriteContext.each`) writes each key's
rows from that key's own call, so one key's bad rows need not cost the
others. `Written.refused` maps each key whose rows the store left out to
the table's message, empty by default: a store that reports none behaves
as before. The store wrote nothing of those keys, so each keeps what it
had; the worker records each as a failing key of class `failed`
(KEY-3), with that message, and leaves it out of the changes the engine
commits, the batch's counts and its history rows. PostgresStore writes
such a batch under a savepoint sent in its first round trip. If the
rows break the table (SQLSTATE class 22, a value it cannot take: text in
a float column, a NUL byte; or 23, a constraint: a CHECK, a duplicate
primary key), it rolls back to the savepoint and writes the batch again a
group at a time, each under a savepoint of its own: a key's rows, or for
a group of `WriteContext.groups` every key's rows and removals. A group
the table refuses any key of is left out whole, and each of its keys is
reported refused with the table's message, so nothing written stays for
a group that fails. Any other error (a lost connection, a lock timeout, a
serialization failure, a denied permission, the version check) fails the
whole write as before. A per-key asset of several outputs cannot write
all of a key's outputs or none across stores: a refusal still fails its
batch. Outside a per-key batch there is no key to blame: a class 22 or
23 error fails the write with a `WriteError`, which is not retried.

```
partition holds a@3 b@3 c@3, n > 0; per-key attempt 7 writes:
Patch({a: [n=1], b: [n=-1], c: [n=1]})  → refused={b: "CheckViolation: …"}       a@7 b@3 c@7
```

A re-keyed output (per-key §17) passes its groups: `01AB` and `01EF` are
computed from the files they share, `01CD` apart. A moved file's new path
and the removal of its old one, when one batch meets both (the new path's
batch pulls the removal in through the links), are one group: a table
refusing the new path's rows leaves the old ones in place.

```
partition holds 01AB@3 01CD@3 01EF@3, n < 100; per-key attempt 7 writes, groups={01AB: 0, 01EF: 0}:
Patch([01AB n=100, 01CD n=7, 01EF n=99])  → refused={01AB: "CheckViolation: …", 01EF: "CheckViolation: …"}
                                            01AB@3 01CD@7 01EF@3
```

**A write arrives unresolved.** Today the worker compares a keyed write
with the key index before the store sees it. The core leaves the worker
no index, so a keyed write reaches the store as the producer returned it,
`KeyedWrite.of(store, value, output, prior)`: a patch, its rows and its
explicit removals; or a replacement (`reset`, no `upserts`), done by
version — afterwards the partition holds exactly the write's keys, all at
the attempt's version V, and nothing below V. A store that names objects
by version writes each key at V and deletes nothing: the commit stops
naming the rest, and cleanup takes them. A table clears the partition and
writes at V in one transaction. That is the same content as writing at V
and deleting what is below V, in one statement fewer, and it also works
when a primary key would refuse a key's second row.

**A load says which versions it read.** `read(ref, t, selection)` is
`load` plus what it read: `Read(value, versions, version)`.

| Load | `versions` | `version` |
|---|---|---|
| keyed, `Keys` (each planned key with its planned version) | every planned key → the version read, None where the store held none | — |
| keyed, whole | every key read → its version | — |
| unkeyed | — | the greatest version among what it read; None when it read nothing |
| a `Ref` | — (nothing read) | — |

A store that names objects by version (FileStore, S3Store) reads a key at
exactly its planned version, from the name it computes; an object that is
gone is an error, never an absence. A dynamic partitions output's
elements carry the empty version `""` (membership is all an element
holds, `versions.md` §2): a read says `""` for each element present. A table holds its rows as they are
now, so a key may be read at another version than planned, or be absent:
the load reads what is there and says so, and the core records the
deviation (design §8).

**Every table row carries its version.** PostgresStore gives every table
a `_version bigint` column and sets it, on every write path (rows,
patches, commits, `Sql`), to the writing attempt's version: NULL only for
a write outside an attempt. All rows of a key share one version, since one
write wrote them. Loads take the column off the rows they return. A table
without the column (or with one of another type) was made before rows carried their version and is
refused, saying so: drop it, or name a new table for the output
(`Output(..., table=…)`). There is no backfill: Solera starts fresh at
the switch. A table you create yourself (in a migration) must carry
`"_version" bigint`.

**Cost.** A keyed write's keys come from the write itself, so returning
them costs no request to the backend: PostgresStore's 10,000-key write
makes the same statements and round trips with or without `changed`
(measured on PostgreSQL 16: 1 connection, 15 statements and 1 COPY on
main and with this contract; pulling the 10,000 keys takes about 1.5 ms
and no request). A `Sql` write's keys are read by one query inside its
own write transaction, so a later write's keys never enter its answer,
through a server-side cursor into a temporary file that `keys` and
`changed.wrote` both replay a chunk at a time.

## Values a store takes

The framework knows plain Python only: a keyed write is a list of
mappings, a by-key `{key: rows}`, a `keyed=True` dict or a partition
set's elements, and `solera.stores.prepare` reads it. DataFrames, Arrow
tables or a type of your own are a store's business: a store that takes
them reads them in `prepare` — once, for the key index and for its own
write — and says so in `can_store`, which registration checks against the
producer's return annotation.

- **Plain Python only:** define no `prepare`; `can_store` returns
  `solera.stores.takes(t, output)` — the forms the framework defines, per
  kind of output, once.
- **DataFrames and Arrow:** `solera.stores.frames` reads them, importing
  pandas or pyarrow only for a value of their type, and makes them for a
  load: an input annotated `pd.DataFrame` or `pa.Table` gets one when its
  store's `load` returns `frames.materialize(rows, t)`. FileStore, S3Store
  and PostgresStore use it both ways; a store that does not is not obliged
  to load either type, and its `can_load` says so:

  ```python
  from solera.stores import frames, takes

  class MyStore:
      def prepare(self, write, output):
          return frames.prepare(write, output)

      def can_store(self, t, output):
          return takes(t, output, frames=True)

      def can_load(self, t, selection):
          return t in (list, list[dict]) or frames.is_frame_type(t) or frames.is_table_type(t)

      async def load(self, ref, t, selection):
          return frames.materialize(await self._rows(ref, selection), t)
  ```

  The payload's shape is the store's and `frames`' business only: the
  engine sees keys, versions and classes, never a table.

  A loaded DataFrame keeps its columns' types, so it is written back as it
  was read. Each column is in the dtype that holds its type with its
  nulls: `Int64` for integers, `boolean`, `float64`, pandas 3's `str` for
  text (a missing value NaN), `datetime64[us]` and `timedelta64[us]`, and
  Arrow-backed dates, times and bytes. Timestamps come at microseconds, as
  Postgres keeps them, so `astype("int64")` counts microseconds; an
  instant (`timestamptz`) arrives in UTC, whatever the session's time zone.
  A decimal, JSON, an array, a `timetz` or a column of two kinds stays
  Python objects, as before. A store that knows its columns' kinds
  (`frames.KINDS`, None for a type of no kind) passes them,
  `frames.materialize(rows, t, kinds)`, and each column follows its kind,
  not its values, so a column of nulls alone keeps its type. PostgresStore
  takes them from each column's type. FileStore keeps the kinds a
  DataFrame or Arrow write was read with, and uses one only where the
  rows still agree (`frames.agreed`): a float column later patched with
  ints is read as floats. FileStore's kinds only accumulate: a column a
  later write drops keeps its kind, and its dtype in an empty load.
  Without kinds a column takes the type every value agrees on, a missing
  value (None, pandas' NA or NaT, a NaN) counting for none. A per-key load
  (`dict[str, pd.DataFrame]`) slices one frame by key: a column has the
  same dtype in every group, and each group only its own rows' columns, a
  file with only its own. Before, pandas guessed: a `bigint` column holding 2,
  NULL, 3 arrived as float64 `2.0, NaN, 3.0` and was written back as
  `"2.0"`, which the column refused. A DataFrame input needs pyarrow and
  pandas 2.3; a load without them says so.

  What the nullable dtypes change for ordinary code: an `Int64` or
  `boolean` column with a NULL gives `<NA>` in comparisons, so `np.where`
  on them raises (`.fillna()` first) and `df[df.n != 1]` drops the NULL
  rows; a date, time or bytes column shows `<NA>` for a NULL, not `None`;
  a missing text value is NaN, which is truthy (`row.s or "x"` keeps NaN:
  test `pd.isna`); and `datetime64[us]` meets `datetime64[ns]` in
  `merge_asof` only after an `astype`.

- **A type of your own:** build the `Prepared` yourself — native `Rows`
  of its keys, and `take(indices)`, the rows it stores:

  ```python
  from solera.keys import Rows
  from solera.stores import Prepared, prepare

  def prepare(self, write, output):
      if not isinstance(write, Sheet):
          return prepare(write, output)            # plain Python, as the default
      rows = [{"id": k, "amount": a} for k, a in write.lines]
      return Prepared(output, Rows.records(rows, output.key), lambda at: rows if at is None else [rows[i] for i in at])
  ```

  Rows built from a columnar form keep it: `Rows.columns(names, columns,
  key)` takes column lists, `Rows.arrow(data, key)` anything with
  `__arrow_c_stream__`, without making a dict per row.

Nothing reads a row's values but the store: a backend may coerce a data
column as its types say (declared columns are the user's contract). A key
is the exception — the index lists it, so the store must hold it as
itself: refuse a key your backend would read back as another (PostgresStore
fails the write when a key's canonical text, `key::text`, is not the key
it was given, e.g. `1.0` in a `numeric` key column).

## The invariants

A store of either kind:

1. **A write is the content the engine will record.** After `store`
   returns, a load of its ref (with the keys the index will hold) returns
   exactly the write applied to `prior`: a replacement drops the keys it
   does not name, a patch changes only its keys and removes, and a key
   written with zero rows is gone.
2. **An attempt's repeated write is one write.** The same attempt —
   generation and worker — writing the same content again (a retried
   call) leaves the same content and objects.

An `immutable` store:

3. **Names are never reused.** Every object's name includes the writing
   attempt's generation (or another value no other attempt uses), and
   writes are create-only. So nothing an attempt writes can replace what
   another wrote.
4. **A pinned read returns its generation's content.** A ref and selection read before a
   newer commit return the same content after it.
5. **Clean up deletes only what it names.** Cleaning up superseded names, an
   abandoned attempt's names, or names never written leaves every object a
   current or pinned reader needs.

A `fenced` store:

6. **A stale writer changes nothing.** Once generation g wrote a partition (or
   took its check in `written_at`), every write of an older generation to it is refused, before it changes
   anything — including writes already queued at the backend.
7. **One generation, one worker.** A second worker of the
   generation holding the partition cannot write; the holding worker
   writing again succeeds (its own retry).
8. **A newer writer waits for an open older one.** Its version check waits
   until an older writer's open transaction ends, so the newer attempt's
   repair sees everything the older one committed; from then on the older
   one is refused.
9. **Fencing covers the whole write domain.** If one write can affect
   several partitions' data (a table-wide migration, a shared table
   rewrite), it must fence all of them, or serialize against every
   writer of the table (PostgresStore holds a table-wide lock for its
   migrations).

## What a read sees

An immutable store keeps every generation until no reader pins it, so a
run reads exactly the generations it pinned. A fenced store keeps one copy:
a load returns the rows as they are now. So a run can read two outputs at
different moments, and a row changed after the run pinned it is read in
its newer form — and delivered again with the change that made it, a
harmless repeat. Fencing makes writes safe; it does not make reads
repeatable — so such a store says what it read, with `reads()`:

- **One moment.** `async with store.reads() as reader:` — every
  `reader.load(ref, t, selection)` runs in one snapshot (PostgresStore: a
  REPEATABLE READ, READ ONLY transaction), so an attempt's inputs from the
  store are read together. The worker opens it for the inputs and closes
  it before the producer runs: a long producer holds no snapshot.
- **The generation it saw.** Each load returns `(value, generation)`: the
  generation whose write transaction last changed the partition, read in the
  same snapshot. Keep it beside the fence: set it in every write
  transaction, as it commits — never in `acquire`, which writes nothing
  (an acquisition writes no content: reporting it would claim content
  never read). A write that changes no row still sets it: the worker
  gives a fenced store an empty write only to repair a dead writer's,
  and the partition must then read as the repair's (`versions.md` §5).
  `solera.fencing` does both: `fence(cur, context, domain, write=True)` in
  a write, `written(cur, domain, partition)` in a read. None if no fenced
  write changed the partition.
- **What an incremental consumer needs.** A batch of keyed changes is
  classed at a head and must read exactly it: a fenced store backs an
  incremental input only with `reads()`, and a read whose generation is
  newer than the batch's head plans the batch again (docs/observed-set.md,
  "Observations: what was read").

The engine records it as lineage, which names what was read: a snapshot
store's read is the pinned generation; a current read is the generation
it saw — the pinned one, or a newer one — flagged `uncommitted` when no
attempt committed it, so lineage never claims content that was not read
(`versions.md` §6). The conformance kit's
`READS` scenario checks a store that defines `reads()`.

## Sources: how data is loaded

A source is an output Solera does not produce: its commits (`commit_source`,
or a sensor's `observe()`) say which keys changed and at which version, and
its data is read when a consumer loads it. Once data is loaded, the batch
must know exactly which version it got, so every load of a keyed source
reports, per key, the version it served — and a key it leaves out was
observed absent.

The batch is classed from what was served, before the producer is called
(docs/observed-set.md, "Observations"): a key served absent is removed if
the consumer held it, else nothing; one served at the version it already
holds is unchanged; any other is added or updated. A served version is
compared with the commit's: the version `commit_source` or `observe()`
gave the key. A commit that named keys without versions (a list, not a
map) gives none to compare with — the index then versions each key by
its generation — and what was served says only whether the key is there.

**Through a function.** `@source` makes a source whose loader is your
function, called with the keys a batch reads (None for an unkeyed source)
and a `ctx` naming the source and partition:

```python
@source(key="id", version="1")
async def files(keys, ctx):
    found = await sharepoint.stat_many(keys)
    return {k: Loaded(read_row(f), version=f.etag) for k, f in found.items()}


@source(version="2")
async def rates(keys, ctx):
    return Loaded(await fetch_rates(), version=await rates_revision())  # or just the value
```

A keyed function returns `{key: Loaded(row, version=…)}`; a row without
its version fails the load. An unkeyed one returns the value, or
`Loaded(value, version=…)`: the version is optional there, with one caveat —
an edit reverted between the commit and the read can leave a consumer one
revision ahead until the next change.
Unkeyed rows (a list of dicts) or an Arrow table reach the consumer as its
parameter asks — a DataFrame, a `pa.Table`, a list of rows — as an output a
store wrote loads; any other value (bytes, a DataFrame the function built)
is handed over as it is. The worker converts, once, for every loader: a
function and a store's `serve` are never told the type asked for. Rows
say their columns' types by their values alone, so a column of nulls
alone has none (Python objects in a DataFrame); an Arrow table says it,
and so does a loader that knows its columns' kinds
(`solera.stores.frames.KINDS`, None for a type of no kind), said once on
the whole answer: `Loaded(rows, version=…, kinds={"n": "integer"})`
unkeyed, `Loaded({key: Loaded(row, version=…)}, kinds={…})` keyed. A
DataFrame parameter then keeps them as an output's load does, a column of
NULLs and no rows at all included. A function's kinds hold only where its
rows agree (a 1.5 said to be an integer stays 1.5), and a name that is not
a kind fails the load. PostgresStore's `serve` passes the kinds of the
table's columns, so a table read as a source arrives as its outputs load;
a list parameter gets psycopg's rows untouched.

**As one Arrow table.** A keyed function may instead return one
`Loaded(table, version=column)`: a pyarrow `Table` holding the source's key
column (the one `key=` names, strings or integers) and a column of string
versions, named by `version=`. Only those two columns are read, once, in
native code; the rest of the table is handed to the consumer as it is. It
is the same batch as the dict form: the rows of the keys asked, in key
order, without the version column, as the parameter asks (a list, a
DataFrame, a `pa.Table`); a key with no row was served absent; rows of keys
not asked are dropped. A `pa.Table` parameter gets the table's own column
types; a DataFrame holds each column in the dtype of its type (see
**Values a store takes**), a time zone as the table has it, a map as
dicts and a list as lists, pandas metadata ignored. It is the dict form's
DataFrame, but where the table says more than its values: a column of
nulls alone keeps its type, a duration its unit.
A per-key parameter (`dict[str, pa.Table]`) gets each key's row as a
one-row slice of the table. No rows served are the dict form's no rows,
whatever `t`: an empty list, DataFrame or table with no columns.
Rows are selected with Arrow's `take`, which keeps every value as it is;
a table with a column Arrow cannot take (pyarrow 25: string and binary
views, alone or nested) fails the load whatever keys are asked: cast such
columns to `large_string` or `large_binary` first. A table that cannot say what it served fails the
load, never a pick: a key in two rows, a null key or version, no key or
version column, versions that are not strings.

Before, one `Loaded` per row — a million rows is a million Python objects
built by the loader and read back one by one:

```python
@source(key="id", version="1")
async def orders(keys, ctx):
    rows = await db.fetch("select id, amount, updated_at::text as v from orders where id = any($1)", keys)
    return {r["id"]: Loaded({"id": r["id"], "amount": r["amount"]}, version=r["v"]) for r in rows}
```

After, one table, read in place:

```python
@source(key="id", version="1")
async def orders(keys, ctx):
    table = await db.fetch_arrow("select id, amount, updated_at::text as v from orders where id = any($1)", keys)
    return Loaded(table, version="v")  # consumers get id and amount
```

**Through a store.** A store backs a source when it defines
`serve(source, keys, ctx)`, answering as a function does, and
`can_serve(source)` if only some sources suit it. The built-in ones:

```python
Source("docs", key="name", path="incoming/{partition}/")         # FileStore, S3Store
Source("docs", key="name", path="incoming/", hash=True)
Source("orders", store="pg", key="id", schema="sales", version_column="updated_at")
Source("orders", store="pg", key="id", table="sales.orders_{partition}", version_column="updated_at")
```

- **FileStore and S3Store** read objects under the source's `path` (it
  may name `{partition}`). Keyed, each key is an object's name under it,
  served as the row `{key: name, "content": bytes}`; unkeyed, the object at
  the path itself, its bytes. The version is what the store says of the
  object, in the same response as its content: S3's etag; on local disk,
  the stamp of its inode, modification time (to the microsecond) and size.
  Its blind spot: a rewrite of the same size within one clock tick, in
  place, goes unseen. `hash=True` versions by a hash of the content
  instead — exact, but every object is read in full. An object that is not
  there was observed absent.
- **PostgresStore** reads a table it does not write, found as an output's
  is: `<schema>.<the source's name>`, `schema` defaulting to `public`; or
  the `table` named, which may be qualified (else in `schema`) and may name
  `{partition}`. Keyed, each asked key's row, at the version its
  `version_column` holds; unkeyed, every row, at that column's greatest
  value. A keyed table source without `version_column` is refused.

**Refused at registration:** a keyed source that an asset loads as data
when nothing can say which version it served — no function, and a store
that cannot serve it (no `serve`, no `path` for a file store, no
`version_column` for a table). A source read only as a `Ref` loads
nothing, so needs neither.

**What the batch gets.** `ctx.batch[input].served` is each key's version
as served (None where it was absent). Nothing consumes it yet: the
observed set's rebuild records it as the batch's observations
(`observed-set.md`). The loader's own `version=` is a code version: bump it
when what it serves for the same data changes.

## Recipes

### A SQL table: `fence()` in every write transaction

`solera.fencing.fence(cur, context, domain)` is the version check of a SQL
store. Call it first in every write transaction, and in `written_at`:

```python
from solera.fencing import fence, fence_table

class EventsStore:
    async def store(self, write, prior, context):
        with connect(self.dsn) as conn, conn.cursor() as cur:   # one transaction
            fence(cur, context, "public.events", write=True)      # before any change
            ...                                                   # DELETE / INSERT / MERGE

    async def written_at(self, versions, prior, context):
        with connect(self.dsn) as conn, conn.cursor() as cur:
            fence(cur, context, "public.events")                   # locks older writers out
            ...                                                   # the keys at those versions
```

`fence` upserts `(domain, partition) → (generation, worker_id)` in the
`solera_fences` table (`fence_table(cur)` creates it, once), keeps the row
locked until the transaction ends, and raises `StoreError` when a newer
generation or another worker holds it. The row lock is what makes a
newer writer wait for an older open transaction. The SQL is
PostgreSQL's; `param=` adapts placeholders for another driver, and any
database with `INSERT … ON CONFLICT … DO UPDATE … WHERE … RETURNING` and
row locks works the same way.

Declare the table's columns (`Output(..., columns={"n": "bigint"})`, and
migrations to change them): a table a write creates from inferred types
holds what that first write happened to show. PostgresStore infers them
when undeclared — from a DataFrame's schema, else from every value not
missing (`frames.is_missing`: None, pandas' NA or NaT, a NaN) — refuses
a column it cannot type, and logs what it inferred. A dict, list, tuple
or bool bound for a `json` or `jsonb` column is written as JSON; any
other value as psycopg writes it, as it always was: a number as a
number, a string as JSON text (`"12"` stores 12, `'{"k": 2}'` an
object; `Jsonb("12")` stores the string). A value JSON cannot hold (a
date in a dict) fails the write. Every write writes a missing value as
NULL, but a NaN bound for a `double precision`, `real` or `numeric`
column, where it is a value. A
column may have any name Postgres holds (`p/p0`, `CaO_wt%`, `a "quoted"
name`, `sélection`) and keeps it: every column name is quoted, and a `%` is
written `U&"CaO_wt\0025"`, so no statement's text holds one for psycopg to
take as a placeholder. Refused, naming the column: an empty name, a NUL,
and a name over 63 bytes in UTF-8, which Postgres would cut short. A
table's schema and name stay letters, digits and `_`. A
migration's payload is the store's own business (PostgresStore: SQL
text, or a callable taking a cursor): `migrate` refuses one it cannot run.

SQL a user hands the store for a write must not reach past the partition the
engine fenced and records. PostgresStore's `Sql` is a query, never a
statement: it is embedded in the store's own `INSERT … SELECT … FROM
(<query>) _src` and prepared, so DML, DDL and a second statement do not
parse; only a function the query calls could still write, and
`sql_read_only=True` reads the query in a READ ONLY transaction, which no
function can turn back (a `SET ROLE` can: a function may `RESET ROLE`).

Write a keyed output chunk by chunk: for `reset`, clear the partition first;
then for each of `write.chunks()`, delete its keys and insert their rows
(or `MERGE`); then delete `removes`. `keys(ref, among)` is a `SELECT
DISTINCT` of the key column over the partition, through a server-side cursor. A complete
example, which passes the conformance kit, is
[`examples/json_table_store.py`](../examples/json_table_store.py).

A chunk is read as columns or, when a store writes one object per key, as
groups:

```python
for chunk in write.iter_chunks():  # on the store's own thread
    # Columns: the chunk's keys, sorted, and every key's rows, a key's after
    # the previous key's. No Python per key.
    delete(chunk.keys)
    insert(chunk.rows)  # or chunk.indices, to take from the producer's Arrow table

async for chunk in write.chunks():  # on the event loop
    # Groups: each (key, rows). Taken off the loop, as each column is.
    for key, rows in await asyncio.to_thread(chunk.groups):
        await put(key, rows)
```

### PostgresStore: the version check

PostgresStore keeps one row per table and partition in
`public.solera_versions` (`rel` the table's qualified name, `part`, the
`generation` and `worker_id` of the newest attempt that wrote or
checked, and `written`, the version whose write last changed it). Keyed
by the table's name, it holds before any table exists, so the first write
after a dead attempt locks it out even when it writes nothing. Every write
transaction sends three statements in one round trip before anything
else: the table's write domain (a shared advisory lock), the version
check (the upsert above, which locks the row and returns nothing when the
attempt is refused), and the catalog lookup, read under the check's lock;
a per-key batch's write sends a fourth, its savepoint (see "A per-key
batch's write may leave out the keys the table refuses").
It changes the catalog only where that lookup says something is missing:
`CREATE … IF NOT EXISTS` takes its lock even when the object exists, and
would queue behind another partition's open write. Every transaction of
the store that writes or cleans up is READ COMMITTED, whatever the
connection's default, so each catalog read sees the catalog as it is
then; a snapshot read (`reads()`) keeps its REPEATABLE READ.

A full run in several batches builds beside the table (STO-8), so a
program reading the table outside Solera never sees it half done. The
engine tells each write where it stands (`WriteContext.reset`, `building`,
`final`):

- the run's first write makes a build, a table of the same columns,
  defaults and CHECK constraints in the `solera_build` schema, one per
  table and partition, and writes there;
- the following writes go to the build;
- the last write is followed, in its own transaction, by the switch: the
  partition's rows are deleted from the table, the build's rows inserted,
  and the build dropped. If the table refuses them (a unique index), the
  transaction fails with the write, and the old rows and the build stay.

Whether a build is open is read from the catalog under the partition's
version check; nothing else records it. A write that is not part of a
full run drops a build it finds: one a first write made and never
committed. A full run into a partition holding no rows, or of one batch,
writes in place. A ref written during the run names the build, and a read
of it reads the build while it exists, else the table. A cleanup and a
migration drop the builds of what they touch; a migration is a change of
the asset's definition, so the run that made a build starts over.

A build left behind (its switch failed, or the run was canceled) is
continued by the same full run's next write, made again by a new full
run's first write, and dropped by any other write to the partition. The
table's triggers and rules fire at the switch, on one delete and one
insert of the partition, as for a full run written in place. A write, and
a cleanup that deletes a partition's or a key's rows, is refused when row
security applies to the store's role, since a delete would remove only
the rows that role sees: connect as the table's owner without
`FORCE ROW LEVEL SECURITY`, or as a role with `BYPASSRLS`. A cleanup that
drops the whole table is not refused: `DROP TABLE` takes every row. A
migration is not refused either: the store itself only drops builds, and
its payload is yours, which may be the one that turns row security off.

A migration holds the table's write domain exclusively: it waits for
every partition's open write transaction and holds off new ones until it
commits.

A cleanup deletes a partition's version row with its rows, unless an
attempt took the check after the partition's last write (a repair that
listed what a dead attempt left): that row stays, emptied, so no older
attempt can write again. A cleanup of one partition of a partitioned
table holds the shared write domain and that partition's version row
(one it inserts for the cleanup when the partition has none yet, so the
partition's first writer waits for it), so it runs beside writes of the
others.

`written_at` reads the partition's rows at the dead versions with no index
on `_version`: a repair scans the partition, which only runs after an
attempt died having written.

### An object store: immutable names

Name each object with the writing attempt's generation and write it
create-only:

```
{output}/{partition}/{bucket}/{key}/{generation}.json    a key, as a generation wrote it
{output}/{partition}@{generation}.json                  a value
{output}/{partition}/{commit_number:012d}/{generation}.json      a commit
```

`bucket` spreads a keyed output's keys over directories by a hash of the
key (FileStore: `crc32(key) % 4096`, three hex digits): ext4 without
`dir_nlink` refuses a directory's 64,999th subdirectory, and without
`dir_index` every lookup scans its directory. A keyed load computes names
from `Keys` (each key's generation → the object), never by listing. Commits: several attempts may write commit n
(a retry reuses its number); the committed one is the highest generation.
`cleanup` matches names: a generation is a name's last component, a key
or commit the one before it. FileStore and S3Store
(`solera.stores`) are this recipe.

### A key-value store: conditional puts

Either kind works. Immutable: keys like `{key}@{generation}`,
written with put-if-absent, read through `Keys`. Fenced: keep a fence
record per partition and make every write conditional on it — a
transaction or compare-and-set that checks the fence record holds
`(generation, worker_id)` in the same atomic operation as the write. A
check followed by a separate write is not a fence: the write can land
after a newer attempt took over.

### Append-only sinks

A sink that can only append (a log, a stream) is immutable when each
record carries `(commit, generation)` and readers keep, per commit, the
highest generation: an abandoned attempt's records are then never read.

## Scenarios

The conformance kit runs these sequences against your store. Each states
the exact outcome. (`gN` is generation N; content is `{key: v}`, a row
`{"id": key, "v": v}`.)

| Kind | Scenario | Sequence | Expected |
|---|---|---|---|
| all | a replacement is the partition's whole content | g1 writes {a:1, b:1}; g2 replaces with {b:1, c:1} | the partition holds b:1, c:1 |
| all | a patch changes only its keys | g1 writes {a:1, b:1, d:1}; g2 patches b:2, c:1, removes a | b:2, c:1, d:1 |
| all | an empty replacement holds no key | g1 writes {a:1}; g2 replaces with zero rows | nothing |
| all | a write repeated by its attempt lands once | g4 writes {a:1, b:1}; g4 (same worker) writes it again | same ref; a:1, b:1 |
| fenced | commits append and load by range | g1 appends commit 3 {a}; g2 commit 4 {b} | whole: a, b; `Commits(4, 4)`: b |
| all | a replacement resolved writes its keys and removes the rest | g1 writes {a:1, b:1, c:1}; g2 replaces with {a:1, b:2}, resolved against the index | a and b at g2; c removed; a:1, b:2 |
| all | a write says which keys it wrote and removed | g1 replaces with {c, a, b}; g2 patches b:2, d:1, removes a; load b, c, d as planned | g1 said wrote a, b, c, whole; g2 wrote b, d, removed a; read at b@2, c@1, d@2 |
| all | a replacement holds exactly its keys at its version | g1 writes {a, b, c}; g2 replaces with {a:2, d:1}, unresolved | said wrote a, d, whole; a and d read at g2; a table holds nothing else |
| all | an unkeyed read says its version | a value at g3, then g5 | reads at 3, then 5; an unkeyed write says no keys |
| fenced | a read of commits says its version | commits 3 (g1) and 4 (g2) | whole: read at 2; `Commits(3, 3)` at 1 |
| immutable | a read is at its planned versions | g5 writes {a, b}, plan; g9 patches a:2, removes b; load the plan | a:1, b:1, read at g5, g5 |
| fenced | a read says what moved since planning | g5 writes {a, b}, plan; g9 patches a:2, removes b; load the plan | a:2; a read at g9, b absent (None) |
| immutable | a pinned read returns its version | g5 writes {a:1}, pin; g9 writes {a:2} | the pin reads a:1; the new ref a:2 |
| immutable | cleaning up never takes what is read | g5 writes {a:1}; g7 writes b (never committed); g9 writes {a:2}; clean up a@g5, b@g7 and a name never written, twice | the new ref reads a:2 |
| fenced | a stale writer is refused | g5 writes {a:1}; g9 acquires, writes {a:2}; g5 writes {a:0} | g5 refused (`StoreError`); a:2 |
| fenced | one generation admits one worker | g5 writes; g9 acquires as x; g9 as y acquires, then writes | y refused both times; x acquiring again succeeds; x's write stands |
| fenced | a first write acquires | g3 acquires an empty partition, writes {a:1}; g2 writes | g2 refused; a:1 |
| fenced | the next attempt replaces what a dead writer left | g1 writes {a:1}; g5's patch of c lands, then g5 dies; g9 acquires, replaces with {a:2, b:1}; g5 patches again | a:2, b:1 (c gone); g5 refused |
| fenced | a partition says which keys it holds | g1 writes {a, b, é, B}; g5's patch of c lands, then g5 dies | `keys(ref, None)`: B, a, b, c, é (by bytes); among given keys, only those held |
| fenced | a newer writer waits for an open older one | g5's write transaction is open; g9 acquires | g9 waits until g5 commits, then takes the partition; g5's next write refused |

The last scenario needs a hook only you can write: `Harness.hold(context)`,
an async context manager that opens a write transaction of `partition`
holding its fence until the block ends, then commits.

## The conformance kit

```python
import uuid
import pytest
from solera.sdk import Output
from solera.testing.stores import Harness, scenarios

@pytest.fixture
def worker():
    return Harness(
        store=MyStore(DSN),
        output=lambda **decl: Output(f"t_{uuid.uuid4().hex[:12]}", store="mine", **decl),
        hold=None,  # or your open-transaction hook, for a fenced store
    )

@pytest.mark.parametrize("scenario", scenarios(MyStore), ids=lambda s: s.__name__)
async def test_my_store_conforms(worker, scenario):
    await scenario(worker)
```

`output(**decl)` must return a fresh output on your store each call
(scenarios never share data), accepting the declarations the scenarios use:
`key="id"` (rows `{"id", "v"}` keyed by `id`),
`incremental=True` (commits of rows, on a fenced store), or none. The scenarios drive the
store as the engine does — keyed writes as `KeyedWrite`s resolved against a
key index the kit keeps, keyed loads through `Keys` — and raise
`AssertionError` with the scenario's expectation when the store answers
otherwise. Every keyed write a scenario makes checks what the store says
it changed (`Written.changed`); the scenarios of "What a write and a load
say" check `read`; the generated machine (`solera.testing.storemachine`)
checks both after every step. FileStore, S3Store, PostgresStore and the example SQL store
pass it in Solera's own tests (`tests/sdk/test_store_conformance.py`),
where the example store with its fence left out fails it.

## What the engine guarantees a store

- One attempt at a time works on a partition (an attempt holds the partition's
  lock while it runs); a second worker of an attempt, or a writer the
  engine gave up on, is exactly what your kind makes harmless.
- A fenced store's `acquire` is called after the producer computed and
  before the attempt reads the store, every time.
- Generations only grow for a partition: every later attempt's is larger.
- The engine records a commit only after `store` returned; a ref it
  records is one your store returned.
- `cleanup` is called only for what no reader pins: in the partition's next
  attempt, right after a commit, or by a cleanup task once the output is
  removed or moved away (`lifecycle.md` §9.8).
