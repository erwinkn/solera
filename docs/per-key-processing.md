# Per-key processing

Status: **§5–§11 and §13 built** (error classes, build identity, per-key incremental,
groups by key, the stored outcomes, retry passes, forced retries, the drain on
cancel, `key_outcomes`, key patterns and pattern changes); the engine's
match-count hints (§11) and summary recomputation (§9) are deferred, and
`solera explain` (§10) is an API, not a CLI; §12 follows `lifecycle.md`
§11 (sensors). §16 records where the build departs from this text. Since
the observed-set rebuild (D153) inputs have no positions or passes: a run
loads what each partition owes, batch by batch (`observed-set.md`), and
`behaviors.md` is the contract where this text and it differ. It
covers a per-key input (an asset written for one key, run over every
changed key), keys that hold many rows, per-key outcomes with
user-classified errors, key patterns on inputs, and observable sources. It builds on the engine cache, the HTTP resolver,
engine-served reads of `resolved-commits.md`, the versions of
`versions.md`, and on the worker → engine HTTP channel and attempt
objects of `lifecycle.md`: `{attempt}.spec` and the control file
`{attempt}.control`, which holds the owner, the gate and the sealed
result.

## 1. Why

The first real project, Brimstone's SharePoint ingestion, has ~56 assets
of one shape: a file changed in some folder → parse it → upsert its rows.
Each asset hand-rolls the same loop:

```python
async def icp(ctx, files: list[dict], sharepoint: SharePointClient):
    async def one(f):
        try:
            return parse_icp(await sharepoint.read(f["item_id"]), f["path"])
        except Exception as e:
            ctx.log.warning(f"skipping {f['path']}: {e}")   # swallowed: the file is never retried
    frames = await asyncio.gather(*(one(f) for f in files))
    return Patch(pd.concat([f for f in frames if f is not None]), remove=ctx.batch["files"].removed)
```

Three things in Solera forced that shape:

1. **One key, one row.** A keyed write rejected a second row with the same
   key ("duplicate key in write"), so a file that yields 40 samples could
   not be the key of its rows. `example/brimstone.py`'s `qaqc_samples`
   returns exactly this.
2. **No per-key failure.** One bad file failed the batch; the position
   stayed where it was, and every retry hit the same file first — a poison
   pill. The only escape was to swallow the error, and then nothing ever
   retried the file or showed that it failed.
3. **No filters on inputs.** Each asset wants one folder and a few name
   patterns. The poller filtered for its consumers, which coupled it to
   every one of them.

## 2. The design in one paragraph

An asset declares how to process **one key**; per-key incremental runs it over every
changed key of a keyed upstream, `batch_size` keys per attempt, run by
`concurrency` workers that each pull the next key from the batch, and
hands each output's store one `Patch({key: value})`.
Every key is a group: it holds all the rows that carry it, one or many,
and its version is the generation of the write that last wrote it
(`versions.md`). Errors raised for one key are classified by the
Solera exception the user's error subclasses — `Rejected`, `Failed`,
`Transient`, `Abort` — and a key that did not succeed lands in the input's
**stored outcomes**, a key index of its own, so it is visible, retried on a
bounded schedule, and never blocks the keys behind it. `include` and
`exclude` patterns on an input select keys by name; the engine evaluates
them when it plans each batch. A `Source` subclass with `observe()` is
polled by a sensor and committed like the commit API. Throughout, the engine sees
keys, generations and sources' versions only.

## 3. What the engine sees

| Piece | Lives in | Knows |
|---|---|---|
| Key indexes, what each input processed, the stored outcomes, key patterns | engine | key strings, generations, payloads (opaque bytes), outcome classes |
| The per-key loop, error classification | worker | a batch of keys; each key's value is opaque |
| Splitting a batch into per-key values; reading a write's keys; stamping the key column; replacing a key's rows | store | its own types |
| SharePoint, samples, what counts as unprocessable | user code | everything else |

The keyed dictionary stays the one shape the core understands: per-key incremental
hands the user one entry of a `dict[key, value]` and hands the store a
`dict[key, value]` back. Everything about rows — how many a key has, how
they are compared, which column carries the key — goes through stores
(§7).

## 4. Example: SharePoint, end to end

```
Graph delta feed ──► sharepoint_events ──► sharepoint_files ──► Each consumers: icp, xrf, bet, …
                     append-only log,      keyed by path,        one call per changed file,
                     cursor = feed's cursor  revision = ctag        selected by key patterns
```

```python
@asset(
    outputs=Output("sharepoint_events", store="postgres", schema="sharepoint",
                   incremental=True, partition_column="site"),
    partitions=sites,
    automations=Every(30),
)
def sharepoint_events(ctx, graph: GraphClient):
    """The entry point: Graph delta events as they come, never a listing."""
    events, token = graph.delta(site=ctx.partition, since=ctx.cursor)
    return Result(outputs={"sharepoint_events": Patch(events)}, cursor=token)


@asset(
    outputs=Output("sharepoint_files", store="postgres", schema="sharepoint",
                   key="path", partition_column="site"),
    partitions=sites,
    inputs={"events": Incremental("sharepoint_events")},
    automations=OnChange(),
)
def sharepoint_files(ctx, events: pd.DataFrame):
    """Fold events into the current state of each file. A folder move or
    delete expands to its files through this output's own index."""
    upsert, remove = fold(events, under=lambda prefix: ctx.keys("sharepoint_files", prefix=prefix))
    return Patch(upsert, remove=remove)


@asset(
    outputs=(
        Output("icp_samples", store="postgres", schema="analytical",
               key="path", primary_key=["path", "sample_id"]),
        Output("icp_raw_data", store="postgres", schema="analytical", key="path"),
    ),
    partitions=sites,
    inputs={"file": Incremental("sharepoint_files",
                         include="ICP/Results/**/*.csv",
                         exclude={"archive": "**/archive/**", "templates": "**/*template*"},
                         batch_size=10_000, concurrency=64, each=True)},
    automations=OnChange(),
)
async def icp(ctx, file: dict, sharepoint: SharePointClient) -> Result:
    raw = await sharepoint.read(file["item_id"])     # a network error is Failed, or Transient if mapped
    if not raw:
        raise Unprocessable("empty file")              # Brimstone's: class Unprocessable(solera.Rejected)
    samples, values = parse_icp(raw)
    return Result(outputs={"icp_samples": samples, "icp_raw_data": values})
```

Why a files table between the log and the consumers — what a consumer
sees in each case:

| Between two runs | Reading `sharepoint_events` | Reading `sharepoint_files` |
|---|---|---|
| a file saved 5× | 5 events to collapse | 1 change, the latest ctag |
| a file created, then deleted | 2 events that cancel out | nothing |
| a folder moved | 1 folder event, 0 file events | N removes, N upserts |

The fold is written once, in `sharepoint_files`, instead of in every
consumer. Two assets rather than one with two outputs keep the log the
record: `solera run sharepoint_files --full` rebuilds the files from it.

**Key = path, not item id.** Patterns can only see keys (§11), so the key
carries what consumers select on. Moves come out right: a file moved out
of `ICP/Results/` is a remove for `icp`, a file moved in is an upsert. A
rename reprocesses the file, which the rows need anyway since they carry
its path. `item_id` stays a column.

## 5. Per-key incremental

```python
Incremental(output=None, *, include=None, exclude=None, batch_size=10_000, concurrency=64, meta=None, each=True)
```

- **The upstream must be keyed** — a keyed output or keyed source; keys
  are the unit of outcome. Partition rules are `Incremental`'s.
- **The parameter is one key's value**, loaded through the upstream store
  as part of a batch: the worker asks `store.load(ref, dict[str, T],
  Keys(batch))` and the store splits the batch by key. `ctx.key` and
  `ctx.generation` name the key and its upstream version.
- **Two knobs** (D111). **`batch_size`** (10,000 by default) is keys per
  attempt, which is keys per commit: it bounds how much work a crash
  throws away. **`concurrency`** (64 by default) is the most keys running
  at once within a partition: that many workers pull keys from the batch
  — awaited for an `async` function, on as many threads for a plain one.
  The asset's `concurrency=` caps its partitions at once; each cap counts
  its own unit, so `@asset(concurrency=4)` runs up to 4 × 64 keys. A
  `keys=` run is bounded the same way: its named keys go `batch_size` at a
  time, an attempt and a commit each, `concurrency` at once (A19 R6).
- **Neither bounds row memory.** Both count keys: a batch of 10,000 keys
  holds whatever rows those keys produce, and one 2 GB workbook is still
  one key. A per-key function that can produce huge groups needs a
  smaller `batch_size` and `concurrency`, chosen by its author; Solera
  does not measure rows.
- **Every output of the asset is keyed** — `key=` (the rows the call
  returns, any number) or `keyed=True` (one value). Unkeyed outputs are
  rejected at registration. An output keyed by the input's key is the
  common case, and the rest of this section describes it; an output keyed
  by another column (an input keyed by path, an output by file id) records
  which input keys each of its keys came from (§17). The call returns a value
  (one output) or `Result(outputs=…)`. An output the call does not return,
  or returns as `None`, is left as it is for that key: no change. Removal
  is explicit — `Patch(None, remove=[ctx.key])` takes the key out of that
  output.
- **Deleted keys never call the function**: their rows are removed.
- **Other inputs are whole and shared**: loaded once per attempt, given to
  every call. A change to one resets the input: every key is
  processed again. Joins with slowly changing tables belong downstream
  (§14).
- **One per-key incremental per asset**, and no cursor (`Result(cursor=)` is rejected):
  the input is the asset's iteration.
- **To the engine, per-key incremental is an `Incremental` input** (`"each": {…}` in the
  manifest) with an outcome index (§9). The engine still knows three input
  kinds; the per-key call is the worker's.

One attempt, four changed files and one deleted:

```
batch: a b c d (changed), e (deleted)
  a → rows                               ok
  b → rows                               ok
  c → Unprocessable("header row 2 …")    rejected: keeps its previous rows
  d → TimeoutError                       failed (unclassified)
  e                                      removed
store.store(Patch({a: …, b: …}, remove=[e]))      one write per output
commit: delta files · a b c d e processed · stored outcomes: +c, +d
```

**Cancel and timeout keep finished keys.** They follow the attempt's
two-phase cancel (`lifecycle.md` §7); for a per-key batch the phases are:

1. **Cancel requested** — the cancel record (`lifecycle.md` §2.2) reaches
   the worker with phase `requested`. The worker stops starting keys and cancels the calls in flight (an `async` call is
   cancelled; a thread is abandoned and its result ignored). Then, within
   `cancel_grace` (the engine's, 60 s by default), it **drains**: it writes
   the keys that finished — one store write per output, as for a whole
   batch — records the keys it did not finish as **interrupted** in the
   outcome delta by the record's `reason` (table below), and publishes
   all of it as one result with `status: canceled`, carrying the record
   as §2.2 says. The engine commits outputs, outcome delta and what the
   input processed as one journal decision.
2. **Forced abort,** after `cancel_grace` without a result: the record's
   phase becomes `forced` and the attempt ends as `lifecycle.md` §7
   describes. Nothing of the batch commits and it is delivered again;
   whether its writes may still land is the attempt's write-completion
   evidence (`lifecycle.md` §2.3), and repair follows from it. Only a
   worker that cannot drain in time loses finished work.

Finished keys need not be a key-order prefix of the batch — its
`concurrency` workers run several keys at a time, and `a c d` may finish
while `b` is still reading. So the batch commits its finished keys as
processed, and its interrupted ones stay owed, carried by the stored
outcomes (`behaviors.md` KEY-9).

```
batch: a b c d e(deleted)   cancel requested while b, d are in flight
store.store(Patch({a: …, c: …}, remove=[e]))
result status: canceled → one commit: a c e processed · b, d owed · stored outcomes +b, +d interrupted
```

What happens to the holes depends on the record's `reason`:

| `reason` | Recorded as | Runs again |
|---|---|---|
| `user` | `canceled`, not due | only when a later run is requested for it: `solera retry` (or a forced retry), or a new change of the key upstream. A run the user stopped does not resume itself. |
| `timeout` | `timed out`, `tries + 1`, due after the retry backoff (§8) | by the retry clock (§9); once `tries` passes the asset's `retries=`, the key becomes `failed`, so a key that always outlives the timeout stops cycling |

The attempt ends `canceled` or `timed out`, with the outputs it
committed; an attempt timeout stays retryable within `retries=`.

**A source read live (D147).** A batch's classes follow what the source
served, decided before the producer is called: a key served absent is a
removal if the partition held it, else nothing; one served at the version
already processed is nothing; one served ahead of its commit is classed
from what was served. A key the source lost without a commit is
processed as absent, and a later commit restoring it delivers it again.
So a count kept from the classes stays exact (`behaviors.md` SRC-4,
SRC-5).

**A fenced store read live.** A batch's classes and its rows are one
state (docs/observed-set.md, "Observations: what was read"). A fenced
store's read names the write its snapshot saw (`reads()`), and it must be
the batch's head: a newer one — a write that landed after the batch was
planned — plans the batch again at the newer head, before the producer
runs. That is no failure: the task's retries are untouched, and the
attempt ends `replanned`. While an upstream attempt holds the partition's
writer, or the partition owes a repair, its consumers' batches wait
(held: `writing`, `repair`) instead of reading a write the index does not
hold yet. So a count kept from the classes stays exact, and a key in
added or updated always comes with its row. A fenced store without
`reads()` cannot back an incremental input: its reads fail.

## 6. Every key is a group

```python
Output("icp_samples", store="postgres", key="path", primary_key=["path", "sample_id"])
```

There is no separate declaration for "many rows per key": a store
extracts the distinct keys of whatever it is given, and each key holds
every row that carries it. `key="path"` over a DataFrame or a list of
dicts means one key per distinct path; a key with a single row is a group
of one. Writes keep the semantics §4 of the architecture doc already
states for `Patch` — "the partition's rows for the keys present … are exactly
these" — and the duplicate-key error goes away: two rows with the same
key are that key's group.

So a batch asset can return its rows flat, and per-key incremental hands the store the
same thing by key:

```python
Patch(pd.concat(frames), remove=deleted)                                 # rows carry `path`
Patch({"ICP/Results/run-17.csv": df_17, "ICP/Results/run-18.csv": df_18},
      remove=["ICP/Results/old.csv"])                                    # by key; the store stamps `path`
```

PostgresStore runs either as one transaction per output:

```sql
DELETE FROM analytical.icp_samples WHERE path = ANY($upserts ∪ $removes);
INSERT INTO analytical.icp_samples … ;     -- the rows of upserted keys
```

For the by-key form the store stamps the key column into each row, as it
stamps `partition_column`, and rejects a row whose own value disagrees.
Uniqueness inside a group is the store's business (`primary_key`).
`example/brimstone.py`'s `qaqc_samples`, keyed by `file_id`, becomes valid
as written. An index has one entry per key: 3,000 files of 200,000 rows
are 3,000 entries.

**The version of a key** is the generation of the write that last wrote
it (`versions.md`): every key a write gives rows is a change, whatever
the rows; nothing hashes them. A key given no rows (`Patch({k: []})`, or
a per-key call returning none) does not exist, so the patch removes it (a
replacement simply leaves it out).

"Processed, produced nothing" is not output content: a key's existence is
its rows. That a key was processed is recorded by its outcome
(`key_outcomes`, §10) and by what the input processed; the output,
the index and every store hold only keys with rows, so no store has to
tell an empty group from an absent key — a table cannot.

## 7. A write is read once, and stays columnar

A keyed write feeds the key index its keys, and its store the groups of
the keys it writes. Its store reads it once —
`Store.prepare(write, output) -> Prepared`, for the types the store takes;
by default `solera.stores.prepare`, plain Python — after the producer returns and before
anything resolves or writes, and that one reading is carried through
resolution, repair and storage:

- `rows`, native `Rows`: keys read in place from Arrow or packed once,
  sorted, each the group of the rows that carry it — only the key of a
  row is read, never a per-key Python object, which keeps 100M keys under
  1 GB (`key-index-costs.md`). Rows are read, not used up: the
  resolution's join, the engine's request and a patch's `SortedEntries` read
  the same ones.
- `take(indices)`: the write's rows as the store persists them, from the
  same reading. Asked to write some keys, a store takes only their groups
  (`Prepared.groups`, from `Rows.find`'s row indices): a 100K-row
  DataFrame with one changed key reads one group.

The store gets a `KeyedWrite`: the prepared write, the keys to write, the
keys to delete, whether it is the
partition's whole content, and the producer's `value` for a store that writes
it as it is.

| Write | Read as |
|---|---|
| `list[dict]` | `Rows.records`; taken as the dicts |
| pandas DataFrame (a store's, through `solera.stores.frames`) | column by column through pandas alone (`Rows.columns`), every missing value — NaN, NaT, None, NA — None; timestamps without nanoseconds as `datetime`s; taken as dicts of those values |
| Arrow data (likewise) | `Rows.arrow`, in place (a pyarrow stream is read once, into a table); taken through pyarrow, a map as a dict |
| `{key: rows}` | flattened, each row stamped with its key; a key given no rows is removed by a patch, absent from a replacement |
| `keyed=True` dict | `Rows.values` |
| dynamic partitions | `Rows.keys` |

The framework knows no DataFrame or Arrow type: the default reads plain
Python, and a store taking more reads it itself — FileStore, S3Store and
PostgresStore through `solera.stores.frames`, which imports a library only
for a value of its own type. A worker whose outputs are lists of dicts
imports neither pandas, pyarrow nor DuckDB.

**Opaque writes** (`solera.stores.Opaque`: a value its store reads
itself, PostgresStore's `Sql`) never pass through the worker: once the
store has written, it reports the keys the partition holds (Postgres:
`keys(ref, None)`, `SELECT DISTINCT key … ORDER BY key` through a
server-side cursor), and
the worker replaces the index with them, every key at the attempt's
generation. No row is read back.

- `Rows` is the only currency: an opaque native handle of keys, sorted
  and grouped natively. Neither the worker nor the engine sees a row.
- **Grouping is native**: `Rows` sorts by key with the existing
  permutation and folds each run of equal keys into one group; a key
  given no rows is no key at all.
- **Patches** use the same `Rows` (removes as a packed key list). That is
  also what the HTTP resolver needs — the worker's sorted run of `(key,
  payload?, deleted)` — so one path serves replacement, patch, resolve
  and merge-join.
- **The only per-key Python objects are a per-key batch's**: a
  `dict[key, value]` of at most `batch_size` entries.

## 8. Errors

Solera ships four exception classes. Users subclass them to say how their
own errors behave:

```python
class Unprocessable(solera.Rejected): ...       # Brimstone's
class Throttled(solera.Transient): ...          # raise Throttled(retry_after=30, retry_for="2h")
class GraphAuthExpired(solera.Abort): ...

project = Project(..., errors={httpx.TimeoutException: Transient, msal.AuthError: Abort})
```

`errors=` classifies exceptions that users cannot subclass; the first
matching entry in method resolution order wins.

`Transient(message, *, retry_after=None, retry_for=None)`: `retry_after`
is the earliest next try (seconds or a duration string), `retry_for` how
long the key keeps retrying, counted from its first failure, before it
becomes failed. A subclass sets its default as a class attribute; the
base default is 24 h:

```python
class Throttled(solera.Transient):
    retry_for = "2h"
```

| Raised in the per-key call | Means | The key becomes | Retried automatically |
|---|---|---|---|
| `Rejected` | the input is bad, and that is expected: an empty file, a template | rejected; keeps its previous output | when its input revision changes |
| `Failed`, **and any unclassified exception** | unexpected: a bug, a format nobody handles | failed; keeps its previous output | when its input revision changes, and once per new deploy (§13) |
| `Transient` | will probably work later: throttling, timeouts | retrying | with backoff, 1 min doubling to 6 h, honouring `retry_after`; after `retry_for` (default 24 h), failed |
| `Abort` | the attempt itself is broken: credentials, the database | unchanged | the whole attempt, per `retries=`; nothing commits |

Every class can also be retried on demand: `solera retry icp --failed`
(`--rejected`, `--all`, `--partition`), or a button in the asset's Keys
view. A `version=` bump reprocesses every key regardless.

Rejected and failed differ in more than colour: a failed key gets another
try when the code changes, because the bug may be fixed; a rejected key
does not, because the file is the problem. Failed is red and alertable;
rejected is expected noise. Every automatic retry is bounded — none loops.

**Outside the per-key call** — loading the batch, writing to a store — an
exception fails the attempt. On a non-per-key incremental asset the classes
apply to the attempt: `Rejected` fails the task without retries,
`Transient` is retried after `retry_after` or the backoff, `Failed` and
`Abort` follow `retries=`.

**Stale** means a key's output does not reflect its current input
revision. That has two causes: an upstream change not yet processed and
a failure. The first is
transient and shows as the input's lag; the second is what the failure
index records, with a reason:

| `a.csv` | Outcome | The table holds | State |
|---|---|---|---|
| ctag 7 | ok | ctag 7's 42 rows | current |
| ctag 8 | rejected — a half-edited save | still ctag 7's 42 rows | stale |
| ctag 9 | ok | ctag 9's rows | current |

Keeping the previous rows is deliberate: a bad save should not delete
data, and the stale mark makes it visible.

**Runs stay `succeeded`** with per-key counts on the attempt
(`{ok: 3, rejected: 1, failed: 1, removed: 1}`). Failing belongs to a key,
not to a run: once a later run fixes `c`, the earlier run should not stay
red.

## 9. Key outcomes

Every key of a per-key asset's partition has a **latest outcome**: what
its newest call came to, or what the input's observation record says of
it (`observed-set.md`). Only outcomes other than `ok` are stored; the rest
are derived, so that 1M keys processed ok cost nothing to remember:

| Outcome | From |
|---|---|
| `rejected`, `failed`, `retrying`, `canceled`, `timed_out` | stored: the key's entry in the outcome index (below) |
| `ok` | the record holds the key: processed, at the version it holds (null where upstream has replaced that version since: the index keeps no older versions) |
| `unmatched` | upstream holds the key, and the input's patterns leave it out |
| `removed` | upstream had the key at its index's cut (its first commit where nothing is cut), lacks it now, and the record no longer holds it |
| none (null) | never processed — or removed before the cut, or added and removed again since |

Each key also says whether the input owes it (`owed`): `a.csv`, processed
ok at v5 with upstream now at v6, is `ok`, owed. The cut follows the
oldest reader; T39 keeps it back to the oldest retained run (D180), and
with it each removal and each processed version for as long as its run.

`GET /assets/{name}/outcomes` serves them (`Engine.latest_outcomes`):
`?key=` one key's, a row per partition; else a page in partition and key
order, `?outcome=` keeping those (repeatable), `after=` the previous
page's `next`. Filtered to stored outcomes alone, a page reads only the
outcome index; any other walks every key upstream holds or removed since
its cut. A row is `{partition, key, outcome, version, owed}`, a stored one
with its `tries`, `since`, `last`, `next_at`, `until`, `message` and
`eligible`. Each partition's retry state comes with it, its
`stored_counts` counting stored outcomes alone — never ok, removed or
unmatched. `GET /assets/{name}/outcomes/history` is the log (§10).

A key that did not succeed must be remembered until it does, and a
systemic failure — a bug that throws on every file of a 1M-key full
run — must not put 1M entries into engine state or the checkpoint.
So the stored outcomes are not a map in state: they are a key index, the
**outcome index**, per per-key asset and partition, in the format and machinery of every other index
(`object-store-state.md` §6), under `keys/@{asset}/{partition}/`.

**This section is authoritative** for the stored outcome, the transition
table, the eligibility predicate, the retry-pass state and forced-request
identity. `resolved-commits.md` and `lifecycle.md` refer here, and the
SDK holds one implementation that the engine and the worker call — the
engine's start reads run the worker's own code.

**An entry** is `key → payload`, the entry's payload (`key-index-format.md`)
packing what a retry needs:

```
outcome u8 · tries varint · deploy varint · forced varint · since varint · last varint · next_at varint
       · until varint · upstream varint · message (len, ≤ 200 bytes)
```

| Field | |
|---|---|
| `outcome` | rejected, failed, retrying, canceled, timed out (these two are interrupted keys, §5) |
| `tries` | calls at this `upstream`; a varint, since a record can outlive any fixed width |
| `deploy` | the deploy number (§13) the last try ran under, copied from the spec |
| `forced` | the event counter of the latest forced request the last try ran under (below), copied from the spec; 0 if none |
| `since` | first failure at this `upstream` |
| `last` | time of the last try: display only |
| `next_at` | when a retrying or timed-out key is due: scheduling only |
| `until` | when a retrying key turns failed: `since + retry_for` |
| `upstream` | the generation of the upstream key that failed: its version |
| `message` | class and message of the last error |

A key that succeeds, is removed upstream, or leaves the input's patterns
gets a tombstone. The message lives with the entry, so retention of the
history (§10) never orphans a failing key's explanation; a systemic
failure repeats one message, which block compression absorbs.

The stored outcomes belong to one life of the input. A **start-over** —
a full run's first batch, after a definition change, an upstream reset
or `mode="full"` — starts them over: the batch reads no prior record,
and its commit replaces the index (a new life; the old files go to
garbage) and the record's counts, bounds and retry pass with its own. A
**reset of the input** (its upstream moved, removed or replaced) drops
them at the deploy: they failed against keys that are no longer the
input's. A batch fails only keys it hands the asset; a removal or a
cleanup's drop is never a failure, and a key failing at its current
version is failing, not stale.

**Who writes it: the worker, resolved locally.** Failure deltas never go
to the HTTP resolver. A batch touches at most `batch_size` keys of the
stored outcomes, and the worker needs their *prior records*, not just
whether they changed: tries, `since` and `until` carry over. So it does
exact point lookups of the touched keys in the pinned stored outcomes (a
small index is read whole; a large one costs at most a block per touched
key, answered at `start` when the engine holds the index warm), applies
the transitions below, and uploads the delta next to its output deltas.
It is engine metadata, not store data: it is not one of the fence's
intents, and an attempt that never commits leaves it as garbage.

| Prior → outcome | New record |
|---|---|
| none → ok | nothing |
| any → ok, removed, or unmatched | tombstone |
| none, or a record at another `upstream` → not ok | a fresh record: `tries = 1`, `since = last = now` |
| retrying → `Transient` again | `tries + 1`, `since` and `until` kept, `next_at` by backoff or `retry_after`; failed once `now ≥ until` |
| failed or rejected → the same class again | `tries + 1`, `last` updated |
| any → interrupted by a cancel | `canceled`, `tries` unchanged, no `next_at` |
| any → interrupted by a timeout | `timed out`, `tries + 1`, `next_at` by backoff; `failed` once `tries` passes `retries=` |
| any → another class | the new class, `tries + 1`, `since` kept; `until` set when it becomes retrying |

Every record a try writes takes `deploy` and `forced` from the batch's
spec — engine-assigned event counters, never the worker's clock — so whether a
key has had its deploy retry or its forced retry is decided causally.
`last`, `next_at` and `until` are worker times; a skewed clock shifts when
a key is retried, never whether it is.

**Counts move by explicit transitions.** Changing an entry from failed to
retrying adds and removes no key, so the index's own key count says
nothing about outcomes. The worker's result carries, per outcome, the
change its transitions made (`{failed: −1, retrying: +1}`); the engine
applies them in the same commit as the output deltas, the outcome delta
and what the input processed, so a batch's outputs, observations and failures land
together, and the counts are exact because every prior was read exactly.
Scheduling never depends on the index's approximate cardinality.

**What state holds** per asset and partition — constant size, whatever the
failure count:

```
Failures  index: KeyIndex
          counts: {rejected, failed, retrying, canceled, timed_out}   exact (transitions)
          due_min                                                 ≤ every retrying or timed-out next_at
          deploy_min                                              ≤ every failed entry's deploy
          forced: {class: event counter}                          latest forced request per class
```

**One eligibility predicate**, in the SDK, used by the engine to decide
that a partition has retries and by the worker to select them:

```python
def eligible(entry, now, deploy, forced) -> bool:
    return (
        (entry.outcome in (RETRYING, TIMED_OUT) and entry.next_at <= now)
        or (entry.outcome == FAILED and entry.deploy < deploy)                # one try per deploy
        or entry.forced < forced.get(entry.outcome, 0)                        # an operator's retry
    )
```

**Forced requests are event counters, not times.** `solera retry icp --failed`
(or `--rejected`, `--canceled`, `--all`) is journaled as an event; its
event counter is the request's identity, and `forced[class]` keeps the
latest event counter per class — constant size, and a request for one class
never cancels a pending one for another. A pass runs under the forced
event counters as they were when it started (`forced_at`, their maximum), and
every record it writes carries `forced = forced_at`. A key has satisfied
a request exactly when its record's `forced` is at least that request's
event counter.

Each clause retires itself: a retried key's `next_at` moves on, its
`deploy` becomes the pass's, its `forced` the pass's `forced_at`. None loops.
A `canceled` key matches no clause but the forced one: only a request, or
a new change of the key, brings it back.

**Minima are conservative, and exact at pass completion.** `due_min` and
`deploy_min` are lower bounds. Every commit — change batch or retry batch —
lowers them from the records it wrote (`min(due_min, next_at)` over
retrying and timed-out records, `min(deploy_min, deploy)` over failed ones),
which is O(batch). Removing the record that held a minimum leaves the bound
too low: a partition may start a retry pass that finds nothing, which is safe.
Nothing rescans the index per commit. Exact values come from the retry
pass, which accumulates them as it walks (below), and replace the bounds
when it completes. A coalesced recomputation from the engine cache is a
later optimization, not v1.

**When retries come due.** A per-key asset normally runs when its upstream
changes. A retrying key needs its own clock, or a quiet afternoon would
never retry it:

```
10:00  c raises Throttled(retry_after=60)       → c retrying, next_at 10:01; due_min = 10:01
10:01  no new events; icp(site=oakland) has due_min ≤ now
       → the engine starts a run of that asset and partition with a retry batch [c]
       → c ok → tombstone; the pass completes, due_min = its due_acc (none)
```

A partition has retries when `due_min ≤ now`, `deploy_min < deploy`, or a
forced request is newer than the `forced_at` of the last completed pass. Only automated
assets are started by the clock; an asset run by hand picks up due keys
on its next run.

**Every eligible key is retried**; the only question is pacing. Retries
form **batches of their own**, up to `batch_size` keys, in a **retry pass**:
a walk over the stored outcomes in key order, with its place in the
partition's record:

```
retry: {pass: 7, deploy: 12, forced_at: 4031, after: "ICP/Results/run-17.csv",
        due_acc: 10:42, deploy_acc: 11}
```

| Field | |
|---|---|
| `pass`, `deploy`, `forced_at` | the pass's identity: its number and the predicate inputs it runs under |
| `after` | the last key the pass has walked |
| `due_acc`, `deploy_acc` | minima over the **resulting records** of every key at or before `after`: `next_at` over retrying and timed-out records, `deploy` over failed ones |

- **Each retry batch** walks the index from `after` until it has
  `batch_size` eligible keys or reaches the end. Its commit — atomic with
  the outputs, outcome delta and observations — advances `after` and folds
  into the accumulators every record in the walked range *as it is after
  the batch's transitions*, eligible or not. The worker computes that from
  what it read, whether the store or the engine's start reply answered.
- **Each change batch** commits records too; the engine folds the ones at
  or before `after` into the accumulators (records past `after` will be
  walked). A change can only lower an accumulator or leave a stale
  lower value behind — conservative either way.
- **A restart** — `deploy` or `forced_at` changes mid-pass, from a deploy
  or a new `solera retry` — starts a new pass from the first key, with
  empty accumulators, so no key before `after` is skipped. The global
  bounds stay as they were until a pass completes.
- **Completion** is the batch that reaches the end of the index: `due_min`
  and `deploy_min` become `due_acc` and `deploy_acc`, folded with that
  batch's own records, in the same commit. If anything is still eligible —
  it became due behind the walk — the next pass starts.
- `.spec` pins the stored outcomes, and the worker reads it a batch at a time, with
  the same predicate; when the engine holds the index warm, that walk is
  answered with its `start` reply (`resolved-commits.md` §7).

When both retries and new changes are pending, the partition **alternates**: a
retry batch, then a change batch — the partition's record says which kind went
last. Neither starves and there is no fraction to tune: a retry storm of
1M keys failing after a deploy halves the pace of new files instead of
stopping them. When only one kind is pending, every batch is that kind.

A retry-eligible key whose upstream has changed since it failed is skipped
by the retry batch — the worker compares the record's `upstream` with the
key's generation upstream — and arrives with its change instead, so it
is processed once, at its new generation.

**Bounds.** State is constant per partition. A systemic failure of 1M keys is a
1M-entry index on the object store, merged like any other. Each batch
does O(`batch_size`) lookups and O(`batch_size`) bound updates; nothing
rescans the index per commit. Its recovery — a deploy that fixes the bug,
or `solera retry --failed` — is a pass in batches on workers, off the engine's
scheduling path.

## 10. History and the Keys view

`key_outcomes` is a new history table, one row per key an attempt
processed:

| Column | |
|---|---|
| `run`, `attempt` | `attempt` holds `attempts.id`, as `commits.attempt` and `lineage.attempt` do |
| `asset`, `partition`, `key` | |
| `generation` | the upstream key's generation it processed: its version |
| `outcome` | `ok`, `removed`, `unmatched`, `rejected`, `failed`, `retrying`, `canceled`, `timed_out` |
| `error` | class and message |
| `duration` | seconds in the call |
| `at` | |

The rows travel in the attempt's sealed result (at most `batch_size` of
them), and stay there: the commit journals one keyless row standing for
them, which the history reads from the result as it writes the rows out or
a query reads them (`History._attempt_outcomes`), never 10,000 rows per
commit through the journal and the checkpoint. They are filed by `run`, so
retention drops them with their run; the stored outcomes are state and never
expires. The table counts no rows: how many rows a key produced is the
store's knowledge.

Live, over the HTTP channel: a started/finished event per key, so the
console shows a batch's progress, and `ctx.log` inside the call tags each
line with the key. The final log keeps the tags.

The asset's **Keys** view lists the stored outcomes (rejected, failed,
retrying, with messages and due times) and searches `key_outcomes`.
`solera explain icp "ICP/Results/run-17.csv"` answers the most common
question — why is my file not in the table:

```
ok, from ctag 9 at 10:31 (run 01J9…)
rejected at ctag 7: header row 2 has no "Sample ID"
excluded by "archive" (**/archive/**)
not matched: outside include "ICP/Results/**/*.csv"
```

Exclusions are explained from the manifest's patterns at the time of the
question, not stored per key.

## 11. Key patterns on inputs

```python
Incremental("sharepoint_files", include="ICP/Results/**/*.csv", exclude={"archive": "**/archive/**"}, each=True)
Incremental("sharepoint_files", include=["XRF/**/*.csv", "XRF Data/**/*.csv"])
```

Globs over key strings — `**` crosses `/`, `*` does not — or
`Regex("…")`, in the dialect of Rust's `regex` crate (not Python's `re`),
matched against the whole key: matching is linear in the key, so lookaround
and backreferences are not supported and `Regex(…)` refuses them when the
input is declared. `include` is a pattern or a list; `exclude` a dict of named
patterns (named, so `explain` can say which rule) or a list. They apply to
per-key and plain incremental inputs alike, and compile to one native matcher shared
by engine and worker.

**The engine filters.** It evaluates the patterns when it plans each
batch (`observed-set.md`): batches hold only keys the patterns take, and a
partition that owes nothing under them is not run.

**A pattern change is an input change, not a reset.** It stores nothing;
the next run owes the difference in membership, classed once under the
new patterns against what the partition processed:

| Key, held / taken now | Owed |
|---|---|
| held, no longer taken (a new `exclude`) | removed: its rows go, its failure entry too |
| not held, taken now (a widened `include`) | added |
| held and still taken, or neither | nothing (unless it changed upstream) |

Adding an `archive` exclusion removes the archived keys and processes
nothing else; a deletion upstream of a now-excluded key that was held is
still a removal. Patterns are not part of the definition; a change makes
the partition stale for "input changed" (`behaviors.md` CHG-4 to CHG-8).

**Matching is by key segments, not substrings.** Monolith's
`"old" in name.lower()` (`icp.py:83`) drops `Gold_ore.csv` and
`latest.csv`; `**/*old*` would too. Brimstone's helpers should compile
word rules to segment-anchored patterns (`**/old/**`, `**/old *`,
`**/* old.*`).

## 12. Observable sources

A `Source` is an output with no producer, advanced from outside
through the commit API. An **observable source** adds `observe()`, which
Solera calls on a schedule and commits like a commit-API call. It is sugar
for a **sensor** (`lifecycle.md` §11): `Source(name, observe=Every(300))`
declares a sensor `{name}.observe` whose body calls `observe()` and returns
a `Commit` to its own source.

```python
class DatasmartTable(Source):
    """A table another system writes; Solera watches its version."""
    def __init__(self, name):
        super().__init__(name, store="postgres", schema="datasmart", observe=Every(300))

    def observe(self, ctx, db: Datasmart) -> str:                     # unkeyed: a version
        return db.scalar(f"SELECT max(updated_at)::text FROM datasmart.{self.name}")


class Landing(Source):
    def observe(self, ctx, s3: S3Client):                              # keyed: the full map
        return {o.key: o.etag for o in s3.list(self.handle["bucket"], self.handle["prefix"])}


class Feed(Source):
    def observe(self, ctx, api: FeedClient) -> Observed:              # keyed, big: a cursor
        page = api.changes(since=ctx.cursor)
        return Observed(upsert=page.upserts, remove=page.removes, cursor=page.token)
```

| `observe()` returns | The sensor's `Tick` |
|---|---|
| `str` | `Commit(name, version=…)` |
| `dict[str, str]`, or Arrow data with key and version columns | `Commit(name, keys=…)`: the full map, each key at its version |
| `Observed(upsert, remove, cursor)` | `Commit(name, upsert=…, remove=…)` and `cursor=` |
| `None` | nothing |

Subclasses share one `observe` across a family of sources; a `@source`
decorator is sugar for one-offs. A sensor that does more than advance its
own source — commits to several sources, requests runs — is written with
`@sensor` directly; `observe()` covers the common case.

**Where it runs.** In a **sensor worker**: a long-lived process with the
project loaded, so a tick costs a function call, not a process start and
an import. By default the engine keeps one host subprocess beside it;
`observe=Every(300), executor=Pool("sensors")` runs the tick on a remote
host instead, for sources the engine's machine cannot reach. The engine
holds the clock and no user code: a host long-polls for due ticks, runs
the body, and posts the outcome. A tick is not an attempt — no `.spec`,
control file or run of its own.

**How a tick lands.** Observable sources follow the lifecycle's
source-head identity and snapshot contract for sensors (`lifecycle.md`
§11): the engine dispatches each tick with an opaque, monotonic identity
of the source's head — for unkeyed sources as for keyed ones, so a string
version committed by an API client in between is caught too — plus, when
the host may resolve a big map, the pinned index manifest, whose reader
pin lasts until the tick ends. `observe()` declares its one commit target,
its own source, so the dispatcher knows which head to send. The posted
outcome is applied in one step, through the commit API's own checks:

- **Head-checked.** If the source's head identity moved since dispatch —
  an API client, another sensor — the tick is refused and the next one
  observes again. A stale full map must never undo a newer commit.
- **"Unchanged" means nothing durable changed**: no new version, no key
  change, **and no new cursor**. A cursored feed often returns an empty
  page with a newer token; saving that token is what moves the feed on.

| Tick | Records | Wakes consumers |
|---|---|---|
| changed (version or keys) | the source commit, and the cursor if it moved, in one journal record | yes |
| cursor only | `SensorAdvanced {sensor, cursor}`: no delta, no new version | no |
| unchanged | nothing | no |
| raised | nothing; the cursor stays; a `failed` tick row | no |

**Key maps.** A full map up to `sensor_map_max` (1M keys) is posted as a
sorted run and resolved by the engine in-process against the source's
index, as API commits are. A bigger one is resolved **on the host** — the
streaming merge-join against the pinned manifest the tick carries — which
uploads the delta file and posts a reference; the engine installs it only
if the head identity is unchanged. A refused or repeated post and its file
follow the lifecycle's retry-safe sensor rules. Past a few million
keys, use a cursor and `Observed(upsert, remove)`: comparing a 10M-key map
every five minutes is a full replacement every five minutes.

**What it costs.** An unchanged tick is a long-poll answer, a function
call on a warm host, an HTTP post, and a row in the `ticks` history table
(buffered, written with the next history flush, kept a day). No object
writes, no journal entry, no run. A tick that committed is recorded as a
source commit — a run with no tasks, as API commits are — and its tick row
is kept as long as that run. After an engine restart no tick is in
flight; each sensor is due again at its next interval, from its durable
cursor.

This is the pattern elsewhere: Dagster evaluates sensors in a code server
and keeps ticks out of runs, Airflow's triggerer runs cheap checks in one
long-lived process, Temporal polls inside long activities.

## 13. Deploy from a build identity

The deploy was a digest of the manifest, which included a `code_hash`
per asset: a hash of the asset's whole source file. That was both noisy
and blind — a cosmetic edit in `icp.py` made a new deploy, a real fix in a
helper `parsers.py` did not, so `OnDeploy()` missed helper-only deploys.
Nothing invalidates on it; invalidation is the explicit `version=` and the
definition.

So the manifest has no `code_hash`; the deploy is `H(manifest, build)`,
where `build` identifies the code exactly:

- `SOLERA_BUILD` when set — an immutable identifier from CI or the image
  (a commit SHA of a clean checkout, an image digest);
- otherwise a content hash of the code the project runs: the source of
  every module under the project's directory that its own objects reach
  — the module that builds it, its assets', sources', sensors' and stores'
  modules, and every module their globals name, transitively. A note, a
  test, data or state beside the project changes nothing, so editing them
  while `solera serve` runs never fails its attempts; an edit to the
  project's code does, committed or not.

A git commit with a dirty flag is not an identity: edit a helper without
committing, deploy, fix it again, deploy — both builds are "abc123,
dirty", and the stored outcomes never get their retry under the fix. The
commit is recorded for display only. The engine numbers deploys as it serves them — the
**deploy number** — which the stored outcomes use to give a failed key one try per
deploy without rewriting any entry: a failed key is due when its `deploy`
is below the current one.

## 14. Conventions for users (Brimstone's, not Solera's)

- **Per-key functions are pure: one file → its rows.** Logic across files
  moves downstream: `xrf_incremental`'s `drop_duplicates` only dedupes
  files that land in the same batch. So do joins with slowly changing
  tables: `bet` takes `sample_id_crosswalk` as a whole input, so each
  crosswalk change would reprocess every BET file. `bet_raw` per file, then
  a SQL asset joins the crosswalk, recomputed in Postgres in seconds.
- **`SharePointFiles(site, folder, suffix, exclude=Exclude(folders=…, words=…))`**
  is a helper that returns a per-key with compiled patterns (§11).
- **`class Unprocessable(solera.Rejected)`**, raised for files that are
  bad on purpose.
- **Sample tracing** is a downstream asset Brimstone builds from output
  metadata: `Output(…, meta={"samples": {"original": "original_sample_id",
  "normalized": "sample_id"}})` (a new free-form `meta=` on `Output`,
  mirroring `In(meta=)`), and a factory that finds every such output and
  builds one `Incremental` asset maintaining `trace.ticks`. Solera
  sees only metadata.

## 15. Open questions

1. When a few keys at a time come due while new changes keep arriving,
   alternation runs small retry attempts between full change batches. Each
   costs a whole attempt; acceptable as is, or should a retry batch wait
   until it is full or its oldest key has waited long enough?

## 16. As built

Where the implementation (`solera/errors.py`, `solera/build.py`,
`solera/key_outcomes.py`, `solera_worker/each.py`, the engine's `_each_plan` and
`_each_commit`) departs from or adds to the text above:

- **The value of a key** is what the upstream store hands out for it under
  `dict[str, T]`: for a rows upstream, its group — `file: list[dict]`, one
  row for a file inventory; for `keyed=True`, its value.
- **An output a call omits, or returns as `None`,** is not changed for
  that key (decision D7): its previous content stays. Removing the key from
  an output is explicit, `Patch(None, remove=[ctx.key])`; a `Patch` that
  writes rows or removes another key fails the call. `[]` is an empty
  group: a live key.
- **An output with nothing to write is left out of the commit;** an per-key incremental
  batch whose keys all failed makes no head yet, and a per-key asset skips
  without heads when nothing is pending.
- **Transient errors at the attempt level** count `retry_for` from the
  task's first transient failure (`transient_since` on the task), past
  `retries=`.
- **A change batch that leaves keys due at once** continues its run with a
  retry batch; a completed retry pass never continues its run by itself, so
  `retry_after=0` costs one retry per run, not a loop.
- **A full run** (after a reset, or `mode="full"`) defers retries until it
  completes: it reprocesses every key anyway.
- **A retry batch walks at most 100 × `batch_size` records** before it ends,
  so a long stretch of keys that are not due spans several batches.
- **Retry and change batches alike** are answered at `start` when the
  engine holds their indexes warm (`resolved-commits.md` §7), else the
  worker reads them from the store. Transitions read priors with an
  exact `get` of the touched keys, and the outcome delta is resolved locally
  (`KeyIndex.resolve(exact=True)`).
- **Record times are the worker's clock**; eligibility compares them with
  the engine's `now` in the spec. Skew moves when a key retries, never
  whether (§9).
- **Forced retries**: `solera keys retry ASSET [--failed|--rejected|
  --canceled|--retrying|--timed-out|--all] [--partition P]`, or
  `POST /api/projects/{p}/assets/{name}/keys:retry`, records
  `KeysRetryRequested` and submits a run for the partitions concerned at once;
  only partitions with a stored outcome take the request.
- **The retry clock** starts a run for a partition with keys due when the asset
  has any enabled automation and the partition is idle.
- **`explain`** is an API, not yet a CLI: `GET /assets/{name}/explain?key=&partition=`
  answers with a `verdict` (`ok`, `failing`, `excluded`, `not_matched`,
  `pending`, `removed`, `absent`) and its evidence — the key's stored
  outcome, its newest `key_outcomes` rows, the patterns the input delivers
  under and the rule that excluded it (`Engine.explain`). The Keys view
  reads `GET /assets/{name}/outcomes` and `GET /assets/{name}/outcomes/history`.
- **The build identity** hashes the modules the project runs, in a git work
  tree or not (data written next to a project never changes it).
- **PostgresStore** loads by key only the keys that have rows;
  `can_load(dict[str, T], Keys)` holds when `can_load(T, Keys)` does.
- **Patterns** (`solera/patterns.py`) are evaluated by Python's `re`, by
  the engine when it plans a batch, for default runs, `keys=` selections
  and retry batches alike (a due key the input no longer takes is
  `unmatched`). A full run always reaches its consumer: a plain producer
  gets one empty batch when it owes no key, and a per-key asset's held
  keys the input no longer has are owed removals (`behaviors.md` SEL-10,
  SEL-11).
- **A pattern change** stores nothing (§11); retries need no pin of their
  own: each retry batch reads the stored outcomes and the upstream as they
  are when it is planned.
- **After the v1 review** (thr_9ezn6cyar5):
  - Every key of a batch gets an outcome before the batch commits — a key a cancel reaches while it waits for a concurrency slot is
    interrupted like one in flight. Interrupted keys become canceled or
    timed out by the cancel record the result is sealed with, decided
    after the store writes; the result carries that record.
  - A full run of a per-key input keeps patch semantics: a key that
    fails keeps its last good output, and the keys it holds that the
    upstream no longer has are owed removals (`behaviors.md` SEL-10).
  - A `full` run's later attempts resume from its last committed batch
    instead of starting over (`behaviors.md` RUN-5).
  - A partition's stored outcome keeps the configuration it last ran under;
    the retry clock, `solera keys retry` and the API submit retries under
    it (`Engine.submit_retries`).
  - A forced request newer than the retry pass in progress, or than the
    last one done, makes the run that sees it continue with a retry pass.
  - `keys=` overrides are filtered by the input's patterns.
  - Renaming an asset (`aliases=`) moves its stored outcome and its
    `@asset` index.
  - The manifest records the error policy (`errors`: raised, class,
    `retry_for`), so changing it changes the deploy.
  - Deadlines are computed from the exact time, then rounded up; the
    backoff's exponent saturates.

## 17. Re-keyed outputs

A per-key asset's output may be keyed by something other than its input:
SharePoint's files arrive keyed by path, and the BET tables are keyed by
the file's id, which survives a move or a rename.

```python
@asset(
    inputs={"file": Incremental("analytical_data_files", include=EXPORTS, each=True)},  # keyed by path
    outputs=(Output("bet_params", store="postgres", key="file_id"),),                   # keyed by file id
)
async def bet_tables(ctx, file: list[dict], sharepoint):
    ...
    return rows  # every row carries its file_id
```

The function body is unchanged: its rows carry the output's key column,
and the store reads each row's key from it, as it does for any keyed write
(the per-key path stamps the input key only when the output is keyed by
it). Registration tells the two cases apart: the output's `key` column is
not the upstream's key column. An upstream declared `keyed=True` has no
key column, so a per-key asset over it is never re-keyed.

### The rules

One principle decides every case: **the outputs are always what a fresh
run over the current inputs would produce**, however the keys fell into
batches and whatever happened before.

1. **A call says which output keys it produced,** by returning them. The
   links record them per input key: `a → S1, S9`, `b → S9`.
2. **An output key's inputs are every input key that produced it:** the
   links read backwards, `S9 ← a, b`.
3. **An output key is computed from all its inputs together.** With one
   input, that input's own call is the computation: no extra call. With
   several, one more call is given all of them (`{a: …, b: …}`), and only
   that output key is taken from it; `a`'s own rows for `S9` are not used.
4. **A changed input key is called again,** then every output key it
   produced before or produces now is computed from its current inputs.
5. **A deleted input key is not called.** Each output key it produced is
   computed from its remaining inputs (`S9 ← a, b`, `b` deleted: `S9`
   from `a` alone), or removed if none remain, with no call.

What a call returns follows §5: an output the call does not return, or
returns as `None`, is not changed by it.

### A batch keeps the partition consistent

The partition holds one version of each input key (its progress), and
**every output key it stores was computed from exactly those versions of
its inputs.** A batch keeps this true by construction, whatever its keys:

- **An owed input joins the batch.** `S9 ← a, b`; `a` changes; `b` is not
  in the batch, but upstream holds it at 6 while the partition holds it
  at 5. Computing `S9` from `a` and `b` at 6 would leave the partition
  saying 5 for `b`: if `b` then went back to 5 upstream, nothing would be
  owed and `S9` would keep data of a version that no longer exists. So `b`
  joins the batch: called alone too (round 1), its links and its version
  advance with the batch, and what it touches is computed in turn. And so
  on, until no owed input is reached; usually that is zero or one more
  round. A deleted input joins as a deletion.
- **Every other input is read where the partition holds it.** An input
  outside the batch that is not owed is read at upstream's head, which is
  the version the partition holds: `S9` is computed from it, and it stays
  as it is.
- **An input read outside the plan is read at the version the engine
  named, or not at all.** Upstream may move it after the batch planned: the
  engine named `b` at 5, and the source serves it at 6. Computing `S9` from
  6 would leave the partition saying 5, so `b` is held back, and with it
  the group that reads it: they stay owed, nothing of theirs changes. This
  holds for a key pulled in and for one round 2 reads where it stands, as
  it does for the batch's own keys loaded otherwise than planned. What was
  read goes in the batch's load report: a source's log records `b` at 6
  (SRC-12), so the next batch pulls `b` in at 6. An output read in place
  (a table) has no such report: the batch asks the engine, as for its own
  keys, and a version or an absence that neither the output's log nor a
  live attempt explains is an anomaly (ENG-17), held back with its group.
- **An input read outside the plan and found absent is a deletion for
  that batch alone.** `S9 ← a, b`; `a` changes, and the source fails to
  serve `b` (a 404 during a sync), though its log still lists `b`. The
  batch takes `b` in as a deletion, as SRC-4 does a key of its plan served
  absent: `S9` is computed from `a` alone, and the partition records `b`
  as removed. The source's log is not told, so `b` is owed again, and the
  next run loads it and computes `S9` from both. No other consumer of the
  source notices. Should `b`'s group not commit, `b` stays as it was, with
  no record: nothing about `b` changed. The same holds for a key a key list
  or `all` takes as it is and the load finds absent.

A batch can so hold more keys than its batch size: a fresh run would
read them too. The engine says which inputs are owed (at the batch's
head, as it plans), and the batch's commit records the keys it pulled in
as its own: their versions, their outcomes, its history.

### Groups: a batch commits in groups, whole or not at all

The batch keys that share an output key they touch, through the links or
their calls' claims, are one **group**. `a` returns S1 and S9, `b`
returns S9, `c` returns S3: `{a, b}` is a group (S1, S9), `{c}` another
(S3). A group commits whole or not at all. When anything in it does not
succeed (a key's call fails, is interrupted or held, the call computing
one of its output keys fails, a parameter that takes one value is given
two inputs, or the store refuses one of its output keys), every key of
the group keeps its links and what it fed, and its outcome names the
cause: `b`'s own failure, and for `a`, `samples: output key 'S9' is
computed with b: <b's message>`, with `b`'s class and retry timing. The
others commit: `c` writes S3.

A key of a group that did not commit, whose record is not its own failure
(it is blocked by another key's, canceled, or one of two inputs
to a parameter that takes one), names the group's cause: the key whose own
failure it is, or else, for a computation that failed, a refusal or a
conflict among inputs outside the batch, the group's least key that keeps
a record (not one a key list or `all` took as it is, which keeps none). So
such a group is reachable from any of its keys: the batch that processes
one of them brings the others along, the cause its record names and every
key whose record names that cause (owed, each is pulled in as a claimant
is). Such a member, retried alone by a retry pass or changed upstream,
comes back with its group, never alone: `b/a.csv` deleted and `c/a.csv`
returning X fail together, so X keeps the old rows until `c/a.csv`
succeeds.

A key whose record is its own failure (its call failed, a computation of
its group failed, or the store refused one of its output keys) names
nothing: the stored links bring such keys together again once one of them
succeeds. `a` and `b` share S9; `a`'s call raises a transient error, `b`'s
is rejected. Each of `a`'s retries calls `a` alone: `b` failed on its own,
and waits for its input to change (KEY-3). When `a` succeeds, S9 is
computed from `a` and `b` as it stands.

A failure that names a cause never outlives or contradicts the cause's
own: `a`'s record says it failed because `b` did, with `b`'s message, so
whenever `b`'s record goes or changes, `a`'s goes with it, and `a` is owed
with no failure. `b` goes back to the version the partition holds (its
failure is moot, KEY-3), or succeeds at a new version, or fails again with
another message: each time, the batch that processes `b` brings `a` along,
and `a`'s outcome is what that batch makes of it. `b`'s record lists the
keys whose records name it, so reaching them is a lookup, not a scan of
the edge's failures. Where `a` is not brought along (it is not owed at the
batch's head), its record goes all the same, and it keeps what it held.

A store that writes a key's rows apart from the others (a table) writes
a group's output keys together (`WriteContext.groups`, stores.md): a
refused key leaves its whole group unwritten, so nothing written stays
for a group that failed. An asset of several outputs cannot write a
group across stores all or none, so a refusal fails its batch, as it does
for any per-key asset of several outputs.

A move, `run 12.csv` → `old/run 12.csv` in one upstream commit: the old
path is a removal and the new one an add. `old/run 12.csv` returns `01AB`,
so `01AB ← old/run 12.csv`, computed by that call; the old path no longer
produces anything. Downstream sees one update of `01AB`.

### Readers see a run whole

Batches commit in walk order, and a batch removes an output key whenever
its commit says so. So a run can leave its outputs, between two batches,
in a state no fresh run produces: `run 12.csv` → `old/run 12.csv`, the old
path first, one key a batch. The old path's batch removes `01AB` (its only
input is gone), and the new path's batch, the next one, writes it again.

Readers in Solera never see that gap. A producer with a re-keyed output
holds its readers for each of its runs, as any producer does during a full
run (STA-13): each commit is partial until the partition is whole again,
and a reader's batch reads no partial commit (its task waits, saying
`upstream incomplete`). The partition is whole again at the last batch of
a run whose commit leaves nothing owed (the batch asks the planner for one
page of owed keys, less the keys it ended): a plain, `all` or full run
walked to the end, or a key list that took the rest. A key held back, or
moved upstream behind the walk, is still owed, and readers wait for the
next run. Or, once no task of the partition is under way, nothing is owed
any more (upstream went back), which the engine's tick finds; a failing
key whose retry is due does not count, since a fresh run fails it too. The reader of `bet_params` then reads the run's two commits as one
difference: `01AB` held before and after, at another version, so one
update. A program that reads `bet_params`'s table directly, outside
Solera, can see `01AB` removed and written again across batches, as it
can during a full run of several batches.

With the new path first, nothing is removed even between batches: its
batch returns `01AB`, and the links say the old path fed it, so the batch
pulls the old path's deletion in and commits both together.

A run canceled, failed or paused midway leaves the outputs partial: its
readers wait, and an alarm names the outputs and a key the producer still
owes, until the partition is whole again. A new path whose own call fails
(rejected, say) returns no output key: `01AB` stays removed, as a fresh
run over the current inputs would leave it.

### Several inputs, one output

A call may be given several input keys only if the parameter takes them:
`dict[str, T]`, input key → value, and `ctx.key` is then unset. An asset
whose parameter takes one value fails the batch's input keys concerned
when two of them produce the same output key, with a message naming the
output key and its inputs. When both are outside the batch (a redeploy
took `dict` away, then the batch deletes a third input of their output
key), the batch keys of that output key's group fail with the same
message.

```python
@asset(
    inputs={"files": Incremental("analytical_data_files", include="**/Titration/**", each=True)},
    outputs=Output("titrations", store="postgres", key="sample_id"),
)
async def titrations(ctx, files: dict[str, list[dict]], sharepoint):
    by_sample = {}
    for path, [file] in files.items():
        stem = path.rsplit(".", 1)[0]
        by_sample.setdefault(stem.rsplit("/", 1)[1], {})[path.rsplit(".", 1)[1]] = file
    return [parse_titration(sample, parts, sharepoint) for sample, parts in by_sample.items()]
```

`run-17.csv` alone returns a row for `run-17` from what it has; so does
`run-17.pdf`. Both produce `run-17`, so `run-17` is computed by one call
given both files. When either changes, `run-17` is computed again from
both; when the PDF is deleted, from the CSV alone.

### What is stored

Three key indexes per partition, in the format of every key index
(`key-index-format.md`):

- **The output's index**, unchanged: one entry per output key (`01AB…`),
  its presence and the generation that last wrote it. Downstream reads
  only this.
- **The links**, a record the core keeps beside its outcome records
  (output id `\0l` + edge): one entry per input key the partition holds
  (a batch processed it, and it was not deleted since), sorted by input
  key, its value the output keys it feeds, one list per output (a list
  equal to the previous output's is one byte). A key that feeds only
  outputs keyed like the input has an empty entry: the links' keys are the
  input keys the partition holds, so an upstream's new life without the
  key removes its rows from those outputs too. For half the 182,576 paths
  feeding only such an output, the empty entries add 0.96 MB.
- **The inverse**, the links read backwards (output id `\0i` + edge), for
  the output keys two input keys or more feed: one entry each, keyed by
  the output's name, a NUL, then the output key, its value the input keys
  that feed it. An output key of one input has none: the links already
  say it, and most output keys have one (a file id has one path).

```
links    .../BET Data/2024/run 12.csv   [01AB3XK2Q…]
         .../BET Data/2024/run 13.csv   [01Q7PLM9F…]
         .../Titration/run-17.csv       [run-17]
         .../Titration/run-17.pdf       [run-17]
inverse  titrations\0 run-17            [.../Titration/run-17.csv, .../Titration/run-17.pdf]
```

Who feeds an output key a batch touches, in order:

1. its entry in the inverse, if it has one: two inputs or more;
2. else a batch key whose stored links name it: that key, its only input
   (the inverse would hold it otherwise);
3. else, if the output's index holds the key, the one input key the links
   name, found by one pass over the links for every such key of the round
   at once, a block of entries at a time and keeping only those asked;
4. else nobody: the key is new.

Case 3 is a move: `old/run 12.csv` returns `01AB`, which `run 12.csv`,
outside the batch, produced alone. A batch of new files meets case 4
(the index lacks their ids) and never reads the links whole.

A batch commits the output's delta, the links' delta, the inverse's and
what the input processed as one decision, so the records never disagree.
The inverse gets an entry when an output key gains a second input, and
loses it when the key falls back to one: the commit reads an output key's
inputs before from its entry, or with none, from the batch's keys that
named it and the owner the batch names for it (case 2 or 3), which it
checks against that key's links. A batch reads the records by point
lookups, for its own keys and the output keys they touch, and by the one
pass of case 3: nothing of the partition is held in memory, so a batch's
memory follows the batch, not the partition.

Sizes, on the 182,576 Analytical Data paths (`bench/rekey`): the links
take 5.4 MB (sorted by input key, neighbouring paths share their
folders), the inverse nothing (one path per file id), and the file-id
index itself 3.1 MB. The pass over those links takes 0.05 s. On a
synthetic many-to-many of 273,512 links (each sample fed by 1 to 5
consecutive paths), 3.1 MB of links and 6.2 MB of inverse for the 72,998
samples of two paths or more.

The links name only input keys a batch committed, so the partition holds
each of them. A claimant the links name that neither the partition nor
upstream holds is the engine's state contradicting itself: the batch
fails with an error naming the edge, the input key and the output key,
blaming none of its keys, rather than reading the claimant as deleted.

The links answer three questions:

| Question | Answered by |
|---|---|
| which output keys did `run 12.csv` produce (rules 4, 5) | a lookup in the links |
| which input keys does `run-17` need (rules 2, 3) | a lookup in the inverse (two inputs or more); else the batch's own keys, or one pass over the links where the output holds the key |
| which input keys does the partition hold | the links' keys: the planner reads them where it reads the asset's own output for an asset keyed like its input (`Value::Held`) |

An asset whose outputs are all keyed like its input keeps neither.

The links and the inverse live as long as the outputs they describe: an
upstream's new life closes the edge, but the outputs keep their rows, so
both stay, and the planner reads the links to remove what the new life
lacks. They go when the asset's outputs start over. A per-key output
whose key column changes starts over (a new life, as an output whose
commit axis changes): it is cleared and rebuilt by a full run, its links
and inverse with it, so its rows and the record of which input keys it
holds never come from two key columns. A per-key asset's outputs start
over together: when one does (a new key column, another store), so do the
others. `parse` writes `by_path`, keyed like its input, and `samples`,
re-keyed; `a` is deleted upstream, and before `parse` runs, `samples`
moves to another store. The links that said `by_path` holds `a` go with
`samples`'s life; were `by_path` kept, nothing would say it holds `a`, and
`a`'s row would stay for good. The same goes for an asset whose outputs are
all keyed like its input: what says which input keys it holds is its
first output.
