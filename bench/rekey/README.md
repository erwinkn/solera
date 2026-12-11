# Re-keyed outputs: what the links cost

`docs/per-key-processing.md` §17. Input: a TSV of `path<TAB>id`, one file
per line, sorted by path (a SharePoint listing; not in the repo).

```
uv run python bench/rekey/bench.py paths.tsv
```

On the 182,576 Analytical Data paths (path 101 B, id 34 B), 2026-12-08:

| Case | Entries | Size | Write | 1,000-key commit | Scan | 1,000-key lookup |
|---|---|---|---|---|---|---|
| output by path (today) | 182,576 | 1.73 MB | 0.06 s | 0.012 s | 0.05 s | 0.02 s |
| output by file id | 182,576 | 3.14 MB | 0.05 s | 0.008 s | 0.04 s | 0.06 s |
| links by path (as built) | 182,576 | 5.35 MB | 0.09 s | 0.019 s | 0.07 s | 0.03 s |
| inverse by file id (as built) | 0 | 0 MB | | | | |
| m2m: output by sample | 91,383 | 0.55 MB | 0.02 s | 0.003 s | 0.02 s | 0.02 s |
| m2m: links by path (as built) | 182,576 | 3.14 MB | 0.09 s | 0.017 s | 0.07 s | 0.03 s |
| m2m: inverse by sample (as built) | 72,998 | 6.18 MB | 0.06 s | 0.016 s | 0.04 s | 0.03 s |

The m2m case is synthetic: samples with random ids, each fed by 1 to 5
consecutive paths, 273,512 links. The core keeps both records: the links
sorted by path (neighbouring paths share their folders), and the inverse
keyed by output name, a NUL and the output key, its value the paths that
feed it (ids are random, so its values share nothing). A batch reads both
by point lookups, for its own keys.

## End to end

```
SOLERA_TEST_DATABASE_URL=… uv run python bench/rekey/e2e.py
```

`--variants same,control,rekeyed` adds `control`, re-keyed by a copy of the
path: links like `rekeyed`, object names like `same`.

A real engine (the contract tests' harness, inline worker): `files`, keyed
by path, and `parse`, a per-key asset with a trivial function writing one
row per file, keyed by path (today, no links) or by file id (links). Each
case runs in its own process. 177,480 of the 182,576 paths: a FileStore
names a key's object by the escaped key, and the 4,680 longest pass the
file system's 255 bytes (a FileStore limit of its own), so they are left
out on both stores. Apple M-series laptop, local Postgres 15, 2026-12-07.

| Store | Output | First run | Peak RSS | 1,000 changed | 1,000 moved | First run after a restart | Links read back |
|---|---|---|---|---|---|---|---|
| FileStore | by path (today) | 104.2 s | 397 MB | 0.62 s | 0.60 s | 0.08 s | |
| FileStore | by file id | 102.4 s | 579 MB | 0.54 s | 0.58 s | 0.23 s | 0.12 s |
| Postgres | by path (today) | 23.0 s | 447 MB | 0.18 s | 0.23 s | 0.07 s | |
| Postgres | by file id | 24.0 s | 584 MB | 0.23 s | 0.25 s | 0.22 s | 0.11 s |

Re-measured 2026-12-07 on the redesigned rules (the resolver in the core,
the links delta in the core's encoding): a re-keyed first run costs about
what an output keyed like its input does (FileStore within noise, Postgres
+5%; the first implementation was +12% and +33%). Most of that came from
reading each call's keys through the store's `prepare` (now read off
plain rows directly) and grouping every call's rows by output key (now
the taken calls' rows are joined, and the store reads each row's key).

Peak RSS is 140 to 180 MB higher. Per batch of 10,000 keys, the
resolver's maps and the decision handed to Python take about 25 MB, and
the engine keeps the inverse (by estimate, about 200 B a link); the allocator
does not hand freed batch memory back, so the peak grows by about 30 MB
a batch against 10 MB for an output keyed like its input.

Re-measured on the v4 design (2026-12-08: owed inputs pulled into the
batch, groups, the inverse stored beside the links and read by point
lookups, nothing of the partition held in memory), FileStore only, each
case twice:

| Keys | Output | First run | Peak RSS |
|---|---|---|---|
| 40,000 | by path | 22.3, 22.6 s | 263, 265 MB |
| 40,000 | by file id | 23.5, 23.8 s | 327, 330 MB (rekey-v3: 333) |
| 177,480 | by path | 102.3, 100.1 s | 410, 405 MB |
| 177,480 | by file id | 111.4, 112.3 s | 496, 508 MB (rekey-v3: 533) |

What the difference was (`rekey-v4-mem`, 2026-12-08): not the resolver
first. Each re-keyed batch's state sat in a reference cycle: the batch dict
held `Rekeyed` (`batch["state"]`), `Rekeyed` held the dict, and the worker's
links round closed over it too. Every batch's loaded values, outcome rows and
resolver stayed alive until a full garbage collection (about 60,000 objects
a batch of 10,000 keys), so peak RSS grew with each batch: that is what grew
with the partition. The rest was churn of small allocations per key per
batch, which the allocator keeps as fragmentation, and, for time, the inverse
read twice by each commit (its keys are random ids, so a read of 10,000 of
them touches every block of every layer, a cost that grows with the
partition).

| Where it went | Fix | Effect |
|---|---|---|
| Each batch kept alive by the cycle until a full GC | `Rekeyed` holds what it reads of the batch, never the dict; the round closes over the input's name | peak RSS, 40,000 keys: 322-328 -> 285 MB; 177,480: 496-508 -> 426-441 MB |
| Resolver: a map of maps of output keys with two lists each, rebuilt four times a batch; per key, the touched keys joining it to its group; the links delta as maps per key | one sorted list of slots naming batch keys by place, built once until round 1 or a pull changes it; joins found only for groups that fail; the delta encoded as decided | a batch of 10,000 keys alone: 61 -> 23 ms, ~17 -> ~9 MB of peak heap |
| Links commit: the delta and the record decoded into maps per key, two sets per moved output key | the delta read in place, keys in one buffer, moved pairs sorted in flat buffers | ~18 MB less allocated a batch |
| Round: the keys asked and their claimants copied into owned maps on both sides | the resolver's sorted pairs encoded once; claimants written from the inverse's own words | ~30,000 fewer allocations a round |
| The inverse read again by the patch build | `build_replacing`: a patch built from the versions its caller read | links_commit over a 177,480-key run: 0.96 -> 0.58 s |

Re-measured after (FileStore, 2026-12-08; the machine was shared, so runs
with other load are left out):

| Keys | Output | First run | Peak RSS |
|---|---|---|---|
| 40,000 | by path | 21.5, 21.6, 21.8, 21.7, 21.8, 21.2 s | 265, 269, 265, 264, 267, 269 MB |
| 40,000 | by copy of path (`control`) | 22.3, 22.1, 22.4 s | 281, 280, 280 MB |
| 40,000 | by file id | 22.6, 22.0, 22.9, 23.1, 23.3, 23.1 s | 275, 278, 277, 277, 277, 275 MB |
| 177,480 | by path | 101.4, 103.5, 104.0 s | 409, 398, 408 MB |
| 177,480 | by file id | 102.7, 104.0, 104.4 s | 419, 416, 421 MB |

Peak RSS is now 7 to 13 MB above an output keyed like its input at both
sizes. First-run time: +0.7% at 177,480 keys (means of three); +4.7% at
40,000 by file id, but +0.7% for `control`, which re-keys too (links, rounds,
groups) and writes the same object names as by path. The FileStore's object
writes are about 80% of a first run and cost by name: at 40,000 keys ids
write slower than paths, at 177,480 faster (the store phase summed over the
run: 83 s by id, 87 s by path). What the re-keyed path itself adds, summed
over the 177,480-key run: about 2 s in the batches (the round trip to the
engine 0.5 s, the resolver 0.4 s, the claims read per call) and 0.75 s in
the engine's commits (the links commit 0.58 s), about 2.7%; the round's and
the commit's reads of the inverse grow with the partition.

Re-measured after the review fixes of rekey-v5 (failures that name a cause
reached by a lookup, removals last, keys read outside the plan checked;
FileStore, 2026-12-09):

| Keys | Output | First run | Peak RSS | 1,000 changed | 1,000 moved |
|---|---|---|---|---|---|
| 40,000 | by path | 23.0, 21.8, 23.5 s | 266, 270, 269 MB | 0.55, 0.48, 0.58 s | 0.61, 0.59, 0.64 s |
| 40,000 | by file id | 23.4, 22.6, 24.3 s | 277, 276, 280 MB | 0.57, 0.53, 0.54 s | 0.59, 0.56, 0.57 s |
| 177,480 | by path | 101.8, 105.5 s | 412, 410 MB | 0.62, 0.63 s | 0.69, 0.62 s |
| 177,480 | by file id | 104.7, 109.5 s | 416, 420 MB | 0.62, 0.70 s | 0.63, 0.78 s |

Peak RSS is where it was (275-278 and 416-421 MB before). First runs moved
with the machine: by path moved as much as by file id.

The inverse holds only output keys of two inputs or more (rekey-v5): an
output key of one input is found from the batch's own keys, or, when the
output's index holds it (a move), by one pass over the links for every
such key of a round. Stored: no inverse for one path per file id (was
11.57 MB), 6.18 MB for the many-to-many (was 7.14 MB; its 72,998 samples
of two paths or more). The pass over the 182,576 real links, finding
1,000 owners or running to the end for a missing one: 53 ms
(`SOLERA_REKEY_PATHS=… cargo test --release -p solera-tracking --test
links the_pass -- --ignored --nocapture`). End to end (FileStore,
2026-12-09):

| Keys | Output | First run | Peak RSS | 1,000 changed | 1,000 moved |
|---|---|---|---|---|---|
| 40,000 | by path | 24.3, 23.1, 22.2 s | 269, 269, 264 MB | 0.63, 0.53, 0.49 s | 0.79, 0.63, 0.60 s |
| 40,000 | by file id | 23.3, 22.6, 22.5 s | 276, 272, 276 MB | 0.50, 0.58, 0.52 s | 0.62, 0.58, 0.56 s |
| 177,480 | by path | 107.5, 103.3 s | 408, 426 MB | 0.59, 0.60 s | 0.62, 0.61 s |
| 177,480 | by file id | 112.2, 107.6 s | 409, 417 MB | 0.58, 0.57 s | 0.70, 0.73 s |

Peak RSS and first runs as before, within the machine's spread (by path
moved by as much). 1,000 moved files at 177,480 keys take one pass each
round that meets them: about as before.

After the removal rule (rekey-v5: a run removes an output key only once
every input key of the run was processed; a group that would remove one
waits for the run's end; FileStore, 2026-12-10):

| Keys | Output | First run | Peak RSS | 1,000 changed | 1,000 moved |
|---|---|---|---|---|---|
| 40,000 | by path | 21.9, 21.7, 21.6 s | 259, 271, 261 MB | 0.52, 0.50, 0.51 s | 0.55, 0.58, 0.63 s |
| 40,000 | by file id | 22.3, 22.6, 22.9 s | 276, 276, 269 MB | 0.54, 0.52, 0.53 s | 0.55, 0.54, 0.55 s |
| 177,480 | by path | 105.0, 107.7 s | 409, 394 MB | 0.66, 0.63 s | 0.62, 0.59 s |
| 177,480 | by file id | 106.1, 110.1 s | 420, 414 MB | 0.56, 0.59 s | 0.57, 0.63 s |

A move holds nothing back (its add pulls the removal in), so the 1,000
moved files cost what they did.

After the review fixes of 2026-12-10 (deferred groups as records and a
second walk, failed groups reachable from any key, an entry in the links
for every key the partition holds; FileStore):

| Keys | Output | First run | Peak RSS | 1,000 changed | 1,000 moved |
|---|---|---|---|---|---|
| 40,000 | by path | 22.8, 22.6, 22.4 s | 261, 264, 267 MB | 0.54, 0.53, 0.54 s | 0.67, 0.64, 0.70 s |
| 40,000 | by file id | 23.6, 23.4, 23.2 s | 277, 273, 274 MB | 0.51, 0.54, 0.56 s | 0.56, 0.54, 0.53 s |
| 177,480 | by path | 105.4, 101.1 s | 410, 409 MB | 0.64, 0.60 s | 0.63, 0.62 s |
| 177,480 | by file id | 107.8, 106.9 s | 407, 403 MB | 0.64, 0.56 s | 0.60, 0.57 s |

A folder of N files deleted for good, ten a batch (the review's
scenario): the state directory grew 233, 473 and 946 KB for N = 100, 200
and 400, against 235, 553 and 1,433 KB when the run journaled a list of
what it deferred with every commit. Links with an empty entry for each
of the 91,288 paths (one in two) that feed only an output keyed like
them: 3.79 MB, against 2.83 MB without those entries.

After the removal rule gave way to holding readers (2026-12-10: no
deferred groups, no second walk; a producer with a re-keyed output holds
its readers until each of its runs completes, as a full run does,
STA-13; FileStore; `control` writes rows keyed by a copy of the path):

| Keys | Output | First run | Peak RSS | 1,000 changed | 1,000 moved |
|---|---|---|---|---|---|
| 40,000 | by path | 23.1, 23.7, 22.9 s | 262, 270, 267 MB | 0.52, 0.51, 0.51 s | 0.66, 0.60, 0.54 s |
| 40,000 | control | 22.6, 22.3, 22.5 s | 283, 291, 285 MB | 0.67, 0.53, 0.47 s | 0.62, 0.62, 0.57 s |
| 40,000 | by file id | 23.3, 22.8, 22.4 s | 275, 282, 269 MB | 0.55, 0.53, 0.53 s | 0.56, 0.52, 0.54 s |
| 177,480 | by path | 103.8, 103.5 s | 410, 411 MB | 0.64, 0.64 s | 0.67, 0.65 s |
| 177,480 | control | 104.7, 108.0 s | 415, 426 MB | 0.61, 0.62 s | 0.67, 0.72 s |
| 177,480 | by file id | 111.9, 111.0 s | 420, 408 MB | 0.58, 0.60 s | 0.61, 0.56 s |

The hold costs nothing measurable: it is a span per output per run in
the engine's state. A deleted folder now writes no record per file.

Readers released only once the partition is whole (2026-12-10, the
review of the hold; 177,480 keys, FileStore, three rounds, each round the
three outputs in turn):

| Output | First run | Peak RSS | 1,000 changed | 1,000 moved |
|---|---|---|---|---|
| by path | 109.3, 108.6, 107.7 s | 392, 397, 402 MB | 0.62, 0.64, 0.57 s | 0.64, 0.64, 0.63 s |
| control | 106.1, 105.2, 108.1 s | 415, 429, 408 MB | 0.60, 0.63, 0.64 s | 0.65, 0.69, 0.71 s |
| by file id | 112.2, 112.2, 106.6 s | 415, 415, 419 MB | 0.61, 0.60, 0.58 s | 0.59, 0.57, 0.57 s |

The re-keyed first run is within the spread of the others (106.6 to
112.2 s against 105.2 to 109.3 s), and was before the hold (106.1 to
112.2 s across earlier rounds). A first run is a walk from empty, which
held readers before this branch: the hold adds nothing to it.

The release decided by one page of owed keys at a walk's last batch
(2026-12-10; 177,480 keys, FileStore; the machine slower this hour, `by
path` first runs 112 and 120 s against 108 to 109 s earlier):

| Output | First run | 1,000 changed | 1,000 moved |
|---|---|---|---|
| by path | 112.5, 120.2 s | 0.63, 0.66 s | 0.65, 0.82 s |
| by file id | 115.7, 122.3, 125.9 s | 0.63, 0.79, 0.57 s | 0.70, 0.77, 0.57 s |

The owed page does not stand out of the spread at 1,000 moved files.
