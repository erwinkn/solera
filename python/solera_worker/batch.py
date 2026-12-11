"""A batch on the new tracking core (docs/tracking-design.md; build plan B5):
what a worker does differently when its spec says `"tracking": "core"`.

A keyed incremental input loads the keys its plan names: the plan's bytes
are in the spec, and `PlannedKeys` reads each input's keys, classes and
versions out of them as columns, which the batch keeps (Python and Rust
cross once per batch, never per key). A source served live may serve a key
at another version than planned, or not at all: the batch's classes follow
what it served, and each such key goes back in the result with the version
it was served at (`delivered[input]["loaded"]`), for the engine to record.

A keyed whole read names its objects from the output's layers in the change
index (`pages`).

A keyed output's write is stored as its store takes it, every key at the
attempt's generation, and the keys it changed go back to the engine, which
builds the commit (D207): in the result when small, else in one file beside
the attempt's control file (N13).

A log's rows are the core's to keep, in the output's layers of the change
index. A write is one commit: its rows, encoded a part at a time, written as
the layer the engine named, which goes back in the result for the engine to
install. A read is the rows of a range of commits, or of all of them. On a
store that writes in place (a table), the store keeps the rows, each stamped
with its commit, and the layer says only that the commit is.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import pickle
import tempfile
import time
from array import array
from base64 import b64decode, b64encode
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor

import obstore
from solera import errors, lifecycle
from solera._native import LinksResolver, PlannedKeys
from solera.change_index import shared
from solera.sdk import UNSET, Result
from solera.stores import KeyedWrite, Patch, StoreError, WriteError, encode, frames, key_text, prepare_for

CHANGES_INLINE = 64 << 10  # changed keys' bytes a result carries; past it, a file (N13)
CHANGES_CHUNK = 64 << 10  # keys encoded at a time


def on_core(spec: dict) -> bool:
    return spec.get("tracking") == "core"


def planned(spec: dict, pin: dict) -> PlannedKeys:
    """A keyed input's keys in this batch, with their classes and the
    versions they are planned at: none once its walk is done (no plan)."""

    if spec.get("plan") is None:
        return PlannedKeys()
    return PlannedKeys.decode(b64decode(spec["plan"]), int(pin["core"]))


class KeyVersions(Mapping):
    """A batch's `Keys.generations`: the keys it loads, each with the version
    it is planned at, in the plan's order. Read from the plan's columns when
    a store first asks, a whole column in one call: the keys alone (`iter`,
    `sorted()` for a source's loader), or the dict of their versions, for a
    store that looks keys up."""

    __slots__ = ("_planned", "_versions")

    def __init__(self, planned: PlannedKeys):
        self._planned, self._versions = planned, None

    def _dict(self) -> dict:
        if self._versions is None:
            self._versions = self._planned.versions()
        return self._versions

    def __getitem__(self, key):
        return self._dict()[key]

    def __contains__(self, key) -> bool:
        return key in self._dict()

    def get(self, key, default=None):
        return self._dict().get(key, default)

    def items(self):
        return self._dict().items()

    def values(self):
        return self._dict().values()

    def __repr__(self) -> str:
        return f"KeyVersions({len(self)} keys)"

    def __iter__(self):
        return iter(self._planned.load_keys())

    def __len__(self) -> int:
        return self._planned.loads()

    def sorted(self) -> list[str]:
        return self._planned.load_keys(sorted=True)


async def pages(pin: dict | None, size: int):
    """A keyed output's live keys at its head, each with its version, a page
    at a time: always one page at least."""

    if pin is None:
        yield {}
        return
    index, after = shared(pin["url"]), None
    while True:
        rows, after = await asyncio.to_thread(
            index.scan, pin["layers"], int(pin["head"]), after=after, limit=size
        )
        yield {row[0]: row[2] for row in rows}
        if after is None:
            return


async def prepare(o) -> None:
    """A keyed output's write, read once and given to its store whole: a
    replacement or a first write resets the content, a patch keeps every key
    it does not name."""

    if o.opaque:
        raise WriteError(f"{o.output.name}: opaque writes do not run on the new tracking core yet")
    o.prepared = await asyncio.to_thread(prepare_for, o.store, o.value, o.output)
    removes = frozenset() if o.replace else frozenset(o.prepared.removes)
    o.write = KeyedWrite(o.prepared, removes=removes, reset=o.replace, value=o.value)


def unchanged(o) -> bool:
    """A patch that names no key: nothing to store, and the head stands."""

    return not o.replace and len(o.prepared.rows) == 0 and not o.prepared.removes


async def changes(objects, spec: dict, name: str, o) -> dict:
    """The keys a stored write changed, as the engine builds its commit from
    them: `whole` for a replacement, and `changes` (base64) or, when too big
    for the result, `changes_path`, a file beside the attempt's control file.
    Encoded a chunk of keys at a time into a local file, so a write of any
    size is handed over in bounded memory."""

    entry = {"whole": o.replace}
    with tempfile.TemporaryFile() as f:
        size = await asyncio.to_thread(_encode, o, f)
        f.seek(0)
        if size <= CHANGES_INLINE:
            entry["changes"] = b64encode(f.read()).decode()
            return entry
        path = f"{lifecycle.base(spec['run']['id'], spec['attempt'])}changes-{name}"
        await obstore.put_async(objects, path, f)
    entry["changes_path"] = path
    return entry


async def links_entry(objects, spec: dict, param: str, delta: bytes, pulled: list) -> dict:
    """A re-keyed batch's links delta as its result carries it (§17):
    `delta` (base64), or `delta_path`, a file beside the attempt's control
    file, when too big for the result (N13); and `pulled`, the engine's word
    on each key it pulled in, a blob per round (base64)."""

    entry = {"pulled": [b64encode(b).decode() for b in pulled]}
    if len(delta) <= CHANGES_INLINE:
        return {**entry, "delta": b64encode(delta).decode()}
    path = f"{lifecycle.base(spec['run']['id'], spec['attempt'])}links-{param}"
    await obstore.put_async(objects, path, delta)
    return {**entry, "delta_path": path}


def _encode(o, f) -> int:
    """Writes the changes' transport form to `f`: its header, then the
    blocks of each `CHANGES_CHUNK` changes in key order, upserts and
    removals merged (a block stands alone, and keys ascend across chunks).
    Returns its size."""

    word = "" if o.output.is_dynamic_partitions else None
    for part in o.prepared.rows.changes(() if o.replace else o.prepared.removes, word, CHANGES_CHUNK):
        f.write(part)
    return f.tell()


async def hold(ask, param: str, loaded: list) -> list[str]:
    """The keys of `loaded`, which a table held otherwise than planned
    (`[key, version]`, None: absent), that the batch must not process. The
    engine knows: a key its producer committed again since the plan, or one
    a live attempt of its producer wrote, is processed as loaded; one a
    rebuild under way or a dead writer changed is held back, and stays owed.
    With no engine to ask, or none that answers, every one is held back: an
    engine out of reach costs a later batch, never a wrong one."""

    answer = await ask({param: loaded}) if ask is not None else None
    if answer is None:
        return sorted(key for key, _ in loaded)
    return sorted(answer.get(param) or ())


async def repair(o, context) -> None:
    """Delete what dead writers left in a keyed output's table (D196): the
    attempts whose versions `info["repairs"]` lists wrote, perhaps, and ended
    without a commit. The store says which keys the partition holds at those
    versions, after taking this attempt's version check, which locks every
    older writer out for good. A key the output's log lacks is deleted: no
    commit ever recorded it. A key the log has keeps its dead row until its
    producer writes it again; the log's version says it is not the row's."""

    held = await o.store.written_at(o.info["repairs"], o.prior, context)
    pin, lacking = o.info.get("core"), []
    for chunk in held:
        found = set()
        if pin is not None:
            rows, _ = await asyncio.to_thread(shared(pin["url"]).get, pin["layers"], int(pin["head"]), chunk)
            found = {row[0] for row in rows}
        lacking += [key for key in chunk if key not in found]
    if lacking:
        prepared = await asyncio.to_thread(prepare_for, o.store, Patch([], remove=lacking), o.output)
        await o.store.store(KeyedWrite(prepared, removes=frozenset(lacking)), o.prior, context)


# -- per-key assets --------------------------------------------------------------------


async def each(asset, project, ctx, args: dict, param: str, batch: dict, timeline, drain: asyncio.Event):
    """A per-key asset's batch (docs/per-key-processing.md §5): the asset is
    called once for each key of `batch["loaded"]` (key -> its upstream
    value), `batch["concurrency"]` at a time, with `ctx.key` and
    `ctx.generation` set for the call. What the calls return becomes one
    write per output, `Patch({key: value}, remove=[...])`: a key whose call
    returned None for an output keeps what it had there, one that returned
    `Patch(None, remove=[ctx.key])` loses its rows, and the keys upstream
    removed (`batch["removed"]`) lose theirs with no call.

    A key whose call raises is classified (`solera.errors`, KEY-3): it writes
    nothing and keeps what it had, and its outcome goes to the engine
    (`batch["outcomes"]`, `[key, kind, message, retry_after, retry_for]` in
    key order), which records it on the core. One bad key never blocks the
    others. `Abort` alone fails the whole attempt: no key starts after it,
    and it is raised once the calls in flight end.

    A cancel sets `drain` (KEY-9): no key starts after it and the calls in
    flight stop. The keys in flight and those never started are
    `batch["interrupted"]` (key -> seconds it ran): they write nothing and
    stay owed, while the finished keys are stored and commit. What they
    become is the cancel's to say (`interrupt`). Not drained, it is None."""

    if "rekeyed" in batch:
        batch["state"] = state = Rekeyed(asset, project, ctx, args, param, batch)
        timeline.add("computing")
        value = await state.run(drain)
        batch.update(state.ends)
        timeline.add("computed")
        return value
    loaded, versions = batch["loaded"], batch["versions"]
    decls = {o.name or asset.name: o for o in asset.outputs}
    signature = inspect.signature(asset.fn)
    at_once = max(1, min(int(batch["concurrency"]), len(loaded)))
    calls = Calls(asset, at_once)
    outputs, durations = {}, {}
    failed: dict[str, list] = {}  # key -> [kind, message, retry_after, retry_for]
    abort = calls.abort

    def split(key: str, value) -> dict:
        """One call's value per output: a bare value for a single output, or
        `Result(outputs=...)`."""

        if isinstance(value, Result):
            if value.cursor is not UNSET:
                raise errors.Failed("a per-key asset keeps no cursor: its input is its iteration")
            if unknown := set(value.outputs) - set(decls):
                raise errors.Failed(f"returned undeclared output {sorted(unknown)[0]!r}")
            values = dict(value.outputs)
        elif len(decls) == 1:
            values = {next(iter(decls)): value}
        else:
            raise errors.Failed("a multi-output per-key asset returns Result(outputs={...})")
        for name, v in values.items():
            if isinstance(v, Patch) and (v.rows or [str(k) for k in v.remove] != [key]):
                raise errors.Failed(
                    f"{name}: a per-key call removes its own key, Patch(None, remove=[ctx.key]), nothing else"
                )
        return values

    async def call(key: str) -> None:
        kwargs = {**args, param: loaded[key]}
        if "ctx" in signature.parameters:
            kwargs["ctx"] = ctx._for_key(key, versions.get(key))
        start = time.monotonic()
        try:
            outputs[key] = split(key, await calls.invoke(kwargs))
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if (found := calls.failure(error, project)) is None:
                return
            failed[key] = found
            ctx._for_key(key, versions.get(key)).log(found[1], "error")
        finally:
            durations[key] = time.monotonic() - start

    timeline.add("computing")
    try:
        await calls.run(list(loaded), call, drain)
    finally:
        calls.close()
    timeline.add("computed")
    if abort:
        raise abort[0]
    batch["interrupted"] = (
        {key: durations.get(key, 0.0) for key in loaded if key not in outputs and key not in failed}
        if drain.is_set()
        else None
    )
    groups = {name: {} for name in decls}
    removes = {name: set(batch["removed"]) for name in decls}
    for key, values in outputs.items():
        for name in decls:
            value = values.get(name)
            if isinstance(value, Patch):  # an explicit removal of this key
                removes[name].add(key)
            elif value is not None:  # None, or not returned: no change for this key
                groups[name][key] = value
    batch["outcomes"] = [[key, *failed[key]] for key in sorted(failed)]
    # Its keys, by outcome: a failing key by its class, which the engine's record makes a stored outcome.
    counts = {"ok": len(outputs), "removed": len(batch["removed"])}
    for kind, *_ in failed.values():
        counts[kind] = counts.get(kind, 0) + 1
    batch["keys"] = counts
    # One row per key, for the history: the version it ran at, how it ended, how long it took.
    rows = [
        {
            "key": key,
            "generation": versions.get(key),
            "outcome": "ok" if key in outputs else failed[key][0],
            "error": None if key in outputs else failed[key][1],
            "duration": round(durations.get(key, 0.0), 6),
        }
        for key in sorted({*outputs, *failed})
    ]
    batch["rows"] = rows + [
        {"key": key, "generation": None, "outcome": "removed", "error": None, "duration": 0.0}
        for key in sorted(batch["removed"])
    ]
    return Result(
        outputs={
            name: Patch(groups[name], remove=sorted(removes[name] - set(groups[name])))
            for name in decls
            if groups[name] or (removes[name] and name in batch["exists"])
        }
    )


class Rekeyed:
    """A per-key batch whose outputs are keyed otherwise than its input
    (docs/per-key-processing.md §17). Its rules are the core's
    `LinksResolver`, deciding from keys alone; this runs the calls and loads
    the values.

    Round 1 calls each changed key alone: what a call returns of a re-keyed
    output are the output keys it produced (its claims). The engine then says
    who else claims the output keys the batch touches, and of each such
    input outside the batch whether the partition holds it as upstream has
    it at the batch's head (`batch["round"]`, `Tracking.links_round`). One it
    holds otherwise is owed: it joins the batch, loaded at that version and
    called alone in turn, until no owed input is reached. Each touched
    output key is then computed from its inputs: removed with none, taken
    from the one round-1 call that is its only input, else computed by one
    more call given exactly its inputs (round 2), which reads the inputs
    outside the batch at the version the partition holds. A key read
    outside the plan, pulled in or read by round 2, at another version than
    the engine named is held back, and its group with it: the partition
    would record one version and its outputs hold another. The keys whose
    failures name a batch key as their cause are brought along the same
    way (`known` names those of the planned keys, the engine those of the
    keys pulled in): the batch's commit changes their cause's record. An
    output keyed like the input takes round 1's values, as `each` does.

    The batch's keys sharing an output key form a group, which commits whole
    or not at all. What the batch ends with goes back in `batch`:
    `outcomes`, `keys`, `rows` and `interrupted` as `each` gives them, the
    keys pulled in included; `held` (keys a hold left owed, which join what
    the input held back); `links`, the links' delta
    (`links::encode_delta`); `pulled`, the engine's word on each key pulled
    in, for its commit to take them as the batch's (`Plan::amend`); and
    `groups`, the output keys that share a group, for a store that writes a
    group whole or not at all (`WriteContext.groups`); `loaded_more`, the
    keys pulled in that were loaded otherwise than named, `[key, version]`,
    for the batch's load report; and `read_outside`, the same of the inputs
    outside the batch round 2 read, for a source's log (SRC-12). A store refusing an
    output key refuses its group (`refuse`): the batch is settled again.

    It holds what it reads of `batch`, never `batch` itself, and its ends go
    to `ends` for the caller to put there: `batch` holds it (`state`), and a
    cycle between them would keep every batch's values and state alive until
    a full garbage collection."""

    def __init__(self, asset, project, ctx, args: dict, param: str, batch: dict):
        info = batch["rekeyed"]
        self.asset, self.project, self.ctx, self.args, self.param = asset, project, ctx, args, param
        self.round, self.load_more, self.exists = batch["round"], batch["load"], batch["exists"]
        self.concurrency = int(batch["concurrency"])
        self.several = bool(info.get("several"))
        self.decls = {o.name or asset.name: o for o in asset.outputs}
        self.rekeyed = [n for n in self.decls if n in set(info["outputs"])]
        self.like = [n for n in self.decls if n not in set(self.rekeyed)]  # keyed like the input
        self.stores = {
            o["name"]: project.stores[o["store"]] for o in project.manifest["assets"][asset.name]["outputs"]
        }
        self.loaded = batch["loaded"]  # each changed key's value; the keys pulled in join it
        self.removed = list(batch["removed"])  # the deleted keys; those pulled in join it
        self.held_at_load = [k for k in batch.get("held_at_load") or () if k not in self.loaded]
        self.versions = batch["versions"]  # the planned keys' versions, read lazily
        self.head: dict[str, object] = {}  # the version the engine named of each key outside the plan
        # The changed keys: the resolver names a round-1 call by its place.
        self.order = [*self.loaded, *self.held_at_load]
        self.planned = len(self.order)
        self.resolver = LinksResolver(
            self.several,
            self.order,
            self.removed,
            b64decode(batch["links"]["known"]),
            unchanged=batch.get("unchanged") or (),
        )
        # Keys taken as they are, served absent: deletions for this batch alone (SRC-4).
        self.resolver.absent(batch.get("missed") or [])
        self.absent: set = set()  # keys read outside the plan found absent: deletions of the batch
        self.signature = inspect.signature(asset.fn)
        # Each call's values per output; its claims went to the resolver as it ended.
        self.first: dict[str, dict] = {}  # changed key -> values
        self.second: dict[int, dict] = {}
        self.plan: list = []
        self.failed: dict[str, list] = {}  # changed key -> [kind, message, retry_after, retry_for]
        self.failed_second: dict[int, list] = {}
        self.seconds: dict[str, float] = {}
        self.refused: dict[tuple[str, str], str] = {}  # (output, key) -> the store's message
        self.pulled: list[bytes] = []  # the engine's word on the keys pulled in, a blob per round
        self.loaded_more: list = []  # [key, version] of keys pulled in loaded otherwise than named
        self.read_outside: list = []  # the same of the inputs outside the batch round 2 read
        self.drained = False
        self.planned_removed = list(self.removed)
        self.ends: dict = {}  # what the batch ends with, for `batch`

    def read(self, value) -> tuple[dict, dict]:
        """A call's value per output (an output not returned: absent), and
        the keys it holds of each re-keyed output it returned."""

        if isinstance(value, Result):
            if value.cursor is not UNSET:
                raise errors.Failed("a per-key asset keeps no cursor: its input is its iteration")
            if unknown := set(value.outputs) - set(self.decls):
                raise errors.Failed(f"returned undeclared output {sorted(unknown)[0]!r}")
            values = {k: v for k, v in value.outputs.items() if v is not None}
        elif len(self.decls) == 1:
            values = {next(iter(self.decls)): value} if value is not None else {}
        else:
            raise errors.Failed("a multi-output per-key asset returns Result(outputs={...})")
        claims = {}
        for name in self.rekeyed:
            if (v := values.get(name)) is None:
                continue
            if isinstance(v, Patch):
                raise errors.Failed(
                    f"{name}: an output keyed otherwise than the input holds the keys its calls return; "
                    "return its rows, not a Patch"
                )
            claims[name] = keys_of(self.stores[name], v, self.decls[name])
        return values, claims

    def version(self, key: str):
        """An input's version: the batch's, or the one the engine named."""

        return self.head[key] if key in self.head else self.versions.get(key)

    def kwargs(self, inputs, values: dict) -> dict:
        kwargs = dict(self.args)
        kwargs[self.param] = {k: values[k] for k in inputs} if self.several else values[inputs[0]]
        if "ctx" in self.signature.parameters:  # given several inputs, a call has no key of its own
            one = None if self.several else inputs[0]
            kwargs["ctx"] = self.ctx._for_key(one, self.version(one) if one is not None else None)
        return kwargs

    async def run(self, drain: asyncio.Event) -> Result:
        runner = Calls(self.asset, max(1, min(self.concurrency, len(self.loaded) or 1)))
        project, ctx = self.project, self.ctx

        async def call_first(key: str) -> None:
            start = time.monotonic()
            try:
                values, claims = await runner.invoke(self.kwargs((key,), self.loaded), then=self.read)
                self.resolver.claim(key, claims)
                self.first[key] = values
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if (found := runner.failure(error, project)) is None:
                    return
                self.failed[key] = found
                ctx._for_key(key, self.version(key)).log(found[1], "error")
            finally:
                self.seconds[key] = time.monotonic() - start

        async def first(keys: list, held) -> None:
            """Round 1 for `keys`, then their ends to the resolver."""

            if not drain.is_set():
                await runner.run(keys, call_first, drain)
            if runner.abort:
                raise runner.abort[0]
            ended = {*self.first, *self.failed}
            self.resolver.first(
                [k for k in keys if k in self.failed], list(held), [k for k in keys if k not in ended]
            )

        try:
            await first(list(self.loaded), self.held_at_load)
            while True:
                # The inputs outside the batch its output keys read: an owed one joins it, until
                # none is.
                while (asked := self.resolver.asked()) is not None:
                    answer = await self.round(asked, list(self.resolver.pulled()))
                    if answer is None:  # who claims what the batch touches is unknown: nothing is processed
                        return self.hold_all()
                    self.resolver.answer(answer["claimants"], answer["outside"])
                    self.head.update(answer["versions"])
                    if answer.get("pulled") is not None:
                        self.pulled.append(answer["pulled"])
                    pending = list(self.resolver.pending())
                    self.order += pending
                    self.removed = sorted(
                        {*self.removed, *(k for k in self.resolver.pulled() if self.head.get(k) is None)}
                    )
                    values, held, absent = await self.load(pending, pulled=True)
                    self.found_absent(absent)
                    self.loaded.update(values)
                    await first([k for k in pending if k in values], held)
                self.plan = self.resolver.plan()
                need = sorted({i for inputs, _ in self.plan for i in inputs if i not in self.loaded})
                values, held, absent = await self.load(need)
                if not absent:
                    break
                # Read outside the batch, found absent: deletions of the batch, which the engine
                # pulls in at the next round; the second round is planned again.
                self.found_absent(absent)
            values = {**self.loaded, **values}
            blocked = [i for i, (inputs, _) in enumerate(self.plan) if held & set(inputs)]

            async def call_second(i: int) -> None:
                inputs = self.plan[i][0]
                try:
                    found, claims = await runner.invoke(self.kwargs(inputs, values), then=self.read)
                    self.resolver.claim_second(i, claims)
                    self.second[i] = found
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    if (found := runner.failure(error, project)) is None:
                        return
                    self.failed_second[i] = found
                    ctx.log(f"{', '.join(inputs)}: {found[1]}", "error")

            if not drain.is_set():
                todo = [i for i in range(len(self.plan)) if i not in set(blocked)]
                await runner.run(todo, call_second, drain)
            if runner.abort:
                raise runner.abort[0]
        finally:
            runner.close()
        self.drained = drain.is_set()
        self.resolver.second(list(self.failed_second), blocked)
        decided = self.settle()
        return Result(outputs=self.writes(decided))

    async def load(self, keys: list, pulled: bool = False) -> tuple[dict, set, set]:
        """The values of `keys`, outside the plan, at the versions the engine
        named, the keys held back (loaded at another version) and those
        found absent. A deleted key needs none. What a key was found at,
        where not as named, goes in the batch's report with its planned
        keys' (`loaded_more`), the key being or becoming the batch's (pulled
        in, or found absent: a deletion of the batch); a version another key
        was found at goes where a source learns of it (`read_outside`,
        SRC-12), an absence nowhere: the source's log is not the batch's."""

        want = {k: self.head[k] for k in keys if self.head.get(k) is not None}
        if not want:
            return {}, set(), set()
        values, held, absent, moved = await self.load_more(want)
        for key, version in moved:
            if pulled or key in absent:
                self.loaded_more.append([key, version])
            else:
                self.read_outside.append([key, version])
        return values, held, absent

    def found_absent(self, keys: set) -> None:
        """Keys read outside the plan and found absent: the batch takes each
        in as a deletion for itself (the resolver's `absent`); upstream's log
        is not told, so the key stays owed there and the next run loads it
        again."""

        if not keys:
            return
        self.absent |= keys
        self.resolver.absent(sorted(keys))
        self.removed = sorted({*self.removed, *keys})

    def hold_all(self) -> Result:
        """Every planned key of the batch left owed, nothing written."""

        planned = self.order[: self.planned]
        self.pulled = []
        self.ends = dict(
            outcomes=[],
            keys={},
            rows=[],
            interrupted=None,
            links=b"",
            pulled=[],
            groups={},
            by={},
            held=sorted({*planned, *self.planned_removed}),
            loaded_more=[],
            read_outside=[],
        )
        return Result(outputs={})

    def failure(self, key: str, why: tuple, failed: dict) -> list:
        """A failing key's outcome, `[kind, message, retry_after, retry_for]`;
        `failed`, the decision's, for a key whose group another key failed."""

        match why:
            case ("blocked", output, x, by):
                kind, message, after, within = self.failure(by, failed[by][1], failed)
                return [kind, f"{output}: output key {x!r} is computed with {by}: {message}", after, within]
            case ("call",):
                return self.failed[key]
            case ("conflict", output, x, inputs):
                return [
                    errors.FAILED,
                    f"{output}: output key {x!r} is produced by {', '.join(inputs)}; a call takes one of "
                    f"them: annotate {self.param!r} dict[str, T] to compute it from all",
                    None,
                    None,
                ]
            case ("computing", output, x, call):
                kind, message, after, within = self.failed_second[call]
                inputs = ", ".join(self.plan[call][0])
                return [kind, f"{output}: output key {x!r}, computed from {inputs}: {message}", after, within]
            case ("refused", output, x):
                return [errors.FAILED, f"{output}: output key {x!r}: {self.refused[(output, x)]}", None, None]
        raise errors.Failed(f"an outcome the batch cannot read: {why!r}")

    def settle(self) -> dict:
        """The batch's outcomes and links delta, into `batch`, from the
        resolver's decision given what the store refused so far."""

        decided = self.resolver.decide(list(self.refused))
        failed = decided["failed"]
        outcomes, rows, counts, interrupted, held = [], [], {}, {}, []
        ends = [(key, failed.get(key) or ("ok", None)) for key in self.order if key not in self.absent]
        ends += [(key, failed.get(key) or ("removed", None)) for key in self.removed]
        for key, (kind, why) in sorted(ends):
            if kind == "interrupted" and not self.drained:
                kind = "held"  # never run, with no cancel to say why: owed
            if kind == "held":
                held.append(key)
                continue
            if kind == "interrupted":
                interrupted[key] = self.seconds.get(key, 0.0)
                continue
            row = {"key": key, "generation": self.version(key), "error": None}
            if kind == "failed":
                found = self.failure(key, why, failed)
                # A key of a group that did not commit, whose record is not its own failure,
                # names the group's cause key: a batch that meets any of them brings the others
                # along, and its failure goes moot with the cause's.
                outcomes.append([key, *found, decided["by"].get(key)])
                kind, row["error"] = found[0], found[1]
            elif kind == "removed":
                row["generation"] = None
            counts[kind] = counts.get(kind, 0) + 1
            rows.append({**row, "outcome": kind, "duration": round(self.seconds.get(key, 0.0), 6)})
        self.ends = dict(
            outcomes=outcomes,
            keys=counts,
            rows=rows,
            interrupted=interrupted if self.drained else None,
            held=held,
            links=decided["links"],
            pulled=list(self.pulled),
            groups=decided["groups"],
            by=decided["by"],
            loaded_more=list(self.loaded_more),
            read_outside=list(self.read_outside),
        )
        return decided

    def writes(self, decided: dict) -> dict:
        """Each output's write: a re-keyed output's keys from the calls the
        resolver took them from; an output keyed like the input, round 1's
        values by input key."""

        outputs = {}
        for name in self.rekeyed:
            taken = decided["taken"].get(name)
            gone = decided["removes"].get(name) or []
            if taken is not None:
                outputs[name] = Patch(self.taken(name, *taken), remove=gone)
            elif gone and name in self.exists:
                outputs[name] = Patch([], remove=gone)
        # A key whose group does not succeed changes nothing (KEY-3).
        failed = decided["failed"]
        called = [k for k in sorted(self.first) if k not in failed]
        for name in self.like:
            group, gone = {}, {k for k in self.removed if k not in failed}
            for key in called:
                v = self.first[key].get(name)
                if isinstance(v, Patch):
                    if v.rows or [str(k) for k in v.remove] != [key]:
                        raise errors.Failed(
                            f"{name}: a per-key call removes its own key, Patch(None, remove=[ctx.key]), nothing else"
                        )
                    gone.add(key)
                elif v is not None:
                    group[key] = v
            if group or (gone and name in self.exists):
                outputs[name] = Patch(group, remove=sorted(gone - set(group)))
        return outputs

    def taken(self, name: str, whole: bytes, parts: list) -> object:
        """Output `name`'s rows the resolver took (`LinksResolver.decide`):
        the round-1 calls taken whole (`whole`, their places in `order`,
        packed), then `parts`, `(call, keys or None for all)`, `call` a
        round-1 call's place, or `-1 - i` round-2 call `i`."""

        pieces = [(self.first[self.order[i]][name], None) for i in array("I", whole)]
        for call, keys in parts:
            values = self.first[self.order[call]] if call >= 0 else self.second[-1 - call]
            pieces.append((values[name], None if keys is None else set(keys)))
        return combine(pieces, self.decls[name])

    async def refuse(self, o, refused: Mapping[str, str]) -> None:
        """Output keys of `o`, the batch's only output, its store refused:
        each with the rest of its group (`WriteContext.groups`), so none of a
        refused group was written. Their groups fail; the batch is settled
        again, and `o` loses their rows and removals."""

        self.refused.update({(o.name, key): message for key, message in refused.items()})
        self.settle()
        rows = o.value.rows
        if isinstance(rows, Mapping):
            rows = {key: value for key, value in rows.items() if key not in refused}
        else:
            rows = combine([(rows, None)], o.output, drop=set(refused))
        o.value = Patch(rows, remove=[key for key in o.value.remove if key not in refused])
        await prepare(o)


def keys_of(store, value, output) -> list[str]:
    """The keys a call's write of a re-keyed output holds, a key once or
    more (the resolver sorts them): read off plain rows directly, else as the
    store reads the write (`prepare_for`)."""

    if isinstance(value, list):
        try:
            return [key_text(row[output.key]) for row in value]
        except (KeyError, TypeError):
            pass  # not plain rows with the key column: the store says why
    prepared = prepare_for(store, value, output)
    found = []
    for span in prepared.rows.spans(1 << 20):
        found += span.keys()
    return found


def combine(pieces: list, output, drop: set | None = None):
    """One write of `pieces`, `(value, keys to keep or None for all)`, less
    the keys in `drop`: lists of rows joined, DataFrames or Arrow tables
    taken whole concatenated, anything else as rows."""

    if drop is None and all(keep is None for _, keep in pieces):
        values = [v for v, _ in pieces]
        if len(values) == 1:
            return values[0]
        if all(isinstance(v, list) for v in values):
            return [row for v in values for row in v]
        if all(frames.is_frame(v) for v in values):
            import pandas as pd

            return pd.concat(values, ignore_index=True)
        if all(frames.is_table(v) for v in values):
            import pyarrow as pa

            return pa.concat_tables(values, promote_options="default")
    rows = []
    for value, keep in pieces:
        found = value if isinstance(value, list) else frames.rows_of(value, output.name)
        if keep is not None or drop:
            found = [
                row
                for row in found
                if (keep is None or key_text(row[output.key]) in keep)
                and key_text(row[output.key]) not in (drop or ())
            ]
        rows += found
    return rows


class Calls:
    """A per-key batch's calls of its asset: `at_once` at a time, awaited for
    an `async` function and on as many threads for a plain one."""

    def __init__(self, asset, at_once: int):
        self.fn, self.at_once = asset.fn, at_once
        self.is_async = inspect.iscoroutinefunction(asset.fn)
        self.pool = None if self.is_async else ThreadPoolExecutor(max_workers=at_once)
        self.abort: list[BaseException] = []

    async def invoke(self, kwargs: dict, then=None):
        """The function's value for `kwargs`, through `then` if given: on
        the call's own thread for a plain function, so reading what it
        returned costs no second dispatch."""

        if self.is_async:
            value = await self.fn(**kwargs)
            return value if then is None else then(value)

        def work():
            value = self.fn(**kwargs)
            if inspect.isawaitable(value):
                return False, value
            return True, value if then is None else then(value)

        done, value = await asyncio.get_running_loop().run_in_executor(self.pool, work)
        if not done:
            value = await value
            value = value if then is None else then(value)
        return value

    def failure(self, error: Exception, project) -> list | None:
        """A call's error as a failing key's outcome, `[kind, message,
        retry_after, retry_for]` (KEY-3); None for an `Abort`, which ends the
        batch once the calls in flight end."""

        kind, timing = errors.classify(error, project.errors)
        if kind == errors.ABORT:
            self.abort.append(error)
            return None
        return [kind, f"{type(error).__name__}: {error}", timing.get("retry_after"), timing.get("retry_for")]

    async def run(self, items: list, call, drain: asyncio.Event) -> None:
        """`call(item)` for each item: `at_once` workers pulling from the list,
        never a task per item, until it runs out, one aborts, or `drain`
        is set (KEY-9): then the calls in flight stop, as the items never
        started do (KEY-2)."""

        todo = iter(items)

        async def worker() -> None:
            for item in todo:
                if self.abort:
                    return
                await call(item)

        calls, stop = (
            asyncio.gather(*(worker() for _ in range(self.at_once))),
            asyncio.ensure_future(drain.wait()),
        )
        try:
            await asyncio.wait([calls, stop], return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.cancel()
            calls.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await calls

    def close(self) -> None:
        if self.pool is not None:
            self.pool.shutdown(wait=False, cancel_futures=True)


def interrupt(batch: dict, kind: str) -> None:
    """The keys a drained batch left (`batch["interrupted"]`) become `kind`:
    `canceled` under a user's cancel, `timed_out` under a timeout (KEY-9).
    Decided once the finished keys are stored, from the cancel the attempt
    then ends under, so a user's cancel during a timeout's drain wins."""

    interrupted = batch["interrupted"]
    if not interrupted:
        return
    by = batch.get("by") or {}  # a re-keyed batch's: the cause key of each key's group (§17)
    batch["outcomes"] += [[key, kind, "", None, None, by.get(key)] for key in interrupted]
    batch["outcomes"].sort(key=lambda row: row[0])
    batch["keys"][kind] = len(interrupted)
    batch["rows"] += [
        {
            "key": key,
            "generation": batch["versions"].get(key),
            "outcome": kind,
            "error": None,
            "duration": round(t, 6),
        }
        for key, t in sorted(interrupted.items())
    ]


async def refuse(batch: dict, o, refused: Mapping[str, str]) -> None:
    """Keys of a per-key batch whose rows the table refused (`Written.refused`):
    failing keys, as if their call had raised an unexpected error (`failed`),
    with the table's message. The store wrote nothing of them, so they keep
    what they had (KEY-3): the write the engine commits (`o`, read again)
    leaves them out, and so do the batch's counts and history rows."""

    if "rekeyed" in batch:  # its outputs keyed otherwise: the batch is settled again (§17)
        await batch["state"].refuse(o, refused)
        batch.update(batch["state"].ends)
        return
    rows = {key: value for key, value in o.value.rows.items() if key not in refused}
    for key, message in refused.items():
        batch["outcomes"].append([key, errors.FAILED, message, None, None])
    batch["outcomes"].sort(key=lambda row: row[0])
    counts = batch["keys"]
    counts["ok"] -= len(refused)
    counts[errors.FAILED] = counts.get(errors.FAILED, 0) + len(refused)
    for row in batch["rows"]:
        if row["key"] in refused:
            row.update(outcome=errors.FAILED, error=refused[row["key"]])
    o.value = Patch(rows, remove=o.value.remove)
    await prepare(o)


# -- logs ----------------------------------------------------------------------------

PART_BYTES = 1 << 20  # about what a part of a log's commit holds, encoded
PART_MAX = 32 << 20  # past this a part is split: the index holds an entry in one block
FORMATS = {"json": b"j", "pkl": b"p", "kept": b"s"}  # a part's first byte


def log_rows(o) -> list:
    """What a write appends to a log: a `Patch` of rows, removing none."""

    name, write = o.output.name, o.value
    if not isinstance(write, Patch):
        raise WriteError(f"{name}: an unkeyed incremental output only accepts Patch writes")
    if write.remove:
        raise WriteError(f"{name}: remove is not allowed on an unkeyed incremental output")
    rows = write.rows if isinstance(write.rows, list) else frames.rows_of(write.rows, name)
    return rows


def log_parts(rows: list) -> list[bytes]:
    """A commit's rows as its parts: consecutive rows, about `PART_BYTES`
    encoded each, as JSON when it round-trips exactly, pickle otherwise
    (`encode`). Rows are sized from the first of them; a part that comes out
    far larger is split."""

    if not rows:
        return []
    sample = rows[:64]
    each = max(1, len(encode(sample)[0]) // len(sample))
    step, out = max(1, PART_BYTES // each), []

    def put(chunk: list) -> None:
        data, fmt = encode(chunk)
        if len(data) > PART_MAX and len(chunk) > 1:
            put(chunk[: len(chunk) // 2])
            put(chunk[len(chunk) // 2 :])
        else:
            out.append(FORMATS[fmt] + data)

    for start in range(0, len(rows), step):
        put(rows[start : start + step])
    return out


def _part_rows(part: bytes) -> list:
    body = memoryview(part)[1:]
    if part[:1] == FORMATS["json"]:
        return json.loads(bytes(body))
    if part[:1] == FORMATS["pkl"]:
        return pickle.loads(body)
    raise StoreError("this log's rows are its store's to read, not the engine's")


def log_kept(rows: list) -> list[bytes]:
    """The one part of a commit whose rows a store keeps (a store that
    writes in place, each row stamped with its commit): how many they are.
    The core holds the commit all the same, so a reader's place, a start
    over and staleness are one mechanism for every log."""

    return [FORMATS["kept"] + str(len(rows)).encode()]


async def log_write(spec: dict, o, parts, rows: list) -> dict:
    """Write a log's commit, the layer the engine named for this attempt
    (`info["log"]`), and return it: its rows as `parts` makes them. A commit
    that starts the log over (`clear`) is written even with no row."""

    planned = o.info["log"]
    # As the engine names a commit's producer: JSON, keys sorted.
    producer = json.dumps(
        {"attempt": spec["attempt"], "run": spec["run"]["id"]}, sort_keys=True, separators=(",", ":")
    ).encode()
    parts = await asyncio.to_thread(parts, rows)
    return await asyncio.to_thread(
        shared(planned["url"]).log_write,
        planned["path"],
        int(planned["commit"]),
        parts,
        time_ms=int(time.time() * 1000),
        producer=producer,
        live_before=int(planned["live"]),
        clear=bool(planned["clear"]),
    )


async def log_read(pin: dict | None, lo: int = 0, hi: int | None = None) -> list:
    """The rows of a log's commits `lo + 1..=hi` (to its head by default),
    in the order they were appended: none before its first commit."""

    if pin is None:
        return []
    index, head, after, rows = shared(pin["url"]), int(pin["head"]), None, []
    while True:
        parts, after = await asyncio.to_thread(
            index.log_read, pin["layers"], head, lo, head if hi is None else hi, after=after
        )
        for _, part in parts:
            rows += _part_rows(part)
        if after is None:
            return rows
