"""User code runs here, never in the API process (§10 worker protocol).

`python -m solera_worker run --objects URL --run RUN --attempt ID`:
read the spec from the attempt file -> refuse on deploy mismatch -> resolve `env:` -> load inputs per
annotation (Incremental inputs through the upstream key index) -> build ctx ->
run the producer -> for each returned output, work out what changed against
its key index and write the delta file -> take the write fence -> store()
each output unless nothing changed -> rewrite the attempt file with the spec,
the result and the log index, in one PUT. All along, a thread beats, and
the timeline records each step for the run's history.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import dataclasses
import functools
import importlib
import importlib.util
import inspect
import json
import os
import resource
import secrets
import socket
import sys
import time
import traceback
import typing
from base64 import b64decode, b64encode
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from solera import errors, lifecycle
from solera.keys import SortedEntries
from solera.keys.io import ObjectIO
from solera.keys.layers import (
    DeltaFiles,
    LayerIndex,
)
from solera.lifecycle import Cancel, Ended
from solera.objects import Conflict, swap
from solera.sdk import (
    UNSET,
    Asset,
    Batch,
    Output,
    Project,
    Ref,
    Result,
    TimePartitions,
    Upstream,
    dict_arg,
    split_partition,
)
from solera.stores import (
    Commits,
    KeyedWrite,
    Keys,
    Opaque,
    Patch,
    Prepared,
    StoreError,
    WriteContext,
    WriteError,
    check_loaded,
    frames,
    in_place,
    resolve_env,
)
from solera.tasks import Tasks, retrying

from . import batch as core
from .observed import Observed
from .reporting import LogShipper, Reporter
from .sources import reader


def _load_module(path: Path):
    sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def load_project(entrypoint: str) -> Project:
    target, separator, attribute = entrypoint.rpartition(":")
    if target.endswith(".py") or (not separator and entrypoint.endswith(".py")):
        path = Path(target or entrypoint).resolve()
        if not path.is_file():
            raise FileNotFoundError(f"Project file not found: {path}")
        module = _load_module(path)
        if separator:
            project = getattr(module, attribute)
        else:
            project = getattr(module, "project", None)
            if project is None:
                candidates = [v for v in vars(module).values() if isinstance(v, Project)]
                if len(candidates) != 1:
                    raise TypeError("Project file must define a `project` or use file.py:attribute")
                project = candidates[0]
    else:
        project = getattr(
            importlib.import_module(target if separator else entrypoint),
            attribute if separator else "project",
        )
    if callable(project) and not isinstance(project, Project):
        project = project()
    if not isinstance(project, Project):
        raise TypeError("Entrypoint must be a Project or a factory returning one")
    return project


def described(project: Project) -> str:
    """What the server learns of a project: its manifest, and the source
    files of the code it runs (`watch`, what a local serve's reload polls),
    as JSON text — the same whether the server imported the project itself
    or a `manifest` process did."""

    return json.dumps({**project.manifest, "watch": project.files()}, allow_nan=False)


def _objects(url: str):
    import obstore

    return obstore.store.from_url(url)


async def _get(objects, key: str) -> bytes | None:
    import obstore
    from obstore.exceptions import NotFoundError

    try:
        result = await obstore.get_async(objects, key)
    except (NotFoundError, FileNotFoundError):  # the local store raises the latter
        return None
    return bytes(await result.bytes_async())


class OwesFullRun(Exception):
    """An asset read its own output and found a version its last commit does
    not list: a writer died after writing and before its commit. Building on
    it would keep the dead write for good (a count added to twice), so the
    attempt stops here and the task's next attempt is a full run."""


class Aborted(Exception):
    """The engine took the attempt's gate first: it may write nothing."""


class EngineError(Exception):
    """The engine answered that its own state contradicts itself (an
    invariant failed). The attempt fails and commits nothing; no key's
    outcome blames the asset."""


MAX_EVENTS = 1_000  # per attempt: past this, marks and lazy loads are not recorded


def _rows(value) -> int | None:
    """How many rows a value holds, if it has a length: a list, a DataFrame."""

    if isinstance(value, (str, bytes, dict)):
        return None
    try:
        return len(value)
    except Exception:
        return None


def _cpu_seconds() -> float:
    own, children = resource.getrusage(resource.RUSAGE_SELF), resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime + own.ru_stime + children.ru_utime + children.ru_stime


class Timeline:
    """What the attempt did, when, by this worker's clock (§7): `booted`,
    `imported`, `loaded` (each input), `computing`, `mark` (each `ctx.mark`),
    `computed`, `writing` (the fence is ours), `stored` (each output),
    `finished`. Every heartbeat carries it, and so does the result, with
    what the attempt used: CPU seconds, and — in a process of its own —
    peak memory."""

    def __init__(self, own_process: bool):
        self.events: list[dict] = []
        self.own_process = own_process
        self._cpu = _cpu_seconds()

    def add(self, type_: str, name=None, rows=None, *, optional=False):
        if optional and len(self.events) >= MAX_EVENTS:
            return
        event = {"type": type_, "at": time.time()}
        if name is not None:
            event["name"] = str(name)[:200]
        if rows is not None:
            event["rows"] = rows
        self.events.append(event)

    def report(self) -> dict:
        usage = {"cpu_seconds": round(_cpu_seconds() - self._cpu, 3)}
        if self.own_process:
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            usage["peak_memory"] = peak if sys.platform == "darwin" else peak * 1024
        return {"events": list(self.events), "usage": usage}


class Ctx:
    """The `ctx` argument handed to producers (§2)."""

    def __init__(
        self,
        spec,
        asset: Asset,
        project: Project,
        objects,
        batch,
        shipper,
        timeline,
        keys_io=None,
        observed=None,
    ):
        self._objects, self._shipper, self._timeline = objects, shipper, timeline
        self._keys_io = keys_io
        self._observed = observed if observed is not None else Observed()
        # The pinned key indexes of keyed inputs, for whole reads of immutable stores.
        self._indexes: dict[tuple, dict] = {}
        for pin in spec["inputs"].values():
            if pin.get("index") is not None and pin.get("ref"):
                self._indexes[(pin["ref"]["output"], pin["ref"].get("partition") or "")] = pin["index"]
            for key, ref in (pin.get("refs") or {}).items():
                if (pin.get("indexes") or {}).get(key) is not None:
                    self._indexes[(ref["output"], ref.get("partition") or "")] = pin["indexes"][key]
        self.partition: str = spec["partition"]
        declared = project.manifest["assets"][asset.name]["partitions"]
        self.partitions: dict[str, str] = (
            split_partition(declared["dims"], self.partition) if declared else {}
        )
        self.partition_window = self._window(project, asset)
        self.cursor = spec.get("cursor")
        self.batch = batch
        self.run_id = spec["run"]["id"]
        self.config = spec["run"].get("config") or {}
        self.placement = spec.get("placement") or {
            "executor": "local",
            "kind": "Local",
            "config": {},
            "options": {},
        }
        self._stores = project.stores
        self._outputs = [o.name or asset.name for o in asset.outputs]
        self._pinned = spec.get("outputs") or {}
        self._metadata: dict[str, dict] = {}
        # A per-key call's key, and the generation of its upstream entry: the
        # version it runs at (docs/per-key-processing.md §5, docs/versions.md).
        self.key: str | None = None
        self.generation: int | None = None

    def _for_key(self, key: str, generation):
        """This context for one key's call of a per-key asset."""

        mine = copy.copy(self)
        mine.key, mine.generation = key, generation
        return mine

    def _window(self, project, asset):
        declared = project.manifest["assets"][asset.name]["partitions"]
        if not declared:
            return None
        windows = {}
        for name, spec in declared["dims"].items():
            if spec["kind"] == "time":
                tp = TimePartitions(
                    spec["start"],
                    spec["every"],
                    end=spec.get("end"),
                    end_offset=spec.get("end_offset"),
                    timezone=spec["timezone"],
                    format=spec["format"],
                )
                windows[name] = tp.window(self.partitions[name])
        if len(windows) == 1:
            return next(iter(windows.values()))
        return windows or None

    def log(self, message: str, level: str = "info", **fields):
        if self.key is not None:
            fields = {"key": self.key, **fields}
        entry = {"at": time.time(), "level": level, "message": str(message), "fields": fields}
        json.dumps(entry, allow_nan=False)
        self._shipper.append(entry)

    async def load(self, ref: Ref | str | None = None, t=None):
        """Read what the producer holds, whole. `ctx.load()`, or
        `ctx.load("name")` for one of several outputs: the asset's own
        output as committed at the attempt's pin — what a total kept from
        `ctx.batch` changes builds on — or None before its first commit.
        Always what is materialized, a full run's first batch included:
        `batch.reset` says to start over instead (D166). `ctx.load(ref, t)`:
        a ref an input gave. Not an input read of the attempt's: lineage
        does not record it."""

        index = None
        if not isinstance(ref, Ref):
            info = self._pinned.get(self._output("load", ref)) or {}
            if info.get("before") is None:
                return None
            ref, index = Ref.from_json(info["before"]), info.get("index")
            if "core" in info:
                index = {"core": info["core"]}
            elif "log" in info and not in_place(self._stores[ref.store]):
                index = {"log": info["log"]["pin"]}
            store = self._stores[ref.store]
            if in_place(store) and not info.get("reset") and "log" not in info:
                # A table is read in place: it may hold what a writer that died before its
                # commit left. The asset never builds on that (D196 rule 5).
                value = await _own(store, ref, t, index)
                self._timeline.add("loaded", ref.output, _rows(value), optional=True)
                return value
        store = self._stores[ref.store]
        index = index or self._indexes.get((ref.output, ref.partition))
        value = await _load_whole(_unobserved, store, ref, t, self._keys_io, index)
        self._timeline.add("loaded", ref.output, _rows(value), optional=True)
        return value

    def mark(self, name: str):
        """Mark a moment in the run's timeline — `ctx.mark("trained")` —
        to see where the time went between the attempt's own steps."""

        self._timeline.add("mark", name, optional=True)

    def _output(self, call: str, output: str | None) -> str:
        """The output a call names, by default the asset's only one."""

        if output is None:
            if len(self._outputs) != 1:
                raise ValueError(f"ctx.{call}: name the output (this asset has several, or none)")
            output = self._outputs[0]
        if output not in self._outputs:
            raise ValueError(f"ctx.{call}: {output!r} is not an output of this asset")
        return output

    def metadata(self, output: str | None = None, /, **values):
        """Record facts about the version this attempt writes — row counts,
        a checksum, a model's score — in the run history (§7), to chart
        across versions. `output` defaults to the asset's only output."""

        output = self._output("metadata", output)
        json.dumps(values, allow_nan=False)
        self._metadata.setdefault(output, {}).update(values)

    def _recorded(self, result) -> dict[str, dict]:
        """What `metadata` recorded, and what the result's `metadata` adds."""

        out = {name: dict(values) for name, values in self._metadata.items()}
        for name, values in ((result.metadata or {}) if isinstance(result, Result) else {}).items():
            if name not in self._outputs:
                raise StoreError(f"Result.metadata names {name!r}, which is not an output of this asset")
            json.dumps(values, allow_nan=False)
            out.setdefault(name, {}).update(values)
        return out


async def _resolve_inputs(spec, project, asset, keys_io, timeline, observed: Observed, ask=None):
    """Load each pin by annotation; build call args + ctx.batch (§5, §10).

    An Incremental input loads the keys of the batch
    the engine planned, each with its class, classed again from what a
    source served or a table held (`PlannedKeys.observe`); `delivered`
    reports what it observed of each, for the engine's record. A key a
    table held otherwise than planned is processed as loaded, unless the
    engine, asked through `ask`, says to hold it back (`batch.hold`). Each input loaded
    is a `loaded` event; `observed` records what each read saw."""

    manifest_asset = project.manifest["assets"][asset.name]
    inputs = manifest_asset["inputs"]
    hints = project.hints[asset.name]  # resolved once, at registration
    args, batch, delivered, each = {}, {}, {}, None
    nothing = []  # per keyed batch: whether a source served none of its classes
    for name, pin in spec["inputs"].items():
        input = inputs.get(name)
        if input is None:  # a dep pin: recorded, never bound
            continue
        param = name
        t = hints.get(param)
        if "refs" in pin:  # a whole fan-in: by partition
            inner = dict_arg(t)
            out = {}
            indexes = pin.get("indexes") or {}
            as_ref = pin.get("load", "data") == "ref"  # decided at registration, as the engine read for it
            for key, ref_json in pin["refs"].items():
                ref = Ref.from_json(ref_json)
                if as_ref:
                    out[key] = ref
                    continue
                store = reader(project, ref)
                out[key] = await _load_whole(
                    observed.load,
                    store,
                    ref,
                    inner,
                    keys_io,
                    indexes.get(key),
                    _key_column(project, ref.output),
                )
            args[param] = out
            timeline.add("loaded", param)
            continue
        ref = Ref.from_json(pin["ref"])
        store = reader(project, ref)
        if "batch" in pin and "log" in pin:  # Incremental over a log: the rows of its next commits
            ch, log = pin["batch"], pin["log"]
            if not in_place(store):  # the core keeps them
                args[param] = frames.materialize(await core.log_read(log, log["from"], log["to"]), t)
            else:  # its store does, each row stamped with its commit
                args[param] = await observed.load(store, ref, t, Commits(log["from"], log["to"] - 1))
            batch[param] = Batch(
                rows=args[param],
                reset=bool(ch.get("reset")),
                index=int(ch["index"]),
                count=int(ch["count"]),
                final=bool(ch["final"]),
                upstream=Upstream(ref.output, range(int(log["from"]), int(log["to"]))),
            )
            timeline.add("loaded", param, _rows(args[param]))
            continue
        if "batch" in pin and "core" in pin:  # Incremental: the keys its plan names, and ctx.batch (§5.1)
            ch = pin["batch"]
            reset = bool(ch.get("reset"))
            planned = core.planned(spec, pin)
            several = bool((pin.get("each") or {}).get("rekeyed", {}).get("several"))
            if "each" in pin and not several:  # a per-key asset: its keys' values by key (`batch.each`)
                t = dict[str, t]
            served, read = getattr(store, "served", None), None
            if served is None and callable(getattr(store, "read", None)):
                # A store says the version it read each key at: a table read in place may
                # hold a newer write than the one planned, and the batch is processed as loaded.
                selection = Keys(core.KeyVersions(planned))
                found = await store.read(ref, t, selection)
                args[param] = found.value
                if found.versions is not selection.generations:  # else read as planned, by construction
                    read = found.versions
            else:
                args[param] = await observed.load(store, ref, t, Keys(core.KeyVersions(planned)))
            classes, loaded = planned.observe(served, read)
            held = await core.hold(ask, param, loaded) if read is not None and loaded else []
            if held:  # not processed: what was loaded of them cannot be trusted
                if any(read.get(key) is not None for key in held):  # rows of theirs: read without them
                    trusted = {k: v for k, v in planned.versions().items() if k not in set(held)}
                    found = await store.read(ref, t, Keys(trusted))
                    args[param], read = found.value, found.versions
                classes, loaded = planned.observe(served, read, set(held))
            batch[param] = Batch._of_columns(
                classes,
                served,
                rows=args[param],
                reset=reset,
                index=int(ch["index"]),
                count=int(ch["count"]),
                final=bool(ch["final"]),
                upstream=Upstream(ref.output),
            )
            delivered[param] = {"loaded": loaded, "held": held} if held else {"loaded": loaded}
            if "each" in pin:
                each = {
                    "param": param,
                    "versions": planned.versions(),
                    "removed": list(classes.keys("removed")),
                    "concurrency": pin["each"]["concurrency"],
                }
                if "rekeyed" in pin["each"]:  # its outputs keyed otherwise: what it fed (§17)
                    each["rekeyed"] = pin["each"]["rekeyed"]
                    each["unchanged"] = list(classes.keys("unchanged"))  # taken as they are: no record
                    if gone := {k for k, v in loaded if v is None}:  # served absent: deletions for the batch
                        planned_as = planned.observe()[0]
                        each["missed"] = sorted(gone & set(planned_as.keys("unchanged")))  # owed nothing
                    each["links"] = pin.get("links") or {}
                    each["held_at_load"] = list(held)
                    each["load"] = functools.partial(_load_more, observed, store, ref, t, ask, param)
            if not reset:  # keys held back are no reason to skip the producer: its batch is just smaller
                nothing.append(len(planned) > 0 and not classes.any() and not held)
            timeline.add("loaded", param, _rows(args[param]))
            continue
        if pin.get("load", "data") == "ref":  # decided at registration, as the engine read for it
            args[param] = ref
        else:
            args[param] = await _load_whole(
                observed.load, store, ref, t, keys_io, pin.get("index"), _key_column(project, ref.output)
            )
            timeline.add("loaded", param, _rows(args[param]))
    # Every keyed batch held keys, and a source served none of them that changes
    # anything: nothing to call the producer with; its observations commit.
    delivered["*nothing"] = bool(nothing) and all(nothing)
    return args, batch, delivered, each


async def _load_more(
    observed: Observed, store, ref, t, ask, param: str, versions: dict
) -> tuple[dict, set, set, list]:
    """Input keys a re-keyed batch reads beside the keys it was planned with
    (§17), the keys it pulled in and those its second calls read, at the
    versions the engine named (`versions`, key -> version), compared as the
    batch's own keys are (`PlannedKeys.observe`): their values, the keys
    held back (served at another version: the partition records the version
    the engine named of a key outside the plan, so an output computed from
    another would hold data of a version the partition does not), the keys
    found absent (served absent, or not at all: the batch takes them in as
    deletions, as it does a key of its plan served absent, SRC-4), and what
    was found otherwise than named, `[key, version]` (None: absent). A table
    read in place is asked about as the batch's own keys are (`core.hold`):
    a version or an absence nothing explains (a dead writer's) raises an
    anomaly (ENG-17), and such an absence is held back, not a deletion."""

    named = core.PlannedKeys.of(versions)
    read = None
    if getattr(store, "served", None) is None and callable(getattr(store, "read", None)):
        found = await store.read(ref, t, Keys(versions))
        values, read = dict(found.value), found.versions
    else:
        values = dict(await observed.load(store, ref, t, Keys(versions)))
    _, moved = named.observe(getattr(store, "served", None), read)
    unexplained = set(await core.hold(ask, param, moved)) if read is not None and moved else set()
    absent = {key for key, v in moved if v is None} | (set(versions) - set(values))
    absent -= unexplained  # a row a dead writer took away: held back, as below
    held = ({key for key, v in moved if v is not None} | unexplained) - absent
    moved = [[key, None] if key in absent else [key, v] for key, v in moved] + [
        [key, None] for key in sorted(absent - {key for key, _ in moved})
    ]
    return {k: v for k, v in values.items() if k not in held | absent}, held, absent, moved


async def _own(store, ref, t, index: dict | None):
    """An asset's own output on a store that writes in place, read whole:
    its value, if every version read is the one its log lists (a keyed
    output's keys, from its pinned index; a single value's, its head's).
    Otherwise `OwesFullRun`."""

    found = await store.read(ref, t, None)
    if index is not None and "core" in index:
        listed = {}
        async for page in core.pages(index["core"], REPAIR_PAGE):
            listed.update(page)
        same = dict(found.versions or {}) == listed
    else:
        same = found.version in (None, ref.generation)
    if not same:
        raise OwesFullRun(
            f"{ref.output}: its table holds a write no commit recorded (an attempt died after "
            "writing): the asset runs in full instead of building on it"
        )
    return found.value


async def _unobserved(store, ref, t, selection):
    return await store.load(ref, t, selection)


def _key_column(project, output: str) -> str | None:
    """The key column of an output an attempt reads: a source's or an asset's."""

    if output in project.sources:
        return project.sources[output].key
    for asset in project.assets.values():
        for o in asset.outputs:
            if o.name == output:
                return o.key
    return None


async def _load_whole(load, store, ref, t, keys_io, index_json, key: str | None = None):
    """A whole read. From an immutable store, a keyed one names its objects
    from the live entries of its pinned index (`Keys`), since a listing would
    also show superseded and abandoned ones (docs/lifecycle.md §9.8): it is
    loaded a page of the index at a time, and the pages put together. Every
    key the index names must come back (`check_loaded`)."""

    if index_json is not None and "log" in index_json:  # a log: the rows of every commit it holds
        return frames.materialize(await core.log_read(index_json["log"]), t)
    if index_json is None or in_place(store):
        return await load(store, ref, t, None)
    pages = core.pages(index_json["core"], REPAIR_PAGE)  # the output's layers in the change index
    paged = _plain(t)  # a type of the store's own (a DataFrame): one read, which the store makes
    parts, entries = [], {}
    async for page in pages:
        entries.update(page)
        if paged:
            parts.append(await store.load(ref, t, Keys(entries)))
            check_loaded(ref.output, key, parts[-1], entries)
            entries = {}
    if not paged:
        value = await store.load(ref, t, Keys(entries))
        check_loaded(ref.output, key, value, entries)
        return value
    if len(parts) == 1:
        return parts[0]
    if all(isinstance(p, Mapping) for p in parts):
        return {k: v for p in parts for k, v in p.items()}
    return [item for p in parts for item in p]


def _plain(t) -> bool:
    """Whether a read as `t` is plain Python — untyped, a list or a dict —
    so its pages are put together here."""

    return t is None or t in (list, dict) or typing.get_origin(t) in (list, dict, Mapping)


async def _store_outputs(
    spec,
    project,
    asset,
    objects,
    keys_io,
    result_value,
    fence,
    writes,
    timeline,
    worker_id=None,
    channel=None,
    final=True,
    each=None,
):
    """Store each returned output (§4, §6, §8, §9). `final`: the batch is the
    last of its run as far as the worker knows (it held no key back).
    `each`: a per-key batch (`batch.each`). Of one output, its store may
    refuse some keys' rows and write the others (`WriteContext.each`): those
    keys become failing keys (`batch.refuse`). Of several, a refusal fails
    the batch: no store writes them all or none.

    Each keyed write is read once; a write that changes nothing (an empty
    patch, a set listed again) is not stored at all and keeps the head. Then
    `fence` begins writing: for a store that writes in place, it first takes
    the attempt's gate in its control file, so an engine that ended the
    attempt knows whether its worker may have written. An output such a dead
    writer may have left rows in is repaired first (`batch.repair`), then
    the stores write, each write transaction checking the attempt's version
    itself: nothing is asked of a store before. Returns `{name: entry}` and
    the cursor."""

    manifest_asset = project.manifest["assets"][asset.name]
    declared = {o["name"]: o for o in manifest_asset["outputs"]}
    decls = {o.name or asset.name: o for o in asset.outputs}
    pinned = spec.get("outputs") or {}

    if isinstance(result_value, Result):
        values, cursor = result_value.outputs, result_value.cursor
    elif not decls:
        values, cursor = {}, UNSET  # a job: no outputs, return value ignored
    elif len(decls) == 1:
        values, cursor = {next(iter(decls)): result_value}, UNSET
    elif isinstance(result_value, dict) and set(result_value) <= set(decls):
        values, cursor = result_value, UNSET
    else:
        raise StoreError(f"{asset.name}: multi-output assets must return Result(outputs={{...}})")

    outs: dict[str, _Out] = {}
    for name, value in values.items():
        if name not in decls:
            raise StoreError(f"{asset.name}: returned undeclared output {name!r}")
        store = project.stores[declared[name]["store"]]
        o = outs[name] = _Out(name, decls[name], store, pinned.get(name) or {}, value)
        o.final = final and bool(o.info.get("final", True))
    # The outputs a dead writer may have left rows in (a table's): repaired before anything is written.
    dead = {name: o for name, o in outs.items() if o.info.get("repairs")}

    # Prepare: each keyed write read once; the engine builds its commit from the changes.
    for o in outs.values():
        await _prepare(o, spec, keys_io)
    entries = {}
    for name, o in list(outs.items()):
        if o.final and o.info.get("building") and o.in_place:
            continue  # the last write of a full run built beside its table: it publishes, even empty
        if "log" in o.info and not o.rows and not o.info["log"]["clear"]:
            entries[name] = {"unchanged": True}  # it appends nothing: no commit
            del outs[name]
        elif "core" in o.info and core.unchanged(o) and o.prior is not None:
            if not _schema_due(o):
                entries[name] = {"unchanged": True}
                del outs[name]
            else:  # no data to write, but migrations to apply: the same content under the new schema
                o.schema_only = True
    if outs or dead:  # only by a worker about to write; a gate only for stores that take one (§2.4, §9.6)
        await fence({}, any(o.in_place for o in (*outs.values(), *dead.values())))
    for o in dead.values():
        await writes.call(core.repair(o, o.context(spec, worker_id)))

    # Write: nothing reaches a store before the fence is ours.
    for name, o in outs.items():
        output, store, store_name = o.output, o.store, declared[name]["store"]
        context = o.context(spec, worker_id)
        if "log" in o.info and not o.in_place:
            # The core keeps a log's rows: its commit's layer, for the engine to install.
            layer = await writes.call(core.log_write(spec, o, core.log_parts, o.rows))
            ref = Ref(
                output=name,
                store=store_name,
                handle={"mode": "log"},
                partition=spec["partition"],
                generation=int(spec.get("generation") or 0),
            )
            entries[name] = {"ref": ref.to_json(), "layer": layer, "rows": len(o.rows)}
            timeline.add("stored", name, len(o.rows))
            continue
        schema = None
        if output.migrations:
            migrate = getattr(store, "migrate", None)
            if not callable(migrate):
                raise StoreError(
                    f"{output.name}: store {store_name!r} has no migrate for declared migrations"
                )
            try:
                applied = await writes.call(
                    migrate(output, output.migrations, context=context, prior=o.prior)
                )
            except StoreError:
                raise
            except Exception as error:
                raise StoreError(f"{output.name}: migration failed: {error}") from error
            schema = applied[-1] if applied else output.migrations[-1].name
        if o.schema_only:
            ref = o.prior
            handle = {**(ref.handle or {}), "schema": schema}
            entries[name] = {"ref": dataclasses.replace(ref, handle=handle).to_json()}
            if "core" in o.info:
                entries[name].update(await core.changes(objects, spec, name, o))
            continue
        if each is not None and len(decls) == 1:
            # A re-keyed output's keys sharing a group are written whole or not at all (§17).
            context = dataclasses.replace(context, each=True, groups=(each.get("groups") or {}).get(name))
        written = await writes.call(store.store(o.write or o.value, o.prior, context))
        if written.refused:
            await core.refuse(each, o, written.refused)
        entry = {}
        if "core" in o.info:
            entry.update(await core.changes(objects, spec, name, o))
        if written.ref is None:
            continue
        ref = dataclasses.replace(written.ref, store=store_name)
        if "log" in o.info:  # a store that writes in place keeps a log's rows: the core, that the commit is
            if ref == o.prior:  # it appended nothing (a full run's last, empty batch): no commit
                entries[name] = {"unchanged": True}
                continue
            entry["layer"] = await writes.call(core.log_write(spec, o, core.log_kept, o.rows))
        if ref != o.prior:  # a store that wrote nothing gives back its prior: the head stands
            ref = dataclasses.replace(ref, generation=int(spec.get("generation") or 0))
        if schema is not None:
            ref = dataclasses.replace(ref, handle={**(ref.handle or {}), "schema": schema})
        entry["ref"] = ref.to_json()
        rows = _rows(o.value)
        if rows is not None:
            entry["rows"] = rows
        entries[name] = entry
        timeline.add("stored", name, rows)
    for name in dead:  # the engine forgets the dead versions once this attempt commits
        entries.setdefault(name, {"unchanged": True})["repaired"] = True
    return entries, cursor


REPAIR_PAGE = 100_000
CLEANUPS_AT_ONCE = 64  # store.cleanup calls in flight
LISTED = 1_000_000  # changed keys a replacement lists for its store; past it, the store rewrites it
RESOLVE_KEYS = 100_000  # a write the engine resolves: its keys (docs/resolved-commits.md §4)...
RESOLVE_ENTRIES = 2_000_000  # ...and for a replacement, its keys plus the live ones
RESOLVE_TIMEOUT = 5.0  # seconds the worker waits for the engine before resolving itself


@dataclasses.dataclass
class _Out:
    """One output's write in an attempt, as the phases leave it: read once
    (`prepared`); for a patch, its `run` of upserts and removes, repair's
    with it; resolved against its key index (`files`, and up to `LISTED`
    keys what `changed`); and what its store is given (`write`)."""

    name: str
    output: Output
    store: Any
    info: dict  # the spec's pin of the output
    value: Any
    index: LayerIndex | None = None
    prepared: Prepared | None = None
    run: SortedEntries | None = None
    intended: frozenset[str] = frozenset()  # keys dead attempts meant to change
    files: DeltaFiles | None = None
    changed: tuple | None = None  # ([written key], [removed key]), or None past LISTED
    write: KeyedWrite | None = None
    final: bool = True  # the write is the last of its run: a full run built beside a table is published
    rows: list | None = None  # what the write appends to a log
    schema_only: bool = False  # unchanged content, migrations to apply

    @property
    def in_place(self) -> bool:
        return in_place(self.store)

    @property
    def prior(self) -> Ref | None:
        """The committed ref: where the content is, and — unless the write
        starts it over (`reset`) — what it builds on."""

        before = self.info.get("before")
        return Ref.from_json(before) if before is not None else None

    @property
    def reset(self) -> bool:
        """Whether the write starts the content over: a first write, or a full run."""

        return bool(self.info.get("reset"))

    @property
    def opaque(self) -> bool:
        return isinstance(self.value, Opaque)

    @property
    def replace(self) -> bool:
        """A full replacement: a bare write, or a Patch that starts the content
        over, which is then the whole content."""

        return not isinstance(self.value, Patch) or self.reset

    def context(self, spec, worker_id) -> WriteContext:
        return WriteContext(
            output=self.output,
            partition=spec["partition"],
            # A log's commits are numbered from 0 for whoever reads them (`upstream.commits`).
            commit_number=self.info["log"]["commit"] - 1 if "log" in self.info else None,
            attempt=spec["attempt"],
            reset=self.reset,
            generation=spec.get("generation"),
            worker_id=worker_id,
            building=bool(self.info.get("building")),
            final=self.final,
        )

    def asks(self) -> bool:
        """Whether the engine is asked to resolve this write (small enough)."""

        if self.prepared is None or self.files is not None or "core" in self.info:
            return False
        if self.replace:
            live = int(self.info["index"].get("count", 0))
            return (
                len(self.prepared.rows) + live <= RESOLVE_ENTRIES and len(self.prepared.rows) <= RESOLVE_KEYS
            )
        return len(self.run) <= RESOLVE_KEYS


def _schema_due(o: _Out) -> bool:
    """Whether the output declares migrations its head's schema does not
    show applied: then an unchanged write still migrates (§4)."""

    if not o.output.migrations:
        return False
    return (o.prior.handle or {}).get("schema") != o.output.migrations[-1].name


async def _prepare(o: _Out, spec, keys_io) -> None:
    """Read a keyed write once, by its store (`Store.prepare`); for a patch,
    its run, and what dead attempts left in the store: repaired key by key
    (`_repair`), or — after an unknown opaque write — reconciled whole
    (`_reconcile`), which resolves the write too (docs/versions.md §5)."""

    if "log" in o.info:
        o.rows = core.log_rows(o)
        return
    if "core" in o.info:  # the new tracking core: the engine builds the commit
        await core.prepare(o)
        return
    if o.info.get("index") is None:
        if o.opaque and o.output.key is not None:
            raise WriteError(f"{o.output.name}: an opaque write of a keyed output needs its key index")
        return


class Writes:
    """Write-completion evidence (docs/lifecycle.md §2.3): `none` until a
    store call starts; `writing` while one runs, or if one raised or was
    abandoned; `complete` once every call made has returned."""

    def __init__(self):
        self.state = lifecycle.NONE

    async def call(self, work):
        self.state = lifecycle.WRITING
        result = await work
        self.state = lifecycle.COMPLETE
        return result


class _Stop(Exception):
    """A cancel was requested before the gate: stop, writing nothing."""


class ControlFile:
    """The attempt's control file as this worker last read or wrote it
    (docs/lifecycle.md §2.4): each swap names that version. A worker never
    creates the file: the engine did, before the launch."""

    def __init__(self, objects, run: str, attempt: str, worker_id: str):
        self.objects, self.run, self.attempt, self.worker_id = objects, run, attempt, worker_id
        self.path = f"{lifecycle.base(run, attempt)}{lifecycle.CONTROL}"
        self.etag: str | None = None
        self.intents: dict | None = None  # what it meant to write, once it took the gate

    async def own(self, claim: dict) -> str:
        """Swap `open` to `owned`: `owned` if this worker now owns the
        attempt, `lost` if another worker does, `ended` if the engine ended
        it or the file is gone."""

        try:
            found = await lifecycle.read_control(self.objects, self.run, self.attempt)
        except lifecycle.Malformed:  # not a file this worker can own: write nothing
            return lifecycle.ENDED
        while True:
            if found is None or found[0]["state"] == lifecycle.ENDED:
                return lifecycle.ENDED
            if found[0]["state"] != lifecycle.OPEN:
                return "lost"
            body = lifecycle.control(lifecycle.OWNED, worker_id=self.worker_id, **claim)
            try:
                self.etag = await swap(self.objects, self.path, body, found[1])
                return lifecycle.OWNED
            except Conflict:  # another worker, or the engine, came first: see which
                try:
                    found = await lifecycle.read_control(self.objects, self.run, self.attempt)
                except lifecycle.Malformed:
                    return lifecycle.ENDED

    async def move(self, state: str, **fields) -> bool:
        """Swap to `state` from the version this worker last wrote: `False`
        if refused. Only the engine writes over an owner, so a refusal means
        it ended the attempt (or retention took the file): write nothing
        more."""

        body = lifecycle.control(state, worker_id=self.worker_id, **fields)
        try:
            self.etag = await swap(self.objects, self.path, body, self.etag)
        except Conflict:
            return False
        if state == lifecycle.WRITING:
            self.intents = fields.get("intents") or {}
        return True


ENDED = ABORTED = 3  # the exit code of an attempt the engine ended: no result was published
LOSER_POLL = 30.0  # how often an worker that lost the claim looks for the owner's result


async def run_attempt(
    objects_url: str,
    attempt: str,
    entrypoint: str | Project,
    *,
    run: str,
    channel=None,
    engine_url: str | None = None,
    pool: bool = False,
    own_process: bool = False,
    loser_poll: float = LOSER_POLL,
) -> int:
    """Run one attempt (docs/lifecycle.md §3): read its spec, own it, run
    it, seal its result — each a swap of its control file (§2.4).

    Owning is the first write: a worker that loses it touches nothing and,
    unless it is a pool worker (`pool`), waits for the attempt to end before
    exiting, so its exit never reads as the attempt's. The
    engine is reached through `channel`, or over HTTPS at `engine_url` (else
    the spec's); without one, the worker reports through `.beat` alone.

    Returns 0 once a result is published (succeeded or canceled), 1 for a
    failed result, and 3 when the engine ended the attempt first: then no
    result is published. Raises if the result could not be published.
    `own_process` says the process runs this attempt alone: its peak memory
    is the attempt's, and a forced cancel exits it at once."""

    timeline = Timeline(own_process)
    timeline.add("booted", socket.gethostname())
    objects = _objects(objects_url)
    base = lifecycle.base(run, attempt)
    data = await _get(objects, f"{base}{lifecycle.SPEC}")
    if data is None:
        raise StoreError(f"No spec at {base}{lifecycle.SPEC}")
    spec = json.loads(data)
    worker_id = secrets.token_hex(8)
    claim = {"host": socket.gethostname(), "pid": os.getpid(), "at": time.time()}
    if channel is None and (engine_url or spec.get("engine")):
        from .channel import AttemptChannel, HttpTransport

        transport = HttpTransport(engine_url or spec["engine"], spec["token"])
        channel = AttemptChannel(transport, spec["project"], attempt)
    control_file = ControlFile(objects, run, attempt, worker_id)
    owned = await control_file.own(claim)
    if owned == lifecycle.ENDED:
        return ENDED
    if owned != lifecycle.OWNED:
        if not pool:
            await _await_owner(objects, run, attempt, loser_poll, channel, worker_id)
        return 0
    loop = asyncio.get_running_loop()
    # `drain`: set while a per-key batch's keys run, which a requested cancel drains (KEY-9).
    control = {"cancel": None, "writing": False, "stopped": False, "forced": False, "drain": None}

    def on_cancel(record: Cancel):
        control["cancel"] = record
        if record.phase == "forced":
            on_ended()
        elif control["drain"] is not None:
            loop.call_soon_threadsafe(control["drain"].set)
        elif not control["writing"] and not control["stopped"]:
            control["stopped"] = True  # requested: stop computing; a writer drains instead
            loop.call_soon_threadsafe(execution.cancel)

    def on_ended():
        control["forced"] = True
        if own_process:
            os._exit(ENDED)  # an engine that ended this attempt takes no result from it
        loop.call_soon_threadsafe(execution.cancel)

    if channel is not None:
        try:
            answer = await channel.start({"worker_id": worker_id, **claim})
            started = Cancel.from_json(answer.get("cancel"))
        except Ended:
            return ENDED
        except Exception:
            started = None  # unreachable for now: the reporter falls back to `.beat`
    else:
        started = None
    shipper = LogShipper(objects, base, channel, worker_id)
    writes = Writes()
    execution = asyncio.create_task(
        _execute(
            objects, base, spec, entrypoint, timeline, shipper, writes, control_file, control, objects_url
        )
    )
    reporter = Reporter(
        objects, base, worker_id, channel, spec.get("heartbeat", 10), timeline, on_cancel, on_ended
    )
    if started is not None:
        reporter.cancel = started
        on_cancel(started)
    reporter.start()
    tasks = Tasks("attempt")
    flusher = shipper.ship_on(tasks)
    try:
        try:
            result = await execution
        except (asyncio.CancelledError, _Stop):
            if control["forced"] or not control["stopped"]:
                raise
            result = {"status": "canceled"}  # requested before the gate: nothing written
        if result is None or control["forced"]:
            return ENDED
        if not await _publish(control_file, result, writes, control["cancel"], timeline, shipper):
            return ENDED  # the engine ended the attempt first: its result is not taken
        flusher.cancel()
        if channel is not None:
            with contextlib.suppress(Exception):
                await channel.finished({"worker_id": worker_id})
        return 1 if result["status"] == "failed" else 0
    except asyncio.CancelledError:
        if control["forced"] and not asyncio.current_task().cancelling():
            return ENDED
        raise
    finally:
        await tasks.close()
        await reporter.stop()
        if channel is not None:
            await channel.close()


async def _await_owner(objects, run: str, attempt: str, poll: float, channel=None, worker_id="") -> None:
    """A losing worker: wait until the attempt is over before exiting —
    its control file is final (sealed or ended) or gone, or the engine says
    `ended` (`not_owner` is no news)."""

    while True:
        try:
            found = await lifecycle.read_control(objects, run, attempt)
        except lifecycle.Malformed:  # nothing an owner of this version wrote: no reason to wait
            return
        if found is None or found[0]["state"] in lifecycle.FINAL:
            return
        if channel is not None:
            try:
                await asyncio.to_thread(channel.beat, {"worker_id": worker_id, "seq": 0})
            except Ended as answer:
                if answer.reason != "not_owner":
                    return
            except Exception:
                pass  # the engine is unreachable: the objects decide
        await asyncio.sleep(poll)


def _failed(
    error: BaseException, retryable: bool, kind: str | None = None, timing: dict | None = None
) -> dict:
    told = {
        "type": type(error).__name__,
        "message": str(error),
        "traceback": "".join(traceback.format_exception(error))[-32000:],
        "retryable": retryable,
    }
    if kind is not None:
        told["class"] = kind
        told.update({k: v for k, v in (timing or {}).items() if v is not None})
    return {"status": "failed", "error": told}


def _user_failed(error: BaseException, project: Project) -> dict:
    """A failure of user code, by the class it says it is
    (docs/per-key-processing.md §8): `Rejected` is not retried; `Failed`
    and `Abort` follow `retries=`; `Transient` is retried with its own
    timing, which the engine applies."""

    kind, timing = errors.classify(error, project.errors)
    return _failed(error, kind != errors.REJECTED, kind, timing)


PUBLISH_TRIES = 6


async def _publish(control_file, result, writes, cancel, timeline, shipper) -> bool:
    """Seal the result once into the control file (`sealed`), retried with
    exactly those bytes: a failure to publish never changes what is
    published. `False` if the engine ended the attempt first: then the
    result is not taken. A worker that cannot publish raises, and the
    engine treats it as a worker that died."""

    log = await shipper.finish()
    timeline.add("finished")

    def seal(result: dict) -> dict:
        body = {
            "worker_id": control_file.worker_id,
            **result,
            "write": writes.state,
            **timeline.report(),
            "log": log,
        }
        if cancel is not None and "cancel" not in body:  # a per-key batch sealed its own record
            body["cancel"] = cancel.to_json()
        if control_file.intents is not None:  # what a repair reads back, if this one fails
            body["intents"] = control_file.intents
        lifecycle.control(lifecycle.SEALED, result=body)  # raises for what JSON cannot hold
        return body

    try:
        body = seal(result)
    except (TypeError, ValueError) as error:  # the result cannot be told as it is
        body = seal(_failed(error, True))
    return await retrying(
        lambda: control_file.move(lifecycle.SEALED, result=body), tries=PUBLISH_TRIES, base=0.2
    )


async def _execute(
    objects, base, spec, entrypoint, timeline, shipper, writes, control_file, control, state
) -> dict | None:
    """Run the attempt: its result, or `None` once the engine ended it. Every
    store root it may write or clean up is first claimed for its namespace,
    whose state is at `state` (`claim`)."""

    worker_id = control_file.worker_id

    async def fence(intents: dict, gated: bool):
        """Begin writing — unless a cancel was requested: then stop, writing
        nothing. Writing to a store that takes a gate, take it first: swap
        the control file to `writing`, with the intents (docs/lifecycle.md
        §2.4). Refused, the engine ended this attempt. From here on, a
        requested cancel drains."""

        if control["stopped"]:
            raise _Stop()
        if gated and not await control_file.move(lifecycle.WRITING, intents=intents):
            raise Aborted(spec["attempt"])
        control["writing"] = True
        timeline.add("writing")

    try:
        project = entrypoint if isinstance(entrypoint, Project) else load_project(entrypoint)
    except Exception as error:
        return _failed(error, False)
    timeline.add("imported")
    if project.manifest["deploy"] != spec["deploy"]:
        mismatch = f"deploy mismatch: spec {spec['deploy'][:12]} != project {project.manifest['deploy'][:12]}"
        failed = _failed(StoreError(mismatch), False)
        failed["error"]["build"] = project.manifest.get("build")  # how this host computed its deploy
        return failed
    if (cleanup := spec.get("cleanup")) is not None:  # an output life's leftovers (§9.8, K25)
        try:
            return await _retire(cleanup, project, writes, state)
        except Exception as error:  # a store that refused: retried within the task's budget
            return _failed(error, getattr(error, "retryable", True))
    asset = project.assets[spec["asset"]]
    observed = Observed()
    try:
        await claim(_stores_of(project, asset.name), state)
        # Index files straight from the store; small writes are the engine's
        # (docs/resolved-commits.md §4).
        keys_io = ObjectIO(objects)

        async def ask(found: dict) -> dict | None:
            """The engine's word on keys a table held otherwise than planned
            (`batch.hold`); None when it cannot be reached."""

            if shipper.channel is None:
                return None
            try:
                answer = await shipper.channel.loaded({"worker_id": shipper.worker_id, "inputs": found})
            except Ended:
                raise
            except Exception:
                return None
            return answer.get("held") or {}

        args, batch, delivered, each = await _resolve_inputs(
            spec, project, asset, keys_io, timeline, observed, ask
        )
        if each is not None and "rekeyed" in each:
            param = each["param"]  # not `each`, which holds this: a cycle keeps a batch alive

            async def round_(asked: bytes, pulled: list) -> dict | None:
                """The engine's word on the output keys a re-keyed batch
                touches and the inputs they read outside it (§17,
                `Tracking.links_round`); None when it cannot be reached."""

                if shipper.channel is None:
                    return None
                body = {
                    "worker_id": shipper.worker_id,
                    "input": param,
                    "asked": b64encode(asked).decode(),
                    "pulled": pulled,
                }
                try:
                    answer = await shipper.channel.links(body)
                except Ended:
                    raise
                except Exception:
                    return None
                if answer.get("broken"):  # the engine's state contradicts itself: not the asset's failure
                    raise EngineError(answer["broken"])
                return {
                    "claimants": b64decode(answer["claimants"]),
                    "outside": b64decode(answer["outside"]),
                    "versions": answer["versions"],
                    "pulled": None if answer.get("pulled") is None else b64decode(answer["pulled"]),
                }

            each["round"] = round_
        nothing = delivered.pop("*nothing", False)
        ctx = Ctx(spec, asset, project, objects, batch, shipper, timeline, keys_io, observed)
        signature = inspect.signature(asset.fn)
        if "ctx" in signature.parameters:
            args["ctx"] = ctx
        for name, resource in project.resources.items():
            if name in signature.parameters:
                args[name] = resolve_env(resource)  # env: secrets resolve in the worker (§5)
        if nothing:
            # A source served none of the batch's keys that changes anything: the producer
            # has nothing to see, and the batch commits only what it observed.
            return {"status": "succeeded", "skipped": True, "outputs": {}, "delivered": delivered}
        else:
            await observed.close()  # the inputs' moment ends: a long producer holds no snapshot
            if each is not None:  # a per-key asset: one call per key
                each["exists"] = {n for n, info in (spec.get("outputs") or {}).items() if info.get("before")}
                each["loaded"] = args.pop(each["param"])  # each key's value: one call each
                control["drain"] = asyncio.Event()
                value = await core.each(
                    asset, project, ctx, args, each["param"], each, timeline, control["drain"]
                )
                found = delivered[each["param"]]
                if each.get("held"):  # keys a re-keyed batch's second calls could not trust: owed (§17)
                    found["held"] = sorted({*(found.get("held") or ()), *each["held"]})
                if each.get("loaded_more"):  # what it loaded of the keys it pulled in, as of its own (§17)
                    found["loaded"] = [*found.get("loaded", ()), *each["loaded_more"]]
                if each.get("read_outside"):  # and of the inputs outside it: a source's log learns it
                    found["outside"] = list(each["read_outside"])
            else:
                timeline.add("computing")
                value = asset.fn(**args)
                if inspect.isawaitable(value):
                    value = await value
                timeline.add("computed")
        metadata = ctx._recorded(value)
        outputs, cursor = await _store_outputs(
            spec,
            project,
            asset,
            objects,
            keys_io,
            value,
            fence,
            writes,
            timeline,
            worker_id,
            shipper.channel,
            # Not the run's last write if it held keys back (§17).
            final=not any(isinstance(d, dict) and d.get("held") for d in delivered.values()),
            each=each,
        )
        for name, values in metadata.items():
            if values and "ref" in outputs.get(name, {}):
                outputs[name]["metadata"] = values
        result = {"status": "succeeded", "outputs": outputs, "delivered": delivered}
        if each is not None and each["interrupted"] is not None:
            # Canceled while its keys ran: the finished ones are stored, and commit; the rest
            # are what the cancel it ends under says, the one its result is sealed with.
            cancel = control["cancel"]
            core.interrupt(each, "timed_out" if cancel.reason == "timeout" else "canceled")
            result.update(status="canceled", cancel=cancel.to_json())
        if each is not None:  # a per-key attempt's keys, by outcome
            result["keys"] = {name: n for name, n in each["keys"].items() if n}
            result["key_outcomes"] = each["rows"]
            if each["outcomes"]:  # its keys that did not succeed, for the engine to record
                result["outcomes"] = {each["param"]: each["outcomes"]}
            if each.get("links") or each.get("pulled"):  # its outputs keyed otherwise (§17)
                result["links"] = {
                    each["param"]: await core.links_entry(
                        objects, spec, each["param"], each.get("links") or b"", each.get("pulled") or []
                    )
                }
        if read := observed.report():
            result["read"] = read
        if cursor is not UNSET:
            result["cursor"] = cursor
        return result
    except Aborted:
        return None
    except _Stop:
        raise
    except EngineError as error:  # the engine's own state is wrong: no key is the asset's to fail
        return _failed(error, False)
    except OwesFullRun as error:  # planned again, as a full run: no try spent
        return {"status": "replan", "restart": True, "error": str(error), "moved": [asset.name, ""]}
    except StoreError as error:
        return _failed(error, getattr(error, "retryable", False))
    except Exception as error:
        return _user_failed(error, project)
    finally:
        with contextlib.suppress(Exception):  # a reader that will not close holds nothing we need
            await observed.close()


async def _retire(entry: dict, project, writes, state: str) -> dict:
    """A cleanup task (K25): delete what an output life left in a store it
    was removed or moved from — `store.cleanup(output, before=G)`, G
    the first generation after, so a later life of the name keeps what it
    wrote. A built-in store is rebuilt from its manifest description; a
    store of the project's own is the one of that name it still declares,
    and gone, the task fails for good, saying so."""

    from solera.stores import rebuild

    if entry.get("built_in") is not None:
        store = rebuild(entry["built_in"], project.home)
    elif entry["store"] in project.stores:
        store = project.stores[entry["store"]]
    else:
        gone = StoreError(
            f"store {entry['store']!r} is the project's own and no longer declared: restore it, "
            f"or give it up (solera cleanups {entry['output']} --clear)"
        )
        return _failed(gone, False)
    decl = entry.get("decl") or {}
    output = Output(entry["output"], key=decl.get("key"), **decl.get("config", {}))
    await claim([store], state)
    await writes.call(store.cleanup(output, before=entry["before"]))
    return {"status": "succeeded", "outputs": {}, "cleaned": entry["id"]}


async def claim(stores, state: str) -> None:
    """Claim each store's root, where a store has one to claim, for the
    namespace whose state is at `state` — `{location}/{namespace}` (F43): a
    root another namespace owns is refused, with a `StoreError`."""

    at, _, namespace = state.rstrip("/").rpartition("/")
    for store in stores:
        if callable(getattr(store, "claim", None)):
            await store.claim(namespace, at)


def _stores_of(project, asset: str) -> list:
    """The stores an asset's outputs are on."""

    names = {o["store"] for o in project.manifest["assets"][asset]["outputs"]}
    return [project.stores[n] for n in sorted(names)]


async def run_pool(pool: str, server: str, token: str | None = None, *, project: str | None = None):
    """Pull path (docs/lifecycle.md §10): ask the engine which attempts wait
    on this pool, own one by swapping its control file, run it, repeat. The
    control file decides between workers; discovery is only a hint. `project` is
    the project's name, by default its manifest's: a pool token reaches the
    pool's routes and nothing else.

    Each attempt runs in a child forked from a forkserver — a process that
    has imported the framework and warmed its HTTP client (warm.py), and
    nothing else, and started no thread —
    and imports the project itself: no project code's threads or locks are
    ever forked half-held. The child is the attempt's own process: a forced
    cancel ends it, and with it any thread the attempt left running. (This
    process has threads — an HTTP client's name lookups — and fork copies
    only the forking one: unsafe on macOS.)"""

    import httpx

    from .channel import HttpTransport, PoolChannel

    capacity = {"cpu": os.cpu_count(), "memory": None, "gpu": None}
    host = f"{socket.gethostname()}:{os.getpid()}"
    project = project or load_project(os.environ["SOLERA_PROJECT"]).manifest["name"]
    context = _attempts()
    channel = PoolChannel(HttpTransport(server, token, timeout=60), project, pool)
    try:
        print(f"[pool] {host} polls pool {pool!r}", flush=True)
        while True:
            try:
                stages = await channel.work(host, {k: v for k, v in capacity.items() if v is not None})
            except httpx.HTTPError:
                # The server may be briefly unreachable (a restart): a pool worker polls on.
                await asyncio.sleep(1.0)
                continue
            for stage in stages:
                code = await _forked(stage, server, context)
                print(f"[pool] {stage['attempt']} exited {code}", flush=True)
                if code != LOST:  # it ran: ask again, what waits has changed
                    break
    finally:
        await channel.close()


LOST = 4  # the exit code of an attempt that could not publish: the engine treats it as dead


def _attempts():
    """Where pool attempts start: a forkserver with the framework imported
    and its HTTP client warmed (warm.py), never the project — project code
    may start threads or hold locks a fork would copy without them."""

    import multiprocessing

    context = multiprocessing.get_context("forkserver")
    context.set_forkserver_preload(["solera_worker.worker", "solera_worker.warm"])
    return context


async def _forked(stage: dict, server: str | None, context=None) -> int:
    """Run one pool attempt in a process of its own, forked from the
    forkserver; its exit code."""

    child = (context or _attempts()).Process(
        target=_child, args=(stage, server), name=f"attempt {stage['attempt']}"
    )
    child.start()
    await asyncio.get_running_loop().run_in_executor(None, child.join)
    return child.exitcode


def _child(stage: dict, server: str | None) -> None:
    project = os.environ["SOLERA_PROJECT"]  # imported here, by the attempt: a failure goes in its result

    async def attempt():
        code = LOST
        try:
            code = await run_attempt(
                stage["objects"],
                stage["attempt"],
                project,
                run=stage["run"],
                engine_url=server,
                pool=True,
                own_process=True,
            )
        except BaseException:
            traceback.print_exc()
        # Here, not once asyncio.run returns: it would first wait for the
        # executor's threads, a call the attempt gave up on among them.
        _exit(code)

    asyncio.run(attempt())


def _exit(code: int) -> None:
    """End an attempt's process once its result is published (or never
    will be): at once, so threads it abandoned — a canceled synchronous
    call — end with it rather than keep it alive."""

    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


async def main():
    args = sys.argv[1:]
    if not args:
        raise SystemExit("usage: solera_worker run|manifest|pool|sensors ...")
    mode, rest = args[0], args[1:]
    if mode == "manifest":
        # solera_worker manifest PROJECT OUT: the manifest, and the files of the code it runs
        entrypoint, out = rest[0], rest[1]
        Path(out).write_text(described(load_project(entrypoint)))
        return
    if mode == "run":
        # solera_worker run --objects URL --attempt ID --run RUN (SOLERA_PROJECT env entrypoint)
        options = dict(zip(rest[::2], rest[1::2], strict=True))
        code = LOST
        try:
            code = await run_attempt(
                options["--objects"],
                options["--attempt"],
                os.environ["SOLERA_PROJECT"],
                run=options["--run"],
                own_process=True,
            )
        except BaseException:
            traceback.print_exc()
        _exit(code)
    if mode == "pool":
        options = dict(zip(rest[::2], rest[1::2], strict=True))
        token = options.get("--token") or os.getenv("SOLERA_POOL_TOKEN") or os.getenv("SOLERA_API_TOKEN")
        await run_pool(options["--pool"], options["--server"].rstrip("/"), token)
        return
    if mode == "sensors":
        # solera_worker sensors --pool NAME --server URL [--token T] [--parent PID] (SOLERA_PROJECT env entrypoint)
        from .channel import HttpTransport, SensorChannel
        from .sensors import ORPHANED, run_sensor_host

        options = dict(zip(rest[::2], rest[1::2], strict=True))
        token = options.get("--token") or next(
            filter(None, map(os.getenv, ("SOLERA_SENSOR_TOKEN", "SOLERA_POOL_TOKEN", "SOLERA_API_TOKEN"))),
            None,
        )
        project = load_project(os.environ["SOLERA_PROJECT"])
        transport = HttpTransport(options["--server"], token, timeout=60)
        channel = SensorChannel(transport, project.manifest["name"])
        parent = int(options["--parent"]) if "--parent" in options else None
        try:
            code = await run_sensor_host(channel, project, options["--pool"], parent=parent)
        finally:
            await channel.close()
        if code == ORPHANED:  # the engine that started this host is gone
            raise SystemExit(0)
        # Done ticking, or a tick overran on a thread that cannot be stopped: start afresh.
        os.execv(sys.executable, [sys.executable, "-m", "solera_worker", *args])
    raise SystemExit(f"unknown mode: {mode}")
