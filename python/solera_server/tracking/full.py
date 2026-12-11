"""Partial content on the new tracking core (docs/tracking-design.md §10,
D205: the clear at the first batch, plus the gate).

One fact decides it: an output commit is partial when its producer
partition still had a walk from empty pending after it applied (a first run,
a full run, a start-over not walked to the end), or, for a producer with a
re-keyed output (per-key §17), until a commit leaves the partition whole (the
last of a walk over everything owed) or `settle` finds nothing owed. `Model.partial_spans`
holds those commits per output life, written only by its producer's
commits and by `settle` (`Settled`); `Model.partial` answers for one commit.
A span opens only at a new commit and only shrinks after the fact, so
whether a given head is partial goes from yes to no.

A batch reads no partial commit, keyed or whole (STA-13, RUN-4): its task is
held at dispatch while an upstream's head is partial (advisory), its
preparation checks the heads it planned on, and its commit checks them again
in the step that records it (`held`). A run that stops midway leaves its
outputs' heads partial; an alarm names each one with no run of its producer
under way (or only a paused one), and the key it still owes, and its
readers wait until the partition is whole again."""

from __future__ import annotations

import logging

import orjson
from solera._native import Tracking

from .. import planning
from ..model import output_id
from . import Generation

INCOMPLETE = "upstream incomplete"

log = logging.getLogger(__name__)


def running(core) -> set[tuple[str, str]]:
    """The keyed outputs the core holds mid full run (its mark), as
    `(output, partition)`."""

    tracking = core.tracking
    return {tuple(orjson.loads(id_)) for id_ in tracking.outputs() if tracking.full_run(id_) is not None}


def waiting(engine) -> set[tuple[str, str]]:
    """Every output partition whose head is partial: what the dispatch pass
    and the alarm read."""

    m = engine.m
    return {key for key in m.partial_spans if m.partial(*key, m.axis_head(*key))}


def gate(planner, task: dict, waits) -> list | None:
    """Why a task waits for an upstream at dispatch, if it does: the first
    output partition it reads, incrementally or whole, that `waits(output,
    partition)`. Advisory: what a batch reads is checked on the heads it
    planned (`held`)."""

    if task["asset"] not in planner.manifest["assets"]:  # the engine's own task (a cleanup): it reads nothing
        return None
    try:
        for input in planner.inputs(task["asset"], task["partition"]):
            if input.kind == "dep":
                continue
            partitions = planner.fan_in(input, materialized=False) if input.fan_in else (input.partition,)
            if any(waits(input.output, p) for p in partitions):
                return [INCOMPLETE, input.output]
            if input.fan_in and input.kind == "in":
                for output in dynamic_sets(input):
                    if waits(output, ""):
                        return [INCOMPLETE, output]
    except (
        Exception
    ):  # its preparation refuses it alone, saying why (UpstreamOnly, a partition that no longer fits)
        return None
    return None


def dynamic_sets(input) -> list[str]:
    """The set outputs a fan-in's membership comes from: its dynamic dimensions'."""

    return sorted({dim["output"] for dim in (input.dims or {}).values() if dim.get("kind") == "dynamic"})


def held(m, heads) -> list | None:
    """Why a batch that read `heads` (`[[output, partition, commit, life], ...]`)
    must not commit, if it must not: the first it read that is partial. A
    head of a life that is no longer the output's was free when planned, and
    stays so: that life gets no commit, and its spans only shrank."""

    for output, partition, at, *life in heads:
        if life and life[0] != m.life(output, partition):
            continue
        if m.partial(output, partition, at):
            return [INCOMPLETE, output]
    return None


async def stopped(engine) -> list[dict]:
    """The partial outputs with no run of their producer under way to
    complete them, or only a paused one: what an operator must see, with why
    their readers wait (`owed`: a key the producer owes, held back or not
    yet processed; `paused`: its run is paused midway)."""

    m, out = engine.m, []
    for output, partition in sorted(waiting(engine)):
        asset = (engine.manifest["outputs"].get(output) or {}).get("asset")
        if asset is None or (asset, partition) in m.claimed_partitions:
            continue
        tasks = [m.task(t) for t in m.pending.get((asset, partition)) or ()]
        runs = [m.runs.get(t["run"]) or {} for t in tasks if t is not None]
        paused = bool(runs) and all(run.get("paused") for run in runs)
        if runs and not paused:
            continue
        found = {
            "output": output,
            "partition": partition,
            "asset": asset,
            "owed": await first_owed(engine, asset, partition),
        }
        # What a version nothing explains in an input left held back (ENG-17): why it waits.
        anomalies = [
            a
            for (o, p), keys in engine.anomalies.items()
            if (o, p) in reads(engine, asset, partition)
            for a in keys.values()
        ]
        if anomalies:
            found["anomalies"] = anomalies
        out.append({**found, "paused": True} if paused else found)
    return out


def reads(engine, asset: str, partition: str) -> set[tuple[str, str]]:
    """The output partitions `asset`'s `partition` reads incrementally."""

    try:
        return {
            (i.output, i.partition)
            for i in engine.planner().inputs(asset, partition)
            if i.kind == "incremental"
        }
    except Exception:  # noqa: BLE001 - a partition that no longer plans reads nothing
        return set()


async def first_owed(engine, asset: str, partition: str) -> str | None:
    """The first key an input of `asset` owes `partition`, if any."""

    from .stale import owed_keys  # stale imports prepare, which imports this module

    try:
        planner = engine.planner()
        inputs = planner.inputs(asset, partition)
    except Exception:  # noqa: BLE001 - a partition that no longer plans names none
        return None
    for input in inputs:
        if input.kind == "incremental" and input.spec.get("each") is not None:
            page = await owed_keys(engine.core, asset, partition, input, planner, inputs, None, 1)
            if page and page[0]:
                return page[0][0]
    return None


def settles(engine, asset: str, partition: str) -> bool:
    """Whether a partition with open spans is complete with no batch to say
    so: complete as known (D177), made under today's definition, and reading
    no partial head of an upstream."""

    m = engine.m
    if asset not in engine.manifest["assets"] or not engine._complete_known(asset, partition):
        return False
    # A producer with a re-keyed output holds its readers for each run (`Model._spans`): never
    # while a task of it is under way (`owes_nothing` says the rest).
    if m.rekeyed(asset) and ((asset, partition) in m.claimed_partitions or m.pending.get((asset, partition))):
        return False
    record = m.partition(asset, partition)
    if record.get("definition") != engine._definition(asset, {"config": record.get("config")}):
        return False
    try:
        inputs = engine.planner().inputs(asset, partition)
    except planning.UpstreamOnly:
        return False
    return not any(
        m.partial(i.output, i.partition, m.axis_head(i.output, i.partition))
        for i in inputs
        if i.kind == "incremental"
    )


async def owes_nothing(engine, asset: str, partition: str) -> bool:
    """For a producer with a re-keyed output: whether no input owes the
    partition a key, so its outputs are what a fresh run would make (a run
    that stopped midway left nothing undone, or upstream went back). A
    failing key whose retry is due does not count: a fresh run fails it too,
    and its outputs are as they are. Any other producer's spans settle as
    `settles` says."""

    if not engine.m.rekeyed(asset):
        return True
    from .stale import owes  # stale imports prepare, which imports this module

    planner = engine.planner()
    inputs = planner.inputs(asset, partition)
    for input in inputs:
        if input.kind == "incremental" and await owes(
            engine.core, asset, partition, input, planner, inputs, retries=False
        ):
            return False
    return True


async def settle(engine) -> None:
    """Close the open spans of every partition `settles` finds complete
    (`Settled`), then end the core's full-run mark of every output with no
    open span (`FullRunDone`): the mark follows the spans, at most a tick
    late, and a late end only holds back more."""

    m, core = engine.m, engine.core
    partitions = set()
    for (output, partition), spans in m.partial_spans.items():
        if spans[-1][1] is None:
            if (asset := (engine.manifest["outputs"].get(output) or {}).get("asset")) is not None:
                partitions.add((asset, partition))
    for asset, partition in sorted(partitions):
        try:
            if settles(engine, asset, partition) and await owes_nothing(engine, asset, partition):
                engine.state.record({"type": "Settled", "asset": asset, "partition": partition})
        except Exception:  # one partition that no longer plans (a dimension changed) stops no other
            log.exception("settling %s %r", asset, partition)
    generation = Generation(m)

    def open_span(key: tuple[str, str]) -> bool:
        spans = m.partial_spans.get(key) or ()
        return bool(spans) and spans[-1][1] is None

    for key in sorted(running(core)):
        if open_span(key):
            continue
        id_ = output_id(*key)
        async with core.lock(id_):
            if generation.moved:  # a deploy while it waited: the next tick goes on
                return
            if core.tracking.full_run(id_) is not None and not open_span(key):
                core.record(Tracking.event_full_run_done(id_))
