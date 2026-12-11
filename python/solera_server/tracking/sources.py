"""A keyed source commit on the new tracking core (docs/tracking-design.md
§4; `versions.md` §2): the delta half of `Engine._prepare_commit`.

The engine is the only writer of a source's log. A full map (`keys=`) is a
replacement: a key it does not name is removed. A patch (`upsert=`,
`remove=`) names its changes. A key given with a version word is a change
only if the word differs from the head's; a key given bare is a change, at
the commit's generation. A commit that changes nothing writes nothing.
"""

from __future__ import annotations

import contextlib

from solera._native import encode_changes

from ..model import output_id
from ..state import Conflict
from . import Core, Generation, Redeployed

SOURCE_KEYS_RECORDED = 1000  # a source commit's run lists changed keys up to this many, else counts
PAGE = 10_000  # history entries a tick's staleness check reads at a time


async def build(
    core: Core, name: str, generation: int, run: str, keys, upsert, remove, listed: str | None, at: int | None
) -> dict | None:
    """Build a keyed source's next commit: `{"event", "counts",
    "upserted", "deleted", "elements"}`, or None when it changes nothing.
    Its layer is named by this build alone (`Core.path`); the caller
    checks and records the event, or leaves the layer an orphan (build plan
    B9 sweeps them). With `at`, it is a load's report (SRC-12): a key counts
    only if the log holds the same version for it at `at` and at the head."""

    def versions(given) -> dict:
        if isinstance(given, dict):
            return {str(k): (str(v) if v is not None else listed) for k, v in given.items()}
        return {str(k): listed for k in given or []}

    if keys is not None:
        changes, mode = encode_changes(versions(keys)), "replace"
    else:
        new = versions(upsert)
        changes = encode_changes(new, [str(k) for k in remove or [] if str(k) not in new])
        mode = "patch" if at is None else "report"
    id_ = core.named(name, "")
    core.attach(id_)
    out = core.m.core_output(name, "")
    found = await core.run(
        core.tracking.build_commit,
        id_,
        changes,
        version=generation,
        path=core.path(out["life"], out["head"] + 1, run),
        time_ms=int(core.engine.clock() * 1000),
        producer=f"source:{generation}".encode(),
        mode=mode,
        at=at,
        collect=max(2 * SOURCE_KEYS_RECORDED, 1_000_000 if listed is not None else 0),
    )
    if found is None:
        return None
    built = {
        "event": found["event"],
        "counts": {k: found[k] for k in ("commit", "live", "added", "updated", "removed")},
    }
    for field, changed, count in (
        ("upserted", found["upserted_keys"], found["added"] + found["updated"]),
        ("deleted", found["removed_keys"], found["removed"]),
    ):
        built[field] = changed if changed is not None and len(changed) <= SOURCE_KEYS_RECORDED else count
    if listed is not None:
        from .commit import elements

        built["elements"] = await elements(core, name, "", out, found)
    return built


async def moved(core: Core, name: str, since: int, commit: dict) -> bool:
    """Whether a sensor tick's commit to keyed source `name` is stale (D193):
    a key it reports has an entry in a commit after `since`, the commit the
    tick observed, removals included. A full map reports every key, so any
    commit since makes it stale."""

    found, generation = core.m.core_output(name, ""), Generation(core.m)
    head = found["head"] if found is not None else 0
    if head == since:
        return False
    if commit.get("keys") is not None:
        return True
    keys = {str(k) for k in commit.get("upsert") or ()} | {str(k) for k in commit.get("remove") or ()}
    if not keys:
        return False
    core.attach(output_id(name, ""))
    after = None
    while True:
        try:
            with generation:
                rows, after = await core.run(
                    core.index.history,
                    found["layers"],
                    commits=(since + 1, head),
                    hi=max(keys),
                    after=after,
                    limit=PAGE,
                )
            generation.check()
        except Redeployed:  # a deploy while it read: not known, so stale; the tick is refused and comes again
            return True
        if any(key in keys for key, _ in rows):
            return True
        if after is None:
            return False


async def record_loads(engine, attempt: str, prepared: dict, result: dict) -> None:
    """A batch that loaded a source's key at another version than its log
    says records it in the log (SRC-12, D193): a commit of the source by the
    load, as a report against the batch's head, so a key the log changed
    since then is dropped (it knows better). A key found absent is not: the
    log lists it until a commit says otherwise (SRC-5). Recorded after the
    batch's commit; lost in a crash between the two, or refused because the
    source moved meanwhile, the key is owed again, as on today's path."""

    delivered = result.get("delivered") or {}
    for param, plan in (prepared.get("plans") or {}).items():
        if (
            (plan or {}).get("kind") != "core"
            or plan.get("done")
            or plan["output"] not in engine.manifest["sources"]
        ):
            continue
        # A re-keyed batch's inputs read outside it too (per-key §17): held back, not processed.
        found = delivered.get(param) or {}
        upsert = {
            k: v for k, v in [*(found.get("loaded") or ()), *(found.get("outside") or ())] if v is not None
        }
        source = plan["output"]
        found_absent = sorted(
            {k for k, v in [*(found.get("loaded") or ()), *(found.get("outside") or ())] if v is None}
        )
        listed = await log_versions(engine, source, found_absent)
        looks = engine.source_looks.get(source, 0)
        for key in found_absent:  # remembered, as its log lists it now (SRC-5)
            if key in listed and engine.absences.get((source, key), (None, None))[1] != listed[key]:
                engine.absences[(source, key)] = (looks, listed[key])
        # Served: no longer missing (a per-key batch says which keys it ended served).
        served = {row["key"] for row in result.get("key_outcomes") or () if row.get("generation") is not None}
        for key in set(upsert) | served:
            forget(engine, source, key)
        if upsert:
            with contextlib.suppress(Conflict):
                await engine.commit_source(source, upsert=upsert, by=f"load {attempt}", at=plan["head"])


def forget(engine, source: str, key: str) -> None:
    """A source key served again, or changed by its log: no longer missing."""

    engine.absences.pop((source, key), None)
    found = engine.anomalies.get((source, ""))
    if found is not None:
        found.pop(key, None)
        if not found:
            del engine.anomalies[(source, "")]


async def log_versions(engine, source: str, keys: list) -> dict:
    """The versions `source`'s log lists now for `keys`, those it lists."""

    found = engine.m.core_output(source, "")
    if not keys or found is None:
        return {}
    engine.core.attach(output_id(source, ""))
    rows, _ = await engine.core.run(engine.core.index.get, found["layers"], found["head"], keys)
    return {row[0]: row[2] for row in rows if row[2] is not None}


async def persistent_absences(engine, prepared: dict, result: dict) -> list[dict]:
    """The source keys a batch found absent again, after an earlier load
    found them absent (SRC-5) and the source's log looked since, still
    listing them at the same version: no race, the source is wrong. Each as
    an anomaly: `{output, partition, key, version, absent}`."""

    out = []
    delivered = result.get("delivered") or {}
    for param, plan in (prepared.get("plans") or {}).items():
        if (plan or {}).get("kind") != "core" or plan["output"] not in engine.manifest["sources"]:
            continue
        found = delivered.get(param) or {}
        source = plan["output"]
        absent = sorted(
            {k for k, v in [*(found.get("loaded") or ()), *(found.get("outside") or ())] if v is None}
        )
        earlier = {k: engine.absences[(source, k)] for k in absent if (source, k) in engine.absences}
        if not earlier:
            continue
        listed = await log_versions(engine, source, sorted(earlier))
        looks = engine.source_looks.get(source, 0)
        for key, (then, version) in sorted(earlier.items()):
            if looks > then and listed.get(key) == version:
                out.append(
                    {"output": source, "partition": "", "key": key, "version": version, "absent": True}
                )
    return out
