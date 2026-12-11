"""Staleness (K43, K46; docs/observed-set.md): whether an output unit is due
a rebuild, and why, computed on demand by comparing what was observed with
what is there now — never a stored dirty flag.

A built partition is stale for one or more reasons:

- `upstream incomplete`: an upstream it reads is mid full run or mid first
  run; what it owes is known once that run completes, so `input changed`
  is not said meanwhile;
- `input changed`: an input owes it something — an incremental input a key
  (a plan of one key, under the current patterns and context: a whole or
  dep input that moved is in the context); with no incremental input, a
  whole or dep input at another version than its last commit read;
- `upstream stale`: a partition it reads is itself stale, to any depth;
- `definition changed`: its asset's definition is not the one its last
  commit was made under — its next run is a full run.

A key of a keyed output that is not `each` shares its partition's answer.
"""

from __future__ import annotations

import logging

from solera.patterns import Matcher

from . import planning
from .model import edge_id
from .tracking import full as core_full
from .tracking import outcomes as core_outcomes
from .tracking import stale as core_stale
from .tracking.full import INCOMPLETE

log = logging.getLogger(__name__)

INPUT, UPSTREAM, DEFINITION = "input changed", "upstream stale", "definition changed"
BEHIND_PAGE = 1000


class Staleness:
    async def stale_reasons(self, asset: str, partition: str, memo: dict | None = None) -> list[str]:
        """Why a partition is stale: exactly the reasons whose predicate holds
        (Erwin's ruling: each its own function of the records, nothing kept
        of earlier causes), in a stable order; empty if it is fresh or was
        never built (missing is not stale). `memo` shares one walk up the
        lineage between calls: a project's statuses come from one pass."""

        memo = {} if memo is None else memo
        key = (asset, partition)
        if key in memo:
            return memo[key]
        memo[key] = []  # a DAG: never revisited while it is being computed
        planner = self.planner()
        if not self.built(asset, partition, planner):
            return memo[key]
        try:
            inputs = planner.inputs(asset, partition)
        except planning.UpstreamOnly:
            inputs = []
        reasons = []
        waiting = core_full.waiting(self)
        task = {"asset": asset, "partition": partition}
        if core_full.gate(planner, task, lambda output, part: (output, part) in waiting) is not None:
            reasons.append(INCOMPLETE)  # what it owes is known once the upstream is complete (D197)
        elif await self.input_changed(asset, partition, planner, inputs):
            reasons.append(INPUT)
        if await self.upstream_stale(asset, partition, planner, inputs, memo):
            reasons.append(UPSTREAM)
        if self.definition_changed(asset, partition):
            reasons.append(DEFINITION)
        memo[key] = reasons
        return reasons

    def definition_changed(self, asset: str, partition: str) -> bool:
        """Its asset's definition — version, configuration, input bindings;
        not patterns or batch size, and a rename keeps it — is not the one
        its last commit was made under, under that commit's run config."""

        record = self.m.partition(asset, partition)
        made = record.get("definition")
        return made is not None and made != self._definition(asset, {"config": record.get("config") or {}})

    async def input_changed(self, asset: str, partition: str, planner, inputs) -> bool:
        """An input owes it something (the module docstring)."""

        incremental = [i for i in inputs if i.kind == "incremental"]
        for input in incremental:  # a plan of one key
            if await core_stale.owes(self.core, asset, partition, input, planner, inputs):
                return True
        if incremental or not any(self._versioned(i) for i in inputs):
            return False
        return self.m.partition(asset, partition).get("context") != self._context(planner, inputs)

    async def upstream_stale(self, asset: str, partition: str, planner, inputs, memo: dict) -> bool:
        """A partition it reads is itself stale, to any depth (K46). Along an
        each chain, only through a stale upstream key its patterns take: a
        key depends on its own upstream key and nothing else."""

        each = self._each_input(asset)
        for input in inputs:
            for upstream in self._upstreams(planner, input):
                if input.owner is None or not await self.stale_reasons(input.owner, upstream, memo):
                    continue
                if each is None or input.param != each[0] or self._each_input(input.owner) is None:
                    return True  # every key depends on it
                taken = Matcher(each[1].get("patterns"))
                if any(taken(k) for k in await self._each_keys(input.owner, upstream, {})):
                    return True
        return False

    async def _each_keys(self, asset: str, partition: str, memo: dict) -> dict[str, list]:
        """A per-key partition's stale keys, each with its own reasons
        (`stale_keys`): the keys its per-key input owes it; with its
        definition changed, every key upstream has under its patterns and
        every key it holds, for that partition-wide reason alone; along a
        chain of per-key assets, the keys whose upstream key is stale; and
        under any other stale upstream, every key it holds."""

        if (asset, partition) in memo:
            return memo[(asset, partition)]
        memo[(asset, partition)] = {}
        planner = self.planner()
        try:
            inputs = planner.inputs(asset, partition)
        except planning.UpstreamOnly:
            inputs = []
        param, spec = self._each_input(asset)
        input = next((i for i in inputs if i.param == param), None)
        if input is None or not self.built(asset, partition, planner):
            return {}
        output = next(o["name"] for o in self.manifest["assets"][asset]["outputs"] if o.get("key"))
        taken = Matcher(spec.get("patterns"))
        own = [{"kind": INPUT, "input": param, "upstream_partition": input.partition}]
        keys, after = {}, None
        while True:  # what its input owes it, as the planner lists it
            page = await core_stale.owed_keys(
                self.core, asset, partition, input, planner, inputs, after, 10_000
            )
            owed, after = page if page is not None else ([], None)
            keys.update((key, list(own)) for key in owed)
            if after is None:
                break
        if page is not None:  # and the failing keys its retry clock has reached (STA-15)
            edge = edge_id(asset, partition, param)
            keys.update((key, list(own)) for key in await core_outcomes.due_keys(self.core, edge))
        rekeyed = "rekeyed" in spec["each"]

        async def held() -> list[str]:  # the input keys it holds: a re-keyed asset's links' (§17)
            if rekeyed:
                return await core_outcomes.held_keys(self.core, edge_id(asset, partition, param))
            return await self._held_keys(output, partition)

        if self.definition_changed(asset, partition):
            for key in await self._held_keys(input.output, input.partition):
                if taken(key):
                    keys.setdefault(key, [])
            for key in await held():
                keys.setdefault(key, [])
        for i in inputs:
            for upstream in self._upstreams(planner, i):
                if i.owner is None or not await self.stale_reasons(i.owner, upstream):
                    continue
                if i.param == param and (above := self._each_input(i.owner)) is not None:
                    why = {"kind": UPSTREAM, "input": i.param, "upstream_partition": upstream}
                    stale = list(await self._each_keys(i.owner, upstream, memo))
                    if "rekeyed" in above[1]["each"]:  # its stale input keys stand for the keys they fed
                        edge = edge_id(i.owner, upstream, above[0])
                        stale = await core_outcomes.fed_keys(self.core, edge, stale, i.output)
                    for key in stale:
                        if taken(key):
                            keys.setdefault(key, []).append(why)
                else:  # a stale upstream every key depends on: partition-wide
                    for key in await held():
                        keys.setdefault(key, [])
        memo[(asset, partition)] = keys
        return keys

    async def _held_keys(self, output: str, partition: str) -> list[str]:
        """Every key an output partition holds now."""

        if (output, partition) not in self.m.heads:
            return []
        keys, after = [], None
        while True:
            page = await self.list_keys(output, partition, after=after, limit=10_000)
            keys += page["keys"]
            if (after := page.get("next")) is None:
                return keys

    def built(self, asset: str, partition: str, planner=None) -> bool:
        """Whether a partition was built since its outputs were last reset — a
        head of one of its outputs, or a commit (a keys= run that took no key
        included): what can be stale. Never built, it is missing."""

        if any(self.m.heads.get((o["name"], partition)) for o in self.manifest["assets"][asset]["outputs"]):
            return True
        return "definition" in self.m.partition(asset, partition)

    @staticmethod
    def _upstreams(planner, input) -> list[str]:
        """The upstream partitions an input reads: one, or a fan-in's."""

        if input.fan_in:
            return list(planner.fan_in(input, materialized=True))
        return [input.partition]

    async def stale_keys(
        self, asset: str, partition: str = "", *, after: str | None = None, limit=1000
    ) -> dict:
        """A page of a keyed asset's stale keys in `partition`, and why:
        `keys` is `[{key, reasons}]`, `reasons` the partition's. A key's
        reasons are only what is specific to it, each naming its input and
        the upstream partition it reads there — `{kind: "input changed",
        input, upstream_partition}` for a key that input owes, `{kind:
        "upstream stale", input, upstream_partition}` for one whose upstream
        key is stale along an each chain. A partition-wide reason (its definition
        changed, a stale upstream every key depends on, a keyed output that
        is not `each`, whose keys go stale together) stays on the
        partition's reasons alone: a key it covers lists none. `tracked` is
        false for an unkeyed asset, which has no keys; `next` is the cursor
        for the page after, None at the end."""

        if asset not in self.manifest["assets"]:
            raise KeyError(asset)
        keyed = [o["name"] for o in self.manifest["assets"][asset]["outputs"] if o.get("key") is not None]
        reasons = await self.stale_reasons(asset, partition)
        if not keyed:
            return {"tracked": False, "keys": [], "next": None, "reasons": reasons}
        if not reasons or INCOMPLETE in reasons:  # fresh, or held by a gate: no number while held
            return {"tracked": True, "keys": [], "next": None, "reasons": reasons}
        if self._each_input(asset) is not None:
            stale = await self._each_keys(asset, partition, {})
            page = [k for k in sorted(stale) if after is None or k > after][:limit]
            more = len(page) == limit and page[-1] != max(stale)
            keys = [{"key": k, "reasons": stale[k]} for k in page]
            return {"tracked": True, "keys": keys, "next": page[-1] if more else None, "reasons": reasons}
        # A keyed output that is not per-key: its keys go stale together (STA-6), with the
        # keys its incremental inputs owe it that it does not hold yet (the planner's answer).
        pages = []
        if INPUT in reasons:
            planner = self.planner()
            inputs = planner.inputs(asset, partition)
            pages = [
                await core_stale.owed_keys(self.core, asset, partition, i, planner, inputs, after, limit)
                for i in inputs
                if i.kind == "incremental" and not self._log(i)
            ]
        if (keyed[0], partition) in self.m.heads:
            held = await self.list_keys(keyed[0], partition, after=after, limit=limit)
            pages.append((list(held["keys"]), held.get("next")))
        pages = [page for page in pages if page is not None]
        # No further than the shortest page that goes on: a key past it may be another's.
        bound = min((rows[-1] for rows, more in pages if more is not None and rows), default=None)
        found = sorted({k for rows, _ in pages for k in rows if bound is None or k <= bound})[:limit]
        more = bound is not None or len({k for rows, _ in pages for k in rows}) > len(found)
        keys = [{"key": k, "reasons": []} for k in found]
        return {
            "tracked": True,
            "keys": keys,
            "next": found[-1] if more and found else None,
            "reasons": reasons,
        }
