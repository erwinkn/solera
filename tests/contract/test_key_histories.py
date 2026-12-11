"""Re-keyed outputs over random histories, through the real engine's run
loop (docs/per-key-processing.md §17): its walks, retry passes, upstream moving within a batch, an upstream's new life,
an output's new key column, loads that miss a key, cancels, engine restarts,
runs over every key, a list of keys or in full, and an asset with one output
keyed like its input beside a re-keyed one. Each history takes its asset's
parameter as a dict of input keys (one call computes an output key from all
its inputs, and may fail) or as one key's rows (two keys sharing an output
key conflict). A reader of `samples` whole is asked to run from within
calls, mid-run, and after a canceled run across an engine restart; another
run of the producer is asked from within calls too.

After each run, where it holds:
- a batch is given a key at most once, or once more by a retry pass when
  the key was failing as the run began (upstream did not move, no load
  missed a key, no cancel, no other run of the producer);
- a key rejected and unchanged since is not called (KEY-3; a plain run).

At the end, every failure fixed and every retry due: the outputs are a fresh
run's over upstream, nothing owed, no record left; and every view the
reader had of `samples` could be a fresh run's over some state upstream
went through, but for the keys failing or in doubt then: no output key is
missing that such an input produces (STA-13: readers wait for each run of
a producer with a re-keyed output).

A view compares nothing when every output key it read has a maker failing
or in doubt; the session asks that at least half of 20 histories or more
compared something (`conftest.pytest_sessionfinish`).

`SOLERA_KEY_HISTORIES` sets how many histories run."""

from __future__ import annotations

import asyncio
import os
import random
import re
from collections import Counter
from pathlib import Path

import pytest
from solera import Rejected, Transient
from solera.sdk import Incremental, Loaded, Output, Project, Result, Source, asset
from solera.stores import FileStore

from tests.contract.harness import Outside, SourceStore

HISTORIES = int(os.environ.get("SOLERA_KEY_HISTORIES", "16"))
KEYS = [f"k{i}" for i in range(6)]
COMPARED = "rekey-histories-compared"  # where each history notes what its views compared
STORED = ("rejected", "failed", "retrying", "canceled", "timed_out")


class Missing(SourceStore):
    """A source store whose lookups miss the keys in `history.miss` (a 404
    during a sync, a permission hiccup), noting that one did."""

    def __init__(self, path, outside: Outside, history: History):
        super().__init__(path, outside)
        self.history = history

    def serve(self, source, keys, ctx):
        current, miss = self.outside.feed, self.history.miss
        served = {
            k: Loaded({"id": k, "v": current[k]}, version=current[k]) for k in keys or current if k in current
        }
        if keys and miss & set(served):
            self.history.missed = True
            self.history.suspect |= miss & set(served)
            return {k: v for k, v in served.items() if k not in miss}
        return served


class History:
    """One random history: upstream (`feed`, key -> version), what each
    version produces, and the asset reading it."""

    def __init__(self, solera, seed: int):
        self.solera, self.rng = solera, random.Random(seed)
        self.outside, self.versions, self.content = Outside(), 0, {}
        self.several = self.rng.random() < 0.6  # a dict of input keys, else one key's rows
        # What each call of the reader saw of `samples`, with the keys failing then, those in
        # doubt (a load missed them, or upstream moved them within a run unsaid, since they were
        # last called at upstream's version), and how many states upstream had gone through.
        self.seen: list[tuple[dict, set, set, int]] = []
        self.states: list[dict] = []  # every state upstream went through
        self.suspect: set[str] = set()
        self.failed: set[tuple[str, str]] = set()  # (key, version) a record showed failing
        self.cleared: set[str] = set()  # keys called at upstream's version in the runs under way
        self.readers: list[dict] = []  # the reader's runs asked for
        self.asked = False  # a reader asked within a run
        self.others: list[dict] = []  # producer runs asked for within a run
        self.restarted = True  # upstream or an output started over since the last run
        self.calls: list[tuple[str, ...]] = []
        self.processed: list[str] = []  # the batch keys called on their own, in the run under way
        self.miss: set[str] = set()
        self.unsaid: set[str] = set()  # keys upstream moved within a run, not yet committed
        self.moved = self.missed = self.canceled = self.crowded = False  # within the run under way
        self.settling = False
        self.store, self.key = "ext1", "sample"
        self.batch_size = self.rng.randint(1, 3)

    def version(self, key: str) -> str:
        """A new version of `key`: which samples it produces, whether it
        writes its row keyed like it, and whether its call fails alone."""

        self.versions += 1
        v = f"v{self.versions}"
        fail = self.rng.choice([None] * 6 + ["rejected", "transient"])
        samples = sorted({f"S{self.rng.randint(0, 5)}" for _ in range(self.rng.randint(0, 2))})
        self.content[(key, v)] = {"samples": samples, "by_id": self.rng.random() < 0.7, "fail": fail}
        return v

    async def call(self, ctx, param: str, files: dict[str, list]) -> Result:
        batch = ctx.batch[param]
        own = {*batch.added, *batch.updated, *batch.unchanged}  # the batch's keys, not its inputs'
        self.calls.append(tuple(sorted(files)))
        if len(files) == 1 and set(files) <= own:
            self.processed.append(next(iter(files)))
        if not self.settling and self.rng.random() < 0.15 and await self.solera.head("samples"):
            self.readers.append(await self.solera.submit("summary"))  # a reader, mid-run
            self.asked = True
        if not self.settling and self.rng.random() < 0.05:  # another run of the producer, mid-run
            self.crowded = True
            keys = {"keys": {"feed": sorted(self.rng.sample(KEYS, 2))}} if self.rng.random() < 0.5 else {}
            self.others.append(await self.solera.submit("parse", **keys))
        if not self.settling and self.rng.random() < 0.03:  # the run is canceled mid-call
            runs = await self.solera.runs(limit=10)
            live = [r for r in runs if r["status"] == "running" and r.get("targets") == ["parse"]]
            if live:
                self.canceled = True
                await self.solera.cancel(live[0]["id"])
                await asyncio.sleep(30)  # the drain interrupts it
        if len(files) == 1:
            ((key, [row]),) = files.items()
            spec = self.content[(key, row["v"])]
            if spec["fail"] == "rejected":
                raise Rejected(f"{key} {row['v']} is broken")
            if spec["fail"] == "transient":
                raise Transient(f"{key} {row['v']} is flaky", retry_after=30)
            if not self.settling and self.rng.random() < 0.12:  # upstream moves within the batch
                other = self.rng.choice(KEYS)
                if other in self.outside.feed:
                    self.outside.feed[other] = self.version(other)
                    self.moved = True
                    if self.rng.random() < 0.5:  # and its observer says so at once
                        await self.solera.commit_source("feed", upsert={other: self.outside.feed[other]})
                    else:  # said after the run: in doubt until then
                        self.unsaid.add(other)
                        self.suspect.add(other)
                    self.states.append(dict(self.outside.feed))
        elif not self.settling and self.rng.random() < 0.2:  # a call computing a shared output key fails
            raise ValueError("cannot combine " + ",".join(sorted(files)))
        out: dict[str, str] = {}
        for key, [row] in sorted(files.items()):
            for s in self.content[(key, row["v"])]["samples"]:
                out[s] = out.get(s, "") + f"{key}{row['v']};"
        by_id = None
        if len(files) == 1:
            ((key, [row]),) = files.items()
            by_id = [{"id": key, "v": row["v"]}] if self.content[(key, row["v"])]["by_id"] else []
        samples = [{"sample": s, "low": s.lower(), "v": v} for s, v in out.items()]
        for key, [row] in files.items():  # called at upstream's version: in doubt until its run ends
            if row["v"] == self.outside.feed.get(key):
                self.cleared.add(key)
        return Result(outputs={"samples": samples, "by_id": by_id})

    def project(self) -> Project:
        if self.several:

            async def parse(ctx, files: dict[str, list]):
                return await self.call(ctx, "files", files)

            inputs = {"files": Incremental("feed", each=True, batch_size=self.batch_size)}
        else:

            async def parse(ctx, file: list):
                return await self.call(ctx, "file", {ctx.key: file})

            inputs = {"file": Incremental("feed", each=True, batch_size=self.batch_size)}
        step = asset(
            parse, inputs=inputs, outputs=(Output("samples", key=self.key), Output("by_id", key="id"))
        )

        @asset(inputs={"samples": "samples"})
        async def summary(samples: list):
            failing = await self.failing()
            view = {r["sample"]: r["v"] for r in samples}
            self.seen.append((view, failing, set(self.suspect), len(self.states)))
            return {"n": len(samples)}

        root = self.solera.root
        return Project(
            assets=[step, summary],
            sources=[Source("feed", key="id", store=self.store)],
            stores={
                "ext1": Missing(root / "ext1", self.outside, self),
                "ext2": Missing(root / "ext2", self.outside, self),
            },
            default_store=FileStore(root / "data"),
        )

    async def deploy(self) -> None:
        await self.solera.deploy(self.project(), cancel_grace=30, heartbeat_seconds=0.1)

    async def mutate(self) -> None:
        feed, upsert, remove = self.outside.feed, {}, []
        for _ in range(self.rng.randint(1, 3)):
            key = self.rng.choice(KEYS)
            if key in feed and self.rng.random() < 0.3:
                del feed[key]
                remove.append(key)
                upsert.pop(key, None)
            elif key in feed and self.rng.random() < 0.3:  # a move: a new key takes its content
                to = self.rng.choice(KEYS)
                if to not in feed and to not in upsert:
                    v = self.version(to)
                    self.content[(to, v)] = dict(self.content[(key, feed[key])])
                    feed[to] = upsert[to] = v
                    del feed[key]
                    remove.append(key)
                    upsert.pop(key, None)
            else:
                feed[key] = upsert[key] = self.version(key)
                if key in remove:
                    remove.remove(key)
        if upsert or remove:
            await self.solera.commit_source("feed", upsert=upsert, remove=sorted(set(remove)))
            self.states.append(dict(feed))

    async def new_life(self) -> None:
        """`feed` moves store: a new life, with every key it holds now."""

        self.store = "ext2" if self.store == "ext1" else "ext1"
        await self.deploy()
        await self.solera.commit_source("feed", keys=dict(self.outside.feed))
        self.states.append(dict(self.outside.feed))
        self.restarted = True

    async def new_key_column(self) -> None:
        """`samples` is keyed by another column: it starts over, and so does `by_id`."""

        self.key = "low" if self.key == "sample" else "sample"
        await self.deploy()
        self.restarted = True

    async def run(self) -> None:
        """One run, in a random mode, then the checks that hold for it."""

        self.calls.clear()
        self.processed.clear()
        self.moved = self.missed = self.canceled = self.crowded = False
        self.miss = {k for k in KEYS if self.rng.random() < 0.08}
        roll, kw = self.rng.random(), {}
        if roll < 0.12:
            kw = {"keys": {"feed": "all"}}
        elif roll < 0.24:
            kw = {"keys": {"feed": sorted(self.rng.sample(KEYS, 2))}}
        elif roll < 0.3:
            kw = {"mode": "full"}
        before = await self.solera.outcomes("parse", *STORED)
        self.cleared.clear()
        run = await self.solera.run("parse", expect=None, timeout=60, **kw)
        self.miss = set()
        if self.unsaid:  # the source's observer reports what moved, after the run
            feed = self.outside.feed
            await self.solera.commit_source("feed", upsert={k: feed[k] for k in self.unsaid if k in feed})
            self.unsaid.clear()
        for other in self.others:
            await self.solera.wait(other, timeout=60)
        self.others.clear()
        await self.failing()
        if run["request"]["status"] == "succeeded" and not self.canceled:
            self.suspect -= self.cleared
        fresh, self.restarted = self.restarted, False
        if self.canceled:  # its outputs stay partial: a reader asked now waits, across a restart
            if self.rng.random() < 0.5 and await self.solera.head("samples"):
                self.readers.append(await self.solera.submit("summary"))
                await self.solera.restart()
            return
        if self.crowded:
            return
        if not kw and not fresh and not self.moved:
            alone = {c[0] for c in self.calls if len(c) == 1}
            again = sorted(
                k for k, r in before.items() if r["outcome"] == "rejected" and not r["owed"] and k in alone
            )
            assert not again, f"called, rejected and unchanged: {again}"
        if self.moved or self.missed:
            return
        # A batch key is processed once, or once more by a retry pass if it was failing (a run
        # over every key, a list or in full walks it too).
        twice = sorted(k for k, n in Counter(self.processed).items() if n > 1 + (k in before))
        assert not twice, f"processed again ({kw}): {twice} in {self.calls}"

    async def failing(self) -> set[str]:
        """The keys failing now, each noted at its version upstream. Not a
        canceled one: it never waits, so it is owed, and no reader is let
        through while it is."""

        found = await self.solera.outcomes("parse", *STORED)
        keys = {k for k, record in found.items() if record["outcome"] != "canceled"}
        self.failed |= {(k, self.outside.feed[k]) for k in keys if k in self.outside.feed}
        return keys

    def match(
        self, view: dict, failing: set, suspect: set, states: int, start: int
    ) -> tuple[int, int] | None:
        """The first state upstream went through, from `start` to the read
        (`states`), whose fresh run `view` equals, values included, on every
        output key no key failing or in doubt produces: its index, and how
        many output keys that compared. None if there is none."""

        def exempt(key: str, v: str) -> bool:
            content = self.content.get((key, v)) or {}
            failed = content.get("fail") or (key, v) in self.failed
            return bool(failed) or key in failing or key in suspect

        for i in range(start, states):
            state, compared, ok = self.states[i], 0, True
            fresh: dict[str, str] = {}
            makers: dict[str, set] = {}
            for key, v in sorted(state.items()):
                for sample in self.content[(key, v)]["samples"]:
                    fresh[sample] = fresh.get(sample, "") + f"{key}{v};"
                    makers.setdefault(sample, set()).add((key, v))
            for sample in sorted(set(fresh) | set(view)):
                read = set(re.findall(r"(k\d+)(v\d+);", view.get(sample, "")))
                # A key failing at the state's version keeps rows of an older one.
                doubt = {key for key, v in read if exempt(key, v) or exempt(key, state.get(key, v))}
                if any(state.get(key) != v for key, v in read if key not in doubt):
                    ok = False  # a version of a key in no doubt, which this state does not hold
                    break
                if doubt or any(exempt(key, v) for key, v in makers.get(sample, set())):
                    continue
                if view.get(sample) != fresh.get(sample):
                    ok = False
                    break
                compared += 1
            if ok:
                return i, compared
        return None

    def fresh(self) -> tuple[dict, dict]:
        samples: dict[str, str] = {}
        by_id = {}
        for key, v in sorted(self.outside.feed.items()):
            spec = self.content[(key, v)]
            for s in spec["samples"]:
                k = s.lower() if self.key == "low" else s
                samples[k] = samples.get(k, "") + f"{key}{v};"
            if spec["by_id"]:
                by_id[key] = v
        return samples, by_id

    async def settle(self) -> None:
        """Every failure fixed upstream, every retry due: runs until nothing
        is owed. With one key's rows a call, no two keys share a sample."""

        self.settling = True
        feed = self.outside.feed
        for n, (key, v) in enumerate(sorted(feed.items())):
            spec = self.content[(key, v)]
            if spec["fail"] or not self.several:
                new = self.version(key)
                samples = spec["samples"] if self.several else [f"U{n}"]
                self.content[(key, new)] = {**spec, "fail": None, "samples": samples}
                feed[key] = new
        await self.solera.commit_source("feed", keys=dict(feed))
        self.states.append(dict(feed))
        for _ in range(8):
            self.solera.advance(3600)
            self.cleared.clear()
            await self.solera.retry_keys("parse", "all")  # a failed call computing a shared key is `failed`
            await self.solera.run("parse", expect=None, timeout=60)
            self.suspect -= self.cleared
            await self.failing()
            if not await self.solera.stale_keys("parse") and not await self.solera.outcomes("parse", *STORED):
                break


def compared_dir(tmp_path_factory) -> Path:
    """Where each history notes how many output keys its views compared,
    shared by every worker: the session checks a floor of them at its end
    (`conftest.pytest_sessionfinish`)."""

    root = tmp_path_factory.getbasetemp()
    if os.environ.get("PYTEST_XDIST_WORKER"):
        root = root.parent
    found = root / COMPARED
    found.mkdir(exist_ok=True)
    return found


@pytest.mark.parametrize("seed", range(HISTORIES))
async def test_key_14_random_histories_of_a_re_keyed_asset(solera, seed, tmp_path_factory):
    h = History(solera, seed)
    for key in KEYS[:4]:
        h.outside.feed[key] = h.version(key)
    await h.deploy()
    await solera.commit_source("feed", keys=dict(h.outside.feed))
    h.states.append(dict(h.outside.feed))
    for _ in range(h.rng.randint(4, 8)):
        roll = h.rng.random()
        if roll < 0.08:
            await h.new_life()
        elif roll < 0.14:
            await h.new_key_column()
        elif roll < 0.55:
            await h.mutate()
        if h.rng.random() < 0.5:
            solera.advance(60)  # transient retries come due
        if h.rng.random() < 0.1:
            await solera.restart()
        await h.run()
    await h.settle()
    samples, by_id = h.fresh()
    assert await solera.rows("samples") == samples
    assert await solera.rows("by_id") == by_id
    assert await solera.stale_keys("parse") == {}
    assert await solera.outcomes("parse", *STORED) == {}
    for reader in h.readers:  # each waited for a run that completed, at the latest the last
        detail = await solera.wait(reader, timeout=60)
        errors = [t.get("error") or "" for t in detail["tasks"]]
        # One asked before a key-column change, still waiting then, finds `samples` reset.
        reset = all("has no head" in e for e in errors)
        assert detail["request"]["status"] in ("succeeded", "skipped") or reset, errors
    # Each view is a fresh run's over a state upstream went through, at or after the previous
    # view's, on every output key nothing failing or in doubt produces.
    at, compared = 0, 0
    for view, failing, suspect, states in h.seen:
        found = h.match(view, failing, suspect, states, at)
        assert found is not None, (
            f"a reader saw samples mid-run: {view} (from state {at}: {h.states[at:states]})"
        )
        at, compared = found[0], compared + found[1]
    (compared_dir(tmp_path_factory) / str(seed)).write_text(str(compared))
