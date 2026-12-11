"""KEY: per-key assets and key outcomes (docs/behaviors.md)."""

import asyncio
import copy
import inspect
import json
import threading

import pytest
from solera import Abort, Rejected, Transient
from solera.sdk import (
    Incremental,
    OnChange,
    Output,
    Project,
    Result,
    Retry,
    Source,
    StaticPartitions,
    asset,
    job,
)
from solera.stores import FileStore, Patch

from tests.contract import test_sto as sto
from tests.contract.example import Example
from tests.contract.harness import Outside, Refused, SourceStore

table = sto.table  # the fixture: a Postgres store a test makes misbehave
INCOMPLETE = "upstream incomplete"  # why a reader of a partial head waits (STA-13)


async def decided(solera, run: dict, name: str) -> dict:
    """`name`'s task in the run once the engine has decided on it: held by
    a gate, or taken (no longer waiting)."""

    async def task() -> dict:
        [found] = [t for t in (await solera.get(f"/runs/{run['id']}"))["tasks"] if t["asset"] == name]
        return found

    async def done() -> bool:
        found = await task()
        return (found.get("held") or [None])[0] == INCOMPLETE or found["status"] not in (
            "queued",
            "claimable",
        )

    await solera.until(done)
    return await task()


class Unprocessable(Rejected):
    pass


STORED = ("rejected", "failed", "retrying", "canceled", "timed_out")  # the outcomes a key keeps


def files_project(root, content: dict, fn, *, written=None, build=None, **input) -> Project:
    """`files`, a keyed asset writing what changed in `content` since it last
    ran (a `Patch`), and `parse`, `fn` over each of its keys, writing
    `samples` keyed by `path`. Deploys of one `content` pass one `written`."""

    written = {} if written is None else written

    @asset(outputs=Output("files", keyed=True))
    def files():
        changed = {k: v for k, v in content.items() if written.get(k) != v}
        gone = [k for k in written if k not in content]
        written.clear()
        written.update(copy.deepcopy(content))
        return Patch(changed, remove=gone)

    parse = asset(
        fn, inputs={"file": Incremental("files", **input, each=True)}, outputs=Output("samples", key="path")
    )
    return Project(assets=[files, parse], default_store=FileStore(root / "data"), build=build)


def keyed_project(root, content: dict, fn, *, store=None, **decl) -> Project:
    """`files`, a keyed asset holding `content` as it is, and `parse`, `fn`
    over each of its keys, writing `rows` keyed by `path` (to `store`, if
    given); `decl` is the rest of `parse`'s declaration."""

    @asset(outputs=Output("files", keyed=True))
    def files():
        return dict(content)

    parse = asset(
        fn,
        inputs={"file": Incremental("files", each=True)},
        outputs=Output("rows", key="path", store="slow" if store else None),
        **decl,
    )
    stores = {"slow": store} if store else {}
    return Project(assets=[files, parse], stores=stores, default_store=FileStore(root / "data"))


def fed_project(root, outside: Outside, fn, *, retries=None, **input) -> Project:
    """`checks`, `fn` over each key of `feed`, a keyed source the outside
    serves, writing `checks` keyed by `id`."""

    checks = asset(
        fn,
        inputs={"row": Incremental("feed", each=True, **input)},
        outputs=Output("checks", key="id"),
        **({"retries": retries} if retries is not None else {}),
    )
    return Project(
        assets=[checks],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": SourceStore(root / "ext", outside)},
        default_store=FileStore(root / "data"),
    )


async def feed(solera, outside: Outside, **upserts) -> None:
    outside.feed.update(upserts)
    await solera.commit_source("feed", upsert=upserts)


def attempts_of(detail: dict, name: str) -> list[dict]:
    task = next(t for t in detail["tasks"] if t["asset"] == name)
    return detail["attempts"][task["id"]]


# -- KEY-1 ---------------------------------------------------------------------


async def test_key_1_a_per_key_asset_is_called_once_per_owed_key(solera):
    """`checks` over k1, k2 (changed) and k3 (removed), k4 unchanged: two
    calls, and one write holds k1's and k2's rows and removes k3's."""

    ex = await Example(solera).start()
    await ex.feed({"k1": "1", "k2": "1", "k3": "1", "k4": "1"})
    await ex.run("checks")
    assert sorted(ex.calls.pop("checks")) == ["k1", "k2", "k3", "k4"]
    await ex.feed({"k1": "2", "k2": "2"}, removes=["k3"])
    detail = await solera.run("checks")
    assert sorted(ex.calls["checks"]) == ["k1", "k2"]
    assert await solera.rows("checks") == {"k1": "2", "k2": "2", "k4": "1"}
    assert len(await solera.commits("checks", detail["request"]["id"])) == 1


async def test_key_1_removed_keys_lose_their_rows_without_a_call(solera):
    content, calls = {"a": {"text": "1"}, "b": {"text": "2"}}, []

    def parse(ctx, file: dict):
        calls.append(ctx.key)
        return [{"value": int(file["text"])}]

    await solera.deploy(files_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    del content["a"]
    calls.clear()
    await solera.run("parse", upstream=True)
    assert set(await solera.rows("samples", column="value")) == {"b"}
    assert calls == []


# -- KEY-2 ---------------------------------------------------------------------


def test_key_2_by_default_10000_keys_a_commit_and_64_at_once():
    file = Incremental("files", each=True)
    assert (file.batch_size, file.concurrency) == (10_000, 64)


async def test_key_2_batch_size_is_keys_per_commit_and_concurrency_keys_at_once(solera):
    """Seven keys in batches of three make three commits, never more than
    two calls at once."""

    live = {"now": 0, "max": 0}

    async def parse(ctx, file: dict):
        live["now"] += 1
        live["max"] = max(live["max"], live["now"])
        await asyncio.sleep(0.02)
        live["now"] -= 1
        return [{"value": file["n"]}]

    content = {f"k{i}": {"n": i} for i in range(7)}
    await solera.deploy(files_project(solera.root, content, parse, batch_size=3, concurrency=2))
    detail = await solera.run("parse", upstream=True)
    assert live["max"] == 2
    assert [a["keys"] for a in attempts_of(detail, "parse")] == [{"ok": 3}, {"ok": 3}, {"ok": 1}]
    assert len(await solera.commits("parse", detail["request"]["id"])) == 3
    assert len(await solera.rows("samples")) == 7


async def test_key_2_the_default_concurrency_runs_64_keys_at_once(solera):
    live = {"now": 0, "max": 0}

    async def parse(ctx, file: dict):
        live["now"] += 1
        live["max"] = max(live["max"], live["now"])
        await asyncio.sleep(0.05)
        live["now"] -= 1
        return [{"value": file["n"]}]

    await solera.deploy(files_project(solera.root, {f"k{i:03}": {"n": i} for i in range(100)}, parse))
    detail = await solera.run("parse", upstream=True)
    assert live["max"] == 64
    assert [a["keys"] for a in attempts_of(detail, "parse")] == [{"ok": 100}]


async def test_key_2_the_assets_concurrency_caps_partitions_each_at_its_keys_concurrency(solera):
    """`@asset(concurrency=2)` with per-key `concurrency=2`: at most 2 x 2
    calls at once, at most 2 in any partition."""

    days = StaticPartitions(["d1", "d2", "d3"])
    live: dict[str, int] = {}
    peak = {"all": 0, "one": 0}

    @asset(outputs=Output("files", keyed=True), partitions={"day": days})
    def files(ctx):
        return {f"{ctx.partition}-{i}": i for i in range(3)}

    @asset(
        inputs={"file": Incremental("files", each=True, concurrency=2)},
        outputs=Output("rows", key="path"),
        partitions={"day": days},
        concurrency=2,
    )
    async def parse(ctx, file: int):
        live[ctx.partition] = live.get(ctx.partition, 0) + 1
        peak["all"] = max(peak["all"], sum(live.values()))
        peak["one"] = max(peak["one"], live[ctx.partition])
        await asyncio.sleep(0.05)
        live[ctx.partition] -= 1
        return [{"n": file}]

    await solera.deploy(Project(assets=[files, parse], default_store=FileStore(solera.root / "data")))
    await solera.run("files", partitions="all")
    await solera.run("parse", partitions="all")
    assert 2 < peak["all"] <= 4 and peak["one"] == 2


async def test_key_2_a_cancel_interrupts_keys_still_waiting_for_a_slot(solera):
    """With concurrency=1, b runs and hangs while c and d wait for a slot. A
    cancel interrupts the call in flight and the keys never started alike:
    all three canceled, and retried together."""

    started, release = asyncio.Event(), asyncio.Event()

    @asset(outputs=Output("files", keyed=True))
    def files():
        return {"a": 1, "b": 2, "c": 3, "d": 4}

    @asset(
        inputs={"file": Incremental("files", concurrency=1, each=True)}, outputs=Output("rows", key="path")
    )
    async def parse(ctx, file: int):
        if ctx.key != "a":
            started.set()
            await release.wait()
        return [{"n": file}]

    project = Project(assets=[files, parse], default_store=FileStore(solera.root / "data"))
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("files")
    run = await solera.submit("parse")
    await solera.until(started.is_set)
    await solera.cancel(run["id"])
    [attempt] = attempts_of(await solera.wait(run), "parse")
    assert attempt["keys"] == {"ok": 1, "canceled": 3}  # c and d too, never started
    canceled = await solera.outcomes("parse", "canceled")
    assert {k: r["outcome"] for k, r in canceled.items()} == dict.fromkeys("bcd", "canceled")
    release.set()
    await solera.retry_keys("parse", "canceled")
    assert set(await solera.rows("rows", column="n")) == set("abcd")


# -- KEY-4 ---------------------------------------------------------------------


async def test_key_4_returning_none_changes_nothing_and_removing_is_explicit(solera):
    """A call returning None keeps the key's previous rows;
    `Patch(None, remove=[ctx.key])` removes them; a Patch for any other key
    fails the call."""

    content = {"a": {"v": 1}, "b": {"v": 1}, "c": {"v": 1}}
    mode = dict.fromkeys(content, "rows")

    def parse(ctx, file: dict):
        if mode[ctx.key] == "none":
            return None
        if mode[ctx.key] == "remove":
            return Patch(None, remove=[ctx.key])
        if mode[ctx.key] == "other":
            return Patch(None, remove=["a"])
        return [{"v": file["v"]}]

    await solera.deploy(files_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"a": 1, "b": 1, "c": 1}
    for key in content:
        content[key] = {"v": 2}
    mode.update(a="none", b="remove", c="other")
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"a": 1, "c": 1}  # a unchanged, b removed, c kept
    assert (await solera.outcomes("parse"))["c"]["outcome"] == "failed"


async def test_key_4_a_key_given_no_rows_does_not_exist(solera):
    content = {"a": {"n": [1]}, "b": {"n": []}}

    def parse(ctx, file: dict):
        return [{"v": n} for n in file["n"]]

    await solera.deploy(files_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    assert sorted(await solera.keys("samples")) == ["a"]
    assert (await solera.outcomes("parse"))["b"]["outcome"] == "ok"  # processed: it has no rows
    content["b"] = {"n": [2]}
    await solera.run("parse", upstream=True)
    assert sorted(await solera.keys("samples")) == ["a", "b"]
    content["b"] = {"n": []}
    await solera.run("parse", upstream=True)
    assert sorted(await solera.keys("samples")) == ["a"]
    assert await solera.rows("samples") == {"a": 1}


# -- KEY-6 ---------------------------------------------------------------------


def busy_project(root, tries: list, *, automations=()) -> Project:
    """`items` (keyed, one key `a`) -> `checks`, per key, whose first call
    is told to come back in a minute."""

    @asset(outputs=Output("items", key="id"))
    def items():
        return [{"id": "a", "v": 1}]

    @asset(
        inputs={"item": Incremental("items", each=True)},
        outputs=Output("checks", key="id"),
        automations=automations,
    )
    def checks(ctx, item: list):
        tries.append(ctx.key)
        if len(tries) == 1:
            raise Transient("busy", retry_after=60)
        return [{"v": item[0]["v"]}]

    return Project(assets=[items, checks], default_store=FileStore(root / "data"))


async def test_key_6_an_automated_per_key_asset_retries_its_due_keys_on_its_own(solera):
    tries = []
    await solera.deploy(busy_project(solera.root, tries, automations=OnChange()))
    await solera.run("checks", upstream=True)
    assert (await solera.outcomes("checks"))["a"]["outcome"] == "retrying"
    await solera.settle(0.3)
    assert tries == ["a"]  # not due yet: nothing comes back early
    solera.advance(61)

    async def healed():
        return (await solera.outcomes("checks"))["a"]["outcome"] == "ok"

    await solera.until(healed)
    assert tries == ["a", "a"]
    assert await solera.rows("checks") == {"a": 1}


async def test_key_6_a_run_by_hand_picks_its_due_keys_up_on_its_next_run(solera):
    tries = []
    await solera.deploy(busy_project(solera.root, tries))
    await solera.run("checks", upstream=True)
    before = len(await solera.runs())
    solera.advance(61)
    await solera.settle(0.3)
    assert tries == ["a"] and len(await solera.runs()) == before  # nothing automated: nothing starts
    await solera.run("checks")
    assert tries == ["a", "a"] and (await solera.outcomes("checks"))["a"]["outcome"] == "ok"


async def test_key_6_with_no_input_head_the_retry_clock_waits(solera):
    """F20: `checks` (automated) owes a forced retry when a move leaves
    `items` with no head. Hours pass: no run starts, tick after tick."""

    def project(store):
        @asset(outputs=Output("items", key="id", store=store))
        def items():
            return [{"id": "a"}]

        @asset(
            inputs={"item": Incremental("items", each=True)},
            outputs=Output("checks", key="id"),
            automations=OnChange(),
        )
        def checks(ctx, item: list):
            raise RuntimeError("bad")

        root = solera.root
        return Project(
            assets=[items, checks],
            stores={"other": FileStore(root / "other")},
            default_store=FileStore(root / "data"),
        )

    await solera.deploy(project(None))
    await solera.run("checks", upstream=True)
    await solera.post("/assets/checks/keys:retry", {"classes": ["failed"]})
    await solera.deploy(project("other"))  # `items` moves: no head until it writes
    assert await solera.head("items") is None
    await solera.settle(0.2)
    before = len(await solera.runs())
    for _ in range(3):
        solera.advance(3600)
        await solera.settle(0.2)
    assert len(await solera.runs()) == before


# -- KEY-7 ---------------------------------------------------------------------


async def test_key_7_a_forced_retry_calls_each_matching_key_once(solera):
    tries = {"n": 0}

    def parse(file: dict):
        tries["n"] += 1
        if tries["n"] < 3:
            raise Unprocessable("bad")
        return [{"value": 1}]

    await solera.deploy(files_project(solera.root, {"a": {"text": "1"}}, parse))
    await solera.run("parse", upstream=True)
    with pytest.raises(Refused):
        await solera.retry_keys("files", "failed")
    with pytest.raises(Refused):
        await solera.retry_keys("parse", "broken")
    await solera.retry_keys("parse", "failed")  # no rejected key is retried for this
    assert tries["n"] == 1
    await solera.retry_keys("parse", "rejected")
    assert tries["n"] == 2  # once per request, rejected again
    await solera.run("parse")
    assert tries["n"] == 2
    await solera.retry_keys("parse", "all")
    assert tries["n"] == 3
    assert await solera.outcomes("parse", *STORED) == {}


async def test_key_7_a_forced_retry_runs_after_its_source_reverts(solera):
    """`checks` rejects k1 at version 1; the source goes to 2 and back to 1
    (the net change: nothing). A forced retry of rejected keys still calls it."""

    outside, calls, failing = Outside(), [], [True]

    async def checks(ctx, row: list):
        calls.append(ctx.key)
        if failing[0]:
            raise Rejected("reject once")
        return [{"v": row[0]["v"]}]

    await solera.deploy(fed_project(solera.root, outside, checks))
    await feed(solera, outside, k1="1")
    await solera.run("checks")
    failing[0] = False
    for v in ("2", "1"):
        await feed(solera, outside, k1=v)
    calls.clear()
    await solera.retry_keys("checks", "rejected")
    assert calls == ["k1"]
    assert await solera.outcomes("checks", *STORED) == {}
    assert await solera.rows("checks") == {"k1": "1"}


# -- KEY-8 ---------------------------------------------------------------------


async def batches_of(solera, detail: dict, name: str) -> list[list[str]]:
    """What each batch of `name`'s task in a run was called on, in order:
    the lines its producer logged (`ctx.log`), read back attempt by attempt
    (`GET /runs/{id}/attempts/{attempt}/logs`); a batch that called nothing
    is left out."""

    out = []
    for attempt in attempts_of(detail, name):
        path = f"/runs/{detail['request']['id']}/attempts/{attempt['id']}/logs"
        lines = (await solera.request("GET", path, ok=False)).text.splitlines()
        if called := sorted(json.loads(line)["message"] for line in lines if line):
            out.append(called)
    return out


async def test_key_8_retries_and_new_changes_alternate(solera):
    """Four keys fail; a deploy fixes the bug as four other keys arrive. In
    batches of two, retries and new changes take turns: new keys keep
    flowing while retries are owed. Every key is called once. (A failed key
    that also changed upstream: the next test.)"""

    content, written = {f"r{i}": {"n": 1} for i in range(4)}, {}
    broken = {"on": True}

    def parse(ctx, file: dict):
        ctx.log(f"{ctx.key}@{file['n']}")
        if broken["on"]:
            raise ValueError("bug")
        return [{"n": file["n"]}]

    await solera.deploy(files_project(solera.root, content, parse, written=written, batch_size=2))
    await solera.run("parse", upstream=True)
    assert set(await solera.outcomes("parse", "failed")) == set(content)
    broken["on"] = False
    content.update({f"n{i}": {"n": 1} for i in range(4)})
    fixed = files_project(solera.root, content, parse, written=written, batch_size=2, build="fixed")
    await solera.deploy(fixed)
    await solera.run("files")
    batches = await batches_of(solera, await solera.run("parse"), "parse")

    kinds = [{call[0] for call in batch} for batch in batches]  # "r": retried, "n": new
    assert kinds.count({"r"}) == 2 and kinds.count({"n"}) == 2, batches
    assert all(a != b for a, b in zip(kinds, kinds[1:], strict=False)), batches  # they take turns
    calls = [call for batch in batches for call in batch]
    assert sorted(calls) == sorted(f"{k}@1" for k in content)  # each once
    assert await solera.outcomes("parse", *STORED) == {}
    assert await solera.rows("samples", column="n") == {k: v["n"] for k, v in content.items()}


async def test_key_8_a_run_finishes_every_pass_it_began(solera):
    """`checks` (batches of 2) has a failed key; feed commits k1, k2, k3 and
    a forced retry runs: its batches alternate between the new changes and
    the retry, and it delivers every key before it ends."""

    outside, broken = Outside(), {"bad"}

    async def checks(ctx, row: list):
        if ctx.key in broken:
            raise RuntimeError("down")
        return [{"v": row[0]["v"]}]

    await solera.deploy(fed_project(solera.root, outside, checks, retries=Retry(0), batch_size=2))
    await feed(solera, outside, a="1", bad="1")
    await solera.run("checks")
    assert sorted(await solera.keys("checks")) == ["a"]  # `bad` failed

    broken.clear()
    await feed(solera, outside, k1="1", k2="1", k3="1")
    [detail] = await solera.retry_keys("checks", "failed")
    assert detail["request"]["status"] == "succeeded"
    assert sorted(await solera.keys("checks")) == ["a", "bad", "k1", "k2", "k3"]
    assert (await solera.head("checks"))["materialized"] and await solera.stale("checks") == []


async def test_key_8_a_due_key_that_changed_upstream_is_processed_once_at_its_new_version(solera):
    outside, calls, busy = Outside(), [], {"k1"}

    async def checks(ctx, row: list):
        calls.append(ctx.key)
        if ctx.key in busy:
            raise Transient("busy", retry_after=60)
        return [{"v": row[0]["v"]}]

    await solera.deploy(fed_project(solera.root, outside, checks))
    await feed(solera, outside, k1="1")
    await solera.run("checks")
    busy.clear()
    await feed(solera, outside, k1="2")
    solera.advance(61)  # due, and owed for its change
    calls.clear()
    await solera.run("checks")
    assert calls == ["k1"]
    assert await solera.rows("checks") == {"k1": "2"}


# -- KEY-9 ---------------------------------------------------------------------


async def test_key_9_a_user_cancel_commits_finished_keys_and_leaves_the_rest_owed(solera):
    """Cancel while b and d run: a, c and e (removed) commit; b and d stay
    owed and show `canceled`. Nothing starts a run for them alone; the next
    run processes them."""

    content = dict.fromkeys("abcde", 1)
    hang, started, finished, release = set(), set(), set(), asyncio.Event()

    async def parse(ctx, file: int):
        if ctx.key in hang:
            started.add(ctx.key)
            await release.wait()
        finished.add(ctx.key)
        return [{"n": file}]

    await solera.deploy(keyed_project(solera.root, content, parse), cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("parse", upstream=True)
    content.update(dict.fromkeys("abcd", 2))
    del content["e"]
    hang.update("bd")
    finished.clear()
    await solera.run("files")
    run = await solera.submit("parse")
    await solera.until(lambda: started == {"b", "d"} and finished >= {"a", "c"})
    await solera.cancel(run["id"])
    assert (await solera.wait(run))["request"]["status"] == "canceled"
    assert await solera.rows("rows", column="n") == {"a": 2, "b": 1, "c": 2, "d": 1}
    assert set(await solera.outcomes("parse", "canceled")) == {"b", "d"}
    assert set(await solera.stale_keys("parse")) == {"b", "d"}
    before = len(await solera.runs())
    solera.advance(86_400)
    await solera.settle(0.3)
    assert len(await solera.runs()) == before
    hang.clear()
    release.set()
    await solera.run("parse")
    assert await solera.rows("rows", column="n") == {"a": 2, "b": 2, "c": 2, "d": 2}
    assert await solera.outcomes("parse", *STORED) == {}


async def test_key_9_a_timeout_counts_a_try_comes_due_after_backoff_and_fails_past_retries(solera):
    async def parse(ctx, file: int):
        if ctx.key == "b":
            await asyncio.sleep(30)
        return [{"n": file}]

    project = keyed_project(solera.root, {"a": 1, "b": 2}, parse, timeout=0.3, retries=Retry(1, delay=0))
    await solera.deploy(project, heartbeat_seconds=0.1)
    await solera.run("files")
    detail = await solera.run("parse", expect=None)
    attempt, *rest = attempts_of(detail, "parse")
    assert attempt["outcome"] == "failed" and attempt["keys"] == {"ok": 1, "timed_out": 1}
    assert [a["outcome"] for a in rest] == ["skipped"]  # the retry finds nothing due yet
    assert set(await solera.rows("rows", column="n")) == {"a"}
    b = (await solera.outcomes("parse"))["b"]
    assert (b["outcome"], b["tries"], b["eligible"]) == ("timed_out", 1, False)
    assert b["next_at"] >= b["last"] + 60
    solera.advance(61)
    assert (await solera.outcomes("parse"))["b"]["eligible"]
    await solera.run("parse", expect=None)
    b = (await solera.outcomes("parse"))["b"]
    assert b["outcome"] == "failed" and b["tries"] > 1  # past retries=1


async def test_key_9_a_user_cancel_during_a_timeout_drain_makes_its_keys_canceled(solera):
    stored, release = asyncio.Event(), asyncio.Event()

    class SlowStore(FileStore):
        async def store(self, write, prior, partition):
            stored.set()
            await release.wait()
            return await super().store(write, prior, partition)

    async def parse(ctx, file: int):
        if ctx.key == "b":
            await asyncio.sleep(60)
        return [{"n": file}]

    project = keyed_project(
        solera.root, {"a": 1, "b": 2}, parse, store=SlowStore(solera.root / "slow"), timeout=0.3
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.1)
    await solera.run("files")
    run = await solera.submit("parse")
    await solera.until(stored.is_set)  # the timeout drain is storing `a`
    await solera.cancel(run["id"])
    await solera.settle(0.5)  # the cancel reaches the worker with its next beat
    release.set()
    await solera.wait(run)
    b = (await solera.outcomes("parse"))["b"]
    assert (b["outcome"], b["tries"], b["next_at"]) == ("canceled", 0, None)


# -- KEY-11 --------------------------------------------------------------------

CONTENT = {
    "a.csv": {"text": "1"},
    "bad.csv": {"text": "reject"},
    "bug.csv": {"text": "bug"},
    "draft-1.csv": {"text": "2"},
    "notes.txt": {"text": "3"},
}


def console_project(root, content: dict, parts: dict) -> Project:
    """`files` -> `parse` (per key, `*.csv` but drafts), `parted` -> `consume`
    (by day, `files` a dep), and `notify`, a job."""

    @asset(outputs=Output("files", keyed=True))
    def files():
        return dict(content)

    @asset(
        inputs={"file": Incremental("files", include="*.csv", exclude={"drafts": "draft-*"}, each=True)},
        outputs=Output("samples", key="path"),
    )
    def parse(file: dict):
        if file["text"] == "reject":
            raise Unprocessable("empty file")
        if file["text"] == "bug":
            raise ValueError("unexpected header")
        return [{"value": int(file["text"])}]

    days = StaticPartitions(["x", "y"])

    @asset(outputs=Output("parts", keyed=True), partitions={"day": days})
    def parted(ctx):
        return dict(parts[ctx.partition])

    @asset(inputs={"parts": Incremental(batch_size=1)}, partitions={"day": days}, deps=["files"])
    def consume(parts: dict):
        return {"n": len(parts)}

    @job
    def notify(ctx):
        ctx.log("done")

    return Project(
        assets=[files, parse, parted, consume, notify], name="console", default_store=FileStore(root / "data")
    )


async def console(solera) -> dict:
    """The console's project, served: its `files`' content, to change."""

    content = {k: dict(v) for k, v in CONTENT.items()}
    parts = {"x": {"k1": 1, "k2": 2}, "y": {"k1": 1}}
    await solera.deploy(console_project(solera.root, content, parts))
    return content


async def test_key_11_explain_says_why_a_key_is_or_is_not_there(solera):
    content = await console(solera)
    await solera.run("parse", upstream=True)

    ok = await solera.explain("parse", "a.csv")
    assert (ok["verdict"], ok["input"], ok["upstream"], ok["upstream_partition"]) == (
        "ok",
        "file",
        "files",
        "",
    )
    assert ok["outputs"] == {
        "samples": {"present": True, "generation": ok["outputs"]["samples"]["generation"]}
    }
    assert ok["last"]["outcome"] == "ok" and ok["last_ok"] == ok["last"]
    assert ok["last_ok"]["generation"] == ok["upstream_generation"]
    assert ok["patterns"]["included"] and ok["patterns"]["excluded_by"] is None
    assert ok["patterns"]["pending"] is None and ok["outcome"] is None

    failing = await solera.explain("parse", "bad.csv")
    assert failing["verdict"] == "failing" and failing["outcome"]["outcome"] == "rejected"
    assert failing["last"]["outcome"] == "rejected" and failing["last_ok"] is None
    excluded = await solera.explain("parse", "draft-1.csv")
    assert excluded["verdict"] == "excluded" and excluded["patterns"]["excluded_by"] == "drafts"
    assert (await solera.explain("parse", "notes.txt"))["verdict"] == "not_matched"
    assert (await solera.explain("parse", "ghost.csv"))["verdict"] == "absent"

    # The upstream moves on: a changed key is pending, a deleted one removed.
    content["a.csv"] = {"text": "7"}
    del content["bug.csv"]
    content["new.csv"] = {"text": "8"}
    await solera.run("files")
    pending = await solera.explain("parse", "a.csv")
    assert pending["verdict"] == "pending"
    assert pending["last_ok"]["generation"] != pending["upstream_generation"]
    assert (await solera.explain("parse", "new.csv"))["verdict"] == "pending"
    gone = await solera.explain("parse", "bug.csv")  # never ok: its outcome went with it (KEY-12)
    assert gone["verdict"] == "removed"
    await solera.run("parse")
    assert (await solera.explain("parse", "bug.csv"))["verdict"] == "removed"
    assert (await solera.explain("parse", "a.csv"))["verdict"] == "ok"

    with pytest.raises(Refused) as refused:
        await solera.explain("files", "a.csv")
    assert refused.value.status == 400
    with pytest.raises(Refused) as refused:
        await solera.explain("parse", "a.csv", partition="x")
    assert refused.value.status == 404
    await solera.run("parted", partitions=["y"])  # a plain Incremental input never delivered
    consume = await solera.explain("consume", "k1", partition="y")
    assert consume["verdict"] == "pending"
    assert consume["last"] is None and consume["outputs"] == {}


async def test_key_11_explain_a_key_restored_after_its_removal_is_pending(solera):
    content = await console(solera)
    await solera.run("parse", upstream=True)
    original = content.pop("a.csv")
    await solera.run("parse", upstream=True)  # the removal is delivered: no row holds it
    content["a.csv"] = original  # back as it was: written again, at a generation of its own
    await solera.run("files")

    restored = await solera.explain("parse", "a.csv")
    assert restored["last"]["outcome"] == "removed"
    assert restored["last_ok"]["generation"] != restored["upstream_generation"]  # a new write of it
    assert restored["outputs"]["samples"]["present"] is False
    assert restored["verdict"] == "pending"
    await solera.run("parse")
    delivered = await solera.explain("parse", "a.csv")
    assert delivered["verdict"] == "ok" and delivered["outputs"]["samples"]["present"] is True


# -- target (PR 2) ---------------------------------------------------------------


class Checks:
    """`checks`, per key over `feed` (a keyed source the outside serves),
    served. Each call is logged in `calls`; a key in `failing` raises what
    it maps to; a key in `during` awaits that step first, once. `decl` is
    the rest of `checks`' input (`batch_size=`), its `version=` and
    `retries=` (none by default), and the project's `build=`."""

    def __init__(self, solera, **decl):
        self.solera, self.outside, self.decl = solera, Outside(), decl
        self.calls: list[str] = []
        self.failing: dict[str, BaseException] = {}
        self.during: dict = {}

    def project(self) -> Project:
        me, decl = self, dict(self.decl)
        build, version = decl.pop("build", None), decl.pop("version", "1")
        retries = decl.pop("retries", Retry(0))

        @asset(
            inputs={"row": Incremental("feed", each=True, **decl)},
            outputs=Output("checks", key="id"),
            version=version,
            retries=retries,
        )
        async def checks(ctx, row: list):
            me.calls.append(ctx.key)
            if (step := me.during.pop(ctx.key, None)) is not None:
                await step()
            if ctx.key in me.failing:
                raise me.failing[ctx.key]
            return [{"v": row[0]["v"]}]

        root = self.solera.root
        return Project(
            assets=[checks],
            sources=[Source("feed", key="id", store="ext")],
            stores={"ext": SourceStore(root / "ext", self.outside)},
            default_store=FileStore(root / "data"),
            build=build,
        )

    async def deploy(self, **decl) -> "Checks":
        self.decl |= decl
        await self.solera.deploy(self.project(), cancel_grace=0.2, heartbeat_seconds=0.1)
        return self

    async def feed(self, *, removes=(), **upserts) -> None:
        self.outside.feed.update(upserts)
        for k in removes:
            self.outside.feed.pop(k, None)
        await self.solera.commit_source("feed", upsert=upserts, remove=list(removes))

    async def run(self, **fields) -> list[str]:
        """A run of `checks`, however it ends: the keys it called."""

        before = len(self.calls)
        await self.solera.run("checks", expect=None, **fields)
        return sorted(self.calls[before:])


def kinds(rows: dict) -> dict[str, str]:
    return {k: r["outcome"] for k, r in rows.items()}


# -- KEY-3 (target) ----------------------------------------------------------------


async def test_key_3_a_failure_whose_input_goes_back_to_what_the_partition_held_is_moot(solera):
    """k1 is processed at 1, then rejected at 2; feed puts k1 back at 1: its
    failure goes, it is not stale, and no run calls it again."""

    c = await Checks(solera).deploy()
    await c.feed(k1="1", k2="1")
    await c.run()
    c.failing["k1"] = Unprocessable("bad row")
    await c.feed(k1="2")
    assert await c.run() == ["k1"]
    assert kinds(await solera.outcomes("checks", *STORED)) == {"k1": "rejected"}
    await c.feed(k1="1")  # back at what the partition holds
    assert "k1" not in await solera.stale_keys("checks")
    assert await solera.outcomes("checks", *STORED) == {}
    assert (await solera.outcomes("checks"))["k1"]["owed"] is False
    assert await c.run() == []
    assert await solera.rows("checks") == {"k1": "1", "k2": "1"}


async def test_key_3_rejected_and_failed_keys_keep_their_output_and_never_block_the_others(solera):
    """A rejected key waits for a new input; a failed one also gets one try
    per new deploy; both keep their previous output while `ok` commits."""

    c = await Checks(solera).deploy()
    await c.feed(a="1", b="1", ok="1")
    await c.run()
    c.failing |= {"a": Unprocessable("empty file"), "b": RuntimeError("bug")}
    await c.feed(a="2", b="2", ok="2")
    assert await c.run() == ["a", "b", "ok"]
    assert await solera.rows("checks") == {"a": "1", "b": "1", "ok": "2"}
    assert kinds(await solera.outcomes("checks", *STORED)) == {"a": "rejected", "b": "failed"}
    assert await c.run() == []
    await c.feed(a="3")
    assert await c.run() == ["a"]  # a new input
    await c.deploy(build="2")
    assert await c.run() == ["b"]  # a new deploy: one try
    assert await c.run() == []


async def test_key_3_a_transient_key_backs_off_doubling_until_retry_for_then_fails(solera):
    """1 min, doubling; `retry_after` honoured; past `retry_for` (24 h unless the
    error says), failed. A key's tries are timed by the worker's clock, which
    is the wall's, not the one `advance` moves: `v` is retried at once and
    gives up within a second."""

    assert Transient("busy").retry_for == "24h"
    c = await Checks(solera).deploy()
    await c.feed(t="1", w="1", v="1")
    c.failing |= {
        "t": Transient("busy"),
        "w": Transient("busy", retry_after=300),
        "v": Transient("busy", retry_after=0, retry_for=0.2),
    }
    await c.run()
    stored = await solera.outcomes("checks", *STORED)
    assert kinds(stored) == {"t": "retrying", "w": "retrying", "v": "retrying"}
    assert stored["t"]["next_at"] - stored["t"]["last"] == pytest.approx(60, abs=1)
    assert stored["w"]["next_at"] - stored["w"]["last"] == pytest.approx(300, abs=1)  # retry_after

    async def gave_up():
        assert set(await c.run()) <= {"v"}  # v is due from the next whole second; t and w are not
        return (await solera.outcomes("checks"))["v"]["outcome"] == "failed"

    await solera.until(gave_up)
    solera.advance(61)
    assert await c.run() == ["t"]
    stored = await solera.outcomes("checks", *STORED)
    assert kinds(stored) == {"t": "retrying", "w": "retrying", "v": "failed"}
    assert (stored["t"]["tries"], stored["t"]["next_at"] - stored["t"]["last"]) == (
        2,
        pytest.approx(120, abs=1),
    )
    assert await solera.rows("checks") == {}


async def test_key_3_abort_fails_the_whole_attempt_and_nothing_commits(solera):
    c = await Checks(solera).deploy()
    await c.feed(a="1", b="1")
    await c.run()
    c.failing["b"] = Abort("the database is down")
    await c.feed(a="2", b="2")
    detail = await solera.run("checks", expect="failed")
    assert await solera.commits("checks", detail["request"]["id"]) == []
    assert await solera.rows("checks") == {"a": "1", "b": "1"}
    assert set(await solera.stale_keys("checks")) == {"a", "b"}


# -- KEY-5 (target) ----------------------------------------------------------------


async def test_key_5_a_failing_key_stays_owed_until_it_succeeds(solera):
    """k1 ok at 5 with feed at 6: ok, owed. k2 fails at 2 while the
    partition holds 1: failed and owed, until it succeeds."""

    c = await Checks(solera).deploy()
    await c.feed(k1="5", k2="1")
    await c.run()
    c.failing["k2"] = RuntimeError("bug")
    await c.feed(k2="2")
    await c.run()
    await c.feed(k1="6")
    rows = await solera.outcomes("checks")
    assert (rows["k1"]["outcome"], rows["k1"]["owed"]) == ("ok", True)
    assert (rows["k2"]["outcome"], rows["k2"]["owed"]) == ("failed", True)
    c.failing.clear()
    await c.deploy(build="2")
    assert await c.run() == ["k1", "k2"]
    rows = await solera.outcomes("checks")
    assert [(rows[k]["outcome"], rows[k]["owed"]) for k in ("k1", "k2")] == [("ok", False)] * 2


async def test_key_5_a_key_that_never_succeeded_and_is_removed_upstream_owes_nothing(solera):
    c = await Checks(solera).deploy()
    await c.feed(k1="1", k3="1")
    c.failing["k3"] = RuntimeError("bug")
    await c.run()
    assert (await solera.outcomes("checks"))["k3"]["owed"] is True
    await c.feed(removes=["k3"])
    assert await solera.outcomes("checks", *STORED) == {}  # its outcome goes
    assert not any(r["owed"] for r in (await solera.outcomes("checks")).values())


# -- KEY-10 (target) ---------------------------------------------------------------


async def test_key_10_a_definition_change_calls_a_failing_key_again_and_its_failure_goes_once_it_succeeds(
    solera,
):
    c = await Checks(solera).deploy()
    await c.feed(k1="1", k2="1")
    await c.run()
    c.failing["k1"] = RuntimeError("bug")
    await c.feed(k1="2")
    await c.run()
    c.failing.clear()
    await c.deploy(version="2")
    assert await c.run() == ["k1", "k2"]
    assert await solera.outcomes("checks", *STORED) == {}
    assert await solera.rows("checks") == {"k1": "2", "k2": "1"}


@pytest.mark.parametrize("full", ["definition", "by hand"])
async def test_key_10_nothing_is_cleared_and_a_key_failing_again_keeps_its_failure_and_last_good_output(
    solera, full
):
    """`checks`, a key a batch, has z failing at 2 over its row at 1; a full
    run (v2, or asked for by hand) calls every key. Once its first batch has
    committed, z still shows its failure; z fails again: still failed and
    owed, its row still at 1."""

    c = await Checks(solera, batch_size=1).deploy()
    await c.feed(a="1", b="1", z="1")
    await c.run()
    c.failing["z"] = RuntimeError("bug")
    await c.feed(z="2")
    await c.run()
    seen = {}

    async def look():
        seen.update(kinds(await solera.outcomes("checks", *STORED)))

    c.during["b"] = look  # a's batch has committed
    if full == "definition":
        await c.deploy(version="2")
    assert await c.run(**({"mode": "full"} if full == "by hand" else {})) == ["a", "b", "z"]
    assert seen == {"z": "failed"}
    z = (await solera.outcomes("checks"))["z"]
    assert (z["outcome"], z["owed"]) == ("failed", True)
    assert await solera.rows("checks") == {"a": "1", "b": "1", "z": "1"}


# -- KEY-12 (target) ---------------------------------------------------------------


async def test_key_12_a_key_that_never_succeeded_and_is_removed_upstream_is_owed_nothing(solera):
    """`items` adds k6; `checks` fails on it at its first try; `items`
    removes k6: `checks` is not stale for k6, no run delivers its removal,
    and its outcome goes."""

    ex = await Example(solera).start()
    await ex.feed({"k1": "1"})
    await ex.run("checks")
    ex.failing["k6"] = RuntimeError("bug")
    await ex.feed({"k6": "1"})
    await ex.run("checks")
    assert kinds(await solera.outcomes("checks", *STORED)) == {"k6": "failed"}
    await ex.feed(removes=["k6"])
    assert await solera.stale_keys("checks") == {}
    assert await solera.stale("checks") == []
    assert await solera.outcomes("checks", *STORED) == {}
    detail = await solera.run("checks")
    assert await solera.commits("checks", detail["request"]["id"]) == []
    assert all("removed" not in a.get("keys", {}) for a in attempts_of(detail, "checks"))


# -- KEY-13 (target) ---------------------------------------------------------------


async def test_key_13_a_full_run_resets_nothing_and_never_empties_the_output(solera):
    """`checks` holds k1, k2, x9, and `feed` holds k1, k2, k3. Its full run
    (v2), a key a batch, calls k1, k2 and k3 and removes x9; every key it
    holds stays readable, and it stays complete, throughout."""

    c = await Checks(solera, batch_size=1).deploy()
    await c.feed(k1="1", k2="1", x9="1")
    await c.run()
    await c.feed(k3="1", removes=["x9"])
    held = []

    async def look():
        held.append((sorted(await solera.keys("checks")), (await solera.head("checks"))["materialized"]))

    c.during |= {"k1": look, "k2": look, "k3": look}
    await c.deploy(version="2")
    assert await c.run() == ["k1", "k2", "k3"]
    assert held == [(["k1", "k2", "x9"], True)] * 3
    assert sorted(await solera.keys("checks")) == ["k1", "k2", "k3"]
    assert await solera.stale("checks") == []


async def test_key_13_a_full_run_by_hand_makes_every_key_due_and_a_canceled_one_resumes(solera):
    """Nothing changed: a full run asked for by hand calls every key, a key a
    batch. Canceled at k3, the next run calls k3 and k4 alone."""

    c = await Checks(solera, batch_size=1).deploy()
    await c.feed(k1="1", k2="1", k3="1", k4="1")
    await c.run()
    assert await c.run(mode="full") == ["k1", "k2", "k3", "k4"]
    started, release = asyncio.Event(), asyncio.Event()

    async def hang():
        started.set()
        await release.wait()

    c.during["k3"] = hang
    before = len(c.calls)
    run = await solera.submit("checks", mode="full")
    await solera.until(started.is_set)
    await solera.cancel(run["id"])
    assert (await solera.wait(run))["request"]["status"] == "canceled"
    release.set()
    assert sorted(c.calls[before:]) == ["k1", "k2", "k3"]
    assert sorted(await solera.keys("checks")) == ["k1", "k2", "k3", "k4"]
    assert set(await solera.stale_keys("checks")) == {"k3", "k4"}  # still due
    assert await c.run() == ["k3", "k4"]
    assert await c.run() == []


# -- KEY-14 to KEY-17: outputs keyed otherwise than the input -------------------


def changed_files(content: dict):
    """`files`, keyed by a `path` column (as SharePoint's source is), writing
    what changed in `content` (path -> row) since it last ran, as one commit:
    a whole rewrite would make every key a change."""

    written = {}

    @asset(outputs=Output("files", key="path"))
    def files():
        changed = [{"path": k, **v} for k, v in content.items() if written.get(k) != v]
        gone = [k for k in written if k not in content]
        written.clear()
        written.update(copy.deepcopy(content))
        return Patch(changed, remove=gone)

    return files


def rekeyed_project(root, content: dict, fn, *, downstream=None) -> Project:
    """`files` (path -> row), and `parse`, `fn` over each path, writing
    `samples` keyed by `sample`; `downstream`, if given, is a per-key asset
    over `samples` keyed like it."""

    param = next(p for p in inspect.signature(fn).parameters if p != "ctx")  # `file`, or `files: dict`
    parse = asset(
        fn, inputs={param: Incremental("files", each=True)}, outputs=Output("samples", key="sample")
    )
    assets = [changed_files(content), parse]
    if downstream is not None:
        assets.append(
            asset(
                downstream,
                inputs={"sample": Incremental("samples", each=True)},
                outputs=Output("summary", key="sample"),
            )
        )
    return Project(assets=assets, default_store=FileStore(root / "data"))


def by_file(calls: list):
    """`parse`: each input lists its samples; a row per sample, `v` the input's key."""

    def parse(ctx, file: list):
        calls.append(ctx.key)
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    return parse


async def test_key_14_an_output_keyed_by_file_id_follows_the_file_through_a_move(solera):
    content, calls, summarized = {"a.csv": {"samples": ["X"]}, "b.csv": {"samples": ["Y"]}}, [], []

    def summary(ctx, sample: list):
        summarized.append(ctx.key)
        return [{"sample": ctx.key, "v": sample[0]["v"]}]

    await solera.deploy(rekeyed_project(solera.root, content, by_file(calls), downstream=summary))
    await solera.run("summary", upstream=True)
    assert await solera.rows("samples") == {"X": "a.csv", "Y": "b.csv"}
    calls.clear(), summarized.clear()

    content["old/a.csv"] = content.pop("a.csv")  # one upstream commit: a removal and an add
    await solera.run("summary", upstream=True)
    assert calls == ["old/a.csv"]
    assert await solera.rows("samples") == {"X": "old/a.csv", "Y": "b.csv"}
    assert summarized == ["X"]  # downstream sees one update of X
    assert await solera.rows("summary") == {"X": "old/a.csv", "Y": "b.csv"}


async def test_key_14_a_move_split_over_two_batches_ends_the_same(solera):
    """The add lands in an earlier batch than the removal (`batch_size=1`)."""

    content, calls = {"b/a.csv": {"samples": ["X"]}}, []
    parse = asset(
        by_file(calls),
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(assets=[changed_files(content), parse], default_store=FileStore(solera.root / "data"))
    await solera.deploy(project)
    await solera.run("parse", upstream=True)
    content["a/a.csv"] = content.pop("b/a.csv")  # the new key sorts first: its batch runs first
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"X": "a/a.csv"}


async def test_key_14_an_upstream_keyed_true_is_never_re_keyed(solera):
    """A `keyed=True` upstream has no key column: its consumer's rows carry
    its key, as before, and a row carrying another is refused."""

    content = {"a": {"text": "1"}}

    def parse(ctx, file: dict):
        return [{"value": int(file["text"])}]

    await solera.deploy(files_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples", column="value") == {"a": 1}


async def test_key_15_an_output_key_is_computed_from_every_input_that_produced_it(solera):
    calls = []

    def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        out = {}
        for key, [row] in sorted(files.items()):
            for s in row["samples"]:
                out[s] = out.get(s, "") + key[0]
        return [{"sample": s, "v": v} for s, v in out.items()]

    content = {"a": {"samples": ["S1", "S9"]}, "b": {"samples": ["S9"]}}
    await solera.deploy(rekeyed_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"S1": "a", "S9": "ab"}
    assert ["a", "b"] in calls

    calls.clear()
    content["a"] = {"samples": ["S1", "S9"], "rev": 2}  # a changes: S9 again from a and b
    await solera.run("parse", upstream=True)
    assert calls[0] == ["a"] and ["a", "b"] in calls
    assert await solera.rows("samples") == {"S1": "a", "S9": "ab"}

    content["c"] = {"samples": ["S9"]}  # S9 moves from a and b to c
    content["a"] = {"samples": ["S1"]}
    content["b"] = {"samples": []}
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"S1": "a", "S9": "c"}


async def test_key_15_the_same_in_one_batch_or_several(solera):
    """`a` and `b` both produce S9: computed from both, with any batch size."""

    for size in (10, 1):
        content = {"a": {"samples": ["S9"]}, "b": {"samples": ["S9"]}}

        def parse(ctx, files: dict[str, list]):
            return [{"sample": "S9", "v": "".join(sorted(files))}] if files else []

        parse.__name__ = "parse"
        step = asset(
            parse,
            inputs={"files": Incremental("files", each=True, batch_size=size)},
            outputs=Output("samples", key="sample"),
        )
        root = solera.root / f"size{size}"
        await solera.deploy(Project(assets=[changed_files(content), step], default_store=FileStore(root)))
        await solera.run("parse", upstream=True)
        assert await solera.rows("samples") == {"S9": "ab"}, size


async def test_key_15_a_deleted_input_key_leaves_its_outputs_to_the_others(solera):
    calls = []

    def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        return [
            {"sample": s, "v": "".join(sorted(files))}
            for s in {s for [r] in files.values() for s in r["samples"]}
        ]

    content = {"a": {"samples": ["S9"]}, "b": {"samples": ["S9", "S2"]}}
    await solera.deploy(rekeyed_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"S2": "b", "S9": "ab"}

    calls.clear()
    del content["b"]  # S9 from a alone; S2 has no input left: removed, with no call
    await solera.run("parse", upstream=True)
    assert calls == [["a"]]
    assert await solera.rows("samples") == {"S9": "a"}


async def test_key_15_a_failing_input_keeps_what_it_produced(solera):
    content, calls = {"a.csv": {"samples": ["S1"]}}, []
    fed = by_file(calls)

    def parse(ctx, file: list):
        if file[0].get("broken"):
            raise Unprocessable("broken")
        return fed(ctx, file)

    await solera.deploy(rekeyed_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    content["a.csv"] = {"samples": [], "broken": True}
    await solera.run("parse", upstream=True)
    assert sorted(await solera.outcomes("parse", "rejected")) == ["a.csv"]
    assert await solera.rows("samples") == {"S1": "a.csv"}


async def test_key_16_several_inputs_need_a_dict_parameter(solera):
    """`parse` takes one value: `a` and `b` producing S9 fail, naming S9 and both."""

    content, calls = {"a": {"samples": ["S9", "S1"]}, "b": {"samples": ["S9"]}}, []
    await solera.deploy(rekeyed_project(solera.root, content, by_file(calls)))
    await solera.run("parse", upstream=True)
    failing = await solera.outcomes("parse", "failed")
    assert sorted(failing) == ["a", "b"]
    for row in failing.values():
        assert all(word in row["message"] for word in ("S9", "a", "b"))
    assert await solera.rows("samples") == {}


async def test_key_15_two_outputs_read_by_name_across_a_redeploy_that_reorders_them(solera):
    """The links name each output: a redeploy listing `parse`'s outputs in
    the other order reads them as written."""

    content = {"a": {"samples": ["S1"], "tags": ["T1"]}, "b": {"samples": ["S2"], "tags": ["T2"]}}

    def parse(ctx, file: list):
        [row] = file
        return Result(
            outputs={
                "samples": [{"sample": s, "v": ctx.key} for s in row["samples"]],
                "tags": [{"tag": t, "v": ctx.key} for t in row["tags"]],
            }
        )

    files = changed_files(content)

    def project(outputs) -> Project:
        step = asset(parse, inputs={"file": Incremental("files", each=True)}, outputs=outputs)
        return Project(assets=[files, step], default_store=FileStore(solera.root / "data"))

    samples, tags = Output("samples", key="sample"), Output("tags", key="tag")
    await solera.deploy(project((samples, tags)))
    await solera.run("parse", upstream=True)
    await solera.deploy(project((tags, samples)))
    del content["a"]  # its keys go from each output, read by name
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"S2": "b"}
    assert await solera.rows("tags") == {"T2": "b"}


async def test_key_15_a_failing_second_call_for_a_deleted_input_keeps_it_owed(solera):
    """`b` deleted: S9 is computed from `a` alone, by a call that fails. S9
    keeps its rows, `b` fails; once the call works, S9 is `a`'s alone."""

    broken = {"on": False}

    def parse(ctx, files: dict[str, list]):
        if broken["on"] and sorted(files) == ["a"]:
            raise Transient("not alone", retry_after=1)
        return [{"sample": "S9", "v": "".join(sorted(files))}]

    content = {"a": {"samples": ["S9"]}, "b": {"samples": ["S9"]}}
    await solera.deploy(rekeyed_project(solera.root, content, parse))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"S9": "ab"}

    broken["on"] = True
    del content["b"]
    await solera.run("parse", upstream=True)
    assert sorted(await solera.outcomes("parse", "retrying")) == ["b"]
    assert await solera.rows("samples") == {"S9": "ab"}

    broken["on"] = False
    solera.advance(60)  # past its retry
    await solera.run("parse")
    assert await solera.rows("samples") == {"S9": "a"}
    assert await solera.outcomes("parse", "retrying") == {}


def feed_project(root, outside: Outside, calls: list) -> Project:
    """`parse` over a source `feed` (id -> version), writing `samples` keyed by
    `sample`: every input produces X, `v` the inputs it was computed from;
    `a` given alone at version 2 is rejected."""

    def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        if list(files) == ["a"] and files["a"][0]["v"] == "2":
            raise Unprocessable("a at 2 is broken")
        return [{"sample": "X", "v": "".join(sorted(files))}]

    step = asset(
        parse, inputs={"files": Incremental("feed", each=True)}, outputs=Output("samples", key="sample")
    )
    return Project(
        assets=[step],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": SourceStore(root / "ext", outside)},
        default_store=FileStore(root / "data"),
    )


@pytest.mark.parametrize("change", ["delete", "add"])
async def test_key_17_a_failure_gone_moot_takes_its_groups_with_it(solera, change):
    """X ← a, b. `a` changes to a version whose call is rejected, in the same
    batch as `b` being deleted (or a new `c` producing X too): X is not
    computed, and `b` (or `c`), in `a`'s group, fails with it, naming `a`,
    and changes nothing. `a` goes back to the version the partition holds,
    so its failure is moot, and the other key's goes with it: that key is
    owed with no failure, and the next run ends as a fresh run."""

    outside, calls = Outside(), []
    await solera.deploy(feed_project(solera.root, outside, calls))
    outside.feed.update(a="1", b="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1"})
    await solera.run("parse")
    assert await solera.rows("samples") == {"X": "ab"}

    outside.feed["a"] = "2"
    if change == "delete":
        del outside.feed["b"]
        await solera.commit_source("feed", upsert={"a": "2"}, remove=["b"])
        other, fresh = "b", "a"
    else:
        outside.feed["c"] = "1"
        await solera.commit_source("feed", upsert={"a": "2", "c": "1"})
        other, fresh = "c", "abc"
    await solera.run("parse")
    failing = await solera.outcomes("parse", "rejected")
    assert sorted(failing) == sorted(["a", other])
    assert "'X'" in failing[other]["message"] and "a at 2 is broken" in failing[other]["message"]
    assert await solera.rows("samples") == {"X": "ab"}

    outside.feed["a"] = "1"  # back to what the partition holds: a's failure is moot, and so is the other's
    await solera.commit_source("feed", upsert={"a": "1"})
    await solera.run("parse")
    assert await solera.outcomes("parse", *STORED) == {}
    assert await solera.rows("samples") == {"X": fresh}


async def test_key_15_an_upstream_new_life_removes_what_its_old_keys_produced(solera):
    """`files` moves to another store: a new life, holding only `b`. The links
    say `a` produced X, so X goes, as a key of an output keyed like its input
    would (SEL-10, KEY-13): the outputs are what a fresh run produces."""

    content = {"a": "X"}

    def project(store: str) -> Project:
        @asset(outputs=Output("files", key="path", store=store))
        def files():
            return [{"path": p, "sample": x} for p, x in content.items()]

        def parse(ctx, file: list):
            return [{"sample": file[0]["sample"], "v": ctx.key}]

        step = asset(
            parse, inputs={"file": Incremental("files", each=True)}, outputs=Output("samples", key="sample")
        )
        stores = {"one": FileStore(solera.root / "one"), "two": FileStore(solera.root / "two")}
        return Project(assets=[files, step], stores=stores, default_store=FileStore(solera.root / "data"))

    await solera.deploy(project("one"))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"X": "a"}
    content.clear()
    content["b"] = "Y"
    await solera.deploy(project("two"))
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"Y": "b"}


def key_project(root, content: dict, key: str, store=None, **output) -> Project:
    """`files` (path -> samples) and `parse`, a row per sample carrying both
    its path and its sample, its output `samples` keyed by `key`: `path`,
    keyed like its input, or `sample`, re-keyed."""

    def parse(ctx, file: list):
        return [{"path": ctx.key, "sample": s, "v": ctx.key} for s in file[0]["samples"]]

    out = Output("samples", key=key, **({"store": "pg"} if store else {}), **output)
    step = asset(parse, inputs={"file": Incremental("files", each=True)}, outputs=out)
    stores = {"pg": store} if store else {}
    return Project(
        assets=[changed_files(content), step], stores=stores, default_store=FileStore(root / "data")
    )


@pytest.mark.parametrize("keys", [("path", "sample"), ("sample", "path")])
async def test_key_14_a_new_key_column_is_a_new_life_of_the_output(solera, keys):
    """`samples` keyed by `path` (like its input), redeployed keyed by `sample`
    (re-keyed), or back: the output starts over, rebuilt by a full run, so
    no row of the old keys stays, and a deletion upstream later removes what
    it produced."""

    content = {"a": {"samples": ["X"]}}
    before, after = keys
    await solera.deploy(key_project(solera.root, content, before))
    await solera.run("parse", upstream=True)
    assert set(await solera.keys("samples")) == {"a" if before == "path" else "X"}

    await solera.deploy(key_project(solera.root, content, after))
    await solera.run("parse", upstream=True)
    assert set(await solera.keys("samples")) == {"a" if after == "path" else "X"}

    del content["a"]
    await solera.run("parse", upstream=True)
    assert await solera.keys("samples") == {}


@pytest.mark.postgres
async def test_key_14_a_new_key_column_clears_the_table(solera):
    """On Postgres: `samples` keyed by `path`, then by `sample` as `a` drops
    Z: the table holds what the new keys' rows are, Z's row gone."""

    import os
    import uuid

    dsn = os.environ.get("SOLERA_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    import psycopg
    from solera_postgres import PostgresStore

    schema = f"contract_{uuid.uuid4().hex[:10]}"
    content = {"a": {"samples": ["X", "Z"]}, "b": {"samples": ["Y"]}}
    columns = {"path": "text", "sample": "text", "v": "text"}
    store = PostgresStore("env:SOLERA_TEST_DATABASE_URL")
    try:
        await solera.deploy(key_project(solera.root, content, "path", store, schema=schema, columns=columns))
        await solera.run("parse", upstream=True)
        content["a"] = {"samples": ["X"]}  # Z's row, written under key `a`, must not stay
        await solera.deploy(
            key_project(solera.root, content, "sample", store, schema=schema, columns=columns)
        )
        await solera.run("parse", upstream=True)
        with psycopg.connect(dsn, autocommit=True) as conn:
            found = conn.execute(f'SELECT sample, path FROM "{schema}".samples ORDER BY sample').fetchall()
        assert found == [("X", "a"), ("Y", "b")]
        del content["a"]
        await solera.run("parse", upstream=True)
        assert await solera.rows("samples") == {"Y": "b"}
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_key_14_a_move_split_across_batches_reaches_readers_as_one_update(solera):
    """`b/a.csv` → `c/a.csv`, the old path sorting first, one key a batch:
    the old path's batch removes X, and the new path's writes it again. A
    reader of `samples` asked to run in between waits, saying upstream
    incomplete, until the run completes (STA-13), and then sees one update
    of X, never a removal and an add."""

    content, events, reader = {"b/a.csv": {"samples": ["X"]}}, [], {}

    async def parse(ctx, file: list):
        events.append(("parse", ctx.key))
        if ctx.key == "c/a.csv":  # X's removal is committed: a reader waits
            reader["run"] = await solera.submit("summary")
            reader["task"] = await decided(solera, reader["run"], "summary")
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    def summary(ctx, sample: list):
        batch = ctx.batch["sample"]
        seen = "updated" if ctx.key in batch.updated else "added" if ctx.key in batch.added else "other"
        events.append(("summary", ctx.key, seen))
        return [{"sample": ctx.key, "v": sample[0]["v"]}]

    step = asset(
        parse,
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    read = asset(
        summary, inputs={"sample": Incremental("samples", each=True)}, outputs=Output("summary", key="sample")
    )
    await solera.deploy(
        Project(assets=[changed_files(content), step, read], default_store=FileStore(solera.root / "data"))
    )
    await solera.run("summary", upstream=True)
    events.clear()
    content["c/a.csv"] = content.pop("b/a.csv")  # the old key sorts first
    await solera.run("files")
    run = await solera.run("parse")
    commits = await solera.commits("parse", run["request"]["id"])
    assert [(c["added"], c["removed"]) for c in commits] == [(0, 1), (1, 0)]  # X removed, then written
    assert reader["task"]["status"] == "queued" and reader["task"].get("held") == [INCOMPLETE, "samples"]
    assert (await solera.wait(reader["run"]))["request"]["status"] == "succeeded"
    assert events == [("parse", "c/a.csv"), ("summary", "X", "updated")]
    assert await solera.rows("summary") == {"X": "c/a.csv"}


def whole_reader(seen: list):
    """`summary`, reading `samples` whole: what each run of it saw."""

    @asset(inputs={"samples": "samples"})
    def summary(samples: list):
        seen.append({r["sample"]: r["v"] for r in samples})
        return {"n": len(samples)}

    return summary


def hanging(hang: set, started: asyncio.Event, release: asyncio.Event, fn=None):
    """`parse` over `files`, one key a batch, whose call for a key in `hang`
    waits for `release`."""

    async def parse(ctx, file: list):
        if ctx.key in hang:
            started.set()
            await release.wait()
        return fn(ctx, file) if fn else [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    return asset(
        parse,
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )


async def canceled_in(solera, run: dict, started: asyncio.Event, release: asyncio.Event, hang: set) -> None:
    """Cancels `run` once a hanging call started, and lets the call go."""

    await solera.until(started.is_set)
    await solera.cancel(run["id"])
    assert (await solera.wait(run))["request"]["status"] == "canceled"
    release.set()
    hang.clear()


async def test_sta_13_a_run_slipping_between_another_runs_batches_releases_no_reader(solera):
    """S5 moves from `c` to `d`, one key a batch, `c` first. Between `c`'s
    batch (S5 removed) and `d`'s, another run of `parse`, over the key list
    `k`, takes its one batch and ends. Its end does not leave the partition
    whole (a key list walks only its keys, and the first run is mid-walk):
    a reader asked meanwhile waits for the first run's end, and never sees
    S5 gone."""

    content = {"c": {"samples": ["S5"]}, "d": {"samples": []}, "k": {"samples": ["W"]}}
    seen, state = [], {}

    async def parse(ctx, file: list):
        if ctx.key == "c" and state.pop("armed", False):
            state["other"] = await solera.submit("parse", keys={"files": ["k"]})
        if ctx.key == "k" and "other" in state and "reader" not in state:
            state["reader"] = await solera.submit("summary")
            state["task"] = await decided(solera, state["reader"], "summary")
        if ctx.key == "d" and "reader" in state:
            await solera.settle(0.3)  # the reader would run here, were it free to
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    step = asset(
        parse,
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[changed_files(content), step, whole_reader(seen)],
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    await solera.run("summary", upstream=True)
    content.update(c={"samples": []}, d={"samples": ["S5"]})
    state["armed"] = True
    await solera.run("files")
    await solera.run("parse")
    await solera.wait(state["other"])
    assert state["task"].get("held") == [INCOMPLETE, "samples"], state["task"]
    assert (await solera.wait(state["reader"]))["request"]["status"] == "succeeded"
    assert seen == [{"S5": "c", "W": "k"}, {"S5": "d", "W": "k"}]


async def test_sta_13_a_key_list_run_after_a_stopped_run_releases_no_reader_while_keys_are_owed(solera):
    """`b/a.csv` → `c/a.csv`, the old path first, one key a batch: the run is
    canceled in the new path's call, after X's removal committed. A run over
    the key list `k.csv` then ends, but `c/a.csv` is still owed: the reader
    stays held, and the alarm stays, until a run takes `c/a.csv`."""

    content, seen = {"b/a.csv": {"samples": ["X"]}, "k.csv": {"samples": ["W"]}}, []
    started, release, hang = asyncio.Event(), asyncio.Event(), {"c/a.csv"}
    project = Project(
        assets=[changed_files(content), hanging(hang, started, release), whole_reader(seen)],
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("summary", upstream=True)
    content["c/a.csv"] = content.pop("b/a.csv")
    await solera.run("files")
    await canceled_in(solera, await solera.submit("parse"), started, release, hang)
    assert await solera.rows("samples") == {"W": "k.csv"}
    reader = await solera.submit("summary")
    await solera.run("parse", keys={"files": ["k.csv"]})
    await solera.settle(0.5)
    task = await decided(solera, reader, "summary")
    assert task["status"] == "queued" and task.get("held") == [INCOMPLETE, "samples"], task
    assert await solera.alarmed("samples"), await solera.alarms()
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen == [{"X": "b/a.csv", "W": "k.csv"}, {"X": "c/a.csv", "W": "k.csv"}]
    assert not await solera.alarmed("samples"), await solera.alarms()


async def test_sta_13_a_run_that_held_a_group_back_releases_no_reader(solera):
    """X <- `b/a.csv`, `k` (one call computes X from both). `b/a.csv` →
    `c/a.csv`, one key a batch: the old path's batch computes X from `k`
    alone; in the new path's batch, `k` is read outside the plan, and the
    source serves it at a version its log does not list yet: the group is
    held back, `c/a.csv` stays owed, and the run ends. X from `k` alone is
    no state a fresh run makes, so the reader waits, through another run
    that ends clean, until the source reports `k` and a run takes the
    rest."""

    outside, seen = Outside(), []
    outside.feed.update({"b/a.csv": "1", "k": "1"})
    produces = {"b/a.csv": ["X"], "c/a.csv": ["X"], "k": ["X"]}

    def parse(ctx, files: dict[str, list]):
        if "c/a.csv" in files and outside.feed["k"] == "1":
            outside.feed["k"] = "2"  # upstream moves `k`; its log learns it later
        out: dict[str, str] = {}
        for key, [row] in sorted(files.items()):
            for s in produces[key]:
                out[s] = out.get(s, "") + f"{key}@{row['v']};"
        return [{"sample": s, "v": v} for s, v in out.items()]

    step = asset(
        parse,
        inputs={"files": Incremental("feed", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[step, whole_reader(seen)],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": SourceStore(solera.root / "ext", outside)},
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    await solera.commit_source("feed", keys=dict(outside.feed))
    await solera.run("summary", upstream=True)
    del outside.feed["b/a.csv"]
    outside.feed["c/a.csv"] = "1"
    await solera.commit_source("feed", upsert={"c/a.csv": "1"}, remove=["b/a.csv"])
    await solera.run("parse")
    assert await solera.rows("samples") == {"X": "k@1;"}
    assert "c/a.csv" in await solera.stale_keys("parse")
    reader = await solera.submit("summary")
    task = await decided(solera, reader, "summary")
    assert task.get("held") == [INCOMPLETE, "samples"], task
    # Another run, over the key list `k`, ends clean: `c/a.csv` is still owed, so the
    # partition is still not whole.
    outside.feed["k"] = "1"
    await solera.run("parse", keys={"feed": ["k"]})
    task = await decided(solera, reader, "summary")
    assert task.get("held") == [INCOMPLETE, "samples"], task
    outside.feed["k"] = "2"
    await solera.commit_source("feed", upsert={"k": "2"})
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen == [{"X": "b/a.csv@1;k@1;"}, {"X": "c/a.csv@1;k@2;"}]


async def test_sta_13_a_move_landing_behind_the_walk_keeps_readers_waiting(solera):
    """`m`, `n`, `z/a.csv` (which feeds X), one key a batch, one plain run.
    During `m`'s call upstream moves `z/a.csv` → `a/a.csv`: the run's last
    batch removes X, and `a/a.csv`, sorting before the walk, is owed. The
    run ends, but the partition is not whole: a reader waits, and the alarm
    names `a/a.csv`, until the next run takes it."""

    content = {
        "m": {"samples": ["M"], "n": 1},
        "n": {"samples": ["N"], "n": 1},
        "z/a.csv": {"samples": ["X"], "n": 1},
    }
    seen, state = [], {}

    async def parse(ctx, file: list):
        if ctx.key == "m" and state.pop("armed", False):
            content["a/a.csv"] = content.pop("z/a.csv")
            await solera.run("files")
        return [{"sample": s, "v": f"{ctx.key}:{file[0]['n']}"} for s in file[0]["samples"]]

    step = asset(
        parse,
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[changed_files(content), step, whole_reader(seen)],
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    await solera.run("summary", upstream=True)
    content.update(m={"samples": ["M"], "n": 2}, n={"samples": ["N"], "n": 2})
    await solera.run("files")
    state["armed"] = True
    await solera.run("parse")
    assert await solera.rows("samples") == {"M": "m:2", "N": "n:2"}
    reader = await solera.submit("summary")
    task = await decided(solera, reader, "summary")
    assert task.get("held") == [INCOMPLETE, "samples"], task
    alarms = (await solera.alarms())["incomplete_outputs"]
    assert [(a["output"], a["owed"]) for a in alarms] == [("samples", "a/a.csv")]
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen == [{"M": "m:1", "N": "n:1", "X": "z/a.csv:1"}, {"M": "m:2", "N": "n:2", "X": "a/a.csv:1"}]


async def test_sta_13_a_run_paused_midway_holds_its_readers_with_an_alarm(solera):
    """A run of `parse` (one key a batch) is paused during `b`'s call, after
    `a`'s batch committed: `b`'s batch commits, `c`'s waits for the resume.
    `samples` is partial, and with only a paused run of its producer the
    alarm says so; resumed, the run completes and the alarm goes."""

    content, seen = {k: {"samples": [k.upper()]} for k in "abc"}, []
    started, release, hang = asyncio.Event(), asyncio.Event(), set()
    project = Project(
        assets=[changed_files(content), hanging(hang, started, release), whole_reader(seen)],
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    await solera.run("summary", upstream=True)
    content.update({k: {"samples": [k.upper() + "2"]} for k in "abc"})
    await solera.run("files")
    hang.add("b")
    run = await solera.submit("parse")
    await solera.until(started.is_set)
    await solera.post(f"/runs/{run['id']}/pause")
    release.set()
    await solera.settle(0.5)
    assert await solera.rows("samples") == {"A2": "a", "B2": "b", "C": "c"}
    alarms = (await solera.alarms())["incomplete_outputs"]
    assert [(a["output"], a.get("paused"), a["owed"]) for a in alarms] == [("samples", True, "c")]
    await solera.post(f"/runs/{run['id']}/resume")
    assert (await solera.wait(run))["request"]["status"] == "succeeded"
    assert not await solera.alarmed("samples"), await solera.alarms()


async def test_sta_13_a_key_a_load_missed_keeps_readers_waiting(solera):
    """`a` and `b` change; the store briefly fails to serve `b`, so its batch
    takes `b` in as a deletion (SRC-4) and B goes. `feed` still lists `b`:
    it is owed, the partition is not whole, and a reader waits, the alarm
    naming `b`, until a run loads `b` again."""

    outside, seen = Outside(), []
    store = Missing(solera.root / "ext", outside)
    outside.feed.update(a="1", b="1")

    def parse(ctx, file: list):
        return [{"sample": ctx.key.upper(), "v": f"{ctx.key}{file[0]['v']}"}]

    step = asset(
        parse,
        inputs={"file": Incremental("feed", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[step, whole_reader(seen)],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": store},
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    await solera.commit_source("feed", keys=dict(outside.feed))
    await solera.run("summary", upstream=True)
    outside.feed.update(a="2", b="2")
    await solera.commit_source("feed", upsert={"a": "2", "b": "2"})
    store.miss = {"b"}
    await solera.run("parse")
    store.miss = set()
    assert await solera.rows("samples") == {"A": "a2"}
    reader = await solera.submit("summary")
    task = await decided(solera, reader, "summary")
    assert task.get("held") == [INCOMPLETE, "samples"], task
    assert [a["owed"] for a in (await solera.alarms())["incomplete_outputs"]] == ["b"]
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen == [{"A": "a1", "B": "b1"}, {"A": "a2", "B": "b2"}]


@pytest.mark.postgres
async def test_eng_17_a_dead_writers_version_read_outside_a_re_keyed_batch_holds_its_readers_with_an_anomaly(
    solera, table
):
    """`items`, on a table, holds k0, which `parse` computes S0 from, and k1
    and k2, which it computes S9 from. k0 and k1 change; then an attempt of
    `items` writes k2@6 and dies. `parse` runs one key a batch: k0's batch
    writes S0; k1's reads k2 outside its plan, in place, at the dead
    writer's version: an anomaly (ENG-17) names `items`, k2 and the attempt,
    the group is held back, and k1 stays owed. `samples` is partial (S0
    new, S9 old), so its readers wait, the alarm giving the anomaly as why,
    until `items` redoes k2 and `parse` takes the rest."""

    from tests.contract.test_sto import attempts_of, killed_after_writing, on, rows, served

    seen = []
    writes = [
        rows("k0=1", "k1=1", "k2=1"),
        Patch(rows("k0=2", "k1=2")),
        Patch(rows("k2=6")),
        Patch(rows("k2=7")),
    ]

    @asset(outputs=Output("items", key="id", **on(table)), retries=Retry(0))
    def items():
        return writes.pop(0) if len(writes) > 1 else writes[0]

    def parse(ctx, files: dict[str, list]):
        out: dict[str, str] = {}
        for k, r in sorted(files.items()):
            sample = "S0" if k == "k0" else "S9"
            out[sample] = out.get(sample, "") + f"{k}:{r[0]['v']};"
        return [{"sample": sample, "v": v} for sample, v in out.items()]

    step = asset(
        parse,
        inputs={"files": Incremental("items", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[items, step, whole_reader(seen)],
        stores={"s": table},
        default_store=FileStore(solera.root / "data"),
    )
    await served(solera, project)
    await solera.run("summary", upstream=True)
    await solera.run("items")  # k0=2, k1=2
    table.hang_after_write()
    run = await solera.submit("items")
    await killed_after_writing(solera, table)
    [dead] = attempts_of(await solera.wait(run), "items")
    await solera.run("parse")
    assert await solera.rows("samples") == {"S0": "k0:2;", "S9": "k1:1;k2:1;"}
    reader = await solera.submit("summary")
    task = await decided(solera, reader, "summary")
    assert task.get("held") == [INCOMPLETE, "samples"], task
    assert await solera.alarmed("items", "k2", dead["id"]), await solera.alarms()
    [partial] = (await solera.alarms())["incomplete_outputs"]
    assert partial["owed"] == "k1"
    assert [(a["output"], a["key"]) for a in partial["anomalies"]] == [("items", "k2")], partial
    await solera.run("items")  # k2=7
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen == [{"S0": "k0:1;", "S9": "k1:1;k2:1;"}, {"S0": "k0:2;", "S9": "k1:2;k2:7;"}]


async def test_src_5_a_key_its_source_lists_and_never_serves_fails_the_run_once_the_source_looked_again(
    solera,
):
    """`feed` lists `b` at 1, and its store never serves it. The first
    absence is the normal race (SRC-5): the batch takes `b` in as a deletion
    for itself, `b` stays owed, readers of `samples` wait; a run before the
    source looks again does the same. Once `feed`'s log has looked again and
    still lists `b` at 1, the next run fails, naming `feed`, `b` and 1, and
    the alarm gives that as why readers wait."""

    outside, seen = Outside(), []
    store = Missing(solera.root / "ext", outside)
    outside.feed.update(a="1", b="1")

    def parse(ctx, file: list):
        return [{"sample": ctx.key.upper(), "v": f"{ctx.key}{file[0]['v']}"}]

    step = asset(
        parse,
        inputs={"file": Incremental("feed", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[step, whole_reader(seen)],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": store},
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    await solera.commit_source("feed", keys=dict(outside.feed))
    await solera.run("summary", upstream=True)
    outside.feed.update(a="2", b="2")
    await solera.commit_source("feed", upsert={"a": "2", "b": "2"})
    store.miss = {"b"}
    await solera.run("parse")  # the first absence: a race
    await solera.run("parse")  # again, the source not having looked since: still one
    assert await solera.rows("samples") == {"A": "a2"}
    await solera.commit_source("feed", keys=dict(outside.feed))  # it looks again: b still at 2
    detail = await solera.run("parse", expect="failed")
    errors = " ".join(t.get("error") or "" for t in detail["tasks"])
    assert "'feed'" in errors and "'b'" in errors and "'2'" in errors, errors
    reader = await solera.submit("summary")
    task = await decided(solera, reader, "summary")
    assert task.get("held") == [INCOMPLETE, "samples"], task
    [partial] = (await solera.alarms())["incomplete_outputs"]
    assert [(a["output"], a["key"], a["version"]) for a in partial["anomalies"]] == [("feed", "b", "2")], (
        partial
    )
    store.miss = set()
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen[-1] == {"A": "a2", "B": "b2"}
    assert not await solera.alarmed("feed"), await solera.alarms()


async def test_sta_13_a_due_retry_does_not_keep_readers_waiting(solera):
    """`f` fails transiently. A run is canceled during `b`'s call; a run over
    the key list `b`, `c` then takes the rest. `f`'s retry is due, but a
    fresh run fails `f` too: nothing else is owed, so the reader runs."""

    content, seen = {k: {"samples": [k.upper()]} for k in "abcf"}, []
    started, release, hang = asyncio.Event(), asyncio.Event(), set()

    def fn(ctx, file):
        if ctx.key == "f":
            raise Transient("f is flaky", retry_after=30)
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    project = Project(
        assets=[changed_files(content), hanging(hang, started, release, fn), whole_reader(seen)],
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("summary", upstream=True, expect=None)
    content.update({k: {"samples": [k.upper() + "2"]} for k in "abc"})
    await solera.run("files")
    hang.add("b")
    await canceled_in(solera, await solera.submit("parse"), started, release, hang)
    solera.advance(3600)  # f's retry is long due
    reader = await solera.submit("summary")
    await solera.run("parse", keys={"files": ["b", "c"]})
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen[-1] == {"A2": "a", "B2": "b", "C2": "c"}
    assert not await solera.alarmed("samples"), await solera.alarms()


async def test_sta_13_a_stopped_run_whose_keys_went_back_upstream_holds_nothing(solera):
    """A run is canceled after `a`'s batch, during `b`'s call; then `b` goes
    back upstream to the version the partition holds. Nothing is owed (`f`
    fails transiently, its retry due, but a fresh run fails it too): `samples`
    is what a fresh run makes, so a reader runs at once, and the alarm goes,
    with no run of `parse`."""

    outside, seen = Outside(), []
    outside.feed.update(a="v1", b="v1", c="v1", f="v1")
    started, release, hang = asyncio.Event(), asyncio.Event(), set()

    async def parse(ctx, file: list):
        if ctx.key == "f":
            raise Transient("f is flaky", retry_after=30)
        if ctx.key in hang:
            started.set()
            await release.wait()
        return [{"sample": ctx.key.upper(), "v": file[0]["v"]}]

    step = asset(
        parse,
        inputs={"file": Incremental("feed", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[step, whole_reader(seen)],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": SourceStore(solera.root / "ext", outside)},
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    await solera.commit_source("feed", keys=dict(outside.feed))
    await solera.run("summary", upstream=True, expect=None)
    outside.feed.update(a="v2", b="v2")
    await solera.commit_source("feed", upsert={"a": "v2", "b": "v2"})
    hang.add("b")
    await canceled_in(solera, await solera.submit("parse"), started, release, hang)
    assert await solera.alarmed("samples"), await solera.alarms()
    outside.feed["b"] = "v1"
    await solera.commit_source("feed", upsert={"b": "v1"})
    solera.advance(3600)  # f's retry is long due
    reader = await solera.submit("summary")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen[-1] == {"A": "v2", "B": "v1", "C": "v1"}
    assert not await solera.alarmed("samples"), await solera.alarms()


async def test_sta_13_a_key_list_taking_the_rest_of_a_stopped_run_releases_its_readers(solera):
    """A run is canceled during `b`'s call; a run over the key list `b`, `c`
    then takes the rest. Nothing is owed: the reader runs, and the alarm
    goes, with no other run of `parse` (STA-13's "a key list took the
    rest")."""

    content, seen = {k: {"samples": [k.upper()]} for k in "abc"}, []
    started, release, hang = asyncio.Event(), asyncio.Event(), set()
    project = Project(
        assets=[changed_files(content), hanging(hang, started, release), whole_reader(seen)],
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("summary", upstream=True)
    content.update({k: {"samples": [k.upper() + "2"]} for k in "abc"})
    await solera.run("files")
    hang.add("b")
    await canceled_in(solera, await solera.submit("parse"), started, release, hang)
    reader = await solera.submit("summary")
    await solera.run("parse", keys={"files": ["b", "c"]})
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert seen[-1] == {"A2": "a", "B2": "b", "C2": "c"}
    assert not await solera.alarmed("samples"), await solera.alarms()


@pytest.mark.postgres
async def test_sta_13_on_a_table_a_readers_batch_in_flight_holds_back_what_a_re_keyed_run_moved(solera):
    """`samples` lives in a Postgres table, written in place. `archive`'s
    batch is launched, X planned as updated, when a run of `parse` begins:
    `b/a.csv` → `c/a.csv`, the old path first, one key a batch, so the run's
    first batch removes X from the table. The batch then loads X absent,
    another version than it planned: it holds X back, which stays owed to
    its run's next batch, held until `parse`'s run completes; that batch
    gets X as one update."""

    import os
    import uuid

    from solera.executors import Pool

    from tests.contract.harness import rebuild

    dsn = os.environ.get("SOLERA_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    import psycopg
    from solera_postgres import PostgresStore

    schema = f"contract_{uuid.uuid4().hex[:10]}"
    content = {"b/a.csv": {"samples": ["X"], "n": 1}, "k.csv": {"samples": ["W"], "n": 1}}
    started, release, hang, seen = asyncio.Event(), asyncio.Event(), set(), []
    files = changed_files(content)

    def project() -> Project:
        async def parse(ctx, file: list):
            if ctx.key in hang:
                started.set()
                await release.wait()
            return [{"sample": s, "v": f"{ctx.key}:{file[0]['n']}"} for s in file[0]["samples"]]

        step = asset(
            parse,
            inputs={"file": Incremental("files", each=True, batch_size=1)},
            outputs=Output(
                "samples", key="sample", store="pg", schema=schema, columns={"sample": "text", "v": "text"}
            ),
        )

        @asset(
            inputs={"samples": Incremental()}, outputs=Output("archive", key="sample"), executor=Pool("p")()
        )
        def archive(ctx, samples: list):
            batch = ctx.batch["samples"]
            seen.append((sorted(batch.added), sorted(batch.updated), sorted(batch.removed)))
            return rebuild(batch, [{"sample": r["sample"], "v": r["v"]} for r in samples])

        return Project(
            assets=[files, step, archive],
            stores={"pg": PostgresStore("env:SOLERA_TEST_DATABASE_URL")},
            default_store=FileStore(solera.root / "data"),
        )

    async def archived() -> dict:
        run = await solera.submit("archive")
        await solera.work("p", project())
        return await solera.wait(run)

    try:
        await solera.deploy(project(), cancel_grace=30, heartbeat_seconds=0.2)
        await solera.run("parse", upstream=True)
        await archived()
        content["b/a.csv"] = {"samples": ["X"], "n": 2}
        await solera.run("files")
        await solera.run("parse")
        archive = await solera.submit("archive")
        await solera.offered("p")  # launched: X planned as updated
        content["c/a.csv"] = content.pop("b/a.csv")
        await solera.run("files")
        hang.add("c/a.csv")
        run = await solera.submit("parse")
        await solera.until(started.is_set)  # the old path's batch removed X from the table
        await solera.work("p", project())  # X loaded absent: held back, owed to the run's next batch
        await solera.settle(0.5)
        assert await solera.rows("archive") == {"X": "b/a.csv:1", "W": "k.csv:1"}
        task = await decided(solera, archive, "archive")
        assert task.get("held") == [INCOMPLETE, "samples"], task
        seen.clear()
        release.set()
        assert (await solera.wait(run))["request"]["status"] == "succeeded"
        await solera.work("p", project())
        assert (await solera.wait(archive))["request"]["status"] == "succeeded"
        assert seen == [([], ["X"], [])]
        assert (
            await solera.rows("archive") == await solera.rows("samples") == {"X": "c/a.csv:2", "W": "k.csv:1"}
        )
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_sta_13_a_re_keyed_producer_holds_the_readers_of_its_partition_only(solera):
    """`parse`, partitioned by day, re-keyed: in day `x` a run moves
    `b/a.csv` → `c/a.csv`, the old path first, one key a batch, and waits in
    the new path's call. A reader of day `x` waits; a reader of day `y`
    runs. Once the run completes, day `x`'s reader sees one update of X."""

    days = StaticPartitions(["x", "y"])
    content = {"x": {"b/a.csv": ["X"]}, "y": {"b/a.csv": ["X"]}}
    written: dict = {"x": {}, "y": {}}
    started, release, hang, seen = asyncio.Event(), asyncio.Event(), set(), []

    @asset(outputs=Output("files", key="path"), partitions={"day": days})
    def files(ctx):
        now, old = content[ctx.partition], written[ctx.partition]
        written[ctx.partition] = dict(now)
        changed = [{"path": k, "samples": v} for k, v in now.items() if old.get(k) != v]
        return Patch(changed, remove=[k for k in old if k not in now])

    @asset(
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
        partitions={"day": days},
    )
    async def parse(ctx, file: list):
        if ctx.key in hang and ctx.partition == "x":
            started.set()
            await release.wait()
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    @asset(inputs={"samples": "samples"}, partitions={"day": days})
    def summary(ctx, samples: list):
        seen.append((ctx.partition, {r["sample"]: r["v"] for r in samples}))
        return {"n": len(samples)}

    await solera.deploy(
        Project(assets=[files, parse, summary], default_store=FileStore(solera.root / "data"))
    )
    await solera.run("summary", upstream=True, partitions="all")
    seen.clear()
    content["x"] = {"c/a.csv": ["X"]}
    await solera.run("files", partitions="all")
    hang.add("c/a.csv")
    run = await solera.submit("parse", partitions=["x"])
    await solera.until(started.is_set)
    reader = await solera.submit("summary", partitions="all")
    await solera.until(lambda: ("y", {"X": "b/a.csv"}) in seen)
    tasks = {t["partition"]: t for t in (await solera.get(f"/runs/{reader['id']}"))["tasks"]}
    assert tasks["x"].get("held") == [INCOMPLETE, "samples"], tasks["x"]
    release.set()
    assert (await solera.wait(run))["request"]["status"] == "succeeded"
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert sorted(seen) == [("x", {"X": "c/a.csv"}), ("y", {"X": "b/a.csv"})]


async def test_sta_13_a_canceled_run_of_a_re_keyed_asset_holds_its_readers_until_its_next_run_completes(
    solera,
):
    """`parse` (re-keyed, one key a batch) is canceled during `b`'s call,
    after `a`'s batch committed: `samples` stays partial. A reader of it
    waits, saying upstream incomplete, and an alarm names it, until the
    next run of `parse` completes; the reader then reads it whole."""

    content = {k: {"samples": [k.upper()]} for k in "abc"}
    started, release, hang = asyncio.Event(), asyncio.Event(), set()

    async def parse(ctx, file: list):
        if ctx.key in hang:
            started.set()
            await release.wait()
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    def summary(ctx, sample: list):
        return [{"sample": ctx.key, "v": sample[0]["v"]}]

    step = asset(
        parse,
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    read = asset(
        summary, inputs={"sample": Incremental("samples", each=True)}, outputs=Output("summary", key="sample")
    )
    project = Project(
        assets=[changed_files(content), step, read], default_store=FileStore(solera.root / "data")
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("summary", upstream=True)
    content.update({k: {"samples": [k.upper(), k.upper() + "2"]} for k in "abc"})
    hang.add("b")
    await solera.run("files")
    run = await solera.submit("parse")
    await solera.until(started.is_set)
    await solera.cancel(run["id"])
    assert (await solera.wait(run))["request"]["status"] == "canceled"
    release.set()
    hang.clear()
    assert await solera.rows("samples") == {"A": "a", "A2": "a", "B": "b", "C": "c"}  # `a`'s batch only

    reader = await solera.submit("summary")
    task = await decided(solera, reader, "summary")
    assert task["status"] == "queued" and task.get("held") == [INCOMPLETE, "samples"], task
    assert await solera.alarmed("samples"), await solera.alarms()
    await solera.run("parse")
    assert (await solera.wait(reader))["request"]["status"] == "succeeded"
    assert (
        await solera.rows("summary")
        == await solera.rows("samples")
        == {k: k[0].lower() for k in ("A", "A2", "B", "B2", "C", "C2")}
    )
    assert not await solera.alarmed("samples"), await solera.alarms()


async def test_key_14_a_move_whose_add_fails_holds_readers_until_a_run_completes(solera):
    """The same move, the attempt of the new path's batch failing whole
    (`Abort`) after the old path's removed X: the run stopped midway, so
    `samples` stays partial (its readers wait) and an alarm names it. The
    add fixed, the next run completes it: X follows the move."""

    content, calls = {"b/a.csv": {"samples": ["X"]}}, []

    def parse(ctx, file: list):
        calls.append(ctx.key)
        if file[0].get("broken"):
            raise Abort("the parser's service is down")
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    step = asset(
        parse,
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
        retries=0,
    )
    project = Project(assets=[changed_files(content), step], default_store=FileStore(solera.root / "data"))
    await solera.deploy(project)
    await solera.run("parse", upstream=True)
    content["c/a.csv"] = {**content.pop("b/a.csv"), "broken": True}
    await solera.run("files")
    await solera.run("parse", expect="failed")
    assert await solera.rows("samples") == {}
    assert sorted(await solera.stale_keys("parse")) == ["c/a.csv"]
    assert await solera.alarmed("samples"), await solera.alarms()

    content["c/a.csv"] = {"samples": ["X"]}
    await solera.run("parse", upstream=True)
    assert await solera.outcomes("parse", *STORED) == {}
    assert await solera.rows("samples") == {"X": "c/a.csv"}
    assert not await solera.alarmed("samples"), await solera.alarms()


async def test_key_15_an_output_key_moving_between_inputs_ends_with_its_new_input(solera):
    """S5's rows move from `c` to `d`, one key a batch, `c` first: `c`'s
    batch removes S5 and `d`'s writes it again. The run ends with S5 `d`'s,
    and nothing owed."""

    content, calls = {"c": {"samples": ["S5"]}, "d": {"samples": []}}, []
    parse = asset(
        by_file(calls),
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(assets=[changed_files(content), parse], default_store=FileStore(solera.root / "data"))
    await solera.deploy(project)
    await solera.run("parse", upstream=True)
    assert await solera.rows("samples") == {"S5": "c"}
    content.update(c={"samples": []}, d={"samples": ["S5"]})
    await solera.run("files")
    await solera.run("parse")
    assert await solera.rows("samples") == {"S5": "d"}
    assert await solera.stale_keys("parse") == {}


async def test_key_17_a_key_failed_by_another_is_processed_with_it_once_that_one_changes(solera):
    """X ← a, b. `a` changes to a version whose call is rejected, in the
    same batch as a new `c` that produces X too: `c` fails naming `a`. `a`
    is then fixed upstream with a new version, not a revert: the batch that
    processes `a` brings `c` along, since `c`'s failure is `a`'s, and one
    run ends as a fresh run, X from all three."""

    outside, calls = Outside(), []
    samples = {"a": ["X"], "b": ["X"], "c": ["X"]}
    await solera.deploy(versions_project(solera.root, outside, calls, samples, broken=[("a", "2")]))
    outside.feed.update(a="1", b="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1"})
    await solera.run("parse")
    outside.feed.update(a="2", c="1")
    await solera.commit_source("feed", upsert={"a": "2", "c": "1"})
    await solera.run("parse")
    failing = await solera.outcomes("parse", "rejected")
    assert sorted(failing) == ["a", "c"]
    assert "computed with a: " in failing["c"]["message"]
    assert await solera.rows("samples") == {"X": "a1b1"}

    outside.feed["a"] = "3"
    await solera.commit_source("feed", upsert={"a": "3"})
    calls.clear()
    await solera.run("parse")
    assert ["c"] in calls  # brought along with `a`
    assert await solera.outcomes("parse", *STORED) == {}
    assert await solera.rows("samples") == {"X": "a3b1c1"}
    assert await solera.stale_keys("parse") == {}


async def test_key_17_a_key_failed_by_another_names_its_failure_as_it_is_now(solera):
    """The same, `a` changing to a version that is rejected too: `c`,
    brought along, fails again naming `a`'s new failure, never the old."""

    outside, calls = Outside(), []
    samples = {"a": ["X"], "b": ["X"], "c": ["X"]}
    await solera.deploy(
        versions_project(solera.root, outside, calls, samples, broken=[("a", "2"), ("a", "3")])
    )
    outside.feed.update(a="1", b="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1"})
    await solera.run("parse")
    outside.feed.update(a="2", c="1")
    await solera.commit_source("feed", upsert={"a": "2", "c": "1"})
    await solera.run("parse")
    assert "a is broken at 2" in (await solera.outcomes("parse", "rejected"))["c"]["message"]

    outside.feed["a"] = "3"
    await solera.commit_source("feed", upsert={"a": "3"})
    await solera.run("parse")
    failing = await solera.outcomes("parse", "rejected")
    assert sorted(failing) == ["a", "c"]
    assert "a is broken at 3" in failing["a"]["message"]
    assert "a is broken at 3" in failing["c"]["message"]
    assert await solera.rows("samples") == {"X": "a1b1"}


def blocking(key: str):
    """A `then` hook for `versions_project` that blocks the call given `key`
    alone while `on` is set, until `release`: `started` says it is there."""

    started, release, on = threading.Event(), threading.Event(), threading.Event()

    def then(files):
        if on.is_set() and sorted(files) == [key]:
            started.set()
            release.wait(10)

    return then, started, release, on


async def test_key_15_a_pulled_key_whose_failure_goes_moot_mid_batch_replans_it(solera):
    """X ← a, b; `b` at 2 is rejected. `a` and `c` change, one key a batch:
    `a`'s batch pulls `b` in, past its range. While `b`'s call runs, `b`
    goes back to 1, what the partition holds, so its failure is moot and its
    progress moves under the batch. The batch is planned again, as when a
    key in its range moves (no try spent, no crash), and X is computed from
    `a` at 2 and `b` at 1."""

    outside, calls = Outside(), []
    then, started, release, on = blocking("b")
    samples = {"a": ["X"], "b": ["X"], "c": ["Y"]}
    project = versions_project(
        solera.root, outside, calls, samples, broken=[("b", "2")], then=then, batch_size=1
    )
    await solera.deploy(project)
    outside.feed.update(a="1", b="1", c="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1", "c": "1"})
    await solera.run("parse")
    outside.feed["b"] = "2"
    await solera.commit_source("feed", upsert={"b": "2"})
    await solera.run("parse")
    assert sorted(await solera.outcomes("parse", "rejected")) == ["b"]

    on.set()
    outside.feed.update(a="2", c="2")
    await solera.commit_source("feed", upsert={"a": "2", "c": "2"})
    run = await solera.submit("parse")
    await solera.until(started.is_set)
    on.clear()
    outside.feed["b"] = "1"
    await solera.commit_source("feed", upsert={"b": "1"})
    release.set()
    detail = await solera.wait(run)
    assert detail["request"]["status"] == "succeeded"
    attempts = [a for tries in detail["attempts"].values() for a in tries]
    assert [a["outcome"] for a in attempts][:2] == ["replanned", "succeeded"], attempts
    assert await solera.outcomes("parse", *STORED) == {}
    assert await solera.rows("samples") == {"X": "a2b1", "Y": "c2"}


async def test_key_9_a_failing_key_pulled_in_and_canceled_is_processed_by_the_next_run(solera):
    """X ← a, b; `b` at 2 is rejected and waits for its retry. `a` and `c`
    change, one key a batch: `a`'s batch pulls `b` in, past its range, and a
    cancel stops `b`'s call. `b` is canceled, so the next run processes it,
    whatever starts it (KEY-9), even once `a` has gone back to what the
    partition holds and nothing else brings `b` in."""

    outside, calls = Outside(), []
    started, release, hold = asyncio.Event(), asyncio.Event(), [False]

    async def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        if hold[0] and sorted(files) == ["b"]:
            started.set()
            await release.wait()
        if sorted(files) == ["b"] and files["b"][0]["v"] == "2":
            raise Unprocessable("b is broken at 2")
        sample = "Y" if list(files) == ["c"] else "X"
        return [{"sample": sample, "v": "".join(f"{k}{row['v']}" for k, [row] in sorted(files.items()))}]

    step = asset(
        parse,
        inputs={"files": Incremental("feed", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(
        assets=[step],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": SourceStore(solera.root / "ext", outside)},
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project, cancel_grace=30, heartbeat_seconds=0.2)
    outside.feed.update(a="1", b="1", c="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1", "c": "1"})
    await solera.run("parse")
    outside.feed["b"] = "2"
    await solera.commit_source("feed", upsert={"b": "2"})
    await solera.run("parse")

    hold[0] = True
    outside.feed.update(a="2", c="2")
    await solera.commit_source("feed", upsert={"a": "2", "c": "2"})
    run = await solera.submit("parse")
    await solera.until(started.is_set)
    await solera.cancel(run["id"])
    assert (await solera.wait(run))["request"]["status"] == "canceled"
    hold[0] = False
    release.set()
    assert set(await solera.outcomes("parse", "canceled")) == {"a", "b"}

    outside.feed["a"] = "1"
    await solera.commit_source("feed", upsert={"a": "1"})
    calls.clear()
    await solera.run("parse")
    assert ["b"] in calls
    assert sorted(await solera.outcomes("parse", "rejected")) == ["b"]
    assert await solera.rows("samples") == {"X": "a1b1", "Y": "c2"}


async def test_key_15_an_input_read_outside_the_batch_at_another_version_holds_its_group(solera):
    """X ← a, b; `a` changes. While `a`'s call runs, the outside moves `b`
    to 2 with no commit of `feed` saying so. Computing X reads `b` outside
    the batch at the version the partition holds, 1: the source serves 2,
    so `b` is not read, and `a`'s group is held, owed, X unchanged. The
    source's log learns `b` at 2 from the load (SRC-12), and the next run
    computes X from both as they are now. Had X read `b` at 2 with the
    partition holding 1, `b` going back to 1 would leave X with data of 2."""

    outside, calls = Outside(), []

    def move(files):
        if sorted(files) == ["a"] and files["a"][0]["v"] == "2":
            outside.feed["b"] = "2"

    samples = {"a": ["X"], "b": ["X"]}
    await solera.deploy(versions_project(solera.root, outside, calls, samples, then=move))
    outside.feed.update(a="1", b="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1"})
    await solera.run("parse")
    outside.feed["a"] = "2"
    await solera.commit_source("feed", upsert={"a": "2"})
    await solera.run("parse")
    assert await solera.rows("samples") == {"X": "a1b1"}
    assert sorted(await solera.stale_keys("parse")) == ["a", "b"]

    await solera.run("parse")
    assert await solera.rows("samples") == {"X": "a2b2"}
    assert await solera.stale_keys("parse") == {}


def versions_project(
    root, outside: Outside, calls: list, samples: dict, broken=(), then=None, batch_size=None
) -> Project:
    """`parse` over a source `feed` (id -> version), writing `samples` keyed
    by `sample`: each input produces the samples `samples` names for it,
    `v` the inputs a sample was computed from at their versions (`a2b1`).
    A call given one input alone at a version in `broken` (`("b", "2")`) is
    rejected. `then(files)`, if given, runs at the start of each call."""

    def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        if then is not None:
            then(files)
        if len(files) == 1 and (one := next((k, row["v"]) for k, [row] in files.items())) in broken:
            raise Unprocessable(f"{one[0]} is broken at {one[1]}")
        out = {}
        for key, [row] in sorted(files.items()):
            for s in samples[key]:
                out[s] = out.get(s, "") + f"{key}{row['v']}"
        return [{"sample": s, "v": v} for s, v in out.items()]

    sized = {} if batch_size is None else {"batch_size": batch_size}
    step = asset(
        parse,
        inputs={"files": Incremental("feed", each=True, **sized)},
        outputs=Output("samples", key="sample"),
    )
    return Project(
        assets=[step],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": SourceStore(root / "ext", outside)},
        default_store=FileStore(root / "data"),
    )


async def test_key_15_an_owed_input_is_pulled_into_the_batch(solera):
    """X ← a, b. `a` and `b` change; a run asks for `a` alone. X reads `b`,
    which the partition holds at its old version: `b` joins the batch,
    called alone, and X is computed from both as upstream has them. Nothing
    is owed after but `c`."""

    outside, calls = Outside(), []
    await solera.deploy(versions_project(solera.root, outside, calls, {"a": ["X"], "b": ["X"], "c": ["Y"]}))
    outside.feed.update(a="1", b="1", c="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1", "c": "1"})
    await solera.run("parse")
    assert await solera.rows("samples") == {"X": "a1b1", "Y": "c1"}

    calls.clear()
    outside.feed.update(a="2", b="2", c="2")
    await solera.commit_source("feed", upsert={"a": "2", "b": "2", "c": "2"})
    await solera.run("parse", keys={"feed": ["a"]})
    assert calls == [["a"], ["b"], ["a", "b"]]
    assert await solera.rows("samples") == {"X": "a2b2", "Y": "c1"}
    assert sorted(await solera.stale_keys("parse")) == ["c"]


async def test_key_15_an_input_pulled_in_then_reverted_is_owed_again(solera):
    """X ← a, b. `a`'s batch pulls `b` in at 2. Upstream takes `b` back to
    1: the partition holds `b` at 2, so `b` is owed, and X is computed again
    from `b` at 1. No input is read at a version the partition does not
    hold, so no revert leaves a trace."""

    outside, calls = Outside(), []
    await solera.deploy(versions_project(solera.root, outside, calls, {"a": ["X"], "b": ["X"]}))
    outside.feed.update(a="1", b="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1"})
    await solera.run("parse")
    outside.feed.update(a="2", b="2")
    await solera.commit_source("feed", upsert={"a": "2", "b": "2"})
    await solera.run("parse", keys={"feed": ["a"]})
    assert await solera.rows("samples") == {"X": "a2b2"}

    outside.feed["b"] = "1"
    await solera.commit_source("feed", upsert={"b": "1"})
    assert sorted(await solera.stale_keys("parse")) == ["b"]
    await solera.run("parse")
    assert await solera.rows("samples") == {"X": "a2b1"}


async def test_key_17_a_group_fails_together(solera):
    """X ← a, b; `a` also produces S1, and `c` S3 alone. All three change,
    and `b` at 2 is rejected; a run asks for `a` and `c`. `a`'s batch pulls
    `b` in, and `a` shares X with it, so its group fails whole: S1 and X keep
    their rows, `a` names `b` and X, and the run's history names both.
    `c`, apart, commits. Fixed, the group commits together."""

    outside, calls = Outside(), []
    samples = {"a": ["S1", "X"], "b": ["X"], "c": ["S3"]}
    await solera.deploy(versions_project(solera.root, outside, calls, samples, broken=[("b", "2")]))
    outside.feed.update(a="1", b="1", c="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1", "c": "1"})
    await solera.run("parse")
    assert await solera.rows("samples") == {"S1": "a1", "S3": "c1", "X": "a1b1"}

    outside.feed.update(a="2", b="2", c="2")
    await solera.commit_source("feed", upsert={"a": "2", "b": "2", "c": "2"})
    run = await solera.run("parse", keys={"feed": ["a", "c"]})
    failing = await solera.outcomes("parse", "rejected")
    assert sorted(failing) == ["a", "b"]
    assert "'X' is computed with b: " in failing["a"]["message"] and "b is broken" in failing["a"]["message"]
    assert await solera.rows("samples") == {"S1": "a1", "S3": "c2", "X": "a1b1"}
    logged = {
        r["key"]: r["outcome"] for r in await solera.key_log("parse") if r["run"] == run["request"]["id"]
    }
    assert logged == {"a": "rejected", "b": "rejected"}

    outside.feed["b"] = "3"
    await solera.commit_source("feed", upsert={"b": "3"})
    await solera.run("parse")
    assert await solera.outcomes("parse", *STORED) == {}
    assert await solera.rows("samples") == {"S1": "a2", "S3": "c2", "X": "a2b3"}


@pytest.mark.parametrize("round", [1, 2])
async def test_key_15_a_cancel_in_either_round_leaves_its_keys_owed(solera, round):
    """A cancel while a round-1 call (of `b`) or the round-2 call (of `a`
    and `b`, for S9) runs: what finished commits, the rest is owed, and the
    next run ends as a fresh one."""

    started, release = asyncio.Event(), asyncio.Event()

    async def parse(ctx, files: dict[str, list]):
        if (round == 1 and sorted(files) == ["b"]) or (round == 2 and len(files) == 2):
            started.set()
            await release.wait()
        out = {}
        for key, [row] in sorted(files.items()):
            for s in row["samples"]:
                out[s] = out.get(s, "") + key
        return [{"sample": s, "v": v} for s, v in out.items()]

    content = {"a": {"samples": ["S1", "S9"]}, "b": {"samples": ["S9"]}, "c": {"samples": ["S3"]}}
    await solera.deploy(rekeyed_project(solera.root, content, parse), cancel_grace=30, heartbeat_seconds=0.2)
    await solera.run("files")
    run = await solera.submit("parse")
    await solera.until(started.is_set)
    await solera.cancel(run["id"])
    assert (await solera.wait(run))["request"]["status"] == "canceled"
    release.set()
    assert set(await solera.outcomes("parse", "canceled")) == ({"b"} if round == 1 else {"a", "b"})
    # Round 1: `b` changed nothing, so S9 is `a`'s alone for now. Round 2: S9 was not computed, so
    # `a` and `b` changed nothing, and `a`'s S1 waits with them (KEY-3).
    assert await solera.rows("samples") == ({"S1": "a", "S3": "c", "S9": "a"} if round == 1 else {"S3": "c"})
    started.clear()
    round = 0
    await solera.run("parse")
    assert await solera.rows("samples") == {"S1": "a", "S3": "c", "S9": "ab"}


@pytest.mark.postgres
async def test_key_14_a_table_keyed_by_file_id_follows_its_files(solera):
    """On Postgres: rows keyed by `file_id` from files keyed by a `path` column, through a
    move (the same id under a new path) and a removal."""

    import os
    import uuid

    dsn = os.environ.get("SOLERA_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    import psycopg
    from solera_postgres import PostgresStore

    schema = f"contract_{uuid.uuid4().hex[:10]}"
    content, calls = {"a.csv": {"id": "01AB", "n": 1}, "b.csv": {"id": "01CD", "n": 2}}, []

    def parse(ctx, file: list):
        calls.append(ctx.key)
        return [{"file_id": file[0]["id"], "path": ctx.key, "n": file[0]["n"]}]

    columns = {"file_id": "text", "path": "text", "n": "bigint"}
    bet = asset(
        parse,
        inputs={"file": Incremental("files", each=True)},
        outputs=Output("bet", key="file_id", store="pg", schema=schema, columns=columns),
    )
    project = Project(
        assets=[changed_files(content), bet],
        stores={"pg": PostgresStore("env:SOLERA_TEST_DATABASE_URL")},
        default_store=FileStore(solera.root / "data"),
    )
    try:
        await solera.deploy(project)
        await solera.run("parse", upstream=True)
        assert await solera.rows("bet", column="path") == {"01AB": "a.csv", "01CD": "b.csv"}

        calls.clear()
        content["old/a.csv"] = content.pop("a.csv")  # moved: the same id under a new path
        await solera.run("parse", upstream=True)
        assert calls == ["old/a.csv"]
        assert await solera.rows("bet", column="path") == {"01AB": "old/a.csv", "01CD": "b.csv"}

        del content["b.csv"]  # its row goes, with no call
        calls.clear()
        await solera.run("parse", upstream=True)
        assert calls == []
        assert await solera.rows("bet", column="path") == {"01AB": "old/a.csv"}
        with psycopg.connect(dsn, autocommit=True) as conn:
            found = conn.execute(f'SELECT file_id, path FROM "{schema}".bet ORDER BY file_id').fetchall()
        assert found == [("01AB", "old/a.csv")]
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


@pytest.mark.postgres
async def test_key_14_a_table_refusing_one_output_key_fails_the_file_that_produced_it(solera):
    """On Postgres, a CHECK refusing one file id's rows: that file fails with
    Postgres's message, the other's rows commit; fixed, its rows arrive."""

    import os
    import uuid

    dsn = os.environ.get("SOLERA_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    import psycopg
    from solera_postgres import PostgresStore

    schema = f"contract_{uuid.uuid4().hex[:10]}"
    content = {"a.csv": {"id": "01AB", "n": 1}, "b.csv": {"id": "01CD", "n": 2}}

    def parse(ctx, file: list):
        return [{"file_id": file[0]["id"], "path": ctx.key, "n": file[0]["n"]}]

    columns = {"file_id": "text", "path": "text", "n": "bigint"}
    bet = asset(
        parse,
        inputs={"file": Incremental("files", each=True)},
        outputs=Output("bet", key="file_id", store="pg", schema=schema, columns=columns),
    )
    project = Project(
        assets=[changed_files(content), bet],
        stores={"pg": PostgresStore("env:SOLERA_TEST_DATABASE_URL")},
        default_store=FileStore(solera.root / "data"),
    )
    try:
        await solera.deploy(project)
        await solera.run("parse", upstream=True)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'ALTER TABLE "{schema}".bet ADD CHECK (n > 0)')
        content["a.csv"] = {"id": "01AB", "n": 5}
        content["b.csv"] = {"id": "01CD", "n": -1}  # refused by the CHECK
        await solera.run("parse", upstream=True)
        failing = await solera.outcomes("parse", "failed")
        assert sorted(failing) == ["b.csv"]
        assert "01CD" in failing["b.csv"]["message"] and "check" in failing["b.csv"]["message"].lower()
        assert await solera.rows("bet", column="n") == {"01AB": 5, "01CD": 2}

        content["b.csv"] = {"id": "01CD", "n": 7}
        await solera.run("parse", upstream=True)
        assert await solera.outcomes("parse", "failed") == {}
        assert await solera.rows("bet", column="n") == {"01AB": 5, "01CD": 7}
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


@pytest.mark.postgres
async def test_key_17_a_table_refusing_an_output_key_refuses_its_group(solera):
    """On Postgres, a CHECK refusing 01AB, computed from `a.csv` and
    `b.csv`: the group that computes it (`b.csv`, which also writes 01EF)
    writes nothing, 01EF included, and `b.csv` fails naming 01AB; `c.csv`,
    apart, commits. Fixed, the group commits."""

    import os
    import uuid

    dsn = os.environ.get("SOLERA_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("SOLERA_TEST_DATABASE_URL is not set")
    import psycopg
    from solera_postgres import PostgresStore

    schema = f"contract_{uuid.uuid4().hex[:10]}"
    content = {
        "a.csv": {"ids": ["01AB"], "n": 1},
        "b.csv": {"ids": ["01AB", "01EF"], "n": 1},
        "c.csv": {"ids": ["01CD"], "n": 1},
    }

    def parse(ctx, files: dict[str, list]):
        n = {}
        for [file] in files.values():
            for i in file["ids"]:
                n[i] = n.get(i, 0) + file["n"]
        return [{"file_id": i, "n": v} for i, v in n.items()]

    columns = {"file_id": "text", "n": "bigint"}
    bet = asset(
        parse,
        inputs={"files": Incremental("files", each=True)},
        outputs=Output("bet", key="file_id", store="pg", schema=schema, columns=columns),
    )
    project = Project(
        assets=[changed_files(content), bet],
        stores={"pg": PostgresStore("env:SOLERA_TEST_DATABASE_URL")},
        default_store=FileStore(solera.root / "data"),
    )
    try:
        await solera.deploy(project)
        await solera.run("parse", upstream=True)
        assert await solera.rows("bet", column="n") == {"01AB": 2, "01CD": 1, "01EF": 1}
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'ALTER TABLE "{schema}".bet ADD CHECK (n < 100)')
        content["b.csv"] = {"ids": ["01AB", "01EF"], "n": 99}  # 01AB: 1 + 99, refused; 01EF: 99
        content["c.csv"] = {"ids": ["01CD"], "n": 7}
        await solera.run("parse", upstream=True)
        failing = await solera.outcomes("parse", "failed")
        assert sorted(failing) == ["b.csv"]
        assert "'01AB'" in failing["b.csv"]["message"] and "check" in failing["b.csv"]["message"].lower()
        assert await solera.rows("bet", column="n") == {"01AB": 2, "01CD": 7, "01EF": 1}

        content["b.csv"] = {"ids": ["01AB", "01EF"], "n": 9}
        await solera.run("parse", upstream=True)
        assert await solera.outcomes("parse", "failed") == {}
        assert await solera.rows("bet", column="n") == {"01AB": 10, "01CD": 7, "01EF": 9}
    finally:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


# -- a run removes an output key only once every input key of it was processed (per-key §17) --


def one_a_batch(calls: list, fn=None):
    """`parse` over `files`, one key a batch, writing `samples` keyed by sample."""

    return asset(
        fn or by_file(calls),
        inputs={"file": Incremental("files", each=True, batch_size=1)},
        outputs=Output("samples", key="sample"),
    )


async def test_key_14_a_move_whose_add_fails_on_a_conflict_leaves_its_output_key_to_the_add(solera):
    """`b/a.csv` → `c/a.csv`, the old path first, one key a batch. The old
    path's batch removes X; the new path returns X, and W too, which `k.csv`
    produces: a conflict, so its group fails and X is not written. As a
    fresh run over the current inputs: X has no input that succeeded. The
    new path keeps its failure, and the next run does not call it again."""

    content, calls = {"b/a.csv": {"samples": ["X"]}, "k.csv": {"samples": ["W"]}}, []
    project = Project(
        assets=[changed_files(content), one_a_batch(calls)], default_store=FileStore(solera.root / "data")
    )
    await solera.deploy(project)
    await solera.run("parse", upstream=True)
    del content["b/a.csv"]
    content["c/a.csv"] = {"samples": ["X", "W"]}
    await solera.run("files")
    await solera.run("parse")
    assert await solera.rows("samples") == {"W": "k.csv"}
    assert sorted(await solera.outcomes("parse", *STORED)) == ["c/a.csv"]
    calls.clear()
    await solera.run("parse")
    assert calls == []
    assert await solera.rows("samples") == {"W": "k.csv"}


async def test_key_15_a_retry_pass_and_a_removal_in_one_run(solera):
    """`z` fails; a deploy makes it due. In the next run `c` is deleted and
    `n` added: the run retries `z`, removes S5, and ends with nothing
    owed."""

    content = {
        "a": {"samples": ["A"]},
        "c": {"samples": ["S5"]},
        "m": {"samples": ["M"]},
        "z": {"samples": ["Z"]},
    }
    broken = {"on": True}

    def parse(ctx, file: list):
        if broken["on"] and ctx.key == "z":
            raise ValueError("bug")
        return [{"sample": s, "v": ctx.key} for s in file[0]["samples"]]

    files = changed_files(content)

    def project(build):
        return Project(
            assets=[files, one_a_batch([], parse)], default_store=FileStore(solera.root / "data"), build=build
        )

    await solera.deploy(project(None))
    await solera.run("parse", upstream=True)
    assert set(await solera.outcomes("parse", "failed")) == {"z"}
    broken["on"] = False
    del content["c"]
    content["n"] = {"samples": ["N"]}
    await solera.deploy(project("fixed"))
    await solera.run("files")
    await solera.run("parse")
    assert await solera.rows("samples") == {"A": "a", "M": "m", "N": "n", "Z": "z"}
    assert await solera.stale_keys("parse") == {}
    assert await solera.outcomes("parse", *STORED) == {}


async def test_key_15_a_folder_deleted_for_good_is_removed(solera):
    """Forty files, each its own output key, deleted for good, ten a batch:
    each batch removes its files' output keys, and nothing is left owed."""

    content = {f"folder/f{i:02d}.csv": {"samples": [f"S{i}"]} for i in range(40)}
    content["keep"] = {"samples": ["K"]}
    parse = asset(
        by_file([]),
        inputs={"file": Incremental("files", each=True, batch_size=10)},
        outputs=Output("samples", key="sample"),
    )
    project = Project(assets=[changed_files(content), parse], default_store=FileStore(solera.root / "data"))
    await solera.deploy(project)
    await solera.run("parse", upstream=True)
    for k in [k for k in content if k != "keep"]:
        del content[k]
    await solera.run("files")
    await solera.run("parse")
    assert await solera.rows("samples") == {"K": "keep"}
    assert await solera.stale_keys("parse") == {}


async def test_key_17_a_key_failing_on_its_own_is_not_called_by_a_group_mates_retry(solera):
    """`a` and `b` both feed S9. Both change and fail in their own calls: `a`
    transiently, `b` rejected. Each of `a`'s retries calls `a` alone: `b`
    failed on its own, unchanged since, and waits for its input to change
    (KEY-3)."""

    content = {"a": {"samples": ["S9"], "n": 1}, "b": {"samples": ["S9"], "n": 1}}
    calls, failing = [], {"on": False}

    def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        if failing["on"] and len(files) == 1:
            if "a" in files:
                raise Transient("a is flaky", retry_after=60)
            raise Rejected("b is broken")
        return [{"sample": s, "v": "+".join(sorted(files))} for f in files.values() for s in f[0]["samples"]]

    step = asset(
        parse,
        inputs={"files": Incremental("files", each=True, batch_size=10)},
        outputs=Output("samples", key="sample"),
    )
    await solera.deploy(
        Project(assets=[changed_files(content), step], default_store=FileStore(solera.root / "data"))
    )
    await solera.run("parse", upstream=True)
    failing["on"] = True
    content["a"]["n"] = content["b"]["n"] = 2
    await solera.run("files")
    calls.clear()
    await solera.run("parse")
    assert calls == [["a"], ["b"]]
    for tries in (2, 3):
        calls.clear()
        solera.advance(4000)
        await solera.run("parse")
        assert calls == [["a"]]
        outcomes = await solera.outcomes("parse", *STORED)
        assert {k: (v["outcome"], v["tries"]) for k, v in outcomes.items()} == {
            "a": ("retrying", tries),
            "b": ("rejected", 1),
        }
    assert await solera.rows("samples") == {"S9": "a+b"}


@pytest.mark.parametrize(
    ("keys", "fails"), [(None, "computing"), ("all", "computing"), ("all", "unchanged key")]
)
async def test_key_17_a_failed_group_keeps_its_record_under_every_mode(solera, keys, fails):
    """`a` and `b` feed S9 and `b` changes. The call computing S9 from both
    raises, or (run over every key, `a` then in the batch, unchanged) `a`'s
    own call does, blocking `b`. Either way `b` is recorded failed, and `a`,
    unchanged, keeps no record. `b`'s record names no key without one, so it
    stands through the next run, which does not call `b` again."""

    content = {"a": {"samples": ["S9"], "n": 1}, "b": {"samples": ["S9"], "n": 1}}
    broken, calls = {"on": False}, []

    def parse(ctx, files: dict[str, list]):
        calls.append(sorted(files))
        if broken["on"] and (len(files) > 1 if fails == "computing" else list(files) == ["a"]):
            raise ValueError("cannot combine" if len(files) > 1 else "a is broken")
        return [{"sample": s, "v": "+".join(sorted(files))} for f in files.values() for s in f[0]["samples"]]

    step = asset(
        parse, inputs={"files": Incremental("files", each=True)}, outputs=Output("samples", key="sample")
    )
    await solera.deploy(
        Project(assets=[changed_files(content), step], default_store=FileStore(solera.root / "data"))
    )
    await solera.run("parse", upstream=True)
    broken["on"] = True
    content["b"]["n"] = 2
    await solera.run("files")
    await solera.run("parse", **({"keys": {"files": keys}} if keys else {}))
    for _ in range(2):
        outcomes = await solera.outcomes("parse", *STORED)
        assert {k: v["outcome"] for k, v in outcomes.items()} == {"b": "failed"}
        assert await solera.rows("samples") == {"S9": "a+b"}
        calls.clear()
        await solera.run("parse")
        assert calls == []


class Missing(SourceStore):
    """A source store whose lookups miss the keys in `miss` (a 404 during a
    sync, a permission hiccup), though the outside holds them."""

    def __init__(self, path, outside: Outside):
        super().__init__(path, outside)
        self.miss: set = set()

    def serve(self, source, keys, ctx):
        return {k: v for k, v in super().serve(source, keys, ctx).items() if not keys or k not in self.miss}


def missing_project(root, store: Missing, produces: dict) -> Project:
    """`feed`, a source served by `store`, and `parse`, one call computing
    an output key from every input of it: `produces` (key -> samples)."""

    def parse(ctx, files: dict[str, list]):
        out: dict[str, str] = {}
        for key, [row] in sorted(files.items()):
            for s in produces[key]:
                out[s] = out.get(s, "") + f"{key}{row['v']};"
        return [{"sample": s, "v": v} for s, v in out.items()]

    step = asset(
        parse, inputs={"files": Incremental("feed", each=True)}, outputs=Output("samples", key="sample")
    )
    return Project(
        assets=[step],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": store},
        default_store=FileStore(root / "data"),
    )


async def test_src_4_an_input_a_read_misses_is_a_deletion_for_that_batch_alone(solera):
    """S9 <- a, b. `a` changes, and computing S9 reads `b`, which the store
    briefly fails to serve: the batch takes `b` in as a deletion for itself
    and computes S9 from `a` alone. `feed` still lists `b`, so `b` is owed,
    and the next run loads it and computes S9 from both."""

    outside = Outside()
    store = Missing(solera.root / "ext", outside)
    await solera.deploy(missing_project(solera.root, store, {"a": ["S9"], "b": ["S9"]}))
    outside.feed.update(a="1", b="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1"})
    await solera.run("parse")
    assert await solera.rows("samples") == {"S9": "a1;b1;"}

    outside.feed["a"] = "2"
    await solera.commit_source("feed", upsert={"a": "2"})
    store.miss = {"b"}
    await solera.run("parse")
    assert await solera.rows("samples") == {"S9": "a2;"}
    assert set(await solera.keys("feed")) == {"a", "b"}
    assert set(await solera.stale_keys("parse")) == {"b"}

    store.miss = set()
    await solera.run("parse")
    assert await solera.rows("samples") == {"S9": "a2;b1;"}
    assert await solera.stale_keys("parse") == {}


async def test_src_4_an_input_a_read_misses_keeps_no_record_when_its_group_fails(solera):
    """S9 <- a, b, c. `a` changes; computing S9 reads `b` and `c`, and the
    store fails to serve `b`: the batch takes `b` in as a deletion for
    itself, and the call computing S9 from `a` and `c` raises. `a` keeps the
    failure; `b`, which neither failed nor changed, stays as it was, with
    no record."""

    outside = Outside()
    store = Missing(solera.root / "ext", outside)

    def parse(ctx, files: dict[str, list]):
        if sorted(files) == ["a", "c"]:
            raise ValueError("cannot combine")
        return [{"sample": "S9", "v": "".join(f"{k}{r[0]['v']};" for k, r in sorted(files.items()))}]

    step = asset(
        parse, inputs={"files": Incremental("feed", each=True)}, outputs=Output("samples", key="sample")
    )
    project = Project(
        assets=[step],
        sources=[Source("feed", key="id", store="ext")],
        stores={"ext": store},
        default_store=FileStore(solera.root / "data"),
    )
    await solera.deploy(project)
    outside.feed.update(a="1", b="1", c="1")
    await solera.commit_source("feed", upsert={"a": "1", "b": "1", "c": "1"})
    await solera.run("parse")
    outside.feed["a"] = "2"
    await solera.commit_source("feed", upsert={"a": "2"})
    store.miss = {"b"}
    await solera.run("parse")
    outcomes = await solera.outcomes("parse", *STORED)
    assert {k: v["outcome"] for k, v in outcomes.items()} == {"a": "failed"}
    assert await solera.rows("samples") == {"S9": "a1;b1;c1;"}


@pytest.mark.parametrize(
    "case", ["re-keyed, new key column", "re-keyed, new store", "keyed like its input, new store"]
)
async def test_key_14_an_output_starting_over_starts_its_siblings_over(solera, case):
    """`parse` writes `by_path`, keyed like its input, and `samples`, re-keyed
    (or keyed like its input too). `a` is deleted upstream, then, before
    `parse` runs, `samples` starts over: a new key column, or a new store.
    Whatever said which input keys the partition holds (the links, or its
    first output) starts over with it, so `by_path` starts over too: no row
    of `a` stays behind."""

    content = {"a": {"s": "X"}, "b": {"s": "Y"}}
    like = case.startswith("keyed like")

    def project(new: bool) -> Project:
        def parse(ctx, file: list):
            s = file[0]["s"]
            sample = {"path": ctx.key} if like else {"sample": s, "low": s.lower()}
            return Result(
                outputs={"by_path": [{"path": ctx.key, "v": ctx.key}], "samples": [{**sample, "v": ctx.key}]}
            )

        key = "path" if like else "low" if new and "column" in case else "sample"
        store = "two" if new and "store" in case else "one"
        step = asset(
            parse,
            inputs={"file": Incremental("files", each=True)},
            outputs=(Output("samples", key=key, store=store), Output("by_path", key="path")),
        )
        stores = {"one": FileStore(solera.root / "one"), "two": FileStore(solera.root / "two")}
        return Project(
            assets=[changed_files(content), step],
            stores=stores,
            default_store=FileStore(solera.root / "data"),
        )

    await solera.deploy(project(False))
    await solera.run("parse", upstream=True)
    assert await solera.rows("by_path") == {"a": "a", "b": "b"}
    del content["a"]
    await solera.run("files")  # the deletion is committed upstream; `parse` has not run
    await solera.deploy(project(True))
    await solera.run("parse")
    assert await solera.rows("by_path") == {"b": "b"}
    assert await solera.rows("samples") == {"b" if like else "y" if "column" in case else "Y": "b"}
    assert await solera.stale("parse") == []


@pytest.mark.parametrize("feeds_samples", [False, True])
async def test_key_14_an_input_key_feeding_only_the_output_keyed_like_it_is_held(solera, feeds_samples):
    """`parse` writes `by_path`, keyed like its input, and `samples`,
    re-keyed. `a` feeds `by_path` alone (or both). `files` starts a new life
    (it moves store) without `a`: `a`'s rows go from both outputs, since the
    links hold every input key the partition holds."""

    content = {"a": "X" if feeds_samples else None, "b": "Y"}

    def project(store: str) -> Project:
        @asset(outputs=Output("files", key="path", store=store))
        def files():
            return [{"path": p, "sample": x} for p, x in content.items()]

        def parse(ctx, file: list):
            s = file[0]["sample"]
            return Result(
                outputs={
                    "by_path": [{"path": ctx.key, "v": ctx.key}],
                    "samples": [{"sample": s, "v": ctx.key}] if s else [],
                }
            )

        step = asset(
            parse,
            inputs={"file": Incremental("files", each=True)},
            outputs=(Output("by_path", key="path"), Output("samples", key="sample")),
        )
        stores = {"one": FileStore(solera.root / "one"), "two": FileStore(solera.root / "two")}
        return Project(assets=[files, step], stores=stores, default_store=FileStore(solera.root / "data"))

    await solera.deploy(project("one"))
    await solera.run("parse", upstream=True)
    del content["a"]
    await solera.deploy(project("two"))
    await solera.run("parse", upstream=True)
    assert await solera.rows("by_path") == {"b": "b"}
    assert await solera.rows("samples") == {"Y": "b"}
