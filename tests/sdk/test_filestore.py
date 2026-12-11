"""§4: FileStore and S3Store — one object per value or key, each
written once under a name that carries the writing attempt's generation
(docs/lifecycle.md §9.8, docs/versions.md); JSON when it round-trips,
pickle otherwise. The store never works out what changed; the worker
does, against the key index (tests/worker), and says so in the write's
partition. A keyed read names its objects from the generations the index
holds."""

import os
import uuid
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pandas as pd
import pytest
from solera.keys.layers import key_str
from solera.sdk import KEYS, DynamicPartitions, Output, Ref, RegistrationError
from solera.stores import (
    FileStore,
    KeyedWrite,
    Keys,
    Patch,
    S3Store,
    StoreError,
    WriteError,
    prepare,
)

from tests.conftest import context

# An S3-compatible server to also run against, e.g. http://user:secret@127.0.0.1:9100/bucket
S3_URL = os.getenv("SOLERA_TEST_S3")


@pytest.fixture(params=["file", "s3"])
def store(request, data):
    if request.param == "file":
        return FileStore(data)
    if not S3_URL:
        pytest.skip("set SOLERA_TEST_S3 to run against an S3-compatible server")
    u = urlsplit(S3_URL)
    return S3Store(
        f"s3://{u.path.strip('/')}/filestore-test-{uuid.uuid4().hex}",
        endpoint=f"{u.scheme}://{u.netloc.rpartition('@')[2]}",
        access_key_id=unquote(u.username),
        secret_access_key=unquote(u.password),
        region="us-east-1",
        client_options={"allow_http": True},
    )


async def paths(store) -> list[str]:
    import obstore

    found = []
    async for chunk in obstore.list(store._objects()):
        found += [m["path"] for m in chunk]
    return sorted(found)


def at(out, content, generation, keys=None) -> Keys:
    """The `Keys` a key index would hold after writing `content` at `generation`."""

    written = [key_str(k) for k in prepare(content, out).rows.entries()[0]]
    return Keys({k: generation for k in written if keys is None or k in keys})


async def test_a_value_is_one_object_per_generation(store):
    out = Output("rollup")
    first = await store.store({"sites": 3}, None, context(out, generation=7))
    assert first.ref.handle == {"mode": "value", "path": "rollup@7", "base": "rollup"}
    assert await store.load(first.ref, None, None) == {"sites": 3}
    second = await store.store({"sites": 4}, first.ref, context(out, generation=9))
    assert second.ref.handle["path"] != first.ref.handle["path"]
    assert await paths(store) == ["rollup@7.json", "rollup@9.json"]
    assert await store.load(first.ref, None, None) == {"sites": 3}  # a pinned reader reads its version
    assert await store.load(second.ref, None, None) == {"sites": 4}
    again = await store.store({"sites": 4}, second.ref, context(out, generation=9))  # the same attempt again
    assert again.ref == second.ref


async def test_what_json_cannot_hold_is_pickled(store):
    out = Output("frame")
    frame = pd.DataFrame({"a": [1, 2]})
    written = await store.store(frame, None, context(out, generation=1))
    assert await paths(store) == ["frame@1.pkl"]
    assert (await store.load(written.ref, None, None)).equals(frame)
    written = await store.store({1: "int keys"}, written.ref, context(out, generation=2))
    assert await store.load(written.ref, None, None) == {1: "int keys"}


async def test_partitions_and_keys_are_escaped_path_segments(store):
    out = Output("status", keyed=True)
    content = {"a/b": 1, "..": 2, "ü": 3}
    written = await store.store(content, None, context(out, partition="site|x", generation=4))
    assert written.ref.handle == {"mode": "keyed", "path": "status/site%7Cx", "key": KEYS}
    assert await store.load(written.ref, None, at(out, content, 4)) == content
    assert all(p.startswith("status/site%7Cx/") for p in await paths(store))


async def test_a_keyed_output_is_one_object_per_key_and_generation(store):
    out = Output("uploads", keyed=True)
    first = {"u-1": {"bytes": 3}, "u-2": {"bytes": 5}}
    written = await store.store(first, None, context(out, generation=5))
    names = await paths(store)
    assert names == sorted(f"{FileStore.key_name('uploads', k, 5)}.json" for k in first)
    assert {n.split("/")[2] for n in names} == {"u-1", "u-2"}
    with pytest.raises(StoreError, match="takes Keys"):
        await store.load(written.ref, None, None)  # a whole read goes through the index
    patch = {"u-2": {"bytes": 6}}
    patched = await store.store(Patch(patch, remove=["u-1"]), written.ref, context(out, generation=8))
    assert len(await paths(store)) == 3  # nothing overwritten, nothing deleted
    current = at(out, patch, 8)
    assert await store.load(patched.ref, None, current) == {"u-2": {"bytes": 6}}
    assert await store.load(written.ref, None, at(out, first, 5)) == first  # the old version, intact
    for _ in range(2):  # names are never reused: twice is no harm
        for k, g in at(out, first, 5).generations.items():
            await store.cleanup(out, partition="", key=k, generation=g)
    assert await store.load(patched.ref, None, current) == {"u-2": {"bytes": 6}}
    assert len(await paths(store)) == 1


async def test_a_keyed_output_spreads_its_keys_over_buckets(data):
    """ERW-21: one directory holding every key's directory stopped at 64,998
    keys on ext4 without `dir_nlink`; the keys sit in buckets by hash."""

    from solera.stores.files import BUCKETS

    store, out = FileStore(data), Output("uploads", keyed=True)
    content = {f"k{i:06d}": i for i in range(20_000)}
    written = await store.store(content, None, context(out, generation=1))
    assert await store.load(written.ref, None, at(out, content, 1)) == content
    entries = [len(dirs) + len(files) for _, dirs, files in os.walk(Path(data) / "uploads")]
    assert entries[0] == BUCKETS and max(entries[1:]) < 32


async def test_a_keyed_write_touches_only_what_the_harness_says(store):
    out = Output("uploads", keyed=True)
    content = {"a": 1, "b": 20, "c": 3}
    prepared = prepare(content, out)
    only = KeyedWrite(prepared, frozenset({"b"}), frozenset({"a"}))
    await store.store(only, None, context(out, generation=3))
    # `c` is in the write but not in upserts: the worker knows it is there already.
    assert await paths(store) == [f"{FileStore.key_name('uploads', 'b', 3)}.json"]
    # A requested key the write does not hold is an error, never a silent skip.
    with pytest.raises(StoreError, match="zzz"):
        await store.store(KeyedWrite(prepared, frozenset({"b", "zzz"})), None, context(out, generation=4))


async def test_a_keyed_output_takes_a_dict_of_str(store):
    out = Output("uploads", keyed=True)
    for bad in ([{"id": 1}], {1: "x"}, "text"):
        with pytest.raises(WriteError, match="dict"):
            await store.store(bad, None, context(out))


def test_keyed_registration():
    assert Output("u", keyed=True).key == KEYS
    with pytest.raises(RegistrationError):
        Output("u", keyed=True, key="id")
    fs = FileStore()
    assert fs.can_store(dict[str, int], Output("u", keyed=True))
    assert not fs.can_store(list[dict], Output("u", keyed=True))
    assert not fs.can_store(dict[int, int], Output("u", keyed=True))
    assert not fs.can_store(pd.DataFrame, Output("u", keyed=True))


async def test_rows_by_key_column(store):
    out = Output("files", key="id")
    rows = [{"id": 1, "v": "1"}, {"id": 2, "v": "1"}]
    first = await store.store(rows, None, context(out, generation=1))
    assert await paths(store) == sorted(f"{FileStore.key_name('files', k, 1)}.json" for k in "12")
    patch = [{"id": 3, "v": "1"}]
    patched = await store.store(Patch(patch, remove=[1]), first.ref, context(out, generation=2))
    current = Keys({**at(out, rows, 1, keys={"2"}).generations, **at(out, patch, 2).generations})
    assert await store.load(patched.ref, list[dict], current) == [{"id": 2, "v": "1"}, {"id": 3, "v": "1"}]
    frame = await store.load(patched.ref, pd.DataFrame, at(out, patch, 2))
    assert list(frame["id"]) == [3]
    # Every key holds all its rows: a patch of the key replaces the whole group.
    group = [{"id": 3, "v": "2"}, {"id": 3, "v": "2", "n": 1}]
    grouped = await store.store(Patch(group), patched.ref, context(out, generation=3))
    assert await store.load(grouped.ref, list[dict], at(out, group, 3)) == group
    with pytest.raises(WriteError, match="key column"):
        await store.store([{"v": 1}], None, context(out, generation=4))


async def test_a_keyed_load_as_an_arrow_table(store):
    """`pa.Table`, whole or by key (`solera.stores.frames`)."""

    pa = pytest.importorskip("pyarrow")
    out = Output("files", key="id")
    rows = [{"id": 1, "v": "1"}, {"id": 2, "v": "2"}]
    written = await store.store(rows, None, context(out, generation=1))
    table = await store.load(written.ref, pa.Table, at(out, rows, 1))
    assert table.to_pylist() == rows
    groups = await store.load(written.ref, dict[str, pa.Table], at(out, rows, 1))
    assert {k: g.to_pylist() for k, g in groups.items()} == {"1": rows[:1], "2": rows[1:]}


async def test_a_partition_set_is_its_element_list(store):
    out = DynamicPartitions("sites")
    written = await store.store(["Richmond", "Perth"], None, context(out, generation=1))
    assert await store.load(written.ref, list, None) == ["Richmond", "Perth"]
    assert await store.load(written.ref, list, Keys({"Perth": 1})) == ["Perth"]
    patched = await store.store(Patch(["Hobart"], remove=["Perth"]), written.ref, context(out, generation=2))
    assert await store.load(patched.ref, list, None) == ["Richmond", "Hobart"]


async def test_a_partition_sets_elements_read_at_the_empty_version(store):
    """docs/stores.md, "What a write and a load say": membership is all an
    element holds, so each element present reads at the empty version, one
    asked for and absent at None; the set object is at the version that
    wrote it."""

    out = DynamicPartitions("sites")
    written = await store.store(["Richmond", "Perth"], None, context(out, generation=5))
    patched = await store.store(Patch(["Hobart"]), written.ref, context(out, generation=9))
    whole = await store.read(patched.ref, list, None)
    assert (whole.versions, whole.version) == ({"Richmond": "", "Perth": "", "Hobart": ""}, 9)
    asked = await store.read(patched.ref, list, Keys({"Perth": 5, "Darwin": 7}))
    assert (asked.value, asked.versions) == (["Perth"], {"Perth": "", "Darwin": None})


async def test_a_renamed_output_keeps_its_objects(store):
    old = Output("old", keyed=True)
    written = await store.store({"a": 1}, None, context(old, generation=1))
    renamed = await store.store(
        Patch({"b": 2}), written.ref, context(Output("new", keyed=True), generation=2)
    )
    assert renamed.ref.handle["path"] == "old"
    both = Keys({**at(old, {"a": 1}, 1).generations, **at(old, {"b": 2}, 2).generations})
    assert await store.load(renamed.ref, None, both) == {"a": 1, "b": 2}
    value = await store.store(1, None, context(Output("v1"), generation=3))
    moved = await store.store(2, value.ref, context(Output("v2"), generation=4))
    assert moved.ref.handle == {"mode": "value", "path": "v1@4", "base": "v1"}


async def test_refs_round_trip_and_gone_values_fail(store):
    written = await store.store("x", None, context(Output("v"), generation=1))
    back = Ref.from_json(written.ref.to_json())
    assert type(back).__name__ == "ObjectRef" and back == written.ref
    await store.cleanup(Output("v"), partition="", generation=1)
    with pytest.raises(StoreError, match="gone"):
        await store.load(back, None, None)


def test_the_default_path(tmp_path, monkeypatch):
    monkeypatch.delenv("SOLERA_DATA_URL")
    store = FileStore()
    store.home = str(tmp_path)
    assert Path(store._objects().prefix) == tmp_path / ".solera" / "data"
    monkeypatch.setenv("SOLERA_DATA_URL", (tmp_path / "elsewhere").as_uri())
    assert Path(store._objects().prefix) == tmp_path / "elsewhere"


async def test_many_objects_are_never_many_tasks_at_once(store):
    """`PARALLEL` requests in flight, from as many workers: a large write or
    read never holds a task per object."""

    import asyncio

    from solera.stores import PARALLEL

    seen = []

    async def one(i):
        seen.append(len(asyncio.all_tasks()))
        await asyncio.sleep(0)
        return i

    assert await store._many(one, range(5000)) == list(range(5000))
    assert max(seen) <= PARALLEL + 5, max(seen)


async def test_a_prepared_write_is_read_once_and_only_its_selection_taken(store, monkeypatch):
    """§4, §6: the worker reads a keyed write once (`Prepared`); the store
    reads no more of it than the groups of the keys it is asked to write —
    a DataFrame of many keys with one changed is one group, not every row."""

    import dataclasses

    import solera.stores as stores

    out = Output("frame", key="id")
    frame = pd.DataFrame({"id": [f"k{i}" for i in range(1000)], "n": range(1000)})
    prepared = store.prepare(frame, out)  # FileStore takes DataFrames (`solera.stores.frames`)
    taken = []

    def counting(rows):
        taken.append(None if rows is None else len(rows))
        return prepared.take(rows)

    monkeypatch.setattr(stores, "prepare_for", lambda *a, **k: pytest.fail("the store read the write again"))
    write = KeyedWrite(dataclasses.replace(prepared, take=counting), frozenset({"k7"}))
    written = await store.store(write, None, context(out, generation=2))
    assert taken == [1]
    assert await store.load(written.ref, None, Keys({"k7": 2})) == [{"id": "k7", "n": 7}]


async def test_a_missing_object_a_commit_names_fails_the_read(store, data):
    """An immutable store's objects are named by the key index or the ref: a
    missing one is an error, never a silently shorter read."""

    import obstore

    out = Output("uploads", keyed=True)
    written = await store.store({"a": 1, "b": 2}, None, context(out, generation=1))
    keys = at(out, {"a": 1, "b": 2}, 1)
    gone = FileStore.key_name(written.ref.handle["path"], "a", keys.generations["a"])
    await obstore.delete_async(store._objects(), f"{gone}.json")
    with pytest.raises(StoreError, match="'a'.* is gone"):
        await store.load(written.ref, None, keys)


async def test_a_store_reads_its_own_types(store):
    """A store reads writes of a type of its own (`Store.prepare`): the key
    index and its writes see that type's rows, nothing else does."""

    import dataclasses

    from solera.keys import Rows
    from solera.stores import Prepared

    @dataclasses.dataclass
    class Sheet:  # a type of the store's own: rows as (key, amount) pairs
        lines: list

    def prepare(write, output):
        rows = [{"id": k, "amount": a} for k, a in write.lines]
        return Prepared(
            output, Rows.records(rows, "id"), lambda at: rows if at is None else [rows[r] for r in at]
        )

    store.prepare = prepare
    out = Output("sheet", key="id")
    written = await store.store(Sheet([("a", 1), ("b", 2)]), None, context(out, generation=1))
    assert await store.load(written.ref, None, Keys({"a": 1, "b": 1})) == [
        {"id": "a", "amount": 1},
        {"id": "b", "amount": 2},
    ]


def test_a_write_with_no_selection_is_paged_natively():
    """`KeyedWrite.iter_chunks`: every key of the write, a chunk at a time, with
    its group — never every entry at once."""

    out = Output("t", key="id")
    rows = [{"id": f"k{i}", "n": i} for i in range(5)]
    write = KeyedWrite(prepare(rows, out), reset=True)
    pages = list(write.iter_chunks(2))
    assert [len(p) for p in pages] == [2, 2, 1]
    assert [(k, g) for p in pages for k, g in p.groups()] == [(r["id"], [r]) for r in rows]


async def test_a_root_belongs_to_the_namespace_that_first_claims_it(tmp_path):
    """F43, D167: two namespaces sharing a data root delete each other's
    data, so the first to write claims it; another is refused, naming
    both, until a root is moved to it explicitly (`adopt`)."""

    from solera.stores import StoreError

    store = FileStore(tmp_path / "data")
    await store.claim("prod", "s3://acme/orchestrator")
    await store.claim("prod", "s3://acme/orchestrator")  # its own: again, nothing
    other = FileStore(tmp_path / "data")
    with pytest.raises(
        StoreError,
        match="belongs to namespace prod .at s3://acme/orchestrator.; this engine serves namespace staging",
    ):
        await other.claim("staging", "s3://acme/orchestrator")
    with pytest.raises(StoreError, match="belongs to namespace prod"):  # the same name at another location
        await other.claim("prod", "file:///elsewhere")
    await other.adopt("staging", "s3://acme/orchestrator")
    assert await FileStore(tmp_path / "data").owner() == {
        "namespace": "staging",
        "at": "s3://acme/orchestrator",
    }
    with pytest.raises(StoreError, match="belongs to namespace staging"):
        await FileStore(tmp_path / "data").claim("prod", "s3://acme/orchestrator")


STR = pd.StringDtype(na_value=float("nan"))  # pandas 3's `str`; in pandas 2, dtype="str" is NumPy's


def _typed_frame(ids) -> pd.DataFrame:
    """A DataFrame of every kind with a value and a null, each beside a
    column of nulls alone of its dtype (`none_…`), and JSON-like dicts."""

    import datetime as dt

    import pyarrow as pa

    n = len(ids)
    columns = {
        "n": (pd.array([2] + [None] * (n - 1), dtype="Int64"), "Int64"),
        "flag": (pd.array([True] + [None] * (n - 1), dtype="boolean"), "boolean"),
        "x": ([1.5] + [None] * (n - 1), "float64"),
        "s": (["a"] + [None] * (n - 1), STR),
        "at": ([dt.datetime(2026, 1, 1, tzinfo=dt.UTC)] + [None] * (n - 1), "datetime64[us, UTC]"),
        "day": ([dt.date(2026, 1, 1)] + [None] * (n - 1), pd.ArrowDtype(pa.date32())),
    }
    frame = {"id": pd.Series(ids, dtype=STR)}
    for name, (values, dtype) in columns.items():
        frame[name] = pd.Series(values, dtype=dtype)
        frame[f"none_{name}"] = pd.Series([None] * n, dtype=dtype)
    frame["doc"] = pd.Series([{"k": [1, "two"]}] + [None] * (n - 1), dtype=object)
    return pd.DataFrame(frame)


async def test_a_keyed_dataframe_is_read_back_with_its_dtypes_and_written_back_as_it_was(store):
    """A keyed output keeps rows as Python values, which say nothing of a
    column of nulls: the write's column kinds go with its ref. Read back,
    every column has the dtype it was written with — an int with nulls
    `Int64`, a column of nulls alone of its own type — and written back
    unchanged it reads back the same. A patch of plain rows, which knows no
    kinds, keeps them."""

    out = Output("typed", key="id")
    frame = _typed_frame(["a", "b"])
    first = await store.store(frame, None, context(out, generation=1))
    loaded = await store.load(first.ref, pd.DataFrame, Keys({"a": 1, "b": 1}))
    pd.testing.assert_frame_equal(loaded, frame)
    again = await store.store(loaded, first.ref, context(out, generation=2))
    pd.testing.assert_frame_equal(await store.load(again.ref, pd.DataFrame, Keys({"a": 2, "b": 2})), frame)

    patch = [{"id": "c", **dict.fromkeys(frame.columns.drop("id"))}]
    patched = await store.store(Patch(patch), again.ref, context(out, generation=3))
    keys = Keys({"a": 2, "b": 2, "c": 3})
    both = await store.load(patched.ref, pd.DataFrame, keys)
    assert both.dtypes.to_dict() == frame.dtypes.to_dict()
    groups = await store.load(patched.ref, dict[str, pd.DataFrame], Keys({"c": 3}))
    assert groups["c"].dtypes.to_dict() == frame.dtypes.to_dict()


async def test_keyed_rows_read_as_a_dataframe_take_their_values_types(store):
    """Plain rows say their types by their values: an int with nulls is
    `Int64`, not float64; a column of nulls alone says no type."""

    out = Output("rows", key="id")
    rows = [{"id": "a", "n": 2, "none": None}, {"id": "b", "n": None, "none": None}]
    written = await store.store(rows, None, context(out, generation=1))
    assert "kinds" not in written.ref.handle
    frame = await store.load(written.ref, pd.DataFrame, at(out, rows, 1))
    assert frame.dtypes.astype(str).to_dict() == {"id": "str", "n": "Int64", "none": "object"}
    assert frame["n"].tolist() == [2, pd.NA]


async def test_a_kind_a_patch_made_stale_does_not_change_values(store):
    """Written as floats, then patched with a frame of ints for another
    key: the kinds say integer, the rows say floats and ints, so the values
    decide — 2.5 is not read as 2."""

    out = Output("stale", key="id")
    first = await store.store(pd.DataFrame({"id": ["a"], "qty": [2.5]}), None, context(out, generation=1))
    patched = await store.store(
        Patch(pd.DataFrame({"id": ["b"], "qty": [3]})), first.ref, context(out, generation=2)
    )
    assert patched.ref.handle["kinds"]["qty"] == "integer"
    frame = await store.load(patched.ref, pd.DataFrame, Keys({"a": 1, "b": 2}))
    assert str(frame["qty"].dtype) == "float64" and frame["qty"].tolist() == [2.5, 3.0]


async def test_a_uint64_frame_is_written_back(store):
    out = Output("big", key="id")
    frame = pd.DataFrame({"id": ["a", "b"], "u": pd.array([1, 2**63], dtype="uint64")})
    first = await store.store(frame, None, context(out, generation=1))
    loaded = await store.load(first.ref, pd.DataFrame, Keys({"a": 1, "b": 1}))
    again = await store.store(loaded, first.ref, context(out, generation=2))
    rows = await store.load(again.ref, list[dict], Keys({"a": 2, "b": 2}))
    assert [r["u"] for r in rows] == [1, 2**63]
