"""A DataFrame or Arrow input keeps its columns' types (`solera.stores.frames.materialize`):
each column's dtype holds its kind and its nulls, so the frame is written back as it
was read — the kinds a store creates a table by (`frame_kinds`) are the ones it loaded."""

import datetime as dt
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pytest
from solera.stores import frames

UTC, PARIS = dt.UTC, dt.timezone(dt.timedelta(hours=1))

# A kind, a value of it, the dtype a DataFrame holds it in, and the value a write reads back.
CASES = [
    ("boolean", True, "boolean", True),
    ("integer", 2, "Int64", 2),
    ("float", 1.5, "float64", 1.5),
    ("text", "x", "str", "x"),
    (
        "instant",
        dt.datetime(2026, 1, 1, 12, tzinfo=PARIS),
        "datetime64[us, UTC]",
        dt.datetime(2026, 1, 1, 11, tzinfo=UTC),
    ),
    ("timestamp", dt.datetime(2026, 1, 1, 12), "datetime64[us]", dt.datetime(2026, 1, 1, 12)),
    ("date", dt.date(2026, 1, 1), "date32[day][pyarrow]", dt.date(2026, 1, 1)),
    ("time", dt.time(12, 30), "time64[us][pyarrow]", dt.time(12, 30)),
    ("interval", dt.timedelta(days=1, seconds=3), "timedelta64[us]", dt.timedelta(days=1, seconds=3)),
    ("bytes", b"\x00x", "binary[pyarrow]", b"\x00x"),
]


@pytest.mark.parametrize(("kind", "value", "dtype", "back"), CASES, ids=[c[0] for c in CASES])
def test_a_column_keeps_its_kind_with_nulls_and_with_only_nulls(kind, value, dtype, back):
    """A column with a null, and one of nulls alone, as the store says its
    kind: both of the kind's dtype, both written back as that kind."""

    rows = [{"v": value, "none": None}, {"v": None, "none": None}]
    frame = frames.materialize(rows, pd.DataFrame, {"v": kind, "none": kind})
    assert {c: str(t) for c, t in frame.dtypes.items()} == {"v": dtype, "none": dtype}
    assert frames.frame_kinds(frame) == {"v": kind, "none": kind}
    assert frames.rows_of(frame, "out") == [{"v": back, "none": None}, {"v": None, "none": None}]
    table = frames.materialize(rows, pa.Table, {"v": kind, "none": kind})
    assert frames.arrow_kinds(table) == {"v": kind, "none": kind}


def test_without_kinds_a_column_s_values_say_its_type():
    """Rows a store keeps no types for (a source's, a log's): each column
    takes the type its values have; one of nulls alone has none, and a
    decimal, JSON or two kinds stay Python objects, as pandas held them."""

    rows = [
        {
            "n": 2,
            "flag": True,
            "at": dt.datetime(2026, 1, 1, tzinfo=PARIS),
            "doc": {"k": 1},
            "d": Decimal("1.5"),
            "mix": 1,
            "none": None,
        },
        {"n": None, "flag": None, "at": None, "doc": None, "d": None, "mix": "a", "none": None},
    ]
    frame = frames.materialize(rows, pd.DataFrame)
    assert {c: str(t) for c, t in frame.dtypes.items()} == {
        "n": "Int64",
        "flag": "boolean",
        "at": "datetime64[us, UTC]",
        "doc": "object",
        "d": "object",
        "mix": "object",
        "none": "object",
    }
    assert frame["doc"].tolist() == [{"k": 1}, None] and frame["d"].tolist() == [Decimal("1.5"), None]
    assert frame["mix"].tolist() == [1, "a"]


def test_an_int_with_nulls_is_written_back_as_an_int():
    """Before, pandas' guess: `2.0, NaN, 3.0`, written back as `3.0` into a
    bigint column. Now `Int64`: `2, <NA>, 3`, written back as `2, None, 3`."""

    frame = frames.materialize([{"n": 2}, {"n": None}, {"n": 3}], pd.DataFrame, {"n": "integer"})
    assert frame["n"].dtype == "Int64"
    assert [r["n"] for r in frames.rows_of(frame, "out")] == [2, None, 3]


def test_nanoseconds_are_kept():
    """A pandas `Timestamp` with nanoseconds (rows a DataFrame wrote) stays
    at nanoseconds: pyarrow would infer microseconds and drop them."""

    at = pd.Timestamp("2026-01-01 00:00:00.000000001")
    frame = frames.materialize([{"at": at}, {"at": None}], pd.DataFrame)
    assert str(frame["at"].dtype) == "datetime64[ns]" and frame["at"][0] == at


def test_an_empty_load_has_the_store_s_columns_typed():
    frame = frames.materialize([], pd.DataFrame, {"n": "integer", "doc": None})
    assert list(frame.columns) == ["n", "doc"] and len(frame) == 0
    assert {c: str(t) for c, t in frame.dtypes.items()} == {"n": "Int64", "doc": "object"}
    assert frames.materialize([], pd.DataFrame).shape == (0, 0)


def test_an_arrow_table_s_dataframe_keeps_its_types():
    """An Arrow table (a keyed source's) as a DataFrame: each column of its
    own type's dtype, its time zone kept; a map as dicts, a list as lists."""

    table = pa.table(
        {
            "n": pa.array([1, None], pa.int32()),
            "none": pa.nulls(2, pa.int64()),
            "at": pa.array([dt.datetime(2026, 1, 1), None], pa.timestamp("ns", "Europe/Paris")),
            "s": pa.array(["a", None], pa.large_string()),
            "m": pa.array([[("a", 1)], None], pa.map_(pa.string(), pa.int64())),
            "l": pa.array([[1, 2], None]),
        }
    )
    frame = frames.materialize(table, pd.DataFrame)
    assert {c: str(t) for c, t in frame.dtypes.items()} == {
        "n": "Int64",
        "none": "Int64",
        "at": "datetime64[ns, Europe/Paris]",
        "s": "str",
        "m": "object",
        "l": "object",
    }
    assert frame["m"].tolist() == [{"a": 1}, None] and frame["l"].tolist() == [[1, 2], None]
    assert frames.materialize(table, pa.Table) is table


def test_lists_of_rows_are_left_as_they_are():
    rows = [{"n": 2}, {"n": None}]
    assert frames.materialize(rows, list[dict], {"n": "integer"}) is rows


def test_a_store_s_kinds_decide_a_column_s_type_not_its_values():
    """Given the store's kinds, a column follows its kind: one of no kind
    (None: JSON, an array, `timetz`) stays Python objects whatever its
    values, and a value its kind cannot hold leaves the column as objects."""

    tz = dt.timezone(dt.timedelta(hours=2))
    rows = [
        {"doc": 3, "tags": [1, 2], "clock": dt.time(12, tzinfo=tz), "s": "a", "n": 1},
        {"doc": None, "tags": None, "clock": None, "s": 7, "n": None},
    ]
    kinds = {"doc": None, "tags": None, "clock": None, "s": "text", "n": "integer"}
    frame = frames.materialize(rows, pd.DataFrame, kinds)
    assert frame.dtypes.astype(str).to_dict() == {
        "doc": "object",
        "tags": "object",
        "clock": "object",
        "s": "object",
        "n": "Int64",
    }
    assert frame["clock"][0].utcoffset() == dt.timedelta(hours=2)  # the offset kept
    assert frame["s"].tolist() == ["a", 7]


@pytest.mark.parametrize(
    "values",
    [
        [dt.date(2026, 1, 1), dt.datetime(2026, 1, 1, 5)],  # pyarrow: date32, the time dropped
        [b"x", "y"],  # pyarrow: binary
        [dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 1, tzinfo=UTC)],
    ],
    ids=["date-datetime", "bytes-str", "naive-aware"],
)
def test_a_column_of_two_kinds_from_rows_stays_python_objects(values):
    frame = frames.materialize([{"v": v} for v in values], pd.DataFrame)
    assert frame["v"].dtype == object and frame["v"].tolist() == values


def test_numbers_of_two_kinds_are_floats_as_pandas_read_them():
    frame = frames.materialize([{"v": 1}, {"v": 2.5}, {"v": None}], pd.DataFrame)
    assert str(frame["v"].dtype) == "float64" and frame["v"].tolist()[:2] == [1.0, 2.5]


def test_nanosecond_durations_are_kept():
    took = pd.Timedelta(1, "ns")
    frame = frames.materialize([{"took": took}, {"took": None}], pd.DataFrame)
    assert str(frame["took"].dtype) == "timedelta64[ns]" and frame["took"][0] == took
    kept = frames.materialize([{"took": took}], pd.DataFrame, {"took": "interval"})
    assert kept["took"][0] == took


def test_a_string_arrow_cannot_encode_stays_python_objects():
    rows = [{"s": "\ud800"}, {"s": "a"}]
    for kinds in (None, {"s": "text"}):
        frame = frames.materialize(rows, pd.DataFrame, kinds)
        assert frame["s"].dtype == object and frame["s"].tolist() == ["\ud800", "a"]


def test_rows_that_are_not_mappings_are_read_by_pandas_as_before():
    frame = frames.materialize([(1, "a"), (2, "b")], pd.DataFrame)
    pd.testing.assert_frame_equal(frame, pd.DataFrame([(1, "a"), (2, "b")]))


def test_text_is_pandas_3_s_str_missing_as_nan():
    """`str`, as pandas 3 makes a column of strings, a missing value NaN."""

    frame = frames.materialize([{"s": "a"}, {"s": None}], pd.DataFrame, {"s": "text"})
    assert frame["s"].dtype == pd.StringDtype(na_value=float("nan"))
    assert (frame["s"] != "a").tolist() == [False, True]


def test_per_key_groups_with_kinds_are_slices_of_one_frame_of_the_same_dtypes():
    groups = {"a": [{"id": "a", "n": 1}], "b": [{"id": "b", "n": None}, {"id": "b", "n": None}]}
    kinds = {"id": "text", "n": "integer"}
    found = frames.materialize_groups(groups, pd.DataFrame, kinds)
    assert {k: g["n"].dtype for k, g in found.items()} == {"a": "Int64", "b": "Int64"}
    assert list(found["b"].index) == [0, 1] and found["b"]["id"].tolist() == ["b", "b"]
    tables = frames.materialize_groups(groups, pa.Table, kinds)
    assert tables["b"].num_rows == 2 and tables["b"].schema == tables["a"].schema
    assert frames.materialize_groups(groups, list[dict], kinds) == groups


def test_per_key_groups_without_kinds_keep_only_their_own_columns():
    """Rows alone (a function source's files): each group has only its own
    rows' columns; a column's dtype is the one every key's values agree on
    (`qty`: an int in one file, text in the other, so Python objects)."""

    groups = {"a.csv": [{"qty": 1, "site": "x"}], "b.csv": [{"qty": "n/a", "temp": 20.5}]}
    found = frames.materialize_groups(groups, pd.DataFrame)
    assert {k: g.dtypes.astype(str).to_dict() for k, g in found.items()} == {
        "a.csv": {"qty": "object", "site": "str"},
        "b.csv": {"qty": "object", "temp": "float64"},
    }
    assert found["b.csv"].to_dict("records") == [{"qty": "n/a", "temp": 20.5}]


def test_many_one_row_keys_without_kinds_cost_no_more_than_pandas_did():
    """20,000 one-row keys, rows alone: one frame, sliced (0.8 s measured);
    main's `pd.DataFrame` per key took 2.4 s, a typed frame per key 7.5 s.
    Loose bound."""

    import time

    groups = {
        f"k{i}": [{"id": f"k{i}", "n": i, "s": "x", "at": dt.datetime(2026, 1, 1)}] for i in range(20_000)
    }
    start = time.perf_counter()
    found = frames.materialize_groups(groups, pd.DataFrame)
    assert len(found) == 20_000 and time.perf_counter() - start < 5
    assert found["k7"].dtypes.astype(str).to_dict() == {
        "id": "str",
        "n": "Int64",
        "s": "str",
        "at": "datetime64[us]",
    }


def test_many_one_row_keys_load_as_one_frame():
    """A per-key load with kinds of 20,000 one-row keys builds one frame and
    slices it (0.8 s measured); a frame per key took 5.1 s. Loose bound."""

    import time

    groups = {
        f"k{i}": [{"id": f"k{i}", "n": i, "s": "x", "at": dt.datetime(2026, 1, 1)}] for i in range(20_000)
    }
    kinds = {"id": "text", "n": "integer", "s": "text", "at": "timestamp"}
    start = time.perf_counter()
    found = frames.materialize_groups(groups, pd.DataFrame, kinds)
    assert len(found) == 20_000 and time.perf_counter() - start < 5


def test_a_dataframe_input_without_pyarrow_says_it_needs_it(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "pyarrow", None)  # `import pyarrow` raises ImportError
    with pytest.raises(ImportError, match="a DataFrame input needs pyarrow"):
        frames.materialize([{"n": 1}], pd.DataFrame)
    assert frames.materialize([{"n": 1}], list[dict]) == [{"n": 1}]


@pytest.mark.parametrize(
    ("kind", "values"),
    [
        ("integer", [2.5, 3]),  # a float column patched with ints: pyarrow would truncate 2.5
        ("date", [dt.datetime(2026, 1, 1, 5), dt.date(2026, 1, 2)]),  # the time would be dropped
        ("instant", [dt.datetime(2026, 1, 1, 12), dt.datetime(2026, 1, 1, tzinfo=UTC)]),  # naive read as UTC
        ("bytes", ["x", b"y"]),  # the str would be encoded
    ],
    ids=["float-then-int", "datetime-then-date", "naive-then-aware", "text-then-bytes"],
)
def test_a_kind_its_rows_no_longer_agree_with_is_not_used(kind, values):
    """A kind written down beside rows (FileStore's, the last write's) is
    used only where every value has it or none is there: else the values
    decide, and no value is changed to fit."""

    rows = [{"v": v, "none": None} for v in values]
    kinds = frames.agreed({"v": kind, "none": "integer"}, rows)
    assert kinds == {"none": "integer"}
    frame = frames.materialize(rows, pd.DataFrame, kinds)
    assert frame["v"].tolist() == values  # 2.5 and 3.0: floats; the others Python objects
    assert str(frame["none"].dtype) == "Int64"


def test_an_aware_time_has_no_kind():
    aware = dt.time(12, 30, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    assert frames.kind_of(aware) is None and frames.kind_of(dt.time(12, 30)) == "time"
    frame = frames.materialize([{"t": aware}, {"t": None}], pd.DataFrame)
    assert frame["t"].dtype == object and frame["t"][0].utcoffset() == dt.timedelta(hours=2)


def test_a_uint64_past_int64_is_written_back_as_objects():
    frame = pd.DataFrame({"u": pd.array([1, 2**63], dtype="uint64")})
    assert frames.frame_kinds(frame) == {"u": "integer"}
    loaded = frames.materialize(frames.rows_of(frame, "out"), pd.DataFrame, {"u": "integer"})
    assert loaded["u"].dtype == object and loaded["u"].tolist() == [1, 2**63]
    assert frames.frame_kinds(loaded) == {"u": None}  # pyarrow cannot type it: its values decide
    assert frames.rows_of(loaded, "out") == [{"u": 1}, {"u": 2**63}]


def test_the_arrow_types_are_the_kinds():
    """One table says each kind's Arrow type and which types are of it: a
    kind's own type is of that kind."""

    assert tuple(frames._arrow_types()) == frames.KINDS
    for kind in frames.KINDS:
        if (typed := frames._kind_type(kind)) is not None:
            assert frames._arrow_kind(typed) == kind


def test_a_dataframe_input_on_pandas_before_2_3_says_it_needs_it(monkeypatch):
    def old(*args, na_value=None, **kwargs):
        if na_value is not None:
            raise TypeError("StringDtype.__init__() got an unexpected keyword argument 'na_value'")

    monkeypatch.setattr(pd, "StringDtype", old)
    with pytest.raises(ImportError, match="needs pandas 2.3 or later"):
        frames.materialize([{"n": 1}], pd.DataFrame)


def test_pandas_missing_values_in_rows_count_for_no_kind():
    """NaT, NA and a NaN among rows are missing values (`is_missing`): a
    column of datetimes and NaT loads as datetime64, not a crash; an int
    beside NA is still an integer column."""

    import numpy as np

    rows = [{"at": pd.NaT, "n": pd.NA, "s": "a"}, {"at": dt.datetime(2026, 1, 1), "n": 2, "s": float("nan")}]
    frame = frames.materialize(rows, pd.DataFrame)
    assert str(frame["at"].dtype) == "datetime64[us]" and frame["at"].isna().tolist() == [True, False]
    assert str(frame["n"].dtype) == "Int64" and frame["n"].tolist()[1] == 2
    for missing in (None, pd.NA, pd.NaT, float("nan"), np.float64("nan"), np.datetime64("NaT", "s")):
        assert frames.is_missing(missing)
    assert not any(frames.is_missing(v) for v in (0, "", [], {}, np.datetime64("2026-01-01")))
    assert (
        frames.column_kind([1, pd.NA, None]) == "integer"
        and frames.column_kind(["a", float("nan")]) == "text"
    )


def test_a_bool_among_floats_is_not_a_float():
    frame = frames.materialize([{"v": 1.5}, {"v": True}], pd.DataFrame)
    assert frame["v"].dtype == object and frame["v"].tolist() == [1.5, True]


def test_numpy_datetimes_and_durations_have_their_kinds():
    import numpy as np

    at, took = np.datetime64("2026-01-01T12:00:00"), np.timedelta64(5, "s")
    assert frames.kind_of(at) == "timestamp" and frames.kind_of(took) == "interval"
    frame = frames.materialize([{"at": at, "took": took}, {"at": None, "took": None}], pd.DataFrame)
    assert frame["at"].dtype.kind == "M" and frame["took"].dtype.kind == "m"
