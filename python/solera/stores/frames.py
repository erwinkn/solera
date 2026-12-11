"""DataFrames and Arrow data, for a store that takes them (docs/stores.md).

The core reads plain Python only (`solera.stores.prepare`). A store taking
pandas DataFrames or Arrow data (anything with `__arrow_c_stream__`)
reads them here: `prepare` for its `Store.prepare`, `can_store` in its
`can_store`, `rows` and `materialize` where it writes or loads them. A
DataFrame is read a column at a time through pandas alone, every missing
value — NaN, NaT, None, NA — None, where it is stored; Arrow is read in place and stored with maps as dicts. A load
keeps each column's type, a DataFrame's in a dtype that holds its nulls
(`materialize`), which pyarrow builds: a DataFrame input needs it. pandas
and pyarrow are imported only for a value of their own type. Of a keyed
write, only the key column is read for the key index (docs/versions.md).

`KINDS` are the value kinds a store types the columns of a table it
creates by: `kind_of` a Python value, `frame_kinds` and `arrow_kinds` of
whole columns, from pyarrow's inferred schema when it is installed, else
pandas' dtypes.
"""

from __future__ import annotations

import functools
import sys
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from ..sdk import KEYS, Output
from . import WriteError, key_text, take_list
from . import prepare as _prepare

KINDS = (
    "boolean",
    "integer",
    "float",
    "decimal",
    "text",
    "instant",
    "timestamp",
    "date",
    "time",
    "interval",
    "bytes",
)


def is_frame(value: Any) -> bool:
    """A pandas (or geopandas) DataFrame, told by its type's name and module."""

    t = type(value)
    return t.__name__ in ("DataFrame", "GeoDataFrame") and t.__module__.split(".")[0] in (
        "pandas",
        "geopandas",
    )


def is_frame_type(t: Any) -> bool:
    return (
        isinstance(t, type)
        and t.__name__ in ("DataFrame", "GeoDataFrame")
        and t.__module__.split(".")[0] in ("pandas", "geopandas")
    )


def can_store(t: Any) -> bool:
    """Whether a producer's return annotation is a DataFrame or Arrow table."""

    return is_frame_type(t) or (isinstance(t, type) and t.__module__.split(".")[0] == "pyarrow")


def prepare(write: Any, output: Output):
    """`solera.stores.prepare`, reading DataFrames and Arrow data too."""

    return _prepare(write, output, read)


def read(content: Any, output: Output):
    """`(rows, take, empty, kinds)` of a rows output's DataFrame, Arrow data,
    or by-key mapping holding DataFrames; None for plain Python."""

    from ..keys import Rows

    if output.key in (None, KEYS):
        return None
    empty: list[str] = []
    by_key = isinstance(content, Mapping) and any(is_frame(g) for g in content.values())
    if by_key:
        content, empty = _by_key(content, output)
    if is_frame(content):
        names, columns = _frame(content, output.name)
        return (
            Rows.columns(names, columns, output.key),
            _column_taker(names, columns),
            empty,
            frame_kinds(content),
        )
    if hasattr(content, "__arrow_c_stream__"):
        if type(content).__module__.startswith("pyarrow") and type(content).__name__ != "Table":
            import pyarrow as pa  # a stream reads once: hold it

            content = pa.table(content)
        return Rows.arrow(content, output.key), _arrow_taker(content), empty, arrow_kinds(content)
    if by_key:  # DataFrames among lists of rows: rows, every one
        return Rows.records(content, output.key), functools.partial(take_list, content), empty, None
    return None


def _by_key(content: Mapping, output: Output):
    """A by-key write holding DataFrames: one DataFrame, each group's key
    stamped, when every group is one; else rows. Keys given no rows."""

    column, frames, rows, empty = output.key, [], [], []
    for key, group in content.items():
        if not isinstance(key, str):
            raise WriteError(f"{output.name}: a by-key write takes str keys, got {type(key).__name__}")
        found = group if is_frame(group) else None
        if found is not None:
            if column in found.columns and (found[column].astype(str) != key).any():
                raise WriteError(f"{output.name}: rows of {key!r} carry another {column!r}")
            if len(found):
                frames.append(found.assign(**{column: key}))
            else:
                empty.append(key)
            continue
        group_rows = rows_of(group, output.name)
        for row in group_rows:
            if column in row and key_text(row[column]) != key:
                raise WriteError(f"{output.name}: a row of {key!r} carries {column}={row[column]!r}")
            row[column] = key
        rows.extend(group_rows)
        if not group_rows:
            empty.append(key)
    if frames and not rows:
        import pandas as pd

        return pd.concat(frames, ignore_index=True), empty
    return rows + [r for f in frames for r in rows_of(f, output.name)], empty


def rows_of(value: Any, name: str) -> list[dict]:
    """Rows as dicts — a list of mappings, a DataFrame (its missing values
    None), Arrow data (maps as dicts)."""

    if value is None:
        return []
    if is_frame(value):
        names, columns = _frame(value, name)
        return _column_taker(names, columns)(None)
    if hasattr(value, "__arrow_c_stream__"):
        return _arrow_taker(value)(None)
    if isinstance(value, list) and all(isinstance(r, Mapping) for r in value):
        return [dict(r) for r in value]
    raise WriteError(f"{name}: expected rows (list[dict], a DataFrame or Arrow), got {type(value).__name__}")


def is_table(value: Any) -> bool:
    """A pyarrow Table, told by its type's name and module."""

    t = type(value)
    return t.__name__ == "Table" and t.__module__.split(".")[0] == "pyarrow"


def is_table_type(t: Any) -> bool:
    return isinstance(t, type) and t.__name__ == "Table" and t.__module__.split(".")[0] == "pyarrow"


def materialize(items: Any, t: Any, kinds: Mapping[str, str | None] | None = None):
    """Loaded rows as `t`: a DataFrame or an Arrow table when asked for one,
    else a list of rows. `items` is a list of rows, or an Arrow table read
    in place (a keyed source's, `served`).

    A column keeps its type: an Arrow table's own; else its kind, when the
    store gives its columns' kinds (`kinds`, by name: `KINDS`, None for a
    type of no kind — JSON, an array — which stays Python objects, and an
    empty list's columns: `_of_kind`); else the type its values agree on
    (`_of_values`). A DataFrame holds it in the pandas dtype that keeps it
    with its nulls (`_series`), so it is written back as it was read. A
    DataFrame needs pyarrow and pandas 2.3."""

    table = is_table(items)
    if not (is_table_type(t) or is_frame_type(t)):
        return _arrow_taker(items)(None) if table else items
    if table and is_table_type(t):
        return items
    _needs()
    import pandas as pd

    if table:
        maps = {"maps_as_pydicts": "strict"} if any(_has_map(c) for c in items.schema.types) else {}
        series = {
            n: _series(c, lambda c=c: c.to_pylist(**maps))
            for n, c in zip(items.column_names, items.columns, strict=True)
        }
        return pd.DataFrame(series, index=pd.RangeIndex(items.num_rows))
    if is_frame_type(t) and not all(isinstance(row, Mapping) for row in items):
        return pd.DataFrame(items)  # not rows of columns: pandas reads them as it always has
    kinds = kinds or {}
    names = dict.fromkeys(k for row in items for k in row) if items else kinds  # as a DataFrame's
    values = {n: [row.get(n) for row in items] for n in names}
    arrays = {n: _of_kind(v, kinds[n]) if n in kinds else _of_values(v) for n, v in values.items()}
    if is_table_type(t):
        import pyarrow as pa

        return pa.table({n: values[n] if a is None else a for n, a in arrays.items()})
    series = {n: _series(a, lambda n=n: values[n]) for n, a in arrays.items()}
    return pd.DataFrame(series, index=pd.RangeIndex(len(items)))


def materialize_groups(groups: Mapping[str, list], t: Any, kinds: Mapping[str, str | None] | None = None):
    """Each key's rows as `t` (a per-key read, `dict[str, T]`): one
    `materialize` of every key's rows, sliced by key, so many small groups
    cost one frame and a column's type is the same in every group (its
    kind, else the one its values agree on across keys). Each group keeps
    only its own rows' columns: a key (a file) has only its own."""

    if not (is_table_type(t) or is_frame_type(t)):
        return dict(groups)
    whole = materialize([row for rows in groups.values() for row in rows], t, kinds)
    names = whole.column_names if is_table(whole) else list(whole.columns)
    found, at = {}, 0
    for key, rows in groups.items():
        part = _slice(whole, at, len(rows))
        own = list(dict.fromkeys(k for row in rows for k in row))
        if rows and own != names:
            part = part.select(own) if is_table(part) else part[own]
        found[key] = part
        at += len(rows)
    return found


def agreed(kinds: Mapping[str, str | None] | None, rows: list[dict]) -> dict[str, str | None] | None:
    """The kinds a store wrote down beside rows whose types it does not keep
    (FileStore: its writes' kinds), where its rows still agree with them: a
    column's kind holds when every value not None has it (`column_kind`),
    or there is none; else its values decide. A float column patched with
    ints is not read as ints."""

    if kinds is None:
        return None
    found = {}
    for name, kind in kinds.items():
        present = value_kinds(row.get(name) for row in rows)
        if not present or present == {kind}:
            found[name] = kind
    return found


def _slice(value: Any, start: int, length: int):
    if isinstance(value, list):
        return value[start : start + length]
    if is_table(value):
        return value.slice(start, length)
    return value.iloc[start : start + length].reset_index(drop=True)


# The kinds pyarrow also gives values of another kind (a datetime among dates, a str among
# bytes): a column inferred as one is taken only when every value has it (`column_kind`).
_AGREED = ("date", "time", "timestamp", "instant", "interval", "bytes")


def _of_kind(values: list, kind: str | None):
    """A column of a kind the store gives, as Arrow of the kind's type (a
    decimal's precision its values'). None — Python objects — for a type of
    no kind, or a value the type does not hold."""

    if kind is None:
        return None
    try:
        return _precise(*_array(values, _kind_type(kind)))
    except _REFUSED:
        return None


def _of_values(values: list):
    """A column of Python values as Arrow, of the type pyarrow infers, taken
    for a date, time, timestamp, duration or bytes only when every value has
    that kind, and for a float when every value is a number; an instant in
    UTC. None — Python objects — for values one type does not hold: two
    kinds, an int past 64 bits, a string Arrow cannot encode."""

    import pyarrow as pa

    try:
        column = _precise(*_array(values))
    except _REFUSED:
        return None
    found = _arrow_kind(column.type)
    if found in _AGREED or found == "float":  # a float among bools is no float
        kinds = value_kinds(values)
        if kinds != {found} and not (found == "float" and kinds <= {"integer", "float"}):
            return None
    if pa.types.is_timestamp(column.type) and column.type.tz not in (None, "UTC"):
        column = column.cast(pa.timestamp(column.type.unit, "UTC"))  # an instant's zone is the reader's
    return column


# What pyarrow raises for values it cannot hold: ArrowInvalid is a ValueError, ArrowTypeError a
# TypeError, an unencodable string a UnicodeError (a ValueError), an int past 64 bits an OverflowError.
_REFUSED = (ValueError, TypeError, OverflowError)


def _array(values: list, typed: Any = None) -> tuple:
    """`values` and the Arrow array of them, of `typed` (None: inferred).
    pandas' NA and NaT, which pyarrow refuses among others, are None."""

    import pyarrow as pa

    try:
        return values, pa.array(values, type=typed)
    except _REFUSED:
        missing = _pandas_missing()
        if not missing or not any(type(v) in missing for v in values):
            raise
        values = [None if type(v) in missing else v for v in values]
        return values, pa.array(values, type=typed)


def _precise(values: list, column: Any):
    """`column`, at nanoseconds where a value has them (pandas' `Timestamp`,
    `Timedelta`): pyarrow takes timestamps and durations at microseconds."""

    import pyarrow as pa

    if pa.types.is_timestamp(column.type) and any(getattr(v, "nanosecond", 0) for v in values):
        return pa.array(values, type=pa.timestamp("ns", column.type.tz))
    if pa.types.is_duration(column.type) and any(getattr(v, "nanoseconds", 0) for v in values):
        return pa.array(values, type=pa.duration("ns"))
    return column


@functools.cache
def _arrow_types() -> dict:
    """Each kind (`KINDS`): whether an Arrow type is of it, and the type its
    values take — None for a decimal, whose precision is its values'."""

    import pyarrow as pa

    t = pa.types
    return {
        "boolean": (t.is_boolean, pa.bool_()),
        "integer": (t.is_integer, pa.int64()),
        "float": (t.is_floating, pa.float64()),
        "decimal": (t.is_decimal, None),
        "text": (lambda a: t.is_string(a) or t.is_large_string(a), pa.string()),
        "instant": (lambda a: t.is_timestamp(a) and a.tz is not None, pa.timestamp("us", "UTC")),
        "timestamp": (lambda a: t.is_timestamp(a) and a.tz is None, pa.timestamp("us")),
        "date": (t.is_date, pa.date32()),
        "time": (t.is_time, pa.time64("us")),
        "interval": (t.is_duration, pa.duration("us")),
        "bytes": (lambda a: t.is_binary(a) or t.is_large_binary(a) or t.is_fixed_size_binary(a), pa.binary()),
    }


def _kind_type(kind: str):
    """The Arrow type of a kind's values; None for a decimal, or a name that
    is no kind (a source's are checked where they enter, `SourceLoader`)."""

    return _arrow_types().get(kind, (None, None))[1]


def _series(column: Any, values: Callable[[], list]):
    """An Arrow column as a pandas Series, of the dtype that holds its kind
    and its nulls: `Int64`, `boolean`, float64, pandas' `str` (missing NaN),
    datetime64 and timedelta64 at the column's unit, an Arrow-backed date,
    time or bytes. Any other column — a decimal, JSON, a list, two kinds in
    one column, no Arrow column at all — is Python objects, as `values()`
    gives them."""

    import numpy as np
    import pandas as pd
    import pyarrow as pa

    kind = None if column is None else _arrow_kind(column.type)
    if kind in ("date", "time", "bytes"):
        dtype = pd.ArrowDtype(column.type)
    elif kind == "boolean":
        dtype = pd.BooleanDtype()
    elif kind == "integer":
        dtype = pd.Int64Dtype()
    elif kind == "text":
        dtype = pd.StringDtype(na_value=np.nan)  # pandas 3's default
    elif kind in ("float", "instant", "timestamp", "interval"):
        dtype = None  # pandas' own: NaN, NaT
    else:
        return pd.Series(values(), dtype=object)
    try:
        if kind in ("integer", "float"):
            column = column.cast(pa.int64() if kind == "integer" else pa.float64())
    except pa.ArrowInvalid:  # a uint64 past int64
        return pd.Series(values(), dtype=object)
    return column.to_pandas(types_mapper=lambda _: dtype)


def _needs() -> None:
    """A DataFrame input's requirements, said plainly when one is missing."""

    try:
        import pyarrow  # noqa: F401
    except ImportError:
        raise ImportError(
            "a DataFrame input needs pyarrow, which keeps each column's type: pip install pyarrow"
        ) from None
    import pandas as pd

    try:
        pd.StringDtype(na_value=float("nan"))
    except TypeError:
        raise ImportError(f"a DataFrame input needs pandas 2.3 or later; this is {pd.__version__}") from None


def served(table: Any, take: bytes | None, version: str, t: Any, names: list | None = None):
    """A keyed source's rows served as one Arrow table (`Loaded(table,
    version=column)`) as `t`, without the version column: the rows `take`
    names (row numbers, u32; None: every row, as it is), in its order. With
    `names`, the key each row is, `t` is each key's own: `{key: T}`, each a
    group of one row, as a dict answer's are."""

    import pyarrow as pa

    table = table.drop_columns([version])
    rows = (
        pa.array([], pa.uint32())
        if take is None
        else pa.Array.from_buffers(pa.uint32(), len(take) // 4, [None, pa.py_buffer(take)])
    )
    try:  # every table, so whether it loads never hangs on the keys asked
        taken = table.take(rows)
    except pa.ArrowNotImplementedError as e:
        raise ValueError(f"Arrow cannot select rows of this table, so it cannot serve keys: {e}") from None
    if take is not None:
        table = taken
    if not table.num_rows:  # no rows say no columns, as the dict form's
        return materialize([], t) if names is None else {}
    if names is None:
        return materialize(table, t)
    whole = materialize(table, t)  # once, sliced by key: every key's of the same dtypes
    return {k: _slice(whole, i, 1) for i, k in enumerate(names)}


def _frame(frame: Any, name: str) -> tuple[list[str], list[list]]:
    """A DataFrame's columns as Python values, each missing one None."""

    if not frame.columns.is_unique:
        raise WriteError(f"{name}: a DataFrame's column names must be unique")
    names, columns = [], []
    for column, series in frame.items():
        if not isinstance(column, str):
            raise WriteError(f"{name}: column names must be strings, got {column!r}")
        missing = series.isna().to_numpy()
        values = _column_values(series, missing)
        if missing.any():
            for i in missing.nonzero()[0].tolist():
                values[i] = None
        names.append(column)
        columns.append(values)
    return names, columns


def _column_values(series: Any, missing: Any) -> list:
    """A column's values as Python objects. Timestamps with no nanoseconds
    become `datetime`s, the same instants as pandas' `Timestamp`s, made
    and read faster. An Arrow-backed date (`date32[day][pyarrow]`) has a
    timestamp's kind and no time of day: its values are dates as they are."""

    arrow = getattr(series.dtype, "pyarrow_dtype", None)
    if arrow is not None:
        import pyarrow as pa

        timestamps = pa.types.is_timestamp(arrow)
    else:
        timestamps = series.dtype.kind == "M"
    if timestamps and not (series.dt.nanosecond.to_numpy()[~missing] != 0).any():
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)  # an array now, a Series in pandas 3
            return list(series.dt.to_pydatetime())
    return series.tolist()


def _column_taker(names: list[str], columns: list[list]) -> Callable:
    n = len(columns[0]) if columns else 0

    def take(rows):
        return [
            {name: column[r] for name, column in zip(names, columns, strict=True)}
            for r in (range(n) if rows is None else rows)
        ]

    return take


def _arrow_taker(data: Any) -> Callable:
    """Rows of Arrow data as Python values: maps as dicts. pyarrow is imported only here, for its own data, or
    when another library's has rows to give."""

    table = None

    def take(rows):
        nonlocal table
        import pyarrow as pa

        if table is None:
            table = data if isinstance(data, pa.Table) else pa.table(data)
        if rows is None:
            taken = table
        elif isinstance(rows, range) and rows.step == 1:
            taken = table.slice(rows.start, len(rows))
        elif isinstance(rows, memoryview):
            taken = table.take(pa.Array.from_buffers(pa.uint32(), len(rows), [None, pa.py_buffer(rows)]))
        else:
            taken = table.take(list(rows))
        if any(_has_map(t) for t in table.schema.types):  # a third the speed: only where a map is
            return taken.to_pylist(maps_as_pydicts="strict")
        return taken.to_pylist()

    return take


def _has_map(t: Any) -> bool:
    """Whether an Arrow type holds a map, at any depth."""

    import pyarrow as pa

    if pa.types.is_map(t):
        return True
    if isinstance(t, pa.BaseExtensionType):
        return _has_map(t.storage_type)
    if pa.types.is_dictionary(t):
        return _has_map(t.value_type)
    return any(_has_map(t.field(i).type) for i in range(t.num_fields))


# -- kinds --------------------------------------------------------------------------------


def kind_of(value: Any) -> str | None:
    """A Python value's kind; None for one no column kind holds."""

    import datetime as dt
    from decimal import Decimal

    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "integer"
    if isinstance(value, float):
        return "float"
    if isinstance(value, Decimal):
        return "decimal"
    if isinstance(value, str):
        return "text"
    if isinstance(value, dt.datetime):
        return "timestamp" if value.utcoffset() is None else "instant"
    if isinstance(value, dt.date):
        return "date"
    if isinstance(value, dt.time):  # an aware one (`timetz`): no kind holds its offset
        return "time" if value.utcoffset() is None else None
    if isinstance(value, dt.timedelta):
        return "interval"
    if isinstance(value, bytes | bytearray | memoryview):
        return "bytes"
    if type(value).__module__ == "numpy" and hasattr(value, "dtype"):
        kinds = {
            "b": "boolean",
            "i": "integer",
            "u": "integer",
            "f": "float",
            "M": "timestamp",
            "m": "interval",
        }
        return kinds.get(value.dtype.kind)
    return None


def is_missing(value: Any) -> bool:
    """A missing value: None, pandas' NA or NaT, a NaN (a float's, NumPy's
    NaT). It counts toward no column's kind, and a store writes it as NULL
    (where NaN is a value of the column's type, a float's, it is NaN)."""

    if value is None or type(value) in _pandas_missing():
        return True
    if isinstance(value, float):
        return value != value
    kind = getattr(getattr(value, "dtype", None), "kind", None)
    return type(value).__module__ == "numpy" and kind in ("m", "M") and bool(value != value)


_MISSING: frozenset = frozenset()


def _pandas_missing() -> frozenset:
    """The types of pandas' NA and NaT, once pandas is loaded."""

    global _MISSING
    if not _MISSING and (pd := sys.modules.get("pandas")) is not None:
        _MISSING = frozenset({type(pd.NA), type(pd.NaT)})
    return _MISSING


def value_kinds(values: Iterable) -> set:
    """The kinds of a column's values not missing (`kind_of`, `is_missing`)."""

    return {kind_of(v) for v in values if not is_missing(v)}


def column_kind(values: Iterable) -> str | None:
    """The kind of a column of Python values: the one every value not
    missing has. None when they have none, or two: a column then wants its
    type said (a table's declaration) or stays Python objects (a load)."""

    found = value_kinds(values)
    return found.pop() if len(found) == 1 else None


def frame_kinds(frame: Any) -> dict[str, str | None]:
    """A DataFrame's column kinds: from pyarrow's inferred schema when it is
    installed and infers one, else from pandas' dtypes; None where neither
    says (an object column: its values do). An object column pyarrow infers
    as a date, time, timestamp, duration or bytes has that kind only when
    every value has it (`column_kind`): an aware time is not a `time`."""

    try:
        import pyarrow as pa
    except ImportError:
        pa = None
    if pa is not None:
        try:
            schema = pa.Schema.from_pandas(frame, preserve_index=False)
        except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):  # an int past 64 bits
            schema = None
        if schema is not None:
            return {f.name: _object_kind(frame[f.name], _arrow_kind(f.type)) for f in schema}
    return {str(c): _dtype_kind(frame[c].dtype) for c in frame.columns}


def _object_kind(series: Any, kind: str | None) -> str | None:
    if kind in _AGREED and series.dtype == object and column_kind(series.dropna()) != kind:
        return None
    return kind


def arrow_kinds(data: Any) -> dict[str, str | None] | None:
    schema = getattr(data, "schema", None)
    if schema is None or not type(data).__module__.startswith("pyarrow"):
        return None
    return {f.name: _arrow_kind(f.type) for f in schema}


def _arrow_kind(t: Any) -> str | None:
    return next((kind for kind, (of, _) in _arrow_types().items() if of(t)), None)


def _dtype_kind(dtype: Any) -> str | None:
    arrow = getattr(dtype, "pyarrow_dtype", None)  # an Arrow-backed dtype: a date's kind is "M" too
    if arrow is not None:
        return _arrow_kind(arrow)
    if type(dtype).__name__ == "StringDtype":
        return "text"
    kind = getattr(dtype, "kind", None)
    if kind == "M":
        return "instant" if getattr(dtype, "tz", None) is not None else "timestamp"
    return {"b": "boolean", "i": "integer", "u": "integer", "f": "float", "m": "interval"}.get(kind)
