"""Reading a source through its loader (docs/stores.md, "Sources: how data is
loaded"): its function (`@source`), or its store's `serve`. Either says, of
every key it serves, the version it served it at; a key it leaves out was
observed absent. A keyed answer is a dict of `Loaded` rows, or one Arrow
table: of it, only the key and version columns are read here, and its rows
become what the asset asked for in `solera.stores.frames`. So do an unkeyed
answer's rows or Arrow table: a loader is never told the type asked for."""

from __future__ import annotations

import inspect
import typing
from collections.abc import Mapping

from solera._native import Served
from solera.sdk import Loaded, Source, is_ref_type
from solera.stores import MISSING, Keys, StoreError, by_key_type, frames

from .batch import KeyVersions


class SourceContext:
    """A loader's `ctx`: the source it loads, and the partition."""

    def __init__(self, source: str, partition: str):
        self.source, self.partition = source, partition


class SourceLoader:
    """A source read through its loader, shaped as a store's `load`: its rows
    as the parameter's type asks, and in `served` the version each key was
    served at (None: it had none), across every load of this reader. The
    loader's answer is read once, in one native call (`Served.read`)."""

    def __init__(self, source: Source, store=None):
        self.source, self.store, self.served = source, store, Served()

    async def load(self, ref, t, selection):
        if is_ref_type(t):
            return ref
        keys = None
        if isinstance(selection, Keys):
            generations = selection.generations
            keys = generations.sorted() if isinstance(generations, KeyVersions) else sorted(generations)
        ctx = SourceContext(self.source.name, ref.partition or "")
        load = self.source.loader if self.source.loader is not None else self.store.serve
        answer = load(keys, ctx) if self.source.loader is not None else load(self.source, keys, ctx)
        if inspect.isawaitable(answer):
            answer = await answer
        if self.source.key is None:
            value, kinds = (answer.value, answer.kinds) if isinstance(answer, Loaded) else (answer, None)
            # Rows or an Arrow table become what the parameter asks, as a keyed answer's
            # do; any other value (bytes, a DataFrame the loader built) is handed over as it is.
            if (isinstance(value, list) or frames.is_table(value)) and (
                frames.is_frame_type(t) or frames.is_table_type(t) or list in (t, typing.get_origin(t))
            ):
                return frames.materialize(
                    value, t, self._kinds(kinds, value if isinstance(value, list) else [])
                )
            return value
        inner = by_key_type(t)
        if isinstance(answer, Loaded) and frames.is_table(answer.value) and isinstance(answer.version, str):
            try:  # one Arrow table: only its key and version columns are read here
                take, names = self.served.read_table(
                    answer.value, self.source.key, answer.version, keys, grouped=inner is not MISSING
                )
            except ValueError as e:
                raise StoreError(f"source {self.source.name!r}: {e}") from None
            return frames.served(answer.value, take, answer.version, t if names is None else inner, names)
        kinds = None
        if isinstance(answer, Loaded) and isinstance(answer.value, Mapping):  # the kinds said once, outside
            answer, kinds = answer.value, answer.kinds
        if not isinstance(answer, Mapping):
            raise StoreError(
                f"source {self.source.name!r}: a keyed loader returns {{key: Loaded(row, version=…)}}, "
                "maybe in Loaded(…, kinds=…), or Loaded(table, version=column): an Arrow table and its "
                "version column's name"
            )
        rows, bad = self.served.read(answer, keys, Loaded, grouped=inner is not MISSING)
        if bad is not None:
            raise StoreError(
                f"source {self.source.name!r}: key {bad[0]!r} came without the version it was served at: "
                "return Loaded(row, version=…)"
            )
        kinds = self._kinds(
            kinds, [r for g in rows.values() for r in g] if isinstance(rows, Mapping) else rows
        )
        if inner is not MISSING:  # dict[str, T]: each key's group, as T
            return frames.materialize_groups(rows, inner, kinds)
        return frames.materialize(rows, t, kinds)

    def _kinds(self, kinds, rows: list):
        """A loader's column kinds (`Loaded.kinds`), each one of `frames.KINDS`
        or None. A store's (its `serve`, reading a table) are its table's; a
        function's hold only where its rows agree (`frames.agreed`), so a
        wrong one changes no value."""

        if kinds is None:
            return None
        if bad := [k for k in kinds.values() if k is not None and k not in frames.KINDS]:
            raise StoreError(
                f"source {self.source.name!r}: its kinds name {bad[0]!r}, which is not a kind: "
                f"{', '.join(frames.KINDS)}, or None"
            )
        return kinds if self.source.loader is None else frames.agreed(kinds, rows)


def reader(project, ref):
    """Where an input's data comes from: a source's loader, or its store."""

    source, store = project.sources.get(ref.output), project.stores.get(ref.store)
    if source is not None and (source.loader is not None or callable(getattr(store, "serve", None))):
        return SourceLoader(source, store)
    return project.stores[ref.store]
