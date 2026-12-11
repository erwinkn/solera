"""The contract's fixture: `solera`, a namespace and the engine that serves it.

An entry a later unit builds (`entries.LATER`) is skipped with the unit's name."""

import pytest

from tests.contract.check import entry_of
from tests.contract.entries import LATER
from tests.contract.harness import Solera


def pytest_collection_modifyitems(config, items):
    for item in items:
        if item.path.parent.name != "contract":
            continue
        entry = entry_of(item.name) or ""
        later = LATER.get(item.name.split("[")[0]) or LATER.get(entry) or LATER.get(entry.split("-")[0])
        if later is not None:
            item.add_marker(pytest.mark.skip(reason=f"{entry}: {later}"))


@pytest.fixture
async def solera(tmp_path):
    namespace = Solera(tmp_path)
    yield namespace
    await namespace.close()


def pytest_sessionfinish(session, exitstatus):
    """The random histories of a re-keyed asset (`test_key_histories`): at
    least half of them, when 20 or more ran, had a reader's view compare an
    output key; else the oracle checked next to nothing, and the session
    fails. Run once, on the controller (each worker wrote its own)."""

    if hasattr(session.config, "workerinput"):
        return
    from tests.contract.test_key_histories import COMPARED

    factory = getattr(session.config, "_tmp_path_factory", None)
    found = factory.getbasetemp() / COMPARED if factory is not None else None
    if found is None or not found.is_dir():
        return
    counts = [int(p.read_text()) for p in found.iterdir()]
    if len(counts) >= 20 and sum(1 for n in counts if n) * 2 < len(counts):
        print(f"\nre-keyed histories: {sum(1 for n in counts if n)} of {len(counts)} compared an output key")
        session.exitstatus = 1
