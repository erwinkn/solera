"""Re-keyed per-key outputs (docs/per-key-processing.md §17): what the links
cost in the key index, on a real file listing (path -> item id).

Usage: uv run python bench/rekey/bench.py paths.tsv

For each case it builds the indexes with Solera's native writer and
measures their size, a full first write, a 1,000-key commit against it, a
scan, and a 1,000-key lookup (how a batch reads the links and the inverse:
by point lookups, for its own keys). Cases:

  same      today: the output keyed by path, no links
  rekeyed   the output keyed by item id; the links (path -> [id]) and their
            inverse (output name, NUL, id -> [path]), the two records the
            core keeps; the inverse holds only ids of two paths or more
  m2m       a synthetic many-to-many: samples with random ids, each fed by
            1 to 5 consecutive paths (one folder, mostly)
"""

import hashlib
import random
import sys
import time

from solera import _native
from solera.keys import SortedEntries

BLOCK, FILE_LIMIT = 16384, 64 << 20
NAME = b"bet_params\0"  # an inverse key: the output's name, a NUL, the output key


def varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if not n:
            out.append(b)
            return bytes(out)
        out.append(b | 0x80)


def encode(keys: list[bytes]) -> bytes:
    """A list of keys as a links value: its count, then each key
    prefix-shared with the previous one."""

    keys = sorted(keys)
    out, prev = bytearray(varint(len(keys))), b""
    for k in keys:
        shared = 0
        for a, b in zip(prev, k, strict=False):
            if a != b:
                break
            shared += 1
        out += varint(shared) + varint(len(k) - shared) + k[shared:]
        prev = k
    return bytes(out)


def write(inputs: list, entries: dict[bytes, bytes | None]) -> tuple[float, list, int]:
    keys = sorted(entries)
    payloads = [entries[k] for k in keys] if any(v is not None for v in entries.values()) else None
    t = time.perf_counter()
    files, index, *_ = _native.layers_resolve(
        inputs, SortedEntries.of(keys, payloads, []), block_size=BLOCK, file_limit=FILE_LIMIT
    )
    seconds = time.perf_counter() - t
    return seconds, [f[0] for f in files], sum(len(f[0]) for f in files) + len(index)


def measure(name: str, entries: dict[bytes, bytes | None]) -> dict:
    out = {"case": name, "entries": len(entries)}
    if not entries:  # nothing stored
        return {**out, "MB": 0.0}
    out["write s"], files, out["MB"] = write([], entries)
    out["MB"] = round(out["MB"] / 1e6, 2)
    base = (files, 1, 100)
    rng = random.Random(1)
    changed = {k: (v or b"") + b"!" for k, v in rng.sample(sorted(entries.items()), 1000)}
    out["commit s"], _, _ = write([base], changed)
    t = time.perf_counter()
    keys, _, _, _, values, _ = _native.layers_scan([base], None)
    out["scan s"] = time.perf_counter() - t
    t = time.perf_counter()
    _native.layers_lookup([base], sorted(rng.sample(sorted(entries), 1000)))
    out["lookup s"] = time.perf_counter() - t
    return {k: round(v, 3) if isinstance(v, float) else v for k, v in out.items()}


def several(feeds: dict[bytes, list[bytes]]) -> dict[bytes, bytes]:
    """The inverse as the core stores it: an entry per output key of two
    inputs or more; one of a single input is found by a pass over the links."""

    return {NAME + k: encode(v) for k, v in feeds.items() if len(set(v)) >= 2}


def main(path: str) -> None:
    rows = [line.rstrip("\n").split("\t") for line in open(path, encoding="utf-8")]
    paths, ids = [r[0].encode() for r in rows], [r[1].encode() for r in rows]
    print(
        f"{len(paths)} files, path {sum(map(len, paths)) / len(paths):.0f} B, id {sum(map(len, ids)) / len(ids):.0f} B"
    )

    results = [
        measure("same: output by path", dict.fromkeys(paths)),
        measure("rekeyed: output by id", dict.fromkeys(ids)),
        measure("rekeyed: links by path (built)", {p: encode([i]) for p, i in zip(paths, ids, strict=True)}),
        measure("rekeyed: inverse by id (built)", several({i: [p] for p, i in zip(paths, ids, strict=True)})),
        # Mixed outputs: every file has an entry, those (one in two) that feed only an output keyed
        # like them an empty one; against leaving them out.
        measure(
            "mixed: links, half empty (built)",
            {p: (encode([i]) if n % 2 else b"") for n, (p, i) in enumerate(zip(paths, ids, strict=True))},
        ),
        measure(
            "mixed: links, the half that feeds (as before)",
            {p: encode([i]) for n, (p, i) in enumerate(zip(paths, ids, strict=True)) if n % 2},
        ),
    ]

    rng, feeds, i, n = random.Random(7), {}, 0, 0
    while i < len(paths):
        width = rng.randint(1, 5)
        feeds[hashlib.sha1(str(n).encode()).hexdigest()[:12].encode()] = paths[i : i + width]
        i += rng.randint(1, width)
        n += 1
    fed: dict[bytes, list[bytes]] = {}
    for sample, inputs in feeds.items():
        for p in inputs:
            fed.setdefault(p, []).append(sample)
    print(f"m2m: {len(feeds)} samples, {len(fed)} files, {sum(map(len, feeds.values()))} links")
    results += [
        measure("m2m: output by sample", dict.fromkeys(feeds)),
        measure("m2m: links by path (built)", {p: encode(s) for p, s in fed.items()}),
        measure("m2m: inverse by sample (built)", several(feeds)),
    ]
    for r in results:
        print(r)


if __name__ == "__main__":
    main(sys.argv[1])
