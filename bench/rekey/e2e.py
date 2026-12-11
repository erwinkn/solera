"""Re-keyed outputs end to end (docs/per-key-processing.md §17): what the
links cost a real engine, against an output keyed like its input.

Usage: uv run python bench/rekey/e2e.py [N] [--stores file,postgres] [--variants same,rekeyed]

`files`, an asset keyed by path, writes N files (by default the 182,576 of
~/.cache/solera-rekey/paths.tsv, `path<TAB>id`, a private listing kept out
of the repo; synthetic paths when it is absent), and `parse`, a per-key
asset with a trivial function, reads it in two variants:

  same      `parse` writes rows keyed by path, like its input (no links)
  rekeyed   `parse` writes rows keyed by the file's id (links)
  control   `parse` writes rows keyed by a copy of the path (links, and the
            same object names as `same`: a FileStore's writes cost by name)

On a FileStore, and on Postgres too when SOLERA_TEST_DATABASE_URL is set.
Each case runs in a process of its own, so peak RSS is its own. Measured:
the first full run of `parse` (wall time, peak RSS of the process so far),
a run after 1,000 changed files, a run after 1,000 moved files (new path,
same id), and after an engine restart the next run with one changed file.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import resource
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

PATHS = Path.home() / ".cache" / "solera-rekey" / "paths.tsv"
CHANGED = 1_000
NAME_MAX = 240  # bytes of an escaped key a FileStore object name holds, with its suffix


def listing(n: int | None) -> list[tuple[str, str]]:
    """(path, id) pairs: the private listing, else synthetic ones shaped like it."""

    if PATHS.exists():
        rows = [line.rstrip("\n").split("\t") for line in open(PATHS, encoding="utf-8")]
        rows = [(p, i) for p, i in rows]
    else:
        rng = random.Random(3)
        rows = [
            (
                f"/Analytical Data/Site {i % 40:02d}/{2020 + i % 6}/Run {i:06d} - Data Sheet.xlsx",
                "012RO2AQ" + "".join(rng.choice("ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") for _ in range(26)),
            )
            for i in range(200_000)
        ]
    # A FileStore names a key's object by the escaped key: past the file system's 255
    # bytes it cannot write it (2.6% of the real paths), so those are left out.
    rows = [(p, i) for p, i in rows if len(quote(p, safe="")) <= NAME_MAX]
    return rows[:n] if n else rows


def peak_mb() -> float:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss / (1 << 20) if sys.platform == "darwin" else rss / 1024, 1)


async def case(n: int | None, store: str, variant: str) -> dict:
    from solera.sdk import Incremental, Output, Project, asset
    from solera.stores import FileStore, Patch

    from tests.contract.harness import Solera

    rows = listing(n)
    content = {p: {"path": p, "id": i, "n": 0} for p, i in rows}
    written: dict = {}

    @asset(outputs=Output("files", key="path"))
    def files():
        changed = [dict(v) for k, v in content.items() if written.get(k) != v]
        gone = [k for k in written if k not in content]
        written.clear()
        written.update({k: dict(v) for k, v in content.items()})
        return Patch(changed, remove=gone)

    key = {"same": "path", "rekeyed": "id", "control": "p"}[variant]
    decl = {}
    schema = None
    if store == "postgres":
        schema = f"bench_{uuid.uuid4().hex[:8]}"
        decl = {"store": "pg", "schema": schema, "columns": {key: "text", "v": "bigint"}}

    if variant == "same":

        def parse(file: list):
            return [{"v": file[0]["n"]}]

    elif variant == "control":

        def parse(file: list):
            return [{"p": file[0]["path"], "v": file[0]["n"]}]

    else:

        def parse(file: list):
            return [{"id": file[0]["id"], "v": file[0]["n"]}]

    out = asset(
        parse, inputs={"file": Incremental("files", each=True)}, outputs=Output("out", key=key, **decl)
    )
    stores = {}
    if store == "postgres":
        from solera_postgres import PostgresStore

        stores["pg"] = PostgresStore("env:SOLERA_TEST_DATABASE_URL")
    result = {"store": store, "variant": variant, "keys": len(rows)}
    with tempfile.TemporaryDirectory() as tmp:
        solera = Solera(Path(tmp))
        try:
            project = Project(assets=[files, out], stores=stores, default_store=FileStore(Path(tmp) / "data"))
            await solera.deploy(project)
            await solera.run("files", timeout=3600)

            async def timed(label: str) -> None:
                start = time.perf_counter()
                await solera.run("parse", timeout=3600)
                result[f"{label} s"] = round(time.perf_counter() - start, 2)

            await timed("first")
            result["peak MB"] = peak_mb()
            rng = random.Random(7)
            for p in rng.sample(sorted(content), CHANGED):
                content[p] = {**content[p], "n": 1}
            await solera.run("files", timeout=3600)
            await timed("1k changed")
            for p in rng.sample(sorted(content), CHANGED):
                content["/m" + p[2:]] = {**content.pop(p), "path": "/m" + p[2:]}  # as long as before
            await solera.run("files", timeout=3600)
            await timed("1k moved")

            await solera.restart()
            p = next(iter(content))
            content[p] = {**content[p], "n": 2}
            await solera.run("files", timeout=3600)
            await timed("after restart")
            result["peak MB end"] = peak_mb()
            # Every file still has its row: moves rewrote, nothing was lost.
            want = len({v["path" if key == "p" else key] for v in content.values()})
            got = len(await solera.keys("out"))
            assert got == want, f"the output holds {got} keys, not {want}"
        finally:
            await solera.close()
            if schema is not None:
                import psycopg

                with psycopg.connect(os.environ["SOLERA_TEST_DATABASE_URL"], autocommit=True) as conn:
                    conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    return result


def main() -> None:
    args = sys.argv[1:]
    if args and args[0] == "--case":
        n = int(args[1]) or None
        print(json.dumps(asyncio.run(case(n, args[2], args[3]))))
        return
    n = int(args[0]) if args and args[0].isdigit() else 0
    stores = ["file"]
    if os.environ.get("SOLERA_TEST_DATABASE_URL"):
        stores.append("postgres")
    if "--stores" in args:
        stores = args[args.index("--stores") + 1].split(",")
    variants = ["same", "rekeyed"]
    if "--variants" in args:
        variants = args[args.index("--variants") + 1].split(",")
    results = []
    for store in stores:
        for variant in variants:
            done = subprocess.run(
                [sys.executable, __file__, "--case", str(n), store, variant],
                capture_output=True,
                text=True,
                cwd=ROOT,
            )
            if done.returncode != 0:
                print(done.stderr[-4000:], file=sys.stderr)
                raise SystemExit(f"{store}/{variant} failed")
            found = json.loads(done.stdout.strip().splitlines()[-1])
            print(found, flush=True)
            results.append(found)
    cols = ["first s", "peak MB", "1k changed s", "1k moved s", "after restart s"]
    print("\n| Store | Output | Keys | " + " | ".join(cols) + " |")
    print("|---|---|---|" + "---|" * len(cols))
    for r in results:
        print(
            f"| {r['store']} | {r['variant']} | {r['keys']:,} | "
            + " | ".join(str(r.get(c, "")) for c in cols)
            + " |"
        )


if __name__ == "__main__":
    main()
