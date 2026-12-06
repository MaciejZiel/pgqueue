"""Time the dashboard's live snapshot on a table with many finished jobs.

The live view (``LiveFeed``) keeps a ``FinishedCounts``: it counts finished jobs in full
once a minute and in between only adds the jobs that finished since the last full
count. This script fills a table with ``--rows`` finished jobs, a small active backlog
and two minutes of recent completions, then times ``queries.snapshot`` both ways:

* ``full``: every call counts the whole table, as the snapshot would without the cache;
* ``cached``: a warm ``FinishedCounts``, as the live view runs between full counts.

    uv run python -m bench.snapshot                  # 1,000,000 rows, about a minute
    uv run python -m bench.snapshot --rows 100000

It uses its own database (``pgqueue_bench_snapshot`` next to ``PGQUEUE_BENCH_DSN``),
drops it afterwards and writes the timings to ``bench/snapshot-results.json``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import statistics
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from bench.bench import DSN
from pgqueue.admin import queries
from pgqueue.dsn import sqlalchemy_url
from pgqueue.migrate import upgrade

ROOT = Path(__file__).resolve().parent.parent
DATABASE = "pgqueue_bench_snapshot"

FILL = """
INSERT INTO pgqueue_jobs (queue, task, status, attempts, run_at, created_at, started_at,
                          finished_at)
SELECT 'q' || (g % 5), 'bench.noop', 'succeeded', 1, t, t, t, t + interval '20 ms'
FROM generate_series(1, $1) AS g,
     LATERAL (SELECT now() - interval '2 hours' - g * interval '10 ms' AS t) AS ts
"""

RECENT = """
INSERT INTO pgqueue_jobs (queue, task, status, attempts, run_at, created_at, started_at,
                          finished_at)
SELECT 'q' || (g % 5), 'bench.noop', CASE WHEN g % 50 = 0 THEN 'dead' ELSE 'succeeded' END
       ::pgqueue_job_status, 1, t, t, t + interval '5 ms', t + interval '25 ms'
FROM generate_series(1, $1) AS g,
     LATERAL (SELECT now() - g * interval '60 ms' AS t) AS ts
"""

ACTIVE = """
INSERT INTO pgqueue_jobs (queue, task, status, run_at)
SELECT 'q' || (g % 5), 'bench.noop', 'queued', now() - interval '1 s'
FROM generate_series(1, $1) AS g
"""


def summary(samples: list[float]) -> dict[str, float]:
    return {
        "median": round(statistics.median(samples), 1),
        "min": round(min(samples), 1),
        "max": round(max(samples), 1),
    }


def database_dsn() -> str:
    return urlunsplit(urlsplit(DSN)._replace(path=f"/{DATABASE}"))


async def recreate(*, create: bool) -> None:
    admin = await asyncpg.connect(urlunsplit(urlsplit(DSN)._replace(path="/postgres")))
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{DATABASE}" WITH (FORCE)')
        if create:
            await admin.execute(f'CREATE DATABASE "{DATABASE}"')
    finally:
        await admin.close()


async def prepare(rows: int) -> None:
    await recreate(create=True)
    await asyncio.to_thread(upgrade, database_dsn())
    conn = await asyncpg.connect(database_dsn())
    try:
        await conn.execute(FILL, rows)
        await conn.execute(RECENT, 2000)  # two minutes of completions for the charts
        await conn.execute(ACTIVE, 1000)
        await conn.execute("VACUUM ANALYZE pgqueue_jobs")
    finally:
        await conn.close()


async def timed(
    conn: AsyncConnection, repeat: int, finished: queries.FinishedCounts | None
) -> list[float]:
    samples = []
    for _ in range(repeat):
        started = time.perf_counter()
        await queries.snapshot(conn, read_only=False, finished=finished)
        samples.append((time.perf_counter() - started) * 1000)
    return samples


async def main(rows: int, repeat: int) -> None:
    started = time.perf_counter()
    await prepare(rows)
    print(f"filled {rows:,} finished jobs in {time.perf_counter() - started:.0f} s")
    engine = create_async_engine(sqlalchemy_url(database_dsn()))
    try:
        async with engine.connect() as conn:
            await queries.snapshot(conn, read_only=False)  # warm the buffer cache
            full = await timed(conn, repeat, None)
            cache = queries.FinishedCounts()
            await queries.snapshot(conn, read_only=False, finished=cache)  # the full count
            cached = await timed(conn, repeat, cache)
            server = (await conn.exec_driver_sql("SHOW server_version")).scalar_one()
    finally:
        await engine.dispose()
        await recreate(create=False)

    result = {
        "rows": rows,
        "repeat": repeat,
        "full_ms": summary(full),
        "cached_ms": summary(cached),
        "postgres": server,
        "python": platform.python_version(),
        "machine": platform.processor() or platform.machine(),
        "date": time.strftime("%Y-%m-%d"),
    }
    (ROOT / "bench" / "snapshot-results.json").write_text(json.dumps(result, indent=2) + "\n")
    for name in ("full_ms", "cached_ms"):
        m = result[name]
        print(
            f"{name[:-3]:>6}: median {m['median']:.1f} ms (min {m['min']:.1f}, max {m['max']:.1f})"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeat", type=int, default=20)
    args = parser.parse_args()
    asyncio.run(main(args.rows, args.repeat))
