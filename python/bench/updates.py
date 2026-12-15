"""Updates to a large live query, each timed from the write until its delivery: one row changed, two, a hundred,
which keep their keys and places, and one row moved, which takes the full diff.

KYBER_BENCH_PG names a database with kyber created; the table kyber_bench_updates is made there, and dropped.
KYBER_BENCH_ROWS is the result's size (100,000), KYBER_BENCH_WRITES the timed writes per case (50), after 5 more
untimed. Every delivery is checked against what the table holds, outside the timing. Prints one JSON line per case.

    KYBER_BENCH_PG=postgres://… python bench/updates.py
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import random
import statistics
import time

import psycopg
from psycopg_pool import AsyncConnectionPool

import kybersql

URL = os.environ["KYBER_BENCH_PG"]
ROWS = int(os.environ.get("KYBER_BENCH_ROWS", 100_000))
WRITES = int(os.environ.get("KYBER_BENCH_WRITES", 50))
WARM = 5
STATEMENT = "select id, v from kyber_bench_updates order by rank, id"


async def main() -> None:
    rng = random.Random(1)
    async with await psycopg.AsyncConnection.connect(URL, autocommit=True) as db:
        await db.execute("drop table if exists kyber_bench_updates")
        await db.execute("create table kyber_bench_updates (id int primary key, v int not null, rank int not null)")
        await db.execute("insert into kyber_bench_updates select i, 0, i from generate_series(1, %s) i", [ROWS])
        await db.execute("create index on kyber_bench_updates (rank, id)")
        await db.execute("analyze kyber_bench_updates")
        try:
            async with AsyncConnectionPool(URL, open=False) as pool, kybersql.AsyncLive(pool) as live:
                q = await live.watch(STATEMENT, key="id")
                for case, width in (("update 1", 1), ("update 2", 2), ("update 100", 100), ("move 1", 1)):
                    ms, moved = [], 0
                    for j in range(WARM + WRITES):
                        low = rng.randrange(ROWS - width + 1)
                        if case.startswith("move"):
                            # A row other than the last one moved, to the end.
                            moved = (low + 1) % ROWS + 1 if low + 1 == moved else low + 1
                            sql, args = "update kyber_bench_updates set rank = (select max(rank) + 1 from kyber_bench_updates) where id = %s", [moved]
                        else:
                            sql, args = "update kyber_bench_updates set v = v + 1 where id > %s and id <= %s", [low, low + width]
                        start = time.perf_counter()
                        await db.execute(sql, args)
                        d = await asyncio.wait_for(anext(q), 30)
                        elapsed = (time.perf_counter() - start) * 1000
                        assert not d.resynced and len(d.events) == width
                        assert q.rows == await (await db.execute(STATEMENT)).fetchall()
                        if j >= WARM:
                            ms.append(elapsed)
                    ms.sort()
                    p95 = ms[math.ceil(0.95 * len(ms)) - 1]
                    print(json.dumps({"case": case, "rows": ROWS, "writes": len(ms), "medianMs": round(statistics.median(ms), 3), "p95Ms": round(p95, 3)}), flush=True)
                await q.close()
        finally:
            await db.execute("drop table if exists kyber_bench_updates")


asyncio.run(main())
