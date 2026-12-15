# Kyber benchmarks

One client watches a 1,000-player league's top 10 with a live SQL query:

```ts
await using live = await sql.watch`
  select id, score from scores
  where league = ${league}
  order by score desc, id
  limit 10
`;
```

A writer cycles through promotions to first place and demotions off the board. Every third write drops the second-place player out of the top 10, so the eleventh-place player returns to tenth.

## Methodology

Every benchmark in this directory follows five rules:

- **Real queries, not row pushes.** Demotions force the backend to pull the eleventh-place player back onto the board. A broadcast trigger pushing changed rows cannot maintain this query without refetching or embedding query logic in write triggers. Supabase Broadcast is excluded.
- **Single-service isolation.** Self-hosted runs execute on one dedicated Linux VM with only one database service running during each trial. No background engine competes for CPU or WAL decoding.
- **Explicit clocks and metrics.** Separate writer and reader clients share one monotonic clock. Every workload separates single-write latency, scheduled-load delivery, 60 Hz fresh intervals, and warm multi-query fan-out.
- **Full verification.** Every delivered result is checked in full (every row, value, and order) before stopping the clock. Cold startup is kept out of cross-system tables because subscription concurrency differs across clients.
- **Transparent variation.** System order and rate order rotate across five rounds. Every table lists individual run medians beside pooled percentiles, backed by raw samples and [run-self-hosted.sh](./run-self-hosted.sh).

Self-hosted numbers share one dedicated Linux host and Docker network, never mixed with hosted cloud runs.

## Top-10 leaderboard

Kyber and Convex keep the top 10 current on the server over matching indexes. Supabase Postgres Changes subscribes to table updates without triggers. On each event it refetches the top-10 query, keeping at most one refetch in flight.

### Queries

Convex runs [convex/race.js](../kybersql/bench/rooms/convex/race.js) over the `by_run_points` index in [convex/schema.js](../kybersql/bench/rooms/convex/schema.js):

```js
export const top = query({
  args: { run: v.string() },
  handler: async (ctx, { run }) => {
    const rows = await ctx.db.query("scores")
      .withIndex("by_run_points", (q) => q.eq("run", run))
      .order("desc").take(10);
    return rows.map(({ id, points }) => ({ id, score: points }));
  },
});
```

Each run's ID stands in for the league in Convex. Postgres uses the matching index on league, descending score, and ID.

### One write at a time

The writer sends one write, waits for its reply and the verified top 10, then pauses 20 ms. The clock runs from sending the write until the reader holds the exact new board:

| System | Median (ms) | p95 (ms) | Run medians (ms) | Write reply (ms) | Reply to board (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber | **1.30** | **1.67** | 1.31, 1.28, 1.27, 1.43, 1.24 | **0.99** | **0.32** |
| Convex | 12.10 | 83.08 | 12.02, 12.31, 12.47, 12.15, 11.25 | 9.36 | 2.62 |
| Supabase Postgres Changes | 491.84 | 493.00 | 491.86, 491.81, 491.83, 491.82, 491.85 | 1.35 | 490.49 |

Each system ran 500 writes across five rotated rounds (100 per round). Four of Convex's five runs had p95s between 14.02 and 15.55 ms. Run 3 hit a write burst at 131.39 ms. Realtime's default 100 ms poller backs off 5× when idle, so isolated Postgres Changes writes sit near 492 ms.

### Writes on a schedule

The writer schedules writes for four seconds per rate across five rotated rounds without waiting for the reader. Newer boards can supersede unseen ones, so this counts distinct correct boards received per second:

| Scheduled/s | System | Writes sent | Correct boards/s | Median from send (ms) |
| ---: | --- | ---: | ---: | ---: |
| 60 | Kyber | 100% | 60.0 | 1.12 |
| 60 | Convex | 100% | 60.0 | 11.27 |
| 60 | Supabase Postgres Changes | 100% | 2.7 | 6.07 |
| 120 | Kyber | 100% | 120.0 | 1.01 |
| 120 | Convex | 100% | 111.5 | 156.01 |
| 120 | Supabase Postgres Changes | 100% | 43.1 | 5.06 |
| 240 | Kyber | 100% | 239.9 | 0.97 |
| 240 | Convex | 53% | 111.5 | 564.34 |
| 240 | Supabase Postgres Changes | 100% | 96.5 | 2.86 |
| 480 | Kyber | 100% | 479.7 | 0.93 |
| 480 | Convex | 26% | 107.6 | 588.41 |
| 480 | Supabase Postgres Changes | 100% | 92.6 | 1.76 |
| 960 | Kyber | 100% | 952.5 | 0.84 |
| 960 | Convex | 12% | 101.8 | 624.42 |
| 960 | Supabase Postgres Changes | 100% | 70.7 | 1.14 |
| 1,920 | Kyber | 97% | 1,498.4 | 2.51 |
| 1,920 | Convex | 6% | 100.9 | 638.73 |
| 1,920 | Supabase Postgres Changes | 98% | 76.8 | 4.95 |

- **Kyber:** Delivered every write through 480 a second and 99.2% at 960 a second. At 1,920 a second, one query's default 10% worker share (`kyber.rerun_max_share`) folded some commits into newer boards.
- **Convex:** The reader received every write its single WebSocket client sent. That client finished about 101 to 112 mutations a second, hitting the 64-in-flight cap from 240 a second onward. That cap is a single-client limit, not an engine ceiling.
- **Supabase Postgres Changes:** Refetched on each poller wake, peaking at 96.5 boards a second. Its scheduled median covers only the latest write caught by each refetch, not skipped writes between polls.

### New boards at 60 Hz

At 60 writes a second, one write is due every 1/60 second. Each number counts how many of those 60 intervals brought a new board:

| System | Intervals with a new board/s | Each run |
| --- | ---: | ---: |
| Kyber | **60.0** | 60.0, 60.0, 60.0, 60.0, 60.0 |
| Convex | 59.8 | 60.0, 59.5, 59.5, 59.8, 60.0 |
| Supabase Postgres Changes | 2.5 | 2.8, 2.0, 3.0, 2.3, 2.5 |

The count measures arrivals in JavaScript, not frames a browser drew.

## Chat join across 1,000 rooms

One client watches 1,000 chat rooms, each holding 30 messages. A separate writer renames an author who posted in three rooms, leaving 997 rooms untouched.

### Queries

Kyber watches this SQL join once per room, with indexes on `(room, id)` and `(author, room)`:

```sql
select m.id, a.name, m.body
from message m join author a on m.author = a.id
where m.room = $1 order by m.id
```

Convex watches [convex/rooms.js](../kybersql/bench/rooms/convex/rooms.js), reading one room document and its 30 authors by ID:

```js
export const read = query({
  args: { room: v.id("rooms") },
  handler: async (ctx, { room }) => {
    const { messages } = await ctx.db.get("rooms", room);
    return Promise.all(messages.map(async ({ id, author, body }) => {
      const { name } = await ctx.db.get("authors", author);
      return { id, name, body };
    }));
  },
});
```

Supabase Postgres Changes streams updates on the `author` table and updates an in-memory room index in [postgres.mjs](../kybersql/bench/rooms/postgres.mjs).

### Warm renames

After initial results and five warmups, the writer renames 100 authors per run across five rotated rounds (500 total). It pauses 20 ms after all three affected rooms update:

| System | Median (ms) | p95 (ms) | p99 (ms) | Run medians (ms) | Write reply (ms) | Reply to last room (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber | **1.59** | **1.86** | **2.45** | 1.48, 1.65, 1.54, 1.68, 1.61 | **0.96** | **0.63** |
| Convex | 26.26 | 29.00 | 30.39 | 25.39, 26.52, 26.37, 26.49, 26.33 | 9.43 | 16.66 |
| Supabase Postgres Changes | 491.71 | 494.17 | 501.84 | 491.71, 491.68, 491.71, 491.70, 491.73 | 1.39 | 490.32 |

Both Kyber and Convex used separate persistent connections for writer and reader (Postgres TCP and Convex WebSocket `ConvexClient`). No system emitted extra snapshots, and 997 unaffected rooms stayed quiet on every rename. Initial load times are omitted because subscription setup concurrency differs across clients.

## Hosted comparisons

Hosted runs for Convex Cloud, hosted Supabase (Postgres Changes), and Cloud Firestore (Firebase) are queued next. They will run from one same-region cloud VM over direct TLS, reported in a separate section from self-hosted numbers.

## Reproduction

Verify every table above offline from the committed raw samples with Node 24 or later. No database or dependencies are needed:

```sh
gzip -dc benchmarks/data/leaderboard-self-hosted.jsonl.gz | node kybersql/bench/rooms/speed-summary.mjs
gzip -dc benchmarks/data/rooms-self-hosted.jsonl.gz | node kybersql/bench/rooms/summary.mjs
```

Re-run the entire single-service isolated suite on any Linux machine with Docker:

```sh
./benchmarks/run-self-hosted.sh ./bench-out
```

See [kybersql/bench/rooms](../kybersql/bench/rooms/README.md) for individual workload scripts and adapter setup.

### Test environment

- **Machine:** Dedicated GCP `c3-standard-4` VM (`us-east4-a`), 4 Intel Xeon Platinum 8481C vCPUs, 15 GiB RAM, Ubuntu 24.04 (Linux 7.0.0-1021-gcp). Node 26.15.0 ran on the same Docker bridge network. Only one database service ran during each trial.
- **Postgres (Kyber):** 18.7 with Kyber built from [`3296dc0f`](https://github.com/reylosql/kyber/commit/3296dc0fa9576e8c46b71102ae4020506df38318) preloaded; logical decoding, fsync, and synchronous commit were enabled. Writer used prepared `UPDATE` statements.
- **Convex:** JS 1.51.2, self-hosted SQLite backend (`ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7`). Separate `ConvexClient` WebSocket connections handled mutations and queries in both workloads.
- **Supabase Postgres Changes:** Realtime `v2.143.4` (`public.ecr.aws/supabase/realtime@sha256:35e99d3f1cbba5aa5585e8ac3cf70ecc54909ee4aee0626effed93c60fb41439`) and JS 2.119.0 on plain Postgres 18.7 with `wal2json` (no Kyber loaded). Public channels, no RLS, tenant limits raised to 10,000 events/s and 10 MB/s, default 100 ms `poll_interval_ms`.

### Trial design

- **Setup:** Leaderboard runs verify the initial board and run eight warmups. Rooms runs verify all 1,000 rooms, run one unseen rename, and run five warmups. Both clients share one monotonic clock. Timers exclude setup, optimistic updates, and rendering.
- **Order:** Five rounds per system with rotated system order and rotated rate order. Each leaderboard run timed 100 isolated writes and four seconds per scheduled rate (`BENCH_NO_SERIAL=1`). Each rooms run timed 100 warm renames.
- **Skipped writes:** The leaderboard writer skips a slot when 64 writes await replies or it falls a full interval behind. Skipped writes count as scheduled, not sent.
- **Rates:** Every rate comes from one writing client. None is the most a system can take.
- **Calculations:** Percentiles are nearest-rank over pooled samples. Boards per second divide distinct boards received by elapsed time until every reply and the final board arrive. That floor is four seconds.
- **Not measured:** Multiple readers or writers, initial sync, rendering, or hosted services.
