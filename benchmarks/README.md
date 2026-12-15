# Kyber benchmarks

One client watches a league's top 10 with a live SQL query:

```ts
await using live = await sql.watch`
  select id, score from scores
  where league = ${league}
  order by score desc, id
  limit 10
`;
```

A writer raises a player's score to a new high, and that player takes first place. We timed each write until the reader held the new top 10, and counted correct boards received per second.

## Methodology

Every benchmark in this directory follows five rules:

- **Same work, same category.** Systems that keep query results current on the server (Kyber, Convex, and Firestore listeners) compare directly. Row feeds with client-side state (Supabase Broadcast, Postgres Changes, and triggers with `LISTEN`/`NOTIFY`) sit in a separate category.
- **Explicit clocks and metrics.** Separate writer and reader clients share one monotonic clock. Every test reports single-write latency, scheduled-load delivery, 60 Hz fresh intervals, and warm fan-out separately.
- **Full verification.** Every delivered result is checked in full (every row, value, and order) before stopping the clock. A wrong row, wrong order, older state, or unsent write fails the run.
- **Warm updates separate from startup.** Cold setup times are omitted from cross-system tables because subscription concurrency differs across clients. All timed updates begin after initial results and warmups.
- **Transparent variation.** System order and rate order rotate across runs. Every table reports individual run medians beside pooled percentiles, with raw samples committed for offline verification.

Self-hosted results are measured on one machine and network, never mixed with remote hosted runs.

## Top-10 leaderboard

Both Kyber and Convex ran self-hosted on one machine, each with separate writer and reader clients. The reader checked every board it received: all 10 players, their scores, and their order.

### Convex query

Convex also keeps the top 10 current on the server:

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

Each benchmark run's ID stands in for the league in [Convex's query](../kybersql/bench/rooms/convex/race.js) and [index](../kybersql/bench/rooms/convex/schema.js). Postgres uses the matching index on league, descending score, and ID.

### One write at a time

The writer sends one write, waits for its reply and the new board, then pauses 20 ms. The clock runs from sending the write until the reader holds the right top 10:

| System | Median (ms) | p95 (ms) | Run medians (ms) | Write reply (ms) | Reply to board (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber | **1.55** | **15.69** | 2.68, 1.29, 1.64 | **1.12** | **0.44** |
| Convex | 14.05 | 72.85 | 10.77, 16.32, 19.24 | 10.77 | 2.90 |

Most of the gap is the write itself: a Postgres `UPDATE` against a Convex mutation. Once the writer had its reply, Kyber's reader still received the new board sooner. Write reply and reply-to-board times are medians from 90 writes, 30 per run.

### Writes on a schedule

The writer schedules writes for four seconds at each rate without waiting for the reader. A newer board can replace unseen ones, so this counts distinct correct boards received per second:

| Scheduled/s | System | Writes sent | Correct boards/s | Median from send (ms) |
| ---: | --- | ---: | ---: | ---: |
| 60 | Kyber | 99% | 59.5 | 1.50 |
| 60 | Convex | 100% | 59.4 | 12.98 |
| 120 | Kyber | 96% | 113.3 | 1.54 |
| 120 | Convex | 92% | 99.3 | 310.78 |
| 240 | Kyber | 99% | 233.9 | 1.14 |
| 240 | Convex | 36% | 73.1 | 710.66 |
| 480 | Kyber | 89% | 343.4 | 1.03 |
| 480 | Convex | 20% | 83.4 | 670.75 |
| 960 | Kyber | 90% | 661.0 | 0.73 |
| 960 | Convex | 9% | 71.2 | 767.85 |
| 1,920 | Kyber | 79% | 858.0 | 0.62 |
| 1,920 | Convex | 6% | 92.1 | 636.41 |

Convex's reader received every write its one client sent. Its mutations completed about 70 to 100 times a second, hitting the harness's 64-in-flight cap. That single-client cap is a harness limit, not an engine ceiling.

Kyber's reader received slightly fewer boards than writes from 120 a second, and many fewer from 480. One query takes at most 10% of the worker by default (`kyber.rerun_max_share`), so one board can cover several commits. Every board from both systems was correct, and every run ended on the final board.

### New boards at 60 Hz

At 60 writes a second, one write is due every 1/60 second. Each number counts how many of those 60 intervals brought a new board:

| System | Intervals with a new board/s | Each run |
| --- | ---: | ---: |
| Kyber | **57.3** | 59.3, 59.8, 53.0 |
| Convex | 50.0 | 51.5, 50.0, 48.5 |

The count measures arrivals in JavaScript, not frames a browser drew.

## Chat join across 1,000 rooms

One client watches 1,000 chat rooms, each with 30 messages. A separate writer renames an author who posted in three rooms, while 997 rooms stay quiet.

### Queries

Kyber subscribes to this SQL join once per room, with indexes on `(room, id)` and `(author, room)`:

```sql
select m.id, a.name, m.body
from message m join author a on m.author = a.id
where m.room = $1 order by m.id
```

Convex watches a reactive query in [convex/rooms.js](../kybersql/bench/rooms/convex/rooms.js) that reads one room document and its 30 authors by ID:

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

### Warm renames

After initial results and five warmups, the writer renames 100 authors per run (300 total). It pauses 20 ms after all three rooms update:

| System | Median (ms) | p95 (ms) | Run medians (ms) | Write reply (ms) | Reply to last room (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber | **3.75** | **9.25** | 3.68, 3.84, 3.61 | **2.69** | **0.94** |
| Convex | 22.30 | 53.95 | 20.15, 22.01, 26.01 | 7.82 | 14.04 |

Initial load times are omitted. The earlier runner opened Kyber's 1,000 queries serially while Convex subscribed in parallel. In these baseline runs, Convex used HTTP mutations while Postgres used persistent TCP. [convex.mjs](../kybersql/bench/rooms/convex.mjs) now uses persistent WebSockets for upcoming reruns. The third Convex run had a 110.67 ms p95 tail under shared VM load.

## Active work

This directory is updated as new benchmarks finish. Current priorities:

- **Clean single-service self-hosted reruns.** The baseline runs shared a 4-vCPU Docker VM on a loaded laptop with several services up. Fresh reruns will run one service at a time, use Convex WebSocket mutations everywhere, and raise isolated sample counts.
- **Self-hosted Supabase Realtime.** Broadcast and Postgres Changes will sit in a separate row-feed category, beside their trigger and client code.
- **Hosted comparisons.** Hosted Convex, hosted Supabase, and Cloud Firestore will run from one client region. Hosted numbers stay separate from local runs.

## Reproduction

Verify every table above from the committed samples with Node 24 or later. No database or dependencies are needed:

```sh
gzip -dc benchmarks/data/leaderboard-self-hosted.jsonl.gz | node kybersql/bench/rooms/speed-summary.mjs
gzip -dc benchmarks/data/rooms-self-hosted.jsonl.gz | node kybersql/bench/rooms/summary.mjs
```

See [kybersql/bench/rooms](../kybersql/bench/rooms/README.md) for setup, schemas, and commands to run the suite against your own databases.

### Test environment

- **Machine:** Apple M1 Max, ARM64 Linux containers sharing four virtual CPUs and 6 GiB of RAM. Node 26.13.0 (leaderboard) and Node 26.13.1 (chat join) ran on the same virtual network. All services in the VM stayed up on a development machine shared with other work.
- **Postgres:** 18.7 with Kyber preloaded (`9a30e9a0` for leaderboard, `6822327b` for chat join); logical decoding, fsync, and synchronous commit were enabled. One writer connection used prepared `UPDATE` statements.
- **Convex:** JS 1.51.2, self-hosted backend with SQLite (`ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7`). Separate reader and writer clients used WebSockets on the leaderboard, and WebSocket plus HTTP on the baseline rooms run.

### Trial design

- **Setup:** Leaderboard runs check the initial board and run eight warmups. Rooms runs check all 1,000 rooms, run one unseen rename, and run five warmups. Both clients share one monotonic clock. Timers exclude setup, optimistic updates, and rendering.
- **Order:** Three runs per system, with system order and rate order rotated. Each leaderboard run timed 30 isolated writes and four seconds per scheduled rate. Four seconds of back-to-back writes were omitted from the tables. Each rooms run timed 100 renames.
- **Skipped writes:** The leaderboard writer skips a slot when 64 writes await replies or it falls a full interval behind. Skipped writes count as scheduled, not sent.
- **Rates:** Every rate comes from one writing client. None is the most a system can take.
- **Calculations:** Percentiles are nearest-rank over pooled samples. Boards per second divide distinct boards received by elapsed time until every reply and the final board arrive. That floor is four seconds.
- **Not measured:** Multiple readers or writers, initial sync, rendering, or hosted services.
