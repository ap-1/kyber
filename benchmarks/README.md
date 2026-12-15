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

A writer cycles through promotions to first place and demotions off the board. Every third write drops second place off the board, so the eleventh-place player returns to tenth.

## Methodology

Every benchmark in this directory follows five rules:

- **Real queries, not row pushes.** Demotions force the backend to pull the eleventh-place player back onto the board. A broadcast trigger pushing changed rows cannot maintain this query without refetching or embedding query logic in write triggers. Supabase Broadcast and local-first sync engines (Electric, Zero) are excluded as separate categories.
- **Isolated environments and fresh storage.** Self-hosted trials run on one dedicated Linux VM with a single database active at a time. Every service starts from a fresh storage snapshot on every trial, including self-hosted Convex. Hosted runs execute from one Northern Virginia client VM over TLS and stay in separate tables.
- **Explicit clocks, durability, and RTT.** Separate writer and reader clients share one monotonic clock. Every table separates `Write reply` from `Reply to board` so single-AZ `fsync` commits stay distinct from multi-AZ managed quorums. Hosted tables show baseline TCP round-trip times beside the numbers.
- **Full verification.** Every delivered result is checked in full (every row, value, and order) before stopping the clock. Cold startup is kept out of cross-system tables because subscription concurrency differs across clients.
- **Rotated rounds and offline audit.** System order and rate order rotate together across every round. Every table cell can be verified offline with zero dependencies by running `node benchmarks/verify.mjs`.

Self-hosted and hosted numbers never share a table.

## Self-hosted leaderboard

Kyber and self-hosted Convex keep the top 10 current on the server over matching indexes. Supabase Postgres Changes subscribes without triggers and refetches over direct prepared Postgres TCP (faster than PostgREST HTTP). It keeps at most one refetch in flight.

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
| Kyber | **1.83** | **2.89** | 1.56, 1.50, 2.39, 2.20, 2.46 | **1.34** | **0.40** |
| Convex | 13.78 | 16.95 | 13.54, 13.08, 14.14, 14.81, 13.55 | 10.70 | 2.88 |
| Supabase Postgres Changes | 491.85 | 496.31 | 491.81, 491.84, 491.84, 491.84, 491.97 | 2.11 | 490.10 |

Each system ran 500 writes across five rotated rounds (100 per round). Restoring a fresh SQLite snapshot before each Convex trial keeps its p95 consistent across all five rounds. Realtime's default 100 ms `wal2json` poller backs off 5× when idle, placing isolated Postgres Changes writes near half a second.

### Writes on a schedule

The writer schedules writes for four seconds per rate across five rotated rounds without waiting for the reader. Newer boards can supersede unseen ones, so the first table counts distinct verified boards received per second:

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber | **60.0** | **120.0** | **239.9** | **479.4** | **929.2** | **1,517.1** |
| Convex | 60.0 | 100.8 | 101.3 | 98.3 | 96.3 | 95.2 |
| Supabase Postgres Changes | 3.1 | 67.3 | 92.5 | 81.8 | 72.3 | 75.0 |

Median latency from sending the write to receiving the verified board (ms, delivered boards only):

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber | **2.13** | **1.19** | **0.99** | **0.92** | **0.86** | **40.41** |
| Convex | 12.28 | 420.57 | 620.15 | 638.55 | 665.40 | 675.36 |
| Supabase Postgres Changes | 7.12 | 5.11 | 3.01 | 2.01 | 1.32 | 40.31 |

<details>
<summary>Full self-hosted scheduled breakdown (writes sent, reply to board, and median gap)</summary>

| Scheduled/s | System | Writes sent | Correct boards/s | Median from send (ms) | Reply to board (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 60 | Kyber | 100% | 60.0 | 2.13 | 0.29 | 16.65 |
| 60 | Convex | 100% | 60.0 | 12.28 | 2.65 | 16.69 |
| 60 | Supabase Postgres Changes | 100% | 3.1 | 7.12 | 5.24 | 525.95 |
| 120 | Kyber | 100% | 120.0 | 1.19 | 0.23 | 8.32 |
| 120 | Convex | 97% | 100.8 | 420.57 | 3.37 | 9.49 |
| 120 | Supabase Postgres Changes | 100% | 67.3 | 5.11 | 4.05 | 9.26 |
| 240 | Kyber | 100% | 239.9 | 0.99 | 0.21 | 4.16 |
| 240 | Convex | 49% | 101.3 | 620.15 | 3.38 | 9.49 |
| 240 | Supabase Postgres Changes | 100% | 92.5 | 3.01 | 2.01 | 9.53 |
| 480 | Kyber | 100% | 479.4 | 0.92 | 0.19 | 2.08 |
| 480 | Convex | 24% | 98.3 | 638.55 | 3.46 | 9.73 |
| 480 | Supabase Postgres Changes | 100% | 81.8 | 2.01 | 1.06 | 11.14 |
| 960 | Kyber | 100% | 929.2 | 0.86 | 0.17 | 1.03 |
| 960 | Convex | 12% | 96.3 | 665.40 | 3.72 | 10.02 |
| 960 | Supabase Postgres Changes | 100% | 72.3 | 1.32 | 0.46 | 14.74 |
| 1,920 | Kyber | 81% | 1,517.1 | 40.41 | 0.16 | 0.60 |
| 1,920 | Convex | 6% | 95.2 | 675.36 | 3.76 | 10.14 |
| 1,920 | Supabase Postgres Changes | 83% | 75.0 | 40.31 | 0.15 | 0.82 |

</details>

- **Kyber:** At the top rate, the single Postgres writer hits its sequential `fsync` commit ceiling and fills the 64-write queue. Post-commit delivery stays sub-millisecond.
- **Convex:** One `ConvexClient` executes mutations in FIFO order and fills the 64-in-flight cap from 120 writes a second onward. Post-reply delivery stays flat (see [Multi-writer concurrency](#multi-writer-concurrency) for eight writers).
- **Supabase Postgres Changes:** At 60 writes a second, Realtime's follow-up poll lands between writes, sees zero rows, and sleeps half a second. Delivered-only latency looks low because each wake catches only the newest write while skipping the rest (see `Median gap`).

### New boards at 60 Hz

At 60 writes a second, one write is due every 1/60 second. Each number counts how many of those 60 intervals brought a new board:

| System | Intervals with a new board/s | Each run |
| --- | ---: | ---: |
| Kyber | **60.0** | 60.0, 60.0, 60.0, 60.0, 60.0 |
| Convex | 59.0 | 59.0, 59.8, 59.0, 58.5, 58.5 |
| Supabase Postgres Changes | 2.8 | 3.0, 3.0, 3.0, 2.8, 2.3 |

The count measures arrivals in JavaScript, not frames a browser drew.

## Self-hosted 1,000-room join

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

Supabase Postgres Changes streams updates on the `author` table and maintains an in-memory room index in [postgres.mjs](../kybersql/bench/rooms/postgres.mjs).

### Warm renames

After initial results and five warmups, the writer renames 100 authors per run across five rotated rounds (500 total). It pauses 20 ms after all three affected rooms update:

| System | Execution | Median (ms) | p95 (ms) | p99 (ms) | Run medians (ms) | Write reply (ms) | Reply to last room (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber | Server SQL join (1,000 subs) | **2.06** | **3.13** | **3.74** | 1.76, 2.09, 1.93, 2.81, 2.07 | **1.21** | **0.77** |
| Convex | Server reactive query (1,000 subs) | 28.65 | 31.99 | 34.67 | 28.35, 28.24, 28.37, 28.68, 29.48 | 10.89 | 17.61 |
| Supabase Postgres Changes | Client-side join (1 author feed) | 491.82 | 495.08 | 501.04 | 491.89, 491.83, 491.72, 491.82, 491.92 | 1.52 | 490.36 |

No system emitted extra snapshots, and 997 unaffected rooms stayed quiet on every rename. Initial load times are omitted because subscription setup concurrency differs across clients.

## Hosted leaderboard

All five Northern Virginia targets rotated together across five rounds from one GCP client VM (`us-east4-a`) over TLS. Kyber runs on a self-managed Postgres VM in GCP `us-east4-b`, matching Cloud Firestore's `us-east4` region. Neon Realtime (direct non-pooler Postgres 18), Convex Cloud, and Hosted Supabase run in AWS `us-east-1`.

Two architectural differences affect `Write reply` and total latency:

- **Cross-cloud peering:** GCP-to-GCP round-trip times stay near 1 ms, whereas GCP-to-AWS peering adds 1.5 to 4 ms.
- **Single-AZ vs. multi-AZ durability:** Kyber commits to a single-AZ disk (`fsync = on`, `synchronous_commit = on`). Neon (Safekeepers), Cloud Firestore, and Convex Cloud commit across multiple zones before acknowledging. The `Reply to board` column isolates live-query delivery after commit.

### One write at a time

Each system ran 500 isolated writes across five rotated rounds over TLS:

| System | TCP RTT (ms) | Median (ms) | p95 (ms) | Run medians (ms) | Write reply (ms) | Reply to board (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | 0.79 | **1.90** | **3.11** | 2.62, 2.98, 1.73, 1.79, 1.81 | **1.62** | **0.24** |
| Neon Realtime (4 CU, PG 18) | 3.24 | 8.47 | 9.96 | 9.47, 8.38, 8.13, 8.29, 8.54 | 3.48 | 4.89 |
| Cloud Firestore (`us-east4`) | 1.17 | 33.44 | 69.18 | 39.13, 31.74, 32.36, 33.19, 34.21 | 19.89 | 12.04 |
| Convex Cloud (Production S16) | 2.37 | 33.64 | 47.60 | 33.39, 32.30, 34.41, 34.30, 33.18 | 23.61 | 9.75 |
| Hosted Supabase (Free tier) | 2.88 | 499.64 | 504.62 | 499.23, 499.40, 501.18, 499.10, 499.51 | 5.80 | 493.77 |

Neon Realtime ran the exact same SQL query as Kyber over a direct non-pooler Postgres connection (`pooled=false`). Cloud Firestore queried a single-field descending index on `score` without a composite league filter. The `TCP RTT` column lists each realtime endpoint; Postgres write RTTs for Neon and Supabase appear in [Hosted environment](#hosted-environment).

### Writes on a schedule

Distinct verified boards received per second across five rotated rounds (four seconds per rate):

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **60.0** | **120.0** | **239.9** | **479.6** | **959.9** | **1,873.5** |
| Neon Realtime (4 CU, PG 18) | 60.0 | 120.0 | 239.6 | 472.0 | 465.7 | 301.2 |
| Cloud Firestore (`us-east4`) | 48.5 | 51.6 | 66.1 | 70.3 | 349.0 | 672.3 |
| Convex Cloud (Production S16) | 58.6 | 59.1 | 46.7 | 54.0 | 55.3 | 58.5 |
| Hosted Supabase (Free tier) | 33.2 | 72.1 | 85.7 | 56.8 | 16.0 | 17.0 |

Median latency from sending the write to receiving the verified board (ms, delivered boards only):

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **1.59** | **1.61** | **1.41** | **1.35** | **1.29** | **5.66** |
| Neon Realtime (4 CU, PG 18) | 8.03 | 7.59 | 7.40 | 7.31 | 7.77 | 35.02 |
| Cloud Firestore (`us-east4`) | 38.41 | 38.52 | 34.04 | 37.33 | 57.19 | 59.01 |
| Convex Cloud (Production S16) | 78.58 | 1,016.28 | 1,076.77 | 1,069.57 | 1,053.73 | 1,070.44 |
| Hosted Supabase (Free tier) | 12.42 | 8.39 | 7.19 | 6.21 | 69.39 | 70.33 |

<details>
<summary>Full hosted scheduled breakdown (writes sent, reply to board, and median gap)</summary>

| Scheduled/s | System | Writes sent | Correct boards/s | Median from send (ms) | Reply to board (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 60 | Kyber (cloud VM, TLS) | 100% | 60.0 | 1.59 | 0.18 | 16.70 |
| 60 | Neon Realtime (4 CU, PG 18) | 100% | 60.0 | 8.03 | 4.70 | 16.67 |
| 60 | Cloud Firestore (`us-east4`) | 100% | 48.5 | 38.41 | 18.72 | 11.27 |
| 60 | Convex Cloud (Production S16) | 100% | 58.6 | 78.58 | 9.43 | 16.05 |
| 60 | Hosted Supabase (Free tier) | 100% | 33.2 | 12.42 | 6.74 | 20.45 |
| 120 | Kyber (cloud VM, TLS) | 100% | 120.0 | 1.61 | 0.20 | 8.32 |
| 120 | Neon Realtime (4 CU, PG 18) | 100% | 120.0 | 7.59 | 4.38 | 8.33 |
| 120 | Cloud Firestore (`us-east4`) | 100% | 51.6 | 38.52 | 20.63 | 21.16 |
| 120 | Convex Cloud (Production S16) | 64% | 59.1 | 1,016.28 | 9.55 | 16.04 |
| 120 | Hosted Supabase (Free tier) | 100% | 72.1 | 8.39 | 3.10 | 12.78 |
| 240 | Kyber (cloud VM, TLS) | 100% | 239.9 | 1.41 | 0.14 | 4.17 |
| 240 | Neon Realtime (4 CU, PG 18) | 100% | 239.6 | 7.40 | 4.29 | 4.15 |
| 240 | Cloud Firestore (`us-east4`) | 100% | 66.1 | 34.04 | 19.04 | 12.23 |
| 240 | Convex Cloud (Production S16) | 29% | 46.7 | 1,076.77 | 9.60 | 16.43 |
| 240 | Hosted Supabase (Free tier) | 100% | 85.7 | 7.19 | 1.65 | 10.49 |
| 480 | Kyber (cloud VM, TLS) | 100% | 479.6 | 1.35 | 0.13 | 2.08 |
| 480 | Neon Realtime (4 CU, PG 18) | 100% | 472.0 | 7.31 | 4.28 | 2.08 |
| 480 | Cloud Firestore (`us-east4`) | 100% | 70.3 | 37.33 | 19.11 | 10.88 |
| 480 | Convex Cloud (Production S16) | 15% | 54.0 | 1,069.57 | 9.62 | 16.43 |
| 480 | Hosted Supabase (Free tier) | 100% | 56.8 | 6.21 | 0.84 | 5.17 |
| 960 | Kyber (cloud VM, TLS) | 100% | 959.9 | 1.29 | 0.11 | 1.04 |
| 960 | Neon Realtime (4 CU, PG 18) | 100% | 465.7 | 7.77 | 4.70 | 1.76 |
| 960 | Cloud Firestore (`us-east4`) | 90% | 349.0 | 57.19 | 15.71 | 0.17 |
| 960 | Convex Cloud (Production S16) | 7% | 55.3 | 1,053.73 | 9.58 | 16.17 |
| 960 | Hosted Supabase (Free tier) | 96% | 16.0 | 69.39 | 0.62 | 5.82 |
| 1,920 | Kyber (cloud VM, TLS) | 98% | 1,873.5 | 5.66 | 0.10 | 0.52 |
| 1,920 | Neon Realtime (4 CU, PG 18) | 97% | 301.2 | 35.02 | 5.00 | 2.42 |
| 1,920 | Cloud Firestore (`us-east4`) | 55% | 672.3 | 59.01 | 16.31 | 0.14 |
| 1,920 | Convex Cloud (Production S16) | 4% | 58.5 | 1,070.44 | 9.44 | 15.98 |
| 1,920 | Hosted Supabase (Free tier) | 48% | 17.0 | 70.33 | 0.55 | 5.56 |

</details>

- **Kyber (cloud VM, TLS):** Dedicated DB CPU and listener read-ahead keep pace through the top rate while post-commit delivery stays near 0.1 ms.
- **Neon Realtime (4 CU, PG 18):** Keeps pace through 480 writes a second before its realtime layer coalesces faster streams. Its direct Postgres writer still accepts nearly every write at the top rate.
- **Cloud Firestore (`us-east4`):** Sends parallel gRPC writes across documents (chained per document in `race.mjs` and verified for out-of-order intermediate boards). Snapshots coalesce through 480 writes a second before streaming faster bursts above 960 writes a second.
- **Convex Cloud (Production S16):** One WebSocket `ConvexClient` fills its 64-in-flight queue from 120 writes a second onward, while post-reply delivery stays flat.
- **Hosted Supabase (Free tier):** The Free tier's 100 events/s Realtime quota and shared pooler throttle delivery above 240 writes a second. See [Self-hosted leaderboard](#self-hosted-leaderboard) for Supabase Realtime with raised limits on `c3-standard-4`.

### New boards at 60 Hz

At 60 writes a second, each count shows how many of the 60 intervals brought a new board:

| System | Intervals with a new board/s | Each run |
| --- | ---: | ---: |
| Kyber (cloud VM, TLS) | **60.0** | 60.0, 60.0, 60.0, 60.0, 60.0 |
| Neon Realtime (4 CU, PG 18) | 59.8 | 60.0, 60.0, 59.8, 60.0, 59.3 |
| Convex Cloud (Production S16) | 53.9 | 54.3, 54.0, 54.3, 53.8, 53.3 |
| Hosted Supabase (Free tier) | 30.1 | 10.3, 47.3, 18.5, 38.5, 36.3 |
| Cloud Firestore (`us-east4`) | 29.9 | 32.0, 27.0, 32.8, 28.5, 29.3 |

The count measures arrivals in JavaScript, not frames a browser drew.

## Hosted 1,000-room join

All five targets rotated together across five rounds (500 warm author renames each), pausing 20 ms after all three affected rooms updated:

| System | Execution | Median (ms) | p95 (ms) | p99 (ms) | Run medians (ms) | Write reply (ms) | Reply to last room (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | Server SQL join (1,000 subs) | **2.17** | **3.24** | **3.65** | 2.92, 1.93, 2.95, 2.11, 2.94 | **1.49** | **0.61** |
| Neon Realtime (4 CU, PG 18) | Server SQL join (1,000 subs) | 11.36 | 53.16 | 56.89 | 10.76, 11.78, 11.72, 11.64, 10.66 | 4.02 | 7.58 |
| Cloud Firestore (`us-east4`) | Client-side join (1 author feed) | 30.13 | 42.78 | 85.22 | 27.13, 29.42, 29.58, 31.14, 30.59 | 19.37 | 9.07 |
| Convex Cloud (Production S16) | Server reactive query (1,000 subs) | 87.08 | 112.43 | 135.52 | 83.32, 84.09, 80.09, 95.95, 88.54 | 25.62 | 60.09 |
| Hosted Supabase (Free tier) | Client-side join (1 author feed) | 499.60 | 639.92 | 651.80 | 499.50, 499.29, 499.06, 499.84, 500.64 | 5.38 | 494.27 |

Cloud Firestore and Hosted Supabase lack server-side live joins. Both read fixed room membership once and update an in-memory join from one author feed. No system emitted extra snapshots, and 997 unaffected rooms stayed quiet on every rename.

## Multi-writer concurrency

One `ConvexClient` serializes mutations per session, and one Postgres connection commits one `fsync` at a time. To remove single-client queueing, this workload spreads writes across eight concurrent writers over three rotated rounds. Kyber and Neon open eight Postgres connections, Convex opens eight independent `ConvexClient` WebSockets, and Firestore sends parallel gRPC writes. Writes key by player ID so per-document order stays intact while reordered intermediate boards are verified in full.

### Hosted (8 concurrent writers)

Distinct verified boards received per second:

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **239.9** | **479.8** | **957.9** | **1,743.5** |
| Neon Realtime (4 CU, PG 18) | 239.2 | 470.3 | 464.5 | 338.5 |
| Cloud Firestore (`us-east4`) | 58.4 | 69.0 | 378.8 | 696.1 |
| Convex Cloud (Production S16) | 83.7 | 73.9 | 77.8 | 74.9 |

Median latency from send (ms, delivered boards only):

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **1.43** | **1.35** | **1.34** | **1.58** |
| Neon Realtime (4 CU, PG 18) | 7.37 | 7.47 | 7.93 | 7.92 |
| Cloud Firestore (`us-east4`) | 38.30 | 37.23 | 54.08 | 55.90 |
| Convex Cloud (Production S16) | 39.55 | 138.90 | 153.94 | 153.86 |

<details>
<summary>Full hosted 8-writer breakdown (writes sent, reply to board, and median gap)</summary>

| Scheduled/s | System | Writes sent | Correct boards/s | Median from send (ms) | Reply to board (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 240 | Kyber (cloud VM, TLS) | 100% | 239.9 | 1.43 | 0.11 | 4.17 |
| 240 | Neon Realtime (4 CU, PG 18) | 100% | 239.2 | 7.37 | 4.08 | 4.17 |
| 240 | Cloud Firestore (`us-east4`) | 100% | 58.4 | 38.30 | 19.91 | 15.36 |
| 240 | Convex Cloud (Production S16) | 100% | 83.7 | 39.55 | 11.93 | 10.95 |
| 480 | Kyber (cloud VM, TLS) | 100% | 479.8 | 1.35 | 0.08 | 2.08 |
| 480 | Neon Realtime (4 CU, PG 18) | 100% | 470.3 | 7.47 | 3.94 | 2.08 |
| 480 | Cloud Firestore (`us-east4`) | 100% | 69.0 | 37.23 | 19.64 | 10.40 |
| 480 | Convex Cloud (Production S16) | 78% | 73.9 | 138.90 | 13.13 | 17.21 |
| 960 | Kyber (cloud VM, TLS) | 100% | 957.9 | 1.34 | 0.10 | 1.04 |
| 960 | Neon Realtime (4 CU, PG 18) | 100% | 464.5 | 7.93 | 4.39 | 1.95 |
| 960 | Cloud Firestore (`us-east4`) | 90% | 378.8 | 54.08 | 15.40 | 0.30 |
| 960 | Convex Cloud (Production S16) | 41% | 77.8 | 153.94 | 13.39 | 17.72 |
| 1,920 | Kyber (cloud VM, TLS) | 100% | 1,743.5 | 1.58 | 0.13 | 0.53 |
| 1,920 | Neon Realtime (4 CU, PG 18) | 100% | 338.5 | 7.92 | 4.75 | 2.31 |
| 1,920 | Cloud Firestore (`us-east4`) | 57% | 696.1 | 55.90 | 15.97 | 0.23 |
| 1,920 | Convex Cloud (Production S16) | 20% | 74.9 | 153.86 | 12.91 | 17.60 |

</details>

Eight writers clear Convex Cloud's single-client stall, multiplying completed mutations fivefold and cutting queue latency sharply. On Kyber, Postgres group-commits WAL flushes across the eight connections and eliminates backpressure skips at the top rate.

### Self-hosted (8 concurrent writers)

Distinct verified boards received per second on one shared `c3-standard-4` VM:

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber | **239.8** | **479.7** | **952.2** | **936.9** |
| Convex | 46.6 | 48.0 | 44.9 | 46.0 |

Median latency from send (ms, delivered boards only):

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber | **1.01** | **0.93** | **0.84** | **1.00** |
| Convex | 294.96 | 292.98 | 316.83 | 315.27 |

<details>
<summary>Full self-hosted 8-writer breakdown (writes sent, reply to board, and median gap)</summary>

| Scheduled/s | System | Writes sent | Correct boards/s | Median from send (ms) | Reply to board (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 240 | Kyber | 100% | 239.8 | 1.01 | 0.21 | 4.17 |
| 240 | Convex | 82% | 46.6 | 294.96 | 25.91 | 26.67 |
| 480 | Kyber | 100% | 479.7 | 0.93 | 0.22 | 2.08 |
| 480 | Convex | 43% | 48.0 | 292.98 | 25.69 | 28.01 |
| 960 | Kyber | 100% | 952.2 | 0.84 | 0.19 | 1.04 |
| 960 | Convex | 19% | 44.9 | 316.83 | 27.77 | 29.42 |
| 1,920 | Kyber | 100% | 936.9 | 1.00 | 0.21 | 0.55 |
| 1,920 | Convex | 10% | 46.0 | 315.27 | 27.30 | 32.43 |

</details>

Self-hosted Convex doubles its SQLite commit throughput with eight clients while coalescing concurrent commits into fewer boards. On one shared four-vCPU VM, Kyber coalesces concurrent commits at the top rate while keeping millisecond latency.

## Delivery ceilings

Live queries coalesce intermediate states rather than dropping data, so every system converges to the exact final board. For workloads that need individual state transitions, these tables list the highest offered rate meeting **≥99%** (<1% coalesced or skipped), **≥95%**, and **≥50%** delivered. Values come from the uniform 60–1,920 writes/s sweeps (`maxPending = 64`).

### Hosted Northern Virginia ceilings

| System | ≥99% delivered | ≥95% delivered | ≥50% delivered |
| --- | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **960/s** | **1,920/s** | **> 1,920/s** |
| Neon Realtime (4 CU, PG 18) | 240/s | 480/s | 480/s |
| Convex Cloud (Production S16) | 60/s | 60/s | 120/s |
| Hosted Supabase (Free tier) | < 60/s | < 60/s | 120/s |
| Cloud Firestore (`us-east4`) | < 60/s | < 60/s | 60/s |

All four hosted competitors crossed each threshold with zero writer backpressure skips except Convex Cloud at 120 writes a second. Even with eight writers and zero skips at 240 writes a second, Convex Cloud delivered under half of offered transitions.

### Self-hosted ceilings

| System | ≥99% delivered | ≥95% delivered | ≥50% delivered |
| --- | ---: | ---: | ---: |
| Kyber | **480/s** | **960/s** | **> 1,920/s** |
| Convex | 60/s | 120/s | 120/s |
| Supabase Postgres Changes | < 60/s | < 60/s | 120/s |

### Kyber saturation ramp

Kyber stayed above 50% at 1,920 writes a second in both suites. A dedicated three-round ramp (`maxPending = 256`) pushed Kyber up to 7,680 writes a second on hosted TLS and self-hosted Docker:

| Deployment & writers | 480/s | 960/s | 1,440/s | 1,920/s | 2,880/s | 3,840/s | 5,760/s | 7,680/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Hosted TLS (1 writer) | — | **99.9%** | **99.9%** | **99.9%** | 72.0% | 55.1% | — | — |
| Hosted TLS (8 writers) | — | 96.1% | 93.6% | 87.6% | 37.7% | 20.2% | 11.5% | 6.9% |
| Self-hosted (1 writer) | **99.9%** | **100.0%** | **99.7%** | 90.2% | 61.7% | 44.7% | — | — |
| Self-hosted (8 writers) | **99.9%** | 93.3% | 90.6% | 46.2% | 23.3% | 19.6% | 9.7% | 7.2% |

<details>
<summary>Full Kyber saturation ramp details (writes sent, boards/s, and median latency)</summary>

| Deployment & writers | Offered/s | Writes sent | Delivered % | Correct boards/s | Median from send (ms) | Reply to board (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hosted TLS (1 writer) | 960 | 100% | 99.9% | 959.2 | 1.31 | 0.10 |
| Hosted TLS (1 writer) | 1,440 | 100% | 99.9% | 1,438.6 | 1.47 | 0.24 |
| Hosted TLS (1 writer) | 1,920 | 100% | 99.9% | 1,916.2 | 2.48 | 0.16 |
| Hosted TLS (1 writer) | 2,880 | 72% | 72.0% | 2,009.8 | 124.88 | 0.16 |
| Hosted TLS (1 writer) | 3,840 | 55% | 55.1% | 2,052.4 | 122.26 | 0.16 |
| Hosted TLS (8 writers) | 960 | 100% | 96.1% | 922.3 | 1.38 | 0.19 |
| Hosted TLS (8 writers) | 1,440 | 100% | 93.6% | 1,347.1 | 1.68 | 0.43 |
| Hosted TLS (8 writers) | 1,920 | 100% | 87.6% | 1,681.5 | 1.69 | 0.17 |
| Hosted TLS (8 writers) | 2,880 | 100% | 37.7% | 1,084.1 | 1.56 | 0.19 |
| Hosted TLS (8 writers) | 3,840 | 100% | 20.2% | 774.8 | 1.66 | 0.21 |
| Hosted TLS (8 writers) | 5,760 | 100% | 11.5% | 660.1 | 1.71 | 0.24 |
| Hosted TLS (8 writers) | 7,680 | 99% | 6.9% | 528.8 | 2.28 | 0.32 |
| Self-hosted (1 writer) | 480 | 100% | 99.9% | 479.7 | 0.92 | 0.19 |
| Self-hosted (1 writer) | 960 | 100% | 100.0% | 959.7 | 0.88 | 0.17 |
| Self-hosted (1 writer) | 1,440 | 100% | 99.7% | 1,434.2 | 1.41 | 0.16 |
| Self-hosted (1 writer) | 1,920 | 91% | 90.2% | 1,666.8 | 145.36 | 0.15 |
| Self-hosted (1 writer) | 2,880 | 62% | 61.7% | 1,709.5 | 147.32 | 0.14 |
| Self-hosted (1 writer) | 3,840 | 45% | 44.7% | 1,654.5 | 152.23 | 0.15 |
| Self-hosted (8 writers) | 480 | 100% | 99.9% | 479.4 | 0.96 | 0.20 |
| Self-hosted (8 writers) | 960 | 100% | 93.3% | 895.5 | 0.86 | 0.20 |
| Self-hosted (8 writers) | 1,440 | 100% | 90.6% | 1,303.8 | 0.87 | 0.19 |
| Self-hosted (8 writers) | 1,920 | 100% | 46.2% | 886.2 | 1.09 | 0.21 |
| Self-hosted (8 writers) | 2,880 | 100% | 23.3% | 669.4 | 1.15 | 0.22 |
| Self-hosted (8 writers) | 3,840 | 100% | 19.6% | 750.9 | 1.19 | 0.23 |
| Self-hosted (8 writers) | 5,760 | 100% | 9.7% | 557.8 | 1.36 | 0.29 |
| Self-hosted (8 writers) | 7,680 | 88% | 7.2% | 546.3 | 27.30 | 0.33 |

</details>

With one writer (`maxPending = 256`), Kyber stays above 99% until single-connection `fsync` saturates near 2,000 commits a second. With eight writers, Postgres group-commits nearly every write up to 7,680 a second. Kyber coalesces concurrent commits per rerun pass and holds low millisecond latency with zero errors.

## Wire bandwidth

Network traffic is independent of RTT and write durability. On a 5,000-player table, [leaderboard.mjs](../kybersql/bench/rooms/leaderboard.mjs) demotes the leader to zero points or renames the leader in place. It measures inbound bytes on the observer's Node sockets across three rotated rounds (75 writes per cell).

### Hosted (TLS)

| System | 20 rows (B/change) | 100 rows (B/change) | 1,000 rows demote (B/change) | 1,000 rows rename (B/change) | 1,000-row demote p50 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | 219.9 | 222.9 | **226.9** | **219.8** | **3.09** |
| Convex Cloud (Production S16) | **56.9** | **101.9** | 8,128.3 | 8,108.9 | 116.23 |
| Hosted Supabase (Free tier) | 1,246.4 | 4,013.0 | 36,568.0 | 36,483.5 | 505.98 |
| Neon Realtime (4 CU, PG 18) | 2,897.2 | 12,055.2 | 116,822.2 | 116,733.6 | 13.39 |
| Cloud Firestore (`us-east4`) | 4,246.5 | 20,091.1 | 198,733.5 | 277.8 | 169.18 |

### Self-hosted (plain TCP/WS)

| System | 20 rows (B/change) | 100 rows (B/change) | 1,000 rows demote (B/change) | 1,000 rows rename (B/change) | 1,000-row demote p50 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber | 188.9 | 191.9 | **195.9** | **188.8** | **3.34** |
| Convex | **56.8** | **102.3** | 8,129.3 | 8,107.6 | 50.12 |
| Supabase Postgres Changes | 1,224.4 | 3,983.0 | 36,422.4 | 36,335.1 | 491.82 |

- **Kyber:** Sends O(1) row diffs regardless of result size (plain Postgres protocol carries no wire compression; TLS adds 31 B of record framing).
- **Convex:** Resends the full JSON board on every update over WebSocket `permessage-deflate`. Smaller boards fit inside zlib's 32 KB sliding window, but a 1,000-row board (~45 KB uncompressed) outgrows the window and spikes sharply.
- **Cloud Firestore:** Sends a single-document delta on an in-place rename, but re-streams the full 1,000-document result on a `limit(1000)` rank shift.
- **Neon Realtime and Supabase:** Both transfer the full 1,000-row result on every demotion and rename (Neon via full `rows` replacement events, Supabase via SQL refetch).

## Unwatched-table Postgres overhead

To measure the tax of loading `kyber` on ordinary writes, [overhead.mjs](../kybersql/bench/rooms/overhead.mjs) updates an unrelated 1,000-row table across four Postgres 18.7 configurations. Each of three rotated rounds runs 200 isolated writes and 1,000 writes a second for four seconds on `c3-standard-4`:

| Configuration | Isolated p50 (ms) | Isolated p95 (ms) | Sustained writes/s | Sustained p50 (ms) | Spurious deliveries |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain Postgres (`wal_level = replica`) | 0.83 | 1.84 | 1,000.0 | 0.63 | — |
| Plain Postgres (`wal_level = logical`) | 0.86 | 1.97 | 1,000.0 | 0.62 | — |
| Kyber preloaded, 0 live queries | 0.83 | 1.87 | 1,000.0 | 0.65 | — |
| Kyber preloaded, 1,000 live room-join queries | 0.77 | 1.17 | 998.3 | 0.63 | 0 |

Preloading Kyber and holding 1,000 active live joins adds no measurable latency to unrelated writes and fires zero spurious deliveries.

## Postgres LISTEN/NOTIFY concurrency

Concurrent writers update disjoint rows across three rotated rounds on `c3-standard-4` (`fsync` and `synchronous_commit` enabled). Every setup runs in [notify-compare.mjs](../kybersql/bench/rooms/notify-compare.mjs) with zero application refetches:

- **Plain Postgres:** Stock Postgres (`wal_level = replica`) with no triggers or extension, matching primary write capacity when Kyber runs on a read replica.
- **Kyber:** Preloaded on the primary (`wal_level = logical`) while actively watching 1,000 live queries on the updated table, with zero triggers.
- **Bare `NOTIFY` trigger:** Stock Postgres (`wal_level = replica`) with a minimal `AFTER UPDATE` `pg_notify` trigger sending only `NEW.id::text`, no refetch, and one listener draining every event.

Median committed writes per second across three four-second rounds:

| Configuration | 1 writer | 8 writers | 32 writers | 64 writers |
| --- | ---: | ---: | ---: | ---: |
| Plain Postgres (`wal_level = replica`) | 1,741 | 6,346 | 25,543 | 34,396 |
| Kyber (1,000 live queries) | 1,505 | 6,701 | 18,039 | 20,775 |
| Bare `NOTIFY` trigger (no refetch) | 1,611 | 1,767 | 1,654 | 1,520 |

Median commit latency (ms):

| Configuration | 1 writer | 8 writers | 32 writers | 64 writers |
| --- | ---: | ---: | ---: | ---: |
| Plain Postgres (`wal_level = replica`) | 0.53 | 1.10 | 1.18 | 1.68 |
| Kyber (1,000 live queries) | 0.62 | 1.08 | 1.53 | 2.66 |
| Bare `NOTIFY` trigger (no refetch) | 0.56 | 4.28 | 19.08 | 35.78 |

<details>
<summary>Full LISTEN/NOTIFY breakdown (p95 commit latency and per-run writes/s)</summary>

| Writers | Configuration | Writes/s | Commit p50 (ms) | Commit p95 (ms) | Run writes/s |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Plain Postgres (`wal_level = replica`) | 1,741 | 0.53 | 0.89 | 1,741, 1,641, 1,759 |
| 1 | Kyber (1,000 live queries) | 1,505 | 0.62 | 0.94 | 1,308, 1,625, 1,505 |
| 1 | Bare `NOTIFY` trigger (no refetch) | 1,611 | 0.56 | 0.97 | 1,632, 1,462, 1,611 |
| 8 | Plain Postgres (`wal_level = replica`) | 6,346 | 1.10 | 2.31 | 7,571, 4,610, 6,346 |
| 8 | Kyber (1,000 live queries) | 6,701 | 1.08 | 2.00 | 6,058, 7,220, 6,701 |
| 8 | Bare `NOTIFY` trigger (no refetch) | 1,767 | 4.28 | 5.89 | 1,790, 1,691, 1,767 |
| 32 | Plain Postgres (`wal_level = replica`) | 25,543 | 1.18 | 1.92 | 25,543, 23,695, 26,351 |
| 32 | Kyber (1,000 live queries) | 18,039 | 1.53 | 3.13 | 18,039, 18,266, 17,985 |
| 32 | Bare `NOTIFY` trigger (no refetch) | 1,654 | 19.08 | 23.11 | 1,848, 1,126, 1,654 |
| 64 | Plain Postgres (`wal_level = replica`) | 34,396 | 1.68 | 3.04 | 32,765, 34,396, 35,980 |
| 64 | Kyber (1,000 live queries) | 20,775 | 2.66 | 6.32 | 20,879, 20,775, 20,395 |
| 64 | Bare `NOTIFY` trigger (no refetch) | 1,520 | 35.78 | 53.76 | 1,520, 1,419, 1,761 |

</details>

- **Commit serialization:** During commit, `PreCommit_Notify()` takes a cluster-wide exclusive lock so notifications stay in commit order. Holding that lock across WAL `fsync` defeats Postgres group commit.
- **Off the commit path:** Kyber decodes committed WAL asynchronously, preserving group commit while 1,000 live queries deliver updates. Kyber also runs on Postgres 16+ read replicas, whereas Postgres refuses `LISTEN` during recovery.

## Reproduction

Verify every table cell in this file offline against the committed raw archives with Node 24 or later and zero dependencies:

```sh
node benchmarks/verify.mjs
```

Inspect individual archives directly:

```sh
gzip -dc benchmarks/data/leaderboard-self-hosted.jsonl.gz | node kybersql/bench/rooms/speed-summary.mjs
gzip -dc benchmarks/data/rooms-self-hosted.jsonl.gz | node kybersql/bench/rooms/summary.mjs
gzip -dc benchmarks/data/wire-self-hosted.jsonl.gz | node kybersql/bench/rooms/wire-summary.mjs
gzip -dc benchmarks/data/notify-self-hosted.jsonl.gz | node kybersql/bench/rooms/notify-summary.mjs
gzip -dc benchmarks/data/leaderboard-hosted.jsonl.gz | node kybersql/bench/rooms/speed-summary.mjs
gzip -dc benchmarks/data/rooms-hosted.jsonl.gz | node kybersql/bench/rooms/summary.mjs
gzip -dc benchmarks/data/wire-hosted.jsonl.gz | node kybersql/bench/rooms/wire-summary.mjs
```

Re-run the isolated self-hosted suite on any Linux machine with Docker:

```sh
./benchmarks/run-self-hosted.sh ./bench-out
```

Re-run the hosted suite from a cloud VM after setting target environment variables:

```sh
./benchmarks/run-hosted.sh ./bench-hosted-out
```

See [kybersql/bench/rooms](../kybersql/bench/rooms/README.md) for individual workload scripts and adapter setup.

### Self-hosted environment

- **Machine:** Dedicated GCP `c3-standard-4` VM (`us-east4-a`), 4 Intel Xeon Platinum 8481C vCPUs, 15 GiB RAM, Ubuntu 24.04 (Linux 7.0.0-1021-gcp). Node 26.15.0 ran on the same Docker bridge network. Only one database service ran during each trial, and every service started from a fresh storage snapshot.
- **Postgres (Kyber):** 18.7 with Kyber from [`475191d3`](https://github.com/reylosql/kyber/commit/475191d3766996373b793ea74e2102f6bb97267c) preloaded over logged tables. Postgres `SHOW` verified `kyber.read_ahead`, `wal_level = logical`, `fsync`, and `synchronous_commit` ([env.json](./data/env.json)).
- **Convex:** JS 1.51.2, self-hosted SQLite backend (`ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7`). Post-deploy `/convex/data` was snapshotted once and restored clean before every trial.
- **Supabase Postgres Changes:** Realtime `v2.143.4` (`public.ecr.aws/supabase/realtime@sha256:35e99d3f1cbba5aa5585e8ac3cf70ecc54909ee4aee0626effed93c60fb41439`) and JS 2.119.0 on plain Postgres 18.7 with `wal2json` (no Kyber loaded). Public channels, no RLS, tenant limits raised to 10,000 events/s and 10 MB/s, default 100 ms `poll_interval_ms`, and direct prepared Postgres TCP refetches.

### Hosted environment

- **Client machine:** Dedicated GCP `c3-standard-4` VM (`us-east4-a`), 4 Intel Xeon Platinum 8481C vCPUs, 15 GiB RAM, Ubuntu 24.04 (Linux 7.0.0-1021-gcp), Node 26.15.0.
- **Kyber (cloud VM, TLS):** Dedicated GCP `c3-standard-4` VM in `us-east4-b` running Postgres 18.7 with Kyber [`475191d3`](https://github.com/reylosql/kyber/commit/475191d3766996373b793ea74e2102f6bb97267c) preloaded (`kyber.read_ahead`, `fsync`, and `synchronous_commit` on). Traffic crossed zones over private VPC TLS (`sslmode=verify-full`).
- **Neon Realtime:** Hosted beta in AWS `us-east-1`, Postgres 18.7 on a dedicated 4-CU compute endpoint (4 vCPUs, 16 GiB RAM), `@neon/realtime` 0.2.3. Connected via direct non-pooler Postgres (`pooled=false`, `sslmode=require` terminated at the Neon proxy) using the exact same SQL queries as Kyber.
- **Cloud Firestore:** Standard edition (Native mode) in GCP `us-east4` on the Firebase Blaze plan, `@google-cloud/firestore` 9.4.1 over gRPC/TLS. Separate `Firestore` client instances handled writes and listeners.
- **Convex Cloud:** Production deployment in `US East (N. Virginia)`, class S16, JS 1.51.2 over WSS. Separate `ConvexClient` WebSocket connections handled mutations and queries.
- **Hosted Supabase:** Free-tier project in AWS `us-east-1`, Postgres 17.12, Realtime `2.190.13` (100 events/s and 100 KB/s limits), JS 2.119.0. Postgres traffic used the IPv4 Supavisor session pooler on port 5432 (`sslmode=require`). Auto-enabled RLS was disabled on temporary tables to match other backends, and an anchor table kept the `wal2json` slot active during the run.

Before each hosted sweep, 50 TCP probes measured baseline round-trip times ([env-hosted.json](./data/env-hosted.json)):

| Endpoint | Region | 5-way sweep median / p95 (ms) | 8-writer sweep median / p95 (ms) |
| --- | --- | ---: | ---: |
| Kyber VM (Postgres TLS) | GCP `us-east4-b` | 0.79 / 0.97 | 0.78 / 0.93 |
| Cloud Firestore (gRPC/TLS) | GCP `us-east4` | 1.17 / 1.60 | 0.99 / 1.34 |
| Convex Cloud (WSS) | AWS `us-east-1` | 2.37 / 2.98 | 2.32 / 3.02 |
| Supabase Realtime (WSS) | AWS `us-east-1` | 2.88 / 3.38 | — |
| Neon Realtime (WSS) | AWS `us-east-1` | 3.24 / 4.15 | 3.31 / 4.18 |
| Supabase Postgres (session pooler) | AWS `us-east-1` | 4.28 / 5.02 | — |
| Neon Postgres (direct) | AWS `us-east-1` | 5.19 / 6.74 | 4.78 / 6.99 |

### Trial design

- **Setup:** Leaderboard runs verify the initial board and run eight warmups. Rooms runs verify all 1,000 rooms, run one unseen rename, and run five warmups. Wire runs run five warmups before reading socket byte counters. Both clients share one monotonic clock; timers exclude setup, optimistic updates, and rendering.
- **Order:** Five rotated rounds per system for leaderboard and rooms (100 isolated writes, four seconds per rate, 100 warm renames). Wire bandwidth (25 writes per cell), eight-writer concurrency, unwatched-table overhead, `LISTEN`/`NOTIFY` concurrency, and saturation ramps ran three rotated rounds each.
- **Skipped writes:** The writer skips a slot when `maxPending` writes await replies (`64` in head-to-head sweeps, `256` in saturation ramps) or it falls behind. Skipped writes count as offered, not sent.
- **Calculations:** Percentiles are nearest-rank over pooled samples. Boards per second divide distinct verified boards received by elapsed time until every reply and the final board arrive (floor of four seconds).
- **Not measured:** Multiple concurrent readers, initial cold sync, browser rendering, or cross-region replication.
