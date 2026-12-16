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

- **Real queries, not row pushes.** Demotions force the backend to pull the eleventh-place player back onto the board. Kyber, Convex, Neon Realtime, and Cloud Firestore keep the query result current on the server. Supabase Postgres Changes streams changed rows without triggers, and self-hosted tables also include Supabase Broadcast (a database trigger calling `realtime.send` paired with hand-written client-side top-K patching and an in-memory room join) for reference. Local-first sync engines (Electric, Zero) are excluded as a separate category.
- **Isolated environments and fresh storage.** Self-hosted trials use two dedicated `c3-standard-4` Linux VMs over private VPC (one client VM and one database VM, `0.79 ms` median TCP RTT) so no database shares CPU with the benchmark client or another engine. Only one database service runs per trial, and every service starts from a fresh storage snapshot, including self-hosted Convex. Hosted runs execute from the same Northern Virginia client VM over TLS and stay in separate tables.
- **Explicit clocks, durability, and RTT.** Separate writer and reader clients share one monotonic clock. Every table separates `Write reply` from `Reply to board` so single-AZ `fsync` commits stay distinct from multi-AZ managed quorums. Hosted tables show baseline TCP round-trip times beside the numbers.
- **Full verification.** Every delivered result is checked in full (every row, value, and order) before stopping the clock. Cold startup is kept out of cross-system tables because subscription concurrency differs across clients.
- **Rotated rounds and offline audit.** System order and rate order rotate together across every round. Every table cell can be verified offline with zero dependencies by running `node benchmarks/verify.mjs`.

Self-hosted and hosted numbers never share a table. Self-hosted sweeps cover the four configurations that run locally (`Kyber`, `Convex`, `Supabase Postgres Changes`, and `Supabase Broadcast`); hosted sweeps cover `Kyber`, `Neon Realtime`, `Cloud Firestore`, `Convex Cloud`, and `Hosted Supabase`.

## Self-hosted leaderboard

Kyber and self-hosted Convex keep the top 10 current on the server over matching indexes. Supabase Postgres Changes subscribes without triggers and refetches over direct prepared Postgres TCP (at most one refetch in flight). Supabase Broadcast fires an `AFTER UPDATE` trigger (`realtime.send`) with the changed row and transaction ID; the client patches promotions locally in JavaScript and runs a coalesced `pg_current_snapshot()` `LIMIT 10` query on demotions.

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

| System | Median (ms) | p95 (ms) | Write reply (ms) | Reply to board (ms) |
| --- | ---: | ---: | ---: | ---: |
| Kyber | **1.78** | **2.77** | **1.51** | **0.23** |
| Convex | 12.29 | 15.26 | 9.61 | 2.59 |
| Supabase Postgres Changes | 491.92 | 493.87 | 1.78 | 490.12 |
| Supabase Broadcast | 2.40 | 3.71 | 1.60 | 0.47 |

Each system ran 500 writes across five rotated rounds (100 per round) from the dedicated client VM to the dedicated database VM. Restoring a fresh SQLite snapshot before each Convex trial keeps its p95 consistent across all five rounds. Realtime's default 100 ms `wal2json` poller backs off 5× when idle, placing isolated Postgres Changes writes near half a second, while Broadcast avoids polling but still pays a second round trip to Postgres on every demotion.

### Writes on a schedule

The writer schedules writes for four seconds per rate across five rotated rounds without waiting for the reader. Newer boards can supersede unseen ones, so the first table shows the percentage of offered writes delivered as distinct verified boards:

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber | **100.0%** | **100.0%** | **100.0%** | **100.0%** | **99.9%** | **91.5%** |
| Convex | **100.0%** | **100.0%** | 52.7% | 26.6% | 13.3% | 6.7% |
| Supabase Postgres Changes | 4.8% | 49.9% | 45.0% | 23.5% | 9.4% | 3.2% |
| Supabase Broadcast | **100.0%** | **100.0%** | **100.0%** | 99.8% | 96.4% | 54.9% |

Median latency from sending the write to receiving the verified board (ms, delivered boards only):

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber | **1.60** | **1.46** | **1.39** | **1.35** | **1.31** | 32.34 |
| Convex | 11.87 | 145.31 | 569.86 | 569.49 | 571.58 | 565.92 |
| Supabase Postgres Changes | 6.70 | 5.87 | 3.13 | 2.11 | 1.74 | **31.66** |
| Supabase Broadcast | 1.89 | 1.91 | 1.73 | 1.69 | 1.58 | 40.85 |

<details>
<summary>Full self-hosted scheduled breakdown (writes sent, updates/s, post-commit lag, and median gap)</summary>

| Scheduled/s | System | Writes sent | Updates/s | Median from send (ms) | Reply to result (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 60 | Kyber | 100% | 60.0 | 1.60 | 0.17 | 16.68 |
| 60 | Convex | 100% | 60.0 | 11.87 | 2.64 | 16.65 |
| 60 | Supabase Postgres Changes | 100% | 2.8 | 6.70 | 5.07 | 528.59 |
| 60 | Supabase Broadcast | 100% | 60.0 | 1.89 | 0.37 | 16.73 |
| 120 | Kyber | 100% | 120.0 | 1.46 | 0.15 | 8.34 |
| 120 | Convex | 100% | 111.6 | 145.31 | 3.31 | 8.64 |
| 120 | Supabase Postgres Changes | 100% | 58.5 | 5.87 | 4.43 | 9.24 |
| 120 | Supabase Broadcast | 100% | 120.0 | 1.91 | 0.35 | 8.35 |
| 240 | Kyber | 100% | 239.9 | 1.39 | 0.12 | 4.17 |
| 240 | Convex | 53% | 110.8 | 569.86 | 3.31 | 8.73 |
| 240 | Supabase Postgres Changes | 100% | 107.9 | 3.13 | 1.81 | 8.96 |
| 240 | Supabase Broadcast | 100% | 240.0 | 1.73 | 0.31 | 4.16 |
| 480 | Kyber | 100% | 479.8 | 1.35 | 0.10 | 2.08 |
| 480 | Convex | 27% | 112.1 | 569.49 | 3.27 | 8.62 |
| 480 | Supabase Postgres Changes | 100% | 112.5 | 2.11 | 0.79 | 9.22 |
| 480 | Supabase Broadcast | 100% | 478.9 | 1.69 | 0.30 | 2.09 |
| 960 | Kyber | 100% | 959.3 | 1.31 | 0.13 | 1.04 |
| 960 | Convex | 13% | 111.3 | 571.58 | 3.30 | 8.66 |
| 960 | Supabase Postgres Changes | 100% | 89.7 | 1.74 | 0.46 | 12.31 |
| 960 | Supabase Broadcast | 100% | 925.1 | 1.58 | 0.26 | 1.06 |
| 1,920 | Kyber | 92% | 1,746.9 | 32.34 | 0.16 | 0.56 |
| 1,920 | Convex | 7% | 112.4 | 565.92 | 3.28 | 8.61 |
| 1,920 | Supabase Postgres Changes | 97% | 60.5 | 31.66 | 0.33 | 0.75 |
| 1,920 | Supabase Broadcast | 80% | 1,042.9 | 40.85 | 0.26 | 1.03 |

</details>

- **Kyber:** Sustains 99.9% delivery through 960 writes a second and reaches 1,746.9 updates a second at 1,920 writes a second before single-writer `fsync` fills the 64-write queue. Post-commit delivery stays under 0.2 ms.
- **Convex:** One `ConvexClient` executes mutations in FIFO order and fills the 64-in-flight cap from 240 writes a second onward. Post-reply delivery stays flat (see [Multi-writer concurrency](#multi-writer-concurrency) for eight writers).
- **Supabase Postgres Changes:** At 60 writes a second, Realtime's follow-up poll lands between writes, sees zero rows, and sleeps half a second. Delivered-only latency looks low because each wake catches only the newest write while skipping the rest (see `Median gap`).
- **Supabase Broadcast:** Patches two of every three writes locally in JavaScript with zero SQL queries, but its `realtime.send` trigger overhead on writes and its second-hop snapshot refetch on demotions cap delivery at 1,042.9 updates a second at the top rate.

### 60 Hz delivery

At 60 writes a second, one write is due every 1/60 second. Each row shows the share of 60 Hz intervals that received a fresh update:

| System | 60 Hz intervals hit | Updates/s |
| --- | ---: | ---: |
| Kyber | **100.0%** | **60.0** |
| Convex | 98.3% | 59.0 |
| Supabase Postgres Changes | 4.1% | 2.5 |
| Supabase Broadcast | **100.0%** | **60.0** |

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

Supabase Postgres Changes and Supabase Broadcast both stream `author` updates into an in-memory room index in [postgres.mjs](../kybersql/bench/rooms/postgres.mjs).

### Warm renames

After initial results and five warmups, the writer renames 100 authors per run across five rotated rounds (500 total). It pauses 20 ms after all three affected rooms update:

| System | Execution | Median (ms) | p95 (ms) | p99 (ms) | Write reply (ms) | Reply to last room (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Kyber | Server SQL join (1,000 subs) | 2.01 | 2.41 | 3.06 | **1.43** | 0.58 |
| Convex | Server reactive query (1,000 subs) | 26.39 | 29.70 | 32.69 | 9.62 | 16.70 |
| Supabase Postgres Changes | Client-side join (1 author feed) | 491.74 | 492.77 | 497.41 | 1.88 | 489.84 |
| Supabase Broadcast | Trigger + client-side join (1 author feed) | **1.92** | **2.36** | **3.00** | 1.58 | **0.34** |

Broadcast pushes the changed author row without executing a join on the server, edging Kyber by 0.09 ms when the client maintains the room join in memory. No system emitted extra snapshots, and 997 unaffected rooms stayed quiet on every rename. Initial load times are omitted because subscription setup concurrency differs across clients.

## Hosted leaderboard

All five Northern Virginia targets rotated together across five rounds from one GCP client VM (`us-east4-a`) over TLS. Kyber runs on a self-managed Postgres VM in GCP `us-east4-b`, matching Cloud Firestore's `us-east4` region. Neon Realtime (direct non-pooler Postgres 18), Convex Cloud, and Hosted Supabase run in AWS `us-east-1`.

Two architectural differences affect `Write reply` and total latency:

- **Cross-cloud peering:** GCP-to-GCP round-trip times stay near 1 ms, whereas GCP-to-AWS peering adds 1.5 to 4 ms.
- **Single-AZ vs. multi-AZ durability:** Kyber commits to a single-AZ disk (`fsync = on`, `synchronous_commit = on`). Neon (Safekeepers), Cloud Firestore, and Convex Cloud commit across multiple zones before acknowledging. The `Reply to board` column isolates live-query delivery after commit.

### One write at a time

Each system ran 500 isolated writes across five rotated rounds over TLS:

| System | TCP RTT (ms) | Median (ms) | p95 (ms) | Write reply (ms) | Reply to board (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | 0.79 | **1.90** | **3.11** | **1.62** | **0.24** |
| Neon Realtime (4 CU, PG 18) | 3.24 | 8.47 | 9.96 | 3.48 | 4.89 |
| Cloud Firestore (`us-east4`) | 1.17 | 33.44 | 69.18 | 19.89 | 12.04 |
| Convex Cloud (Production S16) | 2.37 | 33.64 | 47.60 | 23.61 | 9.75 |
| Hosted Supabase (Free tier) | 2.88 | 499.64 | 504.62 | 5.80 | 493.77 |

Neon Realtime ran the exact same SQL query as Kyber over a direct non-pooler Postgres connection (`pooled=false`). Cloud Firestore queried a single-field descending index on `score` without a composite league filter. The `TCP RTT` column lists each realtime endpoint; Postgres write RTTs for Neon and Supabase appear in [Hosted environment](#hosted-environment).

### Writes on a schedule

Percentage of offered writes delivered as distinct verified boards across five rotated rounds (four seconds per rate):

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **100.0%** | **100.0%** | **100.0%** | **99.9%** | **100.0%** | **97.9%** |
| Neon Realtime (4 CU, PG 18) | 100.0% | 100.0% | 99.9% | 98.6% | 48.6% | 15.8% |
| Cloud Firestore (`us-east4`) | 81.3% | 43.4% | 27.9% | 14.9% | 37.2% | 36.0% |
| Convex Cloud (Production S16) | 99.7% | 63.5% | 28.6% | 14.6% | 7.5% | 3.8% |
| Hosted Supabase (Free tier) | 56.7% | 60.2% | 35.8% | 11.9% | 1.7% | 0.9% |

Median latency from sending the write to receiving the verified board (ms, delivered boards only):

| System | 60/s | 120/s | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **1.59** | **1.61** | **1.41** | **1.35** | **1.29** | **5.66** |
| Neon Realtime (4 CU, PG 18) | 8.03 | 7.59 | 7.40 | 7.31 | 7.77 | 35.02 |
| Cloud Firestore (`us-east4`) | 38.41 | 38.52 | 34.04 | 37.33 | 57.19 | 59.01 |
| Convex Cloud (Production S16) | 78.58 | 1,016.28 | 1,076.77 | 1,069.57 | 1,053.73 | 1,070.44 |
| Hosted Supabase (Free tier) | 12.42 | 8.39 | 7.19 | 6.21 | 69.39 | 70.33 |

<details>
<summary>Full hosted scheduled breakdown (writes sent, updates/s, post-commit lag, and median gap)</summary>

| Scheduled/s | System | Writes sent | Updates/s | Median from send (ms) | Reply to result (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 60 | Kyber (cloud VM, TLS) | 100% | 60.0 | 1.59 | 0.18 | 16.70 |
| 60 | Neon Realtime (4 CU, PG 18) | 100% | 60.0 | 8.03 | 4.70 | 16.67 |
| 60 | Cloud Firestore (`us-east4`) | 100% | 48.5 | 38.41 | 18.72 | 11.27 |
| 60 | Convex Cloud (Production S16) | 100% | 58.6 | 78.58 | 9.43 | 16.05 |
| 60 | Hosted Supabase (Free tier) | 100% | 33.2 | 12.42 | 6.74 | 20.45 |
| 120 | Kyber (cloud VM, TLS) | 100% | 120.0 | 1.61 | 0.20 | 8.32 |
| 120 | Neon Realtime (4 CU, PG 18) | 100% | 120.0 | 7.59 | 4.38 | 8.33 |
| 120 | Cloud Firestore (`us-east4`) | 100% | 51.6 | 38.52 | 20.63 | 21.04 |
| 120 | Convex Cloud (Production S16) | 64% | 59.1 | 1,016.28 | 9.55 | 16.04 |
| 120 | Hosted Supabase (Free tier) | 100% | 72.1 | 8.39 | 3.10 | 12.78 |
| 240 | Kyber (cloud VM, TLS) | 100% | 239.9 | 1.41 | 0.14 | 4.17 |
| 240 | Neon Realtime (4 CU, PG 18) | 100% | 239.6 | 7.40 | 4.29 | 4.15 |
| 240 | Cloud Firestore (`us-east4`) | 100% | 66.1 | 34.04 | 19.04 | 12.24 |
| 240 | Convex Cloud (Production S16) | 29% | 46.7 | 1,076.77 | 9.60 | 16.43 |
| 240 | Hosted Supabase (Free tier) | 100% | 85.7 | 7.19 | 1.65 | 10.49 |
| 480 | Kyber (cloud VM, TLS) | 100% | 479.6 | 1.35 | 0.13 | 2.08 |
| 480 | Neon Realtime (4 CU, PG 18) | 100% | 472.0 | 7.31 | 4.28 | 2.08 |
| 480 | Cloud Firestore (`us-east4`) | 100% | 70.3 | 37.33 | 19.11 | 11.16 |
| 480 | Convex Cloud (Production S16) | 15% | 54.0 | 1,069.57 | 9.62 | 16.43 |
| 480 | Hosted Supabase (Free tier) | 100% | 56.8 | 6.21 | 0.84 | 5.17 |
| 960 | Kyber (cloud VM, TLS) | 100% | 959.9 | 1.29 | 0.11 | 1.04 |
| 960 | Neon Realtime (4 CU, PG 18) | 100% | 465.7 | 7.77 | 4.70 | 1.76 |
| 960 | Cloud Firestore (`us-east4`) | 90% | 349.0 | 57.19 | 15.71 | 0.12 |
| 960 | Convex Cloud (Production S16) | 7% | 55.3 | 1,053.73 | 9.58 | 16.17 |
| 960 | Hosted Supabase (Free tier) | 96% | 16.0 | 69.39 | 0.62 | 5.82 |
| 1,920 | Kyber (cloud VM, TLS) | 98% | 1,873.5 | 5.66 | 0.10 | 0.52 |
| 1,920 | Neon Realtime (4 CU, PG 18) | 97% | 301.2 | 35.02 | 5.00 | 2.42 |
| 1,920 | Cloud Firestore (`us-east4`) | 55% | 672.3 | 59.01 | 16.31 | 0.09 |
| 1,920 | Convex Cloud (Production S16) | 4% | 58.5 | 1,070.44 | 9.44 | 15.98 |
| 1,920 | Hosted Supabase (Free tier) | 48% | 17.0 | 70.33 | 0.55 | 5.56 |

</details>

- **Kyber (cloud VM, TLS):** Dedicated DB CPU and listener read-ahead keep pace through the top rate while post-commit delivery stays near 0.1 ms.
- **Neon Realtime (4 CU, PG 18):** Keeps pace through 480 writes a second before its realtime layer coalesces faster streams. Its direct Postgres writer still accepts nearly every write at the top rate.
- **Cloud Firestore (`us-east4`):** Sends parallel gRPC writes across documents (chained per document in `race.mjs` and verified for out-of-order intermediate boards). Snapshots coalesce through 480 writes a second before streaming faster bursts above 960 writes a second.
- **Convex Cloud (Production S16):** One WebSocket `ConvexClient` fills its 64-in-flight queue from 120 writes a second onward, while post-reply delivery stays flat.
- **Hosted Supabase (Free tier):** The Free tier's 100 events/s Realtime quota and shared pooler throttle delivery above 240 writes a second. See [Self-hosted leaderboard](#self-hosted-leaderboard) for Supabase Realtime with raised limits on `c3-standard-4`.

### 60 Hz delivery

At 60 writes a second, each row shows the share of 60 Hz intervals that received a fresh update:

| System | 60 Hz intervals hit | Updates/s |
| --- | ---: | ---: |
| Kyber (cloud VM, TLS) | **100.0%** | **60.0** |
| Neon Realtime (4 CU, PG 18) | 99.7% | 59.8 |
| Cloud Firestore (`us-east4`) | 49.8% | 29.9 |
| Convex Cloud (Production S16) | 89.8% | 53.9 |
| Hosted Supabase (Free tier) | 50.3% | 30.1 |

The count measures arrivals in JavaScript, not frames a browser drew.

## Hosted 1,000-room join

All five targets rotated together across five rounds (500 warm author renames each), pausing 20 ms after all three affected rooms updated:

| System | Execution | Median (ms) | p95 (ms) | p99 (ms) | Write reply (ms) | Reply to last room (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | Server SQL join (1,000 subs) | **2.17** | **3.24** | **3.65** | **1.49** | **0.61** |
| Neon Realtime (4 CU, PG 18) | Server SQL join (1,000 subs) | 11.36 | 53.16 | 56.89 | 4.02 | 7.58 |
| Cloud Firestore (`us-east4`) | Client-side join (1 author feed) | 30.13 | 42.78 | 85.22 | 19.37 | 9.07 |
| Convex Cloud (Production S16) | Server reactive query (1,000 subs) | 87.08 | 112.43 | 135.52 | 25.62 | 60.09 |
| Hosted Supabase (Free tier) | Client-side join (1 author feed) | 499.60 | 639.92 | 651.80 | 5.38 | 494.27 |

Cloud Firestore and Hosted Supabase lack server-side live joins. Both read fixed room membership once and update an in-memory join from one author feed. No system emitted extra snapshots, and 997 unaffected rooms stayed quiet on every rename.

## Multi-writer concurrency

One `ConvexClient` serializes mutations per session, and one Postgres connection commits one `fsync` at a time. To remove single-client queueing, this workload spreads writes across eight concurrent writers over three rotated rounds. Kyber, Neon, and Supabase open eight Postgres connections, Convex opens eight independent `ConvexClient` WebSockets, and Firestore sends parallel gRPC writes. Writes key by player ID so per-document order stays intact while reordered intermediate results are verified in full.

### Hosted (8 concurrent writers)

Percentage of offered writes delivered as distinct verified updates:

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **99.9%** | **99.8%** | **99.2%** | **86.8%** |
| Neon Realtime (4 CU, PG 18) | 99.9% | 98.8% | 47.1% | 17.0% |
| Cloud Firestore (`us-east4`) | 27.5% | 15.8% | 26.1% | 45.0% |
| Convex Cloud (Production S16) | 33.0% | 13.7% | 5.4% | 3.8% |
| Hosted Supabase (Free tier) | 16.2% | 7.8% | 1.5% | 0.8% |

Median latency from send (ms, delivered updates only):

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **1.47** | **1.42** | **1.38** | **1.75** |
| Neon Realtime (4 CU, PG 18) | 6.40 | 6.24 | 7.06 | 7.19 |
| Cloud Firestore (`us-east4`) | 36.83 | 36.18 | 37.28 | 52.19 |
| Convex Cloud (Production S16) | 42.33 | 209.32 | 245.35 | 153.32 |
| Hosted Supabase (Free tier) | 8.55 | 6.79 | 6.80 | 6.53 |

<details>
<summary>Full hosted 8-writer breakdown (writes sent, updates/s, post-commit lag, and median gap)</summary>

| Scheduled/s | System | Writes sent | Updates/s | Median from send (ms) | Reply to result (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 240 | Kyber (cloud VM, TLS) | 100% | 239.8 | 1.47 | 0.16 | 4.17 |
| 240 | Neon Realtime (4 CU, PG 18) | 100% | 239.6 | 6.40 | 2.75 | 4.14 |
| 240 | Cloud Firestore (`us-east4`) | 100% | 65.2 | 36.83 | 19.95 | 11.18 |
| 240 | Convex Cloud (Production S16) | 96% | 76.8 | 42.33 | 13.23 | 10.33 |
| 240 | Hosted Supabase (Free tier) | 100% | 38.5 | 8.55 | 2.93 | 5.05 |
| 480 | Kyber (cloud VM, TLS) | 100% | 479.2 | 1.42 | 0.16 | 2.08 |
| 480 | Neon Realtime (4 CU, PG 18) | 100% | 469.7 | 6.24 | 2.72 | 2.08 |
| 480 | Cloud Firestore (`us-east4`) | 100% | 74.6 | 36.18 | 19.82 | 9.76 |
| 480 | Convex Cloud (Production S16) | 53% | 60.1 | 209.32 | 15.68 | 11.77 |
| 480 | Hosted Supabase (Free tier) | 100% | 37.3 | 6.79 | 1.47 | 5.72 |
| 960 | Kyber (cloud VM, TLS) | 100% | 952.5 | 1.38 | 0.14 | 1.03 |
| 960 | Neon Realtime (4 CU, PG 18) | 100% | 448.3 | 7.06 | 3.58 | 1.83 |
| 960 | Cloud Firestore (`us-east4`) | 99% | 247.4 | 37.28 | 18.12 | 0.30 |
| 960 | Convex Cloud (Production S16) | 22% | 45.9 | 245.35 | 16.90 | 14.13 |
| 960 | Hosted Supabase (Free tier) | 100% | 14.5 | 6.80 | 0.95 | 5.15 |
| 1,920 | Kyber (cloud VM, TLS) | 100% | 1,666.7 | 1.75 | 0.21 | 0.65 |
| 1,920 | Neon Realtime (4 CU, PG 18) | 100% | 325.6 | 7.19 | 3.82 | 2.18 |
| 1,920 | Cloud Firestore (`us-east4`) | 69% | 842.0 | 52.19 | 16.37 | 0.20 |
| 1,920 | Convex Cloud (Production S16) | 16% | 66.2 | 153.32 | 14.14 | 11.28 |
| 1,920 | Hosted Supabase (Free tier) | 100% | 15.2 | 6.53 | 0.81 | 5.55 |

</details>

Eight writers clear Convex Cloud's single-client stall and eliminate backpressure skips on Kyber, Neon, and Hosted Supabase across all four rates. Hosted Supabase's Free-tier Realtime quota still caps delivered updates below 40 a second while its Postgres writer accepts every commit.

### Self-hosted (8 concurrent writers)

Percentage of offered writes delivered as distinct verified updates with each database alone on its own dedicated `c3-standard-4` VM:

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber | **100.0%** | 99.4% | **98.2%** | **87.9%** |
| Convex | 21.6% | 11.2% | 5.2% | 2.8% |
| Supabase Postgres Changes | 78.5% | 38.9% | 11.7% | 3.1% |
| Supabase Broadcast | **100.0%** | **99.7%** | 94.8% | 60.3% |

Median latency from send (ms, delivered updates only):

| System | 240/s | 480/s | 960/s | 1,920/s |
| --- | ---: | ---: | ---: | ---: |
| Kyber | **1.43** | **1.40** | **1.35** | **1.76** |
| Convex | 233.18 | 282.61 | 304.81 | 291.44 |
| Supabase Postgres Changes | 5.10 | 4.26 | 2.22 | 1.98 |
| Supabase Broadcast | 1.78 | 1.66 | 1.62 | 1.86 |

<details>
<summary>Full self-hosted 8-writer breakdown (writes sent, updates/s, post-commit lag, and median gap)</summary>

| Scheduled/s | System | Writes sent | Updates/s | Median from send (ms) | Reply to result (ms) | Median gap (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 240 | Kyber | 100% | 239.9 | 1.43 | 0.15 | 4.17 |
| 240 | Convex | 84% | 47.4 | 233.18 | 26.28 | 20.29 |
| 240 | Supabase Postgres Changes | 100% | 188.3 | 5.10 | 3.68 | 6.54 |
| 240 | Supabase Broadcast | 100% | 240.0 | 1.78 | 0.30 | 4.16 |
| 480 | Kyber | 100% | 477.3 | 1.40 | 0.14 | 2.08 |
| 480 | Convex | 45% | 49.1 | 282.61 | 25.19 | 19.36 |
| 480 | Supabase Postgres Changes | 100% | 186.4 | 4.26 | 2.90 | 0.97 |
| 480 | Supabase Broadcast | 100% | 478.4 | 1.66 | 0.29 | 2.08 |
| 960 | Kyber | 100% | 942.7 | 1.35 | 0.13 | 1.04 |
| 960 | Convex | 21% | 45.6 | 304.81 | 26.30 | 19.69 |
| 960 | Supabase Postgres Changes | 100% | 112.1 | 2.22 | 0.93 | 0.89 |
| 960 | Supabase Broadcast | 100% | 910.1 | 1.62 | 0.27 | 1.06 |
| 1,920 | Kyber | 100% | 1,687.4 | 1.76 | 0.21 | 0.65 |
| 1,920 | Convex | 11% | 48.4 | 291.44 | 25.59 | 19.72 |
| 1,920 | Supabase Postgres Changes | 100% | 59.8 | 1.98 | 0.45 | 0.75 |
| 1,920 | Supabase Broadcast | 100% | 1,156.2 | 1.86 | 0.29 | 0.85 |

</details>

With the client on its own VM, Kyber sustains 1,687.4 updates a second at 1,920 writes a second while holding 0.21 ms post-commit lag, ahead of hand-coded Broadcast (1,156.2 updates a second). Self-hosted Supabase Postgres Changes peaks near 188 updates a second at 240 to 480 writes a second before `wal2json` polling saturates, and self-hosted Convex coalesces concurrent SQLite commits near 48 updates a second.

## Delivery ceilings

Live queries coalesce intermediate states rather than dropping data, so every system converges to the exact final board. For workloads that need individual state transitions, these tables list the highest offered rate meeting **≥99%** (<1% coalesced or skipped), **≥95%**, and **≥50%** delivered. Values come from the uniform 60–1,920 writes/s sweeps (`maxPending = 64`).

### Hosted Northern Virginia ceilings

| System | ≥99% delivered | ≥95% delivered | ≥50% delivered |
| --- | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | **960/s** | **1,920/s** | **> 1,920/s** |
| Neon Realtime (4 CU, PG 18) | 240/s | 480/s | 480/s |
| Cloud Firestore (`us-east4`) | < 60/s | < 60/s | 60/s |
| Convex Cloud (Production S16) | 60/s | 60/s | 120/s |
| Hosted Supabase (Free tier) | < 60/s | < 60/s | 120/s |

All four hosted competitors crossed each threshold with zero writer backpressure skips except Convex Cloud at 120 writes a second. Even with eight writers and zero skips at 240 writes a second, Convex Cloud delivered under half of offered transitions.

### Self-hosted ceilings

| System | ≥99% delivered | ≥95% delivered | ≥50% delivered |
| --- | ---: | ---: | ---: |
| Kyber | **960/s** | **960/s** | **> 1,920/s** |
| Convex | 120/s | 120/s | 240/s |
| Supabase Postgres Changes | < 60/s | < 60/s | < 60/s |
| Supabase Broadcast | 480/s | **960/s** | **> 1,920/s** |

### Kyber saturation ramp

Kyber stayed above 50% at 1,920 writes a second in both suites. A dedicated three-round ramp (`maxPending = 256`) pushed Kyber up to 7,680 writes a second on hosted TLS and dedicated two-VM self-hosted setups:

| Deployment & writers | 480/s | 960/s | 1,440/s | 1,920/s | 2,880/s | 3,840/s | 5,760/s | 7,680/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Hosted TLS (1 writer) | — | **99.9%** | **99.9%** | **99.9%** | 72.0% | 55.1% | — | — |
| Hosted TLS (8 writers) | — | 96.1% | 93.6% | 87.6% | 37.7% | 20.2% | 11.5% | 6.9% |
| Self-hosted (1 writer) | **100.0%** | **99.9%** | **99.9%** | **99.3%** | 72.6% | 51.0% | — | — |
| Self-hosted (8 writers) | **100.0%** | 94.2% | 98.9% | 91.3% | 37.9% | 20.8% | 12.2% | 8.1% |

<details>
<summary>Full Kyber saturation ramp details (writes sent, updates/s, and median latency)</summary>

| Deployment & writers | Offered/s | Writes sent | Delivered % | Updates/s | Median from send (ms) | Reply to result (ms) |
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
| Self-hosted (1 writer) | 480 | 100% | 100.0% | 479.8 | 1.32 | 0.13 |
| Self-hosted (1 writer) | 960 | 100% | 99.9% | 958.6 | 1.24 | 0.10 |
| Self-hosted (1 writer) | 1,440 | 100% | 99.9% | 1,437.9 | 1.28 | 0.14 |
| Self-hosted (1 writer) | 1,920 | 99% | 99.3% | 1,883.4 | 2.54 | 0.10 |
| Self-hosted (1 writer) | 2,880 | 73% | 72.6% | 2,026.4 | 125.15 | 0.10 |
| Self-hosted (1 writer) | 3,840 | 51% | 51.0% | 1,893.1 | 134.48 | 0.11 |
| Self-hosted (8 writers) | 480 | 100% | 100.0% | 480.0 | 1.33 | 0.20 |
| Self-hosted (8 writers) | 960 | 100% | 94.2% | 904.5 | 1.33 | 0.20 |
| Self-hosted (8 writers) | 1,440 | 100% | 98.9% | 1,423.3 | 1.50 | 0.28 |
| Self-hosted (8 writers) | 1,920 | 100% | 91.3% | 1,751.8 | 1.60 | 0.19 |
| Self-hosted (8 writers) | 2,880 | 100% | 37.9% | 1,091.2 | 1.60 | 0.22 |
| Self-hosted (8 writers) | 3,840 | 100% | 20.8% | 797.8 | 1.66 | 0.22 |
| Self-hosted (8 writers) | 5,760 | 100% | 12.2% | 700.2 | 1.71 | 0.26 |
| Self-hosted (8 writers) | 7,680 | 98% | 8.1% | 617.1 | 2.94 | 0.30 |

</details>

With one writer (`maxPending = 256`), Kyber stays above 99% until single-connection `fsync` saturates near 2,000 commits a second. With eight writers, Postgres group-commits nearly every write up to 7,680 a second. Kyber coalesces concurrent commits per rerun pass and holds low millisecond latency with zero errors.

## Wire bandwidth

Network traffic is independent of RTT and write durability. On a 5,000-player table, [leaderboard.mjs](../kybersql/bench/rooms/leaderboard.mjs) demotes the leader to zero points or renames the leader in place. It measures inbound bytes on the observer's Node sockets across three rotated rounds (75 writes per cell).

### Hosted (TLS)

| System | 20 rows (B/change) | 100 rows (B/change) | 1,000 rows demote (B/change) | 1,000 rows rename (B/change) | 1,000-row demote p50 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber (cloud VM, TLS) | 211.6 | 216.9 | **221.5** | **214.8** | **2.95** |
| Neon Realtime (4 CU, PG 18) | 2,896.1 | 12,053.2 | 116,820.2 | 116,731.5 | 12.26 |
| Cloud Firestore (`us-east4`) | 4,167.3 | 19,723.8 | 201,307.2 | 278.4 | 191.41 |
| Convex Cloud (Production S16) | **56.8** | **101.6** | 8,128.8 | 8,107.5 | 106.37 |
| Hosted Supabase (Free tier) | 531.3 | 530.9 | 532.5 | 448.9 | 503.58 |

### Self-hosted (plain TCP/WS)

| System | 20 rows (B/change) | 100 rows (B/change) | 1,000 rows demote (B/change) | 1,000 rows rename (B/change) | 1,000-row demote p50 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Kyber | 188.9 | 191.9 | **195.9** | 188.8 | 2.97 |
| Convex | **56.7** | **101.9** | 8,128.7 | 8,107.2 | 44.49 |
| Supabase Postgres Changes | 506.2 | 508.5 | 510.5 | 448.9 | 491.73 |
| Supabase Broadcast | 209.7 | 211.7 | 213.7 | **152.9** | **2.75** |

- **Kyber:** Sends O(1) row diffs in one server hop regardless of result size (plain Postgres protocol carries no wire compression; TLS adds ~26 B of record framing).
- **Supabase Postgres Changes and Broadcast:** Both hosted and self-hosted runs use the smart top-K client in [leaderboard.mjs](../kybersql/bench/rooms/leaderboard.mjs), patching renames and promotions locally in zero extra round trips and issuing a single prepared keyset `LIMIT 1` lookup on demotions. Broadcast trims WebSocket framing below Postgres Changes because `realtime.send` omits Postgres Changes metadata (`columns`, `commit_timestamp`, and `schema`), while both still require custom client logic and a second hop on demotions.
- **Convex:** Resends the full JSON board on every update over WebSocket `permessage-deflate`. Smaller boards fit inside zlib's 32 KB sliding window, but a 1,000-row board (~45 KB uncompressed) outgrows the window and spikes sharply.
- **Cloud Firestore:** Sends a single-document delta on an in-place rename, but resets the watch target and re-streams all 1,000 documents when a `limit(1000)` rank shift changes the matched count.
- **Neon Realtime:** Transfers full `rows` replacement events on every ordered query change (`ORDER BY` disables incremental diff mode in `@neon/realtime` 0.2.3; an unordered `WHERE` query on the same table receives 405.4 B `upsert` diffs).

## Supabase Broadcast with query refetch

The main self-hosted tables above pair Supabase Broadcast with custom client-side top-K patching and an in-memory room join. Many apps instead fire a minimal `realtime.send` trigger with only an invalidation key and re-run their prepared SQL query on each broadcast (at most one refetch in flight, coalesced).

We measured that plain pattern across three workloads on the same two-VM `c3-standard-4` setup (0.71 ms median VPC TCP RTT, [env-broadcast-refetch.json](./data/env-broadcast-refetch.json)).

### Top-10 leaderboard (8 concurrent writers)

Three rotated rounds of four seconds per rate (`maxPending = 64`), plus 60 isolated writes (2.53 ms median, 2.77 ms p95):

| Offered/s | Writes sent | Delivered % | Updates/s | Median from send (ms) | Reply to result (ms) | Median gap (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 240 | 100% | 100.0% | 240.0 | 2.28 | 0.89 | 4.17 |
| 480 | 100% | 99.9% | 479.3 | 2.23 | 0.88 | 2.08 |
| 960 | 100% | 98.4% | 943.9 | 2.15 | 0.85 | 1.03 |
| 1,920 | 100% | 72.8% | 1,396.8 | 1.98 | 0.40 | 0.68 |

Sending only `{league: 7}` skips `to_jsonb(new)` serialization and snapshot checks on the write path. Plain refetch runs faster than hand-patched Broadcast at 1,920 writes a second while still trailing Kyber.

### 1,000-room join and 1,000-row wire bandwidth

Broadcast sends only the changed author ID on a rename. The client must either run a custom reverse-lookup query (`SELECT DISTINCT room WHERE author = $1`) before refetching the three affected rooms or refetch every subscribed room:

| Workload | Samples | Median (ms) | p95 (ms) | Write reply (ms) | Reply to result (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,000-room join (SQL-routed, 3 rooms) | 300 | 3.54 | 4.09 | 1.46 | 2.07 |
| 1,000-room join (refetch all 1,000 rooms) | 15 | 32.31 | 39.16 | 1.51 | 30.76 |

On the 5,000-player leaderboard, [leaderboard.mjs](../kybersql/bench/rooms/leaderboard.mjs) (`refetch` mode) re-runs the full 1,000-row query after each broadcast:

| Operation | Writes | Bytes per change | Median (ms) | p95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 1,000-row demote | 75 | 36,142.4 | 3.02 | 3.41 |
| 1,000-row rename | 25 | 36,052.9 | 3.89 | 4.45 |

- **Routing code vs. fan-out:** Without a hand-written reverse-lookup query, refetching all 1,000 rooms raises median latency roughly ninefold.
- **Full-result wire traffic:** Re-running a 1,000-row query on every change transfers 36.1 KB per update, compared with 195.9 B for Kyber's server-side diff.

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
<summary>Full LISTEN/NOTIFY breakdown (p95 commit latency)</summary>

| Writers | Configuration | Writes/s | Commit p50 (ms) | Commit p95 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Plain Postgres (`wal_level = replica`) | 1,741 | 0.53 | 0.89 |
| 1 | Kyber (1,000 live queries) | 1,505 | 0.62 | 0.94 |
| 1 | Bare `NOTIFY` trigger (no refetch) | 1,611 | 0.56 | 0.97 |
| 8 | Plain Postgres (`wal_level = replica`) | 6,346 | 1.10 | 2.31 |
| 8 | Kyber (1,000 live queries) | 6,701 | 1.08 | 2.00 |
| 8 | Bare `NOTIFY` trigger (no refetch) | 1,767 | 4.28 | 5.89 |
| 32 | Plain Postgres (`wal_level = replica`) | 25,543 | 1.18 | 1.92 |
| 32 | Kyber (1,000 live queries) | 18,039 | 1.53 | 3.13 |
| 32 | Bare `NOTIFY` trigger (no refetch) | 1,654 | 19.08 | 23.11 |
| 64 | Plain Postgres (`wal_level = replica`) | 34,396 | 1.68 | 3.04 |
| 64 | Kyber (1,000 live queries) | 20,775 | 2.66 | 6.32 |
| 64 | Bare `NOTIFY` trigger (no refetch) | 1,520 | 35.78 | 53.76 |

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
gzip -dc benchmarks/data/broadcast-refetch-multiwriter.jsonl.gz | node kybersql/bench/rooms/speed-summary.mjs
gzip -dc benchmarks/data/broadcast-refetch-rooms.jsonl.gz | node kybersql/bench/rooms/summary.mjs
gzip -dc benchmarks/data/broadcast-refetch-wire.jsonl.gz | node kybersql/bench/rooms/wire-summary.mjs
```

Re-run the two-VM isolated self-hosted suite across two Linux machines with Docker (or use `./benchmarks/run-self-hosted.sh ./bench-out` on a single machine):

```sh
DB_IP=<db-private-ip> DB_SSH="ssh bench@<db-private-ip>" ./benchmarks/run-self-hosted-2vm.sh ./bench-out
```

Re-run the hosted suite from a cloud VM after setting target environment variables:

```sh
./benchmarks/run-hosted.sh ./bench-hosted-out
```

See [kybersql/bench/rooms](../kybersql/bench/rooms/README.md) for individual workload scripts and adapter setup.

### Self-hosted environment

- **Machines:** Two dedicated GCP `c3-standard-4` VMs over private VPC (`us-east4-a` client and `us-east4-b` database server, 0.79 ms median / 0.98 ms p95 TCP RTT), each with 4 Intel Xeon Platinum 8481C vCPUs, 15 GiB RAM, and Ubuntu 24.04 (Linux 7.0.0-1021-gcp). Containers ran with `--network host` to avoid userland NAT overhead. Only one database service ran during each trial, and every service started from a fresh storage snapshot.
- **Postgres (Kyber):** 18.7 with Kyber from [`0aa19e2f`](https://github.com/reylosql/kyber/commit/0aa19e2f157f5b7f29e17a514cc96661a62e6187) preloaded over logged tables. Postgres `SHOW` verified `kyber.read_ahead`, `wal_level = logical`, `fsync`, and `synchronous_commit` ([env.json](./data/env.json)). Single-engine `LISTEN`/`NOTIFY` and unwatched-table overhead sweeps ran on a single `c3-standard-4` VM (`475191d3`, identical extension code).
- **Convex:** JS 1.51.2, self-hosted SQLite backend (`ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7`). Post-deploy `/convex/data` was snapshotted once and restored clean before every trial.
- **Supabase Postgres Changes and Broadcast:** Realtime `v2.143.4` (`public.ecr.aws/supabase/realtime@sha256:35e99d3f1cbba5aa5585e8ac3cf70ecc54909ee4aee0626effed93c60fb41439`) and JS 2.119.0 on plain Postgres 18.7 with `wal2json` and `pgoutput` (no Kyber loaded). Public channels, no RLS, tenant limits raised to 10,000 events/s and 10 MB/s, default 100 ms `poll_interval_ms`, and direct prepared Postgres TCP connections.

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
| Kyber VM (Postgres TLS) | GCP `us-east4-b` | 0.79 / 0.97 | 0.76 / 0.91 |
| Cloud Firestore (gRPC/TLS) | GCP `us-east4` | 1.17 / 1.60 | 1.02 / 1.79 |
| Convex Cloud (WSS) | AWS `us-east-1` | 2.37 / 2.98 | 2.25 / 2.95 |
| Supabase Realtime (WSS) | AWS `us-east-1` | 2.88 / 3.38 | 2.60 / 3.08 |
| Neon Realtime (WSS) | AWS `us-east-1` | 3.24 / 4.15 | 3.26 / 3.93 |
| Supabase Postgres (session pooler) | AWS `us-east-1` | 4.28 / 5.02 | 4.37 / 4.89 |
| Neon Postgres (direct) | AWS `us-east-1` | 5.19 / 6.74 | 5.39 / 6.52 |

### Trial design

- **Setup:** Leaderboard runs verify the initial board and run eight warmups. Rooms runs verify all 1,000 rooms, run one unseen rename, and run five warmups. Wire runs run five warmups before reading socket byte counters. Both clients share one monotonic clock; timers exclude setup, optimistic updates, and rendering.
- **Order:** Five rotated rounds per system for leaderboard and rooms (100 isolated writes, four seconds per rate, 100 warm renames). Wire bandwidth (25 writes per cell), eight-writer concurrency, unwatched-table overhead, `LISTEN`/`NOTIFY` concurrency, and saturation ramps ran three rotated rounds each.
- **Skipped writes:** The writer skips a slot when `maxPending` writes await replies (`64` in head-to-head sweeps, `256` in saturation ramps) or it falls behind. Skipped writes count as offered, not sent.
- **Calculations:** Percentiles are nearest-rank over pooled samples. Updates per second divide distinct verified results received by elapsed time until every reply and the final result arrive (floor of four seconds).
- **Not measured:** Multiple concurrent readers, initial cold sync, browser rendering, or cross-region replication.
