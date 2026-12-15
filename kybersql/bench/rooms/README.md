# Benchmark harnesses

Install the benchmark dependencies once inside this directory (see [benchmarks/README.md](../../../benchmarks/README.md) for published results and raw samples):

```sh
cd kybersql
nub install --frozen-lockfile
cd bench/rooms
nub install --frozen-lockfile --ignore-scripts
node --test refresh.test.mjs workload.test.mjs
```

Use a disposable database or project for every backend. Each runner creates random tables or collections and deletes them on normal exit, though interrupting a run can leave test data behind. Fixtures use no access controls.

## Backend environment variables

Set the environment variables for whichever backends you run:

| Mode | Environment variables |
| --- | --- |
| `kyber` | `KYBER_BENCH_PG` pointing to a Postgres database with the `kyber` extension installed. |
| `neon` | `KYBER_BENCH_PG` pointing to a Neon direct Postgres URL (`pooled=false`, with the database name), plus `NEON_REALTIME_URL` and `NEON_REALTIME_SECRET`. |
| `changes` | `KYBER_BENCH_PG`, `SUPABASE_REALTIME_URL` (before `/websocket`), and `SUPABASE_ANON_KEY`, with permission to add temporary tables to `supabase_realtime` and grant `anon` read access. |
| `broadcast` | Same as `changes`, with public channels and database broadcasts enabled (used by `run.mjs` and `leaderboard.mjs`). |
| `convex` | `CONVEX_BENCH_URL` pointing to a self-hosted or disposable Convex deployment with [convex/](convex/) deployed. Keep unauthenticated deployments off the public network. |
| `firestore` | `FIRESTORE_BENCH_PROJECT` with `GOOGLE_APPLICATION_CREDENTIALS` for real Cloud Firestore runs, or `FIRESTORE_EMULATOR_HOST` for local correctness checks only. |

## Top-10 leaderboard

One client watches a 1,000-player league's top 10 using `race.mjs` while a separate writer cycles through promotions to first place and demotions off the board (every third write drops second place off the board, pulling eleventh back into tenth):

```sh
export KYBER_BENCH_PG=postgres://postgres@127.0.0.1:58742/postgres
BENCH_NO_SERIAL=1 node race.mjs kyber 100 4 60,120,240,480,960,1920 | node speed-summary.mjs
```

Pass `BENCH_WRITERS=8` to dispatch writes across eight concurrent Postgres connections or eight independent `ConvexClient` WebSocket clients (chaining writes per player ID and verifying reordered intermediate boards with `createConcurrentVerifier()`).

After eight warmups, `race.mjs` runs two measurement phases:

| Phase | What the writer does |
| --- | --- |
| Isolated | Sends one write, waits for the reply and the exact verified top 10, then pauses 20 ms (`count` writes). |
| Scheduled | Schedules writes at each rate in the fourth argument for `seconds` without waiting for the reader, skipping a slot if 64 writes await replies or a full interval elapsed. |

The `speed-summary.mjs` script pools samples across JSONL lines and reports nearest-rank percentiles (`median`, `p95`, per-run medians, `write reply`, `reply to result`, `median gap`, `results/s`, and `60 Hz intervals with a new result/s`).

## 1,000-room chat join

One client watches 1,000 chat rooms (30 messages each) via `run.mjs`. A separate writer renames an author who posted in three rooms, leaving 997 rooms untouched:

```sh
node run.mjs kyber 1000 100 | node summary.mjs
```

Kyber and Neon subscribe to the same SQL join once per room (opening up to 64 subscriptions at a time):

```sql
select m.id, a.name, m.body
from message m join author a on m.author = a.id
where m.room = $1 order by m.id
```

Convex watches [convex/rooms.js](convex/rooms.js), reading one room document and its 30 authors by ID. Supabase Postgres Changes and Cloud Firestore read fixed room membership once and maintain the join in memory from one author feed.

After one unrelated rename and five warmups, `run.mjs` times the requested number of visible renames, waiting for the write reply and all three verified room updates before pausing 20 ms. Pass `--include-initial` to `summary.mjs` to print cold setup times, which are omitted by default because subscription concurrency differs across clients.

## Wire bandwidth

Use `leaderboard.mjs` to drop the leader to zero points on a 5,000-player table so the player just outside the top `size` moves onto the board, or pass `rename` to update the leader's name without changing rank:

```sh
node leaderboard.mjs kyber 1000 50 demote | node wire-summary.mjs
node leaderboard.mjs kyber 1000 50 rename | node wire-summary.mjs
```

The runner hooks `net.client.socket` after seeding so the writer's socket is excluded, then measures total bytes read on the observer's sockets after five warmups (`bytesPerChange = received / writes`). This reflects each transport's real wire bytes including TLS and default framing or compression, not billed cloud egress.

## Unwatched-table overhead

Use `overhead.mjs` to compare ordinary Postgres write latency on an unwatched table across stock `wal_level = replica`, stock `wal_level = logical`, Kyber loaded with zero live queries, and Kyber loaded with 1,000 active live room-join queries (verifying zero spurious notifications):

```sh
node overhead.mjs kyber-1000 200 1000 4
```

## Postgres LISTEN/NOTIFY concurrency

Use `notify-compare.mjs` to compare concurrent write throughput and commit latency on disjoint rows across stock Postgres (`wal_level = replica`), Kyber watching 1,000 live queries on the updated table, and a minimal `AFTER UPDATE` `pg_notify` trigger with zero refetch and one draining listener:

```sh
node notify-compare.mjs notify 1,8,32,64 4000 | node notify-summary.mjs
```

## Single-row counter

Use `speed.mjs` to increment a single counter row while another client watches it, including optional `notify`, `electric` (TanStack DB over Electric shapes), and `zero` (Rocicorp `zero-cache`) modes:

```sh
node speed.mjs kyber 100 4 60,120,240,480,960 | node speed-summary.mjs
```

For `zero`, create `speed_ticks(id text primary key, v int not null)` before starting `zero-cache` and point `ZERO_QUERY_URL` at port `58748` (override with `ZERO_QUERY_PORT`), path `/query`.
