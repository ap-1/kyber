# How long does a rename take to reach three rooms?

One Node client watches 1,000 rooms, each with 30 messages. A separate writer changes an author's name.

```sh
# From the repository root, with Node 24 or later and a disposable Postgres with Kyber installed.
cd kybersql
nub install --frozen-lockfile
cd bench/rooms
node --test workload.test.mjs
export KYBER_BENCH_PG=postgres://postgres@127.0.0.1:58742/postgres
node run.mjs kyber 1000 100 | node summary.mjs
```

Use a dedicated test database. Each run creates tables or documents under a random name and removes them on normal exit. Interrupting a run can leave data behind. The fixtures use no access controls.

## Scaling the number of rooms

Keep the raw results to pool the samples rather than averaging percentiles.

```sh
set -e
for rooms in 10 100 1000; do
  for trial in 1 2 3; do
    node run.mjs kyber "$rooms" 100
  done
done > kyber.jsonl
node summary.mjs < kyber.jsonl
```

| Field | Milliseconds to |
| --- | --- |
| `initialMs` | Open the subscriptions and receive every initial result after seeding |
| `fromSend` | See all three rooms change, starting just before the write |
| `fromAck` | See all three rooms change, starting when the writer gets its reply. Negative if delivery wins the race |

Use `fromSend` for comparisons: it includes the cost of a trigger or mutation. All timestamps come from one monotonic clock. The summary uses nearest-rank percentiles. `repeats` counts extra identical snapshots, including during setup.

## What changes

Each author has one message in each of three rooms. Membership stays fixed. Kyber and Neon subscribe to this query once per room, with a different parameter:

```sql
select m.id, a.name, m.body
from message m join author a on m.author = a.id
where m.room = $1 order by m.id
```

Postgres indexes messages by room and ID, and by author and room. The writer reuses a prepared update:

1. Rename an author outside all the rooms.
2. Run five warmups, then the requested number of measured renames.
3. For each visible rename, wait for the write reply and the three results, then pause 20 ms.

The runner checks every ordered result against the fixture at startup, on each change and at the end. Repeating the previous result doesn't stop the clock. A wrong room, an incorrect edit or a missing delivery fails the run.

## Other backends

Install the benchmark dependencies in this directory. They aren't part of the driver.

```sh
nub install --frozen-lockfile --ignore-scripts
```

| Mode | Setup |
| --- | --- |
| `neon` | [Enable Realtime](https://neon.com/docs/realtime/quickstart) on a disposable project. Set `KYBER_BENCH_PG` to its direct Postgres URL including the database name, and `NEON_REALTIME_URL` and `NEON_REALTIME_SECRET` for that branch. |
| `broadcast` | Set `KYBER_BENCH_PG` to a Supabase database, `SUPABASE_REALTIME_URL` to its WebSocket endpoint before `/websocket` and `SUPABASE_ANON_KEY` to the project's anonymous JWT. Allow public channels and database broadcasts. |
| `changes` | Same as Broadcast, with permission to add the run's author table to the `supabase_realtime` publication and grant `anon` read access. |
| `convex` | Deploy [the functions and schema](convex/) to an isolated [local Convex backend](https://github.com/convex/convex-backend/tree/main/self-hosted) and set `CONVEX_BENCH_URL` to its API URL. The functions allow unauthenticated writes. Keep the backend off the public network. |
| `firestore` | Set `FIRESTORE_EMULATOR_HOST` to a local emulator's host and port for correctness checks only. For a real run, unset it and set `FIRESTORE_BENCH_PROJECT` to a dedicated project with application default credentials. Reads, writes and deletes can incur charges. |

Convex reads one room document and its authors in a reactive query. Firestore reads room documents once and watches the author collection. Both use separate clients for reads and writes.

[Supabase Broadcast](https://supabase.com/docs/guides/realtime/subscribing-to-database-changes) sends the updated author through a trigger. Postgres Changes streams the author table. Both wait for replication, fetch all rooms in one query and maintain the join in memory, as Firestore does. Kyber and Neon open up to 64 subscriptions at a time.

> Keep emulator, self-hosted and hosted results separate. Record versions, region, resources, connection paths and trial order with the JSON.

## How much data does a leaderboard update send?

Drop the leader to zero points. The player just outside the top 1,000 now belongs on the board:

```sh
node leaderboard.mjs kyber 1000 100
node leaderboard.mjs kyber 1000 100 rename
for size in 20 100 250 500 750 1000; do
  node leaderboard.mjs kyber "$size" 25
done
```

Each run starts with 5,000 players. The default operation demotes the current leader on every write. The control, `rename`, changes the leader's name without moving anyone. Kyber and Neon run the same SQL:

```sql
select id, name, points from scores order by points desc, id limit 1000
```

Replace `kyber` in the commands with the mode to test:

| Mode | What keeps the ranking current |
| --- | --- |
| `kyber`, `neon` | A live SQL query |
| `convex` | A reactive query over an index on run and points |
| `firestore` | An ordered, limited collection listener |
| `refetch` | A Supabase Broadcast trigger sends the changed ID. The observer reruns the query. |
| `push` | A Broadcast trigger computes and sends the whole ranking. |
| `patch` | A Broadcast trigger looks up the new last player. The observer removes the old leader and appends the replacement. Only valid for this sequence of demotions. |

Each write waits for both the reply and the correct ordered result. The runner verifies every player's ID, name, score and position, then pauses 20 ms.

The runner prints one JSON object per trial:

| Field | Measurement |
| --- | --- |
| `received` | Bytes read on the observer's Node sockets after five warmups, including protocol messages and refetches. The initial result, writer connection, outbound traffic and packet headers don't count. |
| `bytesPerChange` | Total bytes received divided by measured writes. This reflects each transport's compression, not billed egress. |
| `neonEvents` | Rows from full replacements and counts of each kind of incremental edit for Neon Realtime. |

## Live leaderboard

The last of 100 players takes the lead. A separate client checks the IDs, scores and order of the top ten on every update:

```sql
select id, score from scores where league = $1 order by score desc, id limit 10
```

Use the [backend settings](#other-backends) above in an isolated environment. Run one mode at a time from `kybersql/bench/rooms`. Set `mode` to `kyber`, `changes`, `broadcast` or `convex`:

```sh
set -e
node --test refresh.test.mjs workload.test.mjs
mode=kyber
for rates in 60,120,240,480,960,1920 1920,960,480,240,120,60 120,480,60,1920,960,240; do
  node race.mjs "$mode" 30 4 "$rates"
done > "$mode-race.jsonl"
node speed-summary.mjs < "$mode-race.jsonl"
```

The [published runs](../../../site/public/leaderboard.jsonl.gz) used the following setup:

| Component | Configuration |
| --- | --- |
| Host | One ARM64 Linux VM on an M1 Max, 4 vCPUs, 6 GiB. Node 26.13.0 and the services on one Docker network. |
| Postgres | 18.7, logical decoding, fsync and synchronous commit on, Kyber preloaded at `9a30e9a0`, driver at `a8bd701e`. All Postgres modes use an index on league, descending score and ID. |
| Supabase | [Self-hosted Realtime](https://github.com/supabase/realtime/tree/v2.143.4) with wal2json, public channels, no RLS, 100 ms poll setting and tenant limits of 10,000 events/s and 10,000,000 bytes/s. Restart Realtime before each trial and wait for readiness. |
| Convex | SQLite, image `ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7`. Deploy [race.js](convex/race.js), [scores.js](convex/scores.js) and [schema.js](convex/schema.js) together. |

For the published order, run the first rate list on Kyber, Changes, Broadcast and Convex in turn. Run the second list on Convex, Broadcast, Kyber and Changes, then the third on Changes, Convex, Broadcast and Kyber. Keep all twelve JSON lines and pipe them together to `node speed-summary.mjs`.

- **Ranking:** Only one player changes per write. Scores always rise to a new high, so the two Supabase clients can maintain the top ten from one row without a refetch. Changes reads the table through the publication. Broadcast uses an update trigger calling `realtime.send`. Kyber and Convex subscribe to indexed queries.
- **Timing:** After eight warmups, each trial measures 30 isolated writes, four seconds of sequential writes and four seconds per offered rate, with the [counter rules](#single-row-latency-and-refresh-rate) below.
- **Frames:** Each fixed 1/60-second interval with at least one new result counts once. Exclude arrivals after the scheduled test window. This measures data availability, not rendering. The deadline column counts individual writes instead.

## Single-row latency and refresh rate

One client writes an increasing counter. Another watches that row:

```sh
node --test refresh.test.mjs
node speed.mjs kyber 100 4 30,60,120,240,480,960 > speed.jsonl
node speed-summary.mjs < speed.jsonl
```

After eight warmups, each run measures three workloads:

| Load | What the writer does |
| --- | --- |
| Isolated | Waits for acknowledgement and delivery, then pauses 20 ms before the next write. The first argument after the mode sets the sample count. |
| Serial | Starts the next write as soon as both arrive. The second argument sets the duration in seconds for this trial and each paced trial. |
| Paced | Schedules writes at each rate in the final argument, without waiting for delivery. The next rate starts after the final value and every acknowledgement arrive. |

The summary pools samples across runs. Keep local and remote runs in separate files:

| Column | Measurement |
| --- | --- |
| `offered`, `writes`, `seen` | Scheduled writes, writes issued and distinct versions observed. The writer skips a slot if a whole interval has passed or 64 writes still await replies. |
| `updates/s` | Distinct versions received per second, including time to drain outstanding work. Serial measures completed round trips with one write in flight, not maximum throughput. |
| `p50`, `p95`, `p99` | Milliseconds from submission to observation for delivered versions only. |
| `ackP50` | Median milliseconds from the writer's reply to observation. This is not a server commit timestamp. |
| Deadline percentages | Fraction of all offered writes visible within 1/60 second or 50 ms of their scheduled time. Unsent and skipped versions miss the deadline. |

The observer ignores duplicates and rejects regressions and unissued values. A skipped intermediate value counts against delivery even when a live query legitimately coalesces writes. The runner fails if the final value never arrives.

### Backend setup

Use an isolated database per backend. Postgres writers use one connection and a prepared update:

| Mode | Listener |
| --- | --- |
| `kyber`, `neon` | The same live SQL query for the counter by primary key, using the room settings above. |
| `notify` | Postgres LISTEN with a trigger that sends the new value. Only `KYBER_BENCH_PG` is required. |
| `broadcast` | Supabase Broadcast with a trigger that sends the new value directly. Check the project's event quotas before choosing rates. |
| `convex` | Deploy [the counter functions](convex/ticks.js) with the other functions. Separate WebSocket clients read and mutate one document. |
| `electric` | Set `ELECTRIC_SHAPE_URL` to the [Electric](https://electric.ax/docs/sync/) shape endpoint, e.g. `http://127.0.0.1:58746/v1/shape`. A TanStack DB live query reads the collection over SSE. |
| `zero` | Set `ZERO_CACHE_URL` to [zero-cache](https://zero.rocicorp.dev/docs/self-host), e.g. `http://127.0.0.1:58747`. The listener uses an in-memory store. |

For Zero, create the table before starting the cache:

```sql
create table speed_ticks(id text primary key, v int not null);
```

Point the cache's `ZERO_QUERY_URL` at the runner's loopback query handler on port 58748, path `/query`. Override the port with `ZERO_QUERY_PORT`. The cache must reach that address from its network. The runner deletes its own row and leaves the table in place.
