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

The writer renames an author outside all the rooms, then runs five warmups and the requested number of measured renames. It waits for the write reply and the three results, then pauses 20 ms. This measures light traffic, not throughput or many independent connections.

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
