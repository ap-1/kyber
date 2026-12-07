# Kyber beside the alternatives

One workload, every tool, on the same machine and the same Postgres, each on a fresh cluster of its own.

## The workload

- A table `items (id int primary key, owner int, title text, body text)`, indexed on `owner`, with 10 rows for each owner and a 200-byte `body`.
- N subscribers, each to the rows of one owner: `select id, title from items where owner = $1 order by id`, or the tool's equivalent.
- Single-row updates at a fixed rate, open loop, from a process of their own (`writer.ts`), each setting a random row's `title` to `w<seq>`, so that each write reaches exactly one subscriber. The writes are seeded, so every tool gets the same ones in the same order.

## What is measured

| Field | What it is |
| --- | --- |
| `subscribeSeconds` | Until every subscriber has its first result, subscribing 50 at a time |
| `cpuPerSecond.idle` | CPU seconds per second with every subscriber in place and no writes, for Postgres (every process of the cluster), the tool's container, and the benchmark's own process, which holds the subscribers, as an app server would |
| `cpuPerSecond.load` | The same while the writes run |
| `latencyMs` | From a write's `COMMIT` returning to its subscriber receiving that write, or a later write to the same row, percentiles |
| `undelivered` | Writes that never reached their subscriber within the settle time (20 s) |
| `wrong` | Subscribers whose final result differs from a fresh run of the query |

For Kyber, polling and LISTEN/NOTIFY, the benchmark's process is the app server, so its CPU is the server's. For Electric, Hasura, Supabase Realtime and Zero it holds each subscriber's client library, which in production runs in each user's browser, so their server's cost is Postgres and the tool's container. Kyber's server still has to carry results to its browsers, which no run here counts.

`none` runs the writes with no subscribers: what they cost Postgres alone, to subtract from the others.

## The tools, and how each is set up

Each is set up the way its own docs recommend. Where a tool has a setting that changes the result, its default is used and named here; a run with another value says so in its `tool` name.

| Tool | Version | Setup |
| --- | --- | --- |
| `poll-<ms>` | | Each subscriber reruns its query every interval, spread evenly over the interval, on a pool of 10 connections |
| `listen-notify` | | A row trigger sends the owner with `pg_notify`; one `LISTEN` connection hears it and that owner's subscriber queries again, with one read in flight and one more owed |
| `kyber` | this repository | `kybersql`'s `.watch()`, keyed by `id`, the extension preloaded |
| `electric` | Electric 1.8.1 (`electricsql/electric`), `@electric-sql/client` 1.5.28 | One shape per subscriber (`where=owner = $1`, `columns=id,title`), live by long polling, the client's default |
| `hasura` | Hasura GraphQL Engine v2.51.9 (`hasura/graphql-engine`) | One GraphQL subscription per subscriber, each on a WebSocket of its own; Hasura batches them into one SQL query run every second, its default refetch interval |
| `supabase-realtime` | Realtime 2.186.1 (`supabase/realtime`), `@supabase/realtime-js` 2.120.0 | Postgres Changes, one channel per subscriber filtered with `owner=eq.<owner>`, each on a client and WebSocket of its own; the first result read with a query once the channel is subscribed, as Supabase's docs show. The tenant is the image's self-host seed, whose `poll_interval_ms` is 100: its poller reads the slot again at once while changes keep coming, and 5 × 100 ms after a poll that finds nothing ([`replication_poller.ex`](https://github.com/supabase/realtime/blob/main/lib/extensions/postgres_cdc_rls/replication_poller.ex)). The roles and schema Supabase's own Postgres image has are made first, `wal2json` is allowed as an output plugin, and the seeded tenant's plan limits are raised past what the benchmark reaches |
| `zero` | zero-cache 1.12.0 (`rocicorp/zero`), `@rocicorp/zero` 1.12.0 | One Zero client per subscriber (`kvStore: 'mem'`), materializing the synced query `items.where('owner', owner).orderBy('id', 'asc')`, its endpoint served by the benchmark with `handleQueryRequest`, as Zero's docs show. zero-cache keeps a SQLite replica and runs queries there. zero-cache listens on `::` alone, which a kernel without IPv6 refuses, so the image is rebuilt with that one address changed to `0.0.0.0` |

All of them run on Postgres 17.12, since Realtime ships its tenant schema for Postgres 15 and 17 only, and on 16 builds a `list_changes` that its poller cannot call.

The services run in Docker with host networking, so they reach Postgres and the benchmark over loopback, as Kyber's driver does.

## Running it

```sh
cd kybersql/bench/compare && npm install
node run.ts --tool kyber --subscribers 1000 --rate 100 --bin /usr/lib/postgresql/17/bin --port 56500
./matrix.sh /usr/lib/postgresql/17/bin 56500 results/out.jsonl      # every tool at each size and rate
```

It needs Docker, Postgres 17 with `wal2json` installed for Supabase Realtime, and the kyber extension installed for that Postgres. Run as root, it starts each cluster as the `postgres` user.

## What it does not show

- One machine, so absolute numbers say little; the same machine for every tool makes them comparable with each other.
- One query shape, the one every tool can serve. Which shapes each tool can serve at all is a separate question, answered below.
