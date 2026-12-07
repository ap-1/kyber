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

`none` runs the writes with no subscribers: what they cost Postgres alone, to subtract from the others.

## The tools, and how each is set up

Each is set up the way its own docs recommend. Where a tool has a setting that changes the result, its default is used and named here; a run with another value says so in its `tool` name.

| Tool | Version | Setup |
| --- | --- | --- |
| `poll-<ms>` | | Each subscriber reruns its query every interval, spread evenly over the interval, on a pool of 10 connections |
| `listen-notify` | | A row trigger sends the owner with `pg_notify`; one `LISTEN` connection hears it and that owner's subscriber queries again, with one read in flight and one more owed |
| `kyber` | this repository | `kybersql`'s `.watch()`, keyed by `id`, the extension preloaded |
| `electric` | Electric 1.8.1 (`electricsql/electric`), `@electric-sql/client` 1.5.28 | One shape per subscriber (`where=owner = $1`, `columns=id,title`), live by long polling, the client's default |
| `hasura` | `hasura/graphql-engine` | One GraphQL subscription per subscriber, each on a WebSocket of its own; Hasura batches them into one SQL query run every second, its default refetch interval |
| `supabase-realtime` | Realtime 2.186.1 (`supabase/realtime`), `@supabase/realtime-js` 2.120.0 | Postgres Changes, one channel per subscriber filtered with `owner=eq.<owner>`, each on a client and WebSocket of its own; the first result read with a query once the channel is subscribed, as Supabase's docs show. The self-hosted tenant's plan limits are raised past what the benchmark reaches |

The services run in Docker with host networking, so they reach Postgres and the benchmark over loopback, as Kyber's driver does.

## Running it

```sh
cd kybersql/bench/compare && npm install
node run.ts --tool kyber --subscribers 1000 --rate 100 --bin "$(pg_config --bindir)" --port 56500
./matrix.sh "$(pg_config --bindir)" 56500 results/out.jsonl        # every tool at each size and rate
```

It needs Docker, a Postgres with `wal2json` installed for Supabase Realtime, and the kyber extension installed for that Postgres. Run as root, it starts each cluster as the `postgres` user.

## What it does not show

- One machine, so absolute numbers say little; the same machine for every tool makes them comparable with each other.
- One query shape, the one every tool can serve. Which shapes each tool can serve at all is a separate question, answered below.
