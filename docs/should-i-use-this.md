# Should I use this?

Most apps do not need live queries. Kyber makes a Postgres `SELECT` live on a server you run; this page compares it against the other ways people keep a view current.

## Kyber in brief

- **Any `SELECT`**, including joins, aggregates, window functions, and RLS policies. Each delivered state is a result Postgres returned, or — on [the delta path](design.md#the-delta-path) — the previous state with changed rows, aggregate groups, or window partitions replaced by what Postgres returned for them (or, for supported aggregates, advanced directly by Postgres's own aggregate functions), and any rows a `LIMIT` window lost replaced by the next rows Postgres returns.
- **Precise waking.** A commit reruns only the live queries whose index ranges or rows it touched. Only the rows that changed leave the server.
- **Postgres's own access rules.** Each live query runs under its subscriber's role and settings, so row-level security applies per subscriber.
- **In-database and server-side.** Kyber is a C extension inside Postgres and a driver in your server (some hosted providers may not allow arbitrary extension installations). Your app delivers results to its own clients.
- **A preview**, supporting Postgres 14 through 19.

## Cases for other tools

| Your situation | Consider |
| --- | --- |
| Your hosted Postgres provider restricts extensions (such as RDS, Aurora, Cloud SQL, AlloyDB, Azure, Supabase, Neon, PlanetScale, or Heroku) | A tool that runs beside the database or comes with the host. Some hosted providers restrict extensions to an allowlist ([RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.Extensions.html), [Azure](https://learn.microsoft.com/en-us/azure/postgresql/extensions/how-to-create-extensions), [Supabase](https://supabase.com/docs/guides/database/extensions), [Neon](https://neon.com/docs/extensions/pg-extensions)). You can upvote Kyber support on [Supabase](https://github.com/supabase/supabase/discussions/33754#discussioncomment-20436945) and [PlanetScale](https://ps-extensions.io), or upvote packaging in [Pigsty](https://github.com/pgsty/pigsty/issues/821). |
| A view a few seconds behind is acceptable | Polling, or refetching after your own writes. |
| You want data synced into the browser, with offline reads or optimistic writes | A sync engine, such as Zero or Electric. |
| You want a backend where reactivity is built in, and you are not tied to Postgres | Convex. |
| You need a large aggregate over outer joins, subqueries, or simultaneously changing multi-table joins kept up to date under heavy writes | A dedicated incremental view engine, such as [Materialize](https://materialize.com/docs/sql/subscribe/) or [Feldera](https://www.feldera.com/). Kyber maintains per-group aggregate states on one table and across 2–5 inner-joined tables when one joined input changes per turn with warm state and complete before/after images ([the design](design.md#aggregates-kept-over-inner-joins)). When multiple inputs change together or over other joins, it probes affected groups or reruns whole. Unordered float sums, `string_agg`, and `array_agg` also rerun whole (deterministic single-table ordered forms with a unique `NOT NULL` key can probe per group). |
| You want every row appended to a log, as an unbounded stream | Logical decoding or `LISTEN`/`NOTIFY`. A live query holds its whole result (100,000 rows by default; see [the settings](production.md#the-settings-to-know)), so it tracks a sliding window instead: `where id > (select max(id) - 100 from events) order by id`. |
| Nothing new may run inside your primary | Kyber can run on a physical standby from Postgres 16 ([Production](production.md#on-a-standby)). Otherwise, pick a tool that runs as its own service. |

## The options side by side

| | What updates | Query language | Where it runs | Browser client | Access control |
| --- | --- | --- | --- | --- | --- |
| Polling | The whole result, on a timer | Any | Your app | Yours | Yours |
| `LISTEN`/`NOTIFY` | A signal; your app queries again | Any, rerun by your app | Any Postgres | Yours | Yours |
| [Supabase Realtime](https://supabase.com/docs/guides/realtime/postgres-changes) | Row changes on one table | Column filters | Supabase | Yes | Row-level security, checked per subscriber per change |
| [Neon Realtime](https://neon.com/docs/realtime/overview) | Query results | Read-only, deterministic SQL | Neon | Yes | Your backend seals each query |
| [Electric](https://electric.ax/docs/guides/shapes) | Rows of a shape | One table with a `WHERE` clause | A service beside any Postgres with logical replication | Yes | [A proxy you run](https://electric.ax/docs/guides/auth) |
| [Drizzle Pulse](https://orm.drizzle.team/docs/realtime-overview) | Rows of one table that match a filter | Column filters | A library in your Node server, on any Postgres with logical replication | Yours | Yours |
| [Zero](https://zero.rocicorp.dev/docs/when-to-use) | Query results, in a client-side store | ZQL | A service with a replica, beside Postgres | Yes | Your backend's query and mutation endpoints |
| [Convex](https://docs.convex.dev/understanding/) | Query results | TypeScript functions | Convex's own database | Yes | In your functions |
| [Hasura](https://hasura.io/docs/2.0/subscriptions/postgres/livequery/execution/) | Query results, polled | GraphQL | A service beside any Postgres | Yes | Hasura's permission rules |
| Kyber | Query results, as row events | Any `SELECT` | A Postgres extension | No | Postgres roles and row-level security |

## Each option in brief

### Polling

Refetching on a timer, as [TanStack Query's `refetchInterval`](https://tanstack.com/query/v5/docs/framework/react/guides/polling.md) does, adds no new infrastructure. Each client reruns the full query on every tick, so database load scales with clients times poll rate, and views lag by up to one interval. Refetching after your own writes covers local changes; polling covers everyone else's.

### LISTEN/NOTIFY

A trigger calls `pg_notify`, and your app refetches when the signal arrives. Payloads cap at 8,000 bytes, and your app decides which queries to rerun. Each `NOTIFY` takes a global lock at commit that serializes notifying transactions. [Recall.ai](https://recall.ai/blog/postgres-listen-notify-does-not-scale) hit that ceiling on write throughput, and [DBOS](https://dbos.dev/blog/postgres-listen-notify-scalability) works around it by batching notifications.

### Supabase Realtime

On Supabase, [Postgres Changes](https://supabase.com/docs/guides/realtime/postgres-changes) streams single-table inserts, updates, and deletes to browsers using `AND`-combined column filters. It checks each change against each subscriber's row-level security on a single thread to preserve ordering. Supabase [recommends Broadcast](https://supabase.com/docs/guides/realtime/subscribing-to-database-changes) from a trigger for most workloads. Both deliver raw row changes rather than query results.

### Neon Realtime

[Neon Realtime](https://neon.com/docs/realtime/overview), in public beta since October 2026, makes read-only deterministic SQL live and ships a browser client. Your backend seals each parameterized query into a short-lived capability that browsers subscribe with. Row-level security is not yet supported, and it runs only on Neon.

### Electric

[Electric](https://electric.ax/docs/guides/shapes) reads Postgres logical replication and syncs shapes to clients: rows of one table matching a `WHERE` clause (including subqueries on related tables). Joins and aggregates run in the client, often with TanStack DB. It works with any Postgres host that supports logical replication.

### Drizzle Pulse

[Drizzle Pulse](https://orm.drizzle.team/docs/realtime-overview), announced with Drizzle ORM 1.0.0-rc.6 in November 2026, runs as a library inside your Node server. It reads Postgres logical replication and checks changed rows against column filters on one Drizzle table. Matched rows stay updated in memory or arrive as insert, update, and delete events, and your server pushes them to browsers. Because it needs no extension, it works on any Postgres with logical replication.

### Zero

[Zero](https://zero.rocicorp.dev/docs/when-to-use) is a sync engine. Its `zero-cache` service keeps a SQLite replica of Postgres and syncs each client's queries into a local store with optimistic writes. Queries are written in ZQL rather than SQL, making it a strong fit for interactive TypeScript clients.

### Convex

[Convex](https://docs.convex.dev/understanding/) is a reactive backend with its own database. Queries are TypeScript functions that rerun automatically whenever their read set changes, pushing fresh results to clients. Your data lives in Convex rather than Postgres.

### Hasura

[Hasura](https://hasura.io/docs/2.0/subscriptions/postgres/livequery/execution/) serves GraphQL subscriptions over any Postgres by polling. It batches subscriptions that differ only in variables into a single SQL query, rerun every second by default.

## The cost of adopting Kyber

- Installing the extension for your Postgres version and running `CREATE EXTENSION kyber` in each database as a superuser.
- Setting `wal_level = logical` before Postgres 19. This requires a restart and adds WAL volume on updates to wide rows ([measured](design.md#the-slot)).
- Running one background worker and one logical replication slot per database with active live queries.
- Running the worker inside Postgres. If that worker crashes, Postgres restarts every session on the server, just like any other extension crash ([Production](production.md#worker-crashes)).
- Building your own transport layer (WebSockets, SSE, etc.) to forward updates from your server to browsers.
