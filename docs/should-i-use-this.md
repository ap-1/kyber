# Should I use this?

Most apps do not need live queries. This page lays out what people use today to keep a view current, and where Kyber sits among those options, so you can tell whether it fits your case.

## Kyber in brief

Kyber makes a Postgres `SELECT` live on a server you run. It has a few defining traits:

- **Any `SELECT`**, joins, aggregates, window functions and policies included, as Postgres runs it. A state it delivers is a result Postgres returned for a run of the statement, or, on [the delta path](design.md#the-delta-path), the last state with the changed rows, or the changed groups of an aggregate or partitions of a window, replaced by what Postgres returned for them.
- **Precise waking.** A commit reruns only the live queries whose index ranges or rows it touched, and only the rows that changed leave the server.
- **Postgres's own access rules.** Each live query runs as its subscriber's role and settings, so row-level security applies per subscriber.
- **In-database and server-side.** It is a C extension in Postgres and a driver in your server (some hosted providers may not allow arbitrary extension installations). Your app serves the results to its own clients.
- **A preview**, for Postgres 14 to 19.

## Cases for other tools

| Your situation | Consider |
| --- | --- |
| Your hosted Postgres provider restricts extensions (such as RDS, Aurora, Cloud SQL, AlloyDB, Azure, Supabase, Neon, or Heroku) | A tool that runs beside the database or comes with the host. Some hosted providers may not allow arbitrary extension installations and restrict extensions to an allowlist ([RDS](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.Extensions.html), [Azure](https://learn.microsoft.com/en-us/azure/postgresql/extensions/how-to-create-extensions), [Supabase](https://supabase.com/docs/guides/database/extensions), [Neon](https://neon.com/docs/extensions/pg-extensions)) |
| A view a few seconds behind is acceptable | Polling, or refetching after your own writes |
| You want data synced into the browser, with offline reads or optimistic writes | A sync engine, such as Zero or Electric |
| You want a backend where reactivity is built in, and you are not tied to Postgres | Convex |
| You need a large aggregate over outer joins or subqueries kept up to date, with many writes to the rows under it | An incremental view engine, such as [Materialize](https://materialize.com/docs/sql/subscribe/) or [pg_ivm](https://github.com/sraoss/pg_ivm). Kyber keeps the aggregates of one table by group, and of up to 5 tables joined by inner joins ([the design](design.md#aggregates-kept-over-inner-joins)). Over any other join it reads again each group a commit reaches, so a commit costs what those groups hold. It also reruns a sum of floats, `string_agg`, and `array_agg`, whose values follow the order of their rows |
| You want every row appended to a log, as a stream with no end | Logical decoding, or LISTEN/NOTIFY. A live query holds its whole result, 100,000 rows at most by default ([the settings](production.md#the-settings-to-know)), so it follows a window of a log: `where id > (select max(id) - 100 from events) order by id` |
| Nothing new may run inside your primary | Kyber can run on a physical standby instead, from Postgres 16 ([Production](production.md#on-a-standby)); otherwise, a tool that runs as its own service |

## The options side by side

| | What updates | Query language | Where it runs | Browser client | Access control |
| --- | --- | --- | --- | --- | --- |
| Polling | The whole result, on a timer | Any | Your app | Yours | Yours |
| LISTEN/NOTIFY | A signal; your app queries again | Any, rerun by your app | Any Postgres | Yours | Yours |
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

Refetching on a timer, as [TanStack Query's `refetchInterval`](https://tanstack.com/query/v5/docs/framework/react/guides/polling.md) does, needs nothing new. Each client runs the whole query on each tick, so the database's load grows with clients times rate, and every view is up to one interval behind. Refetching after your app's own writes covers what a user changes; polling covers what others change.

### LISTEN/NOTIFY

A trigger calls `pg_notify`, and your app queries again when it hears it. The payload is limited to 8,000 bytes, and deciding what to query again is up to your app. A `NOTIFY` takes a lock at commit that serializes the commits of every transaction that notifies. [Recall.ai](https://recall.ai/blog/postgres-listen-notify-does-not-scale) found it limiting their write throughput, and [DBOS](https://dbos.dev/blog/postgres-listen-notify-scalability) describes batching notifications to avoid it.

### Supabase Realtime

On Supabase, [Postgres Changes](https://supabase.com/docs/guides/realtime/postgres-changes) streams inserts, updates and deletes on a table to browsers, filtered by columns, with the filters combined by `AND`. It authorizes each change against each subscriber's row-level security, and processes changes on one thread to keep their order. Supabase [recommends Broadcast](https://supabase.com/docs/guides/realtime/subscribing-to-database-changes) for most uses, sent from a trigger. Both deliver changes rather than query results.

### Neon Realtime

On Neon, in public beta since October 2026, [Neon Realtime](https://neon.com/docs/realtime/overview) makes read-only, deterministic SQL live, with a browser client. Your backend seals each query, with its parameters, into a short-lived capability that a browser subscribes with. Row-level security is not supported yet. It runs only on Neon.

### Electric

[Electric](https://electric.ax/docs/guides/shapes) is a service that reads Postgres's logical replication and syncs shapes to clients: the rows of one table that match a `WHERE` clause, which can use subqueries on related tables. Joins and aggregates run in the client, often with TanStack DB. It works with any Postgres that allows logical replication, managed hosts included.

### Drizzle Pulse

[Drizzle Pulse](https://orm.drizzle.team/docs/realtime-overview) is a library from the Drizzle team that runs inside your Node server. It reads Postgres's logical replication and checks each changed row against filters on one Drizzle table's columns. Each query's rows stay in memory and update after every commit, or arrive as insert, update and delete events. Carrying them to browsers is up to your server. It needs no extension, so it works with any Postgres that allows logical replication. Drizzle announced it with Drizzle ORM 1.0.0-rc.6, in November 2026.

### Zero

[Zero](https://zero.rocicorp.dev/docs/when-to-use) is a sync engine: a service, `zero-cache`, keeps a SQLite replica of your Postgres and syncs the rows each client's queries need into a client-side store, with optimistic writes. Queries are written in ZQL, not SQL. It suits interactive apps whose clients are TypeScript.

### Convex

[Convex](https://docs.convex.dev/understanding/) is a backend with its own database, where a query is a TypeScript function. It reruns a query when anything the query read changes, and pushes the new result to its clients. Its data is not in your Postgres.

### Hasura

[Hasura](https://hasura.io/docs/2.0/subscriptions/postgres/livequery/execution/) serves GraphQL subscriptions over any Postgres by polling: it batches subscriptions that differ only in their variables into one SQL query, run every second by default.

## The cost of adopting Kyber

- Building the extension for your Postgres and running `CREATE EXTENSION kyber` in each database, as a superuser.
- Setting `wal_level = logical` before Postgres 19, which takes a restart, and adds WAL on updates of wide rows ([measured](design.md#the-slot)).
- One background worker and one logical replication slot per database with live queries.
- Its worker runs inside your server. A crash of that process makes Postgres restart every session, as for any extension's crash ([Production](production.md#worker-crashes)).
- Your own way to carry results from your server to its clients.
