---
name: using-kyber
description: "Build live Postgres applications with Kyber (the kyber extension and kybersql driver). Use in a project that depends on kybersql, imports kybersql/drizzle, kybersql/kysely or kybersql/effect, runs CREATE EXTENSION kyber, or calls sql.watch(), kyber.subscribe(), kyber.next(), kyber.track(), kyber.loss_window(), kyber.expiry(), or kyber.server(), or when building or diagnosing Kyber live queries on Postgres 14 to 19: feeds, chat, activity logs, dashboards, leaderboards, presence, live cursors, multiplayer canvases, expiring sessions, leases, high-churn counters, per-user RLS with sql.as(), fan-out, read replicas, watchUrl standbys, LiveError refusals, coarse_queries, delta_mismatches, or evictions. Not for hosts that disallow custom Postgres extensions, plain pg/LISTEN-NOTIFY, or Supabase Realtime, Electric, or Zero."
license: MIT
compatibility: "Postgres 14 to 19 with the kyber C extension (some hosted providers may not allow arbitrary extension installations); Node 18.18+, 20.4+, or 24+ for kybersql, or any Postgres driver via plain SQL."
---

# Using Kyber

Kyber turns any Postgres `SELECT` into a live subscription inside Postgres 14 to 19 (some hosted providers may not allow arbitrary extension installations). A per-database background worker decodes WAL, reruns affected queries as each subscriber's role, and pushes row edits over ordinary SQL connections. Your backend forwards results to browsers over WebSockets or SSE.

- Docs: https://kybersql.com/docs
- Recipes: https://kybersql.com/docs#recipes
- Full docs as Markdown: https://kybersql.com/llms.txt

## Patterns

Pick the table setup, query shape, and fan-out model for the workload, then read the matching reference file:

| Workload | Table setup | Query shape | Fan-out model | Reference |
| --- | --- | --- | --- | --- |
| Feeds, chat, activity logs | Logged table with index on `(scope, sort_col, id)` | `WHERE scope = $1 ORDER BY sort_col DESC, id DESC LIMIT $2`; keyset window for older pages | One `.watch()` per room, broadcast serialized batches; authorize at join | [`references/queries-and-delta.md`](references/queries-and-delta.md) |
| Dashboards, counters, leaderboards | Logged table; `REPLICA IDENTITY FULL` past 100k rows when updates change groups | `GROUP BY` plain columns (1 table or 2–5 inner-joined tables), or partitioned window with unique index | Share one `.watch()` per dashboard view | [`references/queries-and-delta.md`](references/queries-and-delta.md) |
| Live cursors, multiplayer drawing | `UNLOGGED` table + `kyber.track()`, rolling ~300 ms `trail jsonb` | Ordered scan over active cursors; separate logged table for durable strokes | One upstream WebSocket per browser, 30–50 ms server batch upsert, one `.watch()` fanned out | [`references/presence-and-cursors.md`](references/presence-and-cursors.md) |
| Presence, leases, sessions, high-churn counters | `kyber.track()`, `kyber.loss_window()`, `coalesced => true`, or `kyber.expiry()` + `kyber.connections` | Standard indexed `SELECT` with deterministic `ORDER BY` | One `.watch()` per room; `sql.openConnection()` for socket-bound rows | [`references/ephemeral-state.md`](references/ephemeral-state.md) |
| Private per-user views | Logged tables with Postgres RLS policies | `` sql.as({ role, settings })`...`.watch(...) `` | One watch per distinct user identity; Postgres filters per subscriber | [`references/identities-and-production.md`](references/identities-and-production.md) |

Skip Kyber when another tool fits the constraints better:

- Managed Postgres (RDS, Aurora, Cloud SQL, Supabase, Neon, Heroku) only loads allowlisted extensions.
- Seconds of staleness are fine: poll or refetch after writes.
- Browsers need offline reads or an optimistic local store: use Zero or Electric.
- An unbounded append-only log must be consumed whole: use logical decoding.
- Heavy writes hit large aggregates over outer joins or subqueries: use Materialize or `pg_ivm`.

## Setup and core usage

Install the `kyber` extension on Postgres 14 to 19 using Docker (`ghcr.io/reylosql/kyber:18`), PGXN (`pgxn install --testing kyber`), `.deb` packages, or `make -C extension && sudo make -C extension install` from a clone of https://github.com/reylosql/kyber. Install the driver with `npm install kybersql`. Node 24 runs `await using` natively; Node 18.18+ and 20.4+ need TypeScript compiled to ES2022.

On Postgres 14 to 18, set `ALTER SYSTEM SET wal_level = logical` and restart once. Postgres 19 enables logical WAL on the first live query. Enable and verify the extension as a superuser in each database:

```sql
CREATE EXTENSION kyber;
SELECT kyber.version();
SHOW wal_level;
```

Non-TypeScript services can subscribe from any Postgres driver via plain SQL (`kyber.subscribe()`, `kyber.next()`, `kyber.unsubscribe()`; wire spec at https://kybersql.com/docs#protocol) or the preview Python client in https://github.com/reylosql/kyber/tree/main/python.

### Watching and query builders

The `kybersql` driver wraps postgres.js with live subscriptions, scoped identities, and replica routing. Pass `key` on plain SQL so edits emit `changed`, read `live.batches()` for atomic commit frames, and wrap every `for await` loop in `try/catch` even when `onError` is set:

```ts
import { postgres, exact, LiveError } from "kybersql";

// keep microseconds for keyset cursors while leaving bigint JSON-safe
const sql = postgres(process.env.DATABASE_URL!, {
  types: { timestamptz: exact.timestamptz },
});

type Todo = { id: number; title: string; done: boolean };

// manage live.close() on server watches (save await using for scripts and tests)
const live = await sql<Todo[]>`
  select id, title, done from todos where owner = ${owner} order by id
`.watch({
  key: (row) => row.id,
  onError: (err) => console.error("watch failed:", err),
});

try {
  for await (const batch of live.batches()) {
    if (batch.resynced) console.log("resync snapshot:", batch.value.length);
    for (const event of batch.events) console.log(event.kind, event.row);
  }
} catch (err) {
  if (err instanceof LiveError) console.error("watch terminated:", err.message);
  else throw err;
} finally {
  await live.close();
}
```

Use `query.changes({ key })` if you only want changes after startup without holding a handle. For read-your-writes on `live.data`, wait on `live.awaitTxId(txid)` or `live.sync()`:

```ts
const [{ txid }] = await sql<{ txid: string }[]>`
  insert into todos (owner, title, done) values (${owner}, ${"Ship"}, false)
  returning pg_current_xact_id()::text as txid
`;
await live.awaitTxId(txid); // resolves once live.data reflects txid; rejects on rollback
```

Standard Queries and supported query builders run through `sql.query()` (one-shot) and `sql.watch()` (live):

```ts
// Reylo .sql import (key and cardinality inferred from schema)
const rows = await sql.query(listTodos, { owner });
const reyloLive = await sql.watch(listTodos, { owner });

// Drizzle: import { live } from "kybersql/drizzle"
const drizzleLive = await sql.watch(live(db.select().from(todos).orderBy(todos.id)));

// Kysely: import { live, liveQueries } from "kybersql/kysely"
const kdb = liveQueries(kyselyDb);
const kyselyLive = await sql.watch(live(kdb.selectFrom("todos").select(["id", "title"]).orderBy("id")));

// Effect: import { watch } from "kybersql/effect"; runs on the app's own @effect/sql-pg SqlClient
const effectLive = watch(effectSql<Todo>`select id, title from todos order by id`); // Stream<ReadonlyArray<Todo>, SqlError, SqlClient>
```

### Schema and runtime rules

- **Keys, indexes, and ordering:** Give every watched table a primary key (or `REPLICA IDENTITY FULL`), index every live `WHERE` filter, and end every list `ORDER BY` with a unique column.
- **Room fan-out and browser patching:** Hold one `.watch()` per shared room outside request scope, send `live.data` (not frozen `live.initialData`) synchronously on join, and broadcast each serialized `batch` once. Browsers apply `RowEvent` indices in order (`added` splices at `newIndex`, `removed` at `oldIndex`, `changed` removes `oldIndex` then inserts at `newIndex`) and replace state whole when `batch.resynced` is true.
- **Refusals vs driver misuse:** Postgres refuses queries whose changes commits cannot report with `LiveError`. Driver-side `.watch()` misuse (`sql.begin()`, `sql.batch()`, `.values()`, `.raw()`, cursors, streams) throws `TypeError`.

## Reference guides

Read only the guide for the subsystem you are building:

- **Presence, live cursors, and multiplayer drawing:** [`references/presence-and-cursors.md`](references/presence-and-cursors.md)
- **Tracked unlogged tables, loss windows, coalesced writes, expiry, and `kyber.connections`:** [`references/ephemeral-state.md`](references/ephemeral-state.md)
- **Feeds, keyset windows, aggregates, window functions, delta-path rules, and refusals:** [`references/queries-and-delta.md`](references/queries-and-delta.md)
- **Per-user RLS (`sql.as()`), room fan-out cache, browser reducer, replicas, GUCs, and `kyber.server()`:** [`references/identities-and-production.md`](references/identities-and-production.md)

## Common pitfalls

- **Using `await using` inside a socket handler:** The watch closes when the handler returns. Store room watches in a module-scoped cache (see [`references/identities-and-production.md`](references/identities-and-production.md)).
- **Opening per-viewer `sql.as()` watches or `share: false` in large rooms:** Authorize membership at join and fan out from one shared watch instead.
- **Filtering by `now()` or paginating with `OFFSET`:** Use `kyber.expiry()` for TTL deletes, periodic cutoff swaps for rolling windows ("last 24 h"), and `ORDER BY ... LIMIT` with keyset predicates for feeds (see [`references/queries-and-delta.md`](references/queries-and-delta.md)).
- **Using ephemeral features without preload:** Loss windows, coalesced writes, expiry, and `sql.openConnection()` require `shared_preload_libraries = 'kyber'`.
- **Running unsupported DML on coalesced tables:** Coalesced tables refuse `UPDATE`, `MERGE`, `RETURNING`, `ON CONFLICT ... DO NOTHING`, and mixed non-coalesced transactions (see [`references/ephemeral-state.md`](references/ephemeral-state.md)).
- **Setting `kyber.worker = off` on a primary that serves tracked unlogged watches:** Standbys cannot read unlogged tables, so keep `kyber.worker = on` on the primary when watching them (see [`references/identities-and-production.md`](references/identities-and-production.md)).
- **Relying on `onError` alone with an active `for await` loop:** Terminal errors reject active loops even when `onError` is set, and unread iterators overflow at ~256 MB.

## Pre-ship checklist

Verify these against a running database before shipping:

- [ ] Check `kyber.server()` under load: `delta_mismatches` and `evictions` are `0`, `memory` stays below `max_memory`, and no filtered query appears in `coarse_queries` (unfiltered scans like leaderboards or `cursors` legitimately appear in `coarse` while staying in `delta_queries`).
- [ ] Give every watched table a primary key (or `REPLICA IDENTITY FULL`), index filtered columns, and end list `ORDER BY` clauses with a unique column without `OFFSET`.
- [ ] Catch errors on every `for await` loop, set `onError` on callback-only watches, close empty room watches, and call `await sql.end()` on `SIGTERM` and `SIGINT`.
- [ ] Lock down `kyber.*` execute grants to the app login role (plus `kyber.connection_id()` to any `as` role that writes presence rows), and set `kyber.rerun_timeout`, `kyber.max_worker_memory`, and `max_slot_wal_keep_size`.
- [ ] Set `shared_preload_libraries = 'kyber'` for ephemeral features or row-level tracked unlogged matching, and leave headroom in `max_worker_processes` and `max_replication_slots`.
