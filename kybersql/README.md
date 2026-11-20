# kybersql

A Postgres client whose queries can also be read live.

It is part of [Kyber](../README.md), a preview for self-hosted Postgres 14 to 19, and runs in a server process, on Node 18.18 or later in the 18 line and 20.4 or later. A file that uses `await using`, as these examples do, needs Node 24 to run as written; for older Node, compile it with TypeScript to ES2022 or lower. Live queries need the [kyber](../extension/README.md) extension in the database; every other query runs on any Postgres.

```ts
import { Postgres } from "kybersql";

const db = new Postgres(process.env.DATABASE_URL, { max: 10 });      // a URL, or { host, port, user, password, database, ssl, max }, or both
```

## Drop-in for postgres.js

The default export is [postgres.js](https://github.com/porsager/postgres) 4.1's `postgres()`, with live queries. A codebase on postgres.js changes its import and nothing else.

```ts
import postgres from "kybersql";                                     // was: from "postgres"

const sql = postgres(process.env.DATABASE_URL, { transform: postgres.camel });

const todos = await sql`select id, title from todos where owner = ${owner} order by id`;

await using live = await sql`select id, title from todos where owner = ${owner} order by id`.watch({
  key: (todo) => todo.id,                                            // the options and handle of db.watch(), below
  onAdded(e) {},
});
```

A live query's rows are read as the awaited query's are, with the instance's parsers, `types` and `transform`. kybersql adds four things to postgres.js:

```ts
const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } });
await user`select * from todos`;                                     // as that user: its transactions, reserve(), cursors and watch() too

await sql.query(listTodos, { owner: "ada" });                        // a Standard Query, such as a Reylo import
await using todos = await sql.watch(listTodos, { owner: "ada" });    // live

postgres(url, { replicas: [replica1Url, replica2Url] });             // reads on read replicas, never stale
postgres(url, { watchUrl: standbyUrl });                             // live queries on a standby
```

Everything else is postgres.js's own code, run as it is: its helpers, `sql.begin()`, `reserve()`, `listen()`, `subscribe()`, its errors and types. postgres.js 4.1.1's own test suite passes against it.

A live query is a query's rows, so `.watch()` refuses a query inside `sql.begin()`, one with `.values()` or `.raw()`, a cursor, `forEach()`, a stream, `describe()` and a batch. A parameter postgres.js sends as a type (a `Date`, a `Buffer`, `sql.json()`) is cast to that type in the live query's text. As an identity, `COPY` is refused, and so is a statement that begins or ends a transaction: `user.begin()` makes one.

### Exact values

The `exact` types read six built-in types, and their arrays, as `db.query()` does, in awaited and live rows alike. A type the database creates, such as `hstore` or a domain, is read as postgres.js reads it.

```ts
import postgres, { exact } from "kybersql";

const sql = postgres(url, { types: exact });                         // or { ...exact, ...yourTypes }
// int8         a BigInt, not a string
// timestamptz  ISO 8601 text in UTC to the microsecond, not a Date
// timestamp    its text, not a Date
// date         its text, not a Date
// interval     an ISO 8601 duration, not Postgres's text
// bytea        a Uint8Array, not a Buffer
```

### Tracing

Live queries report on the `kybersql:live` diagnostics channel, beside postgres.js's own.

```ts
import diagnostics from "node:diagnostics_channel";

diagnostics.subscribe("kybersql:live", (e) => {
  // { event: "start", query, rows }
  // { event: "delivery", query, rows, events, txids, resynced }
  // { event: "error", query, error }
});
```

## Queries

```ts
const todos = await db.query(listTodos, { owner: "ada" });           // a Standard Query, such as a Reylo import: Todo[]
const todo = await db.query(getTodo, { id: 7 });                     // Todo | null, by its cardinality
const rows = await db.query<{ n: bigint }>("select count(*) as n from todos where owner = $1", ["ada"]);   // plain SQL: { n: bigint }[], the row typed by hand

await db.transaction(async (tx) => {                                 // BEGIN; COMMIT when it resolves, ROLLBACK when it throws
  await tx.query(addTodo, { owner: "ada", title: "Ship" });
  await tx.transaction(async (sp) => {});                            // nested: a savepoint, undone alone when it throws
}, { isolationLevel: "Serializable" });                              // and readOnly, deferrable

await db.end();
```

`query` takes a Standard Query and its input, or a string with `$1`, `$2` placeholders, an array of values, and the row's type as its type argument. Each value is bound as a parameter, never written into the text.

A nested transaction that throws, or in which a statement failed and was caught, is rolled back to its savepoint: the promise rejects, and the transaction around it goes on. While one is open, statements go on it: one on the transaction around it is refused, since it would be undone with it. A transaction's handle refuses statements from the moment its function settles, and one that would end it (`rollback`, `commit`) is refused too: it ends with its function, committing when that resolves and rolling back when it throws. `rollback to savepoint` runs as written.

### As an identity

`db.as(identity)` is the client run as someone else, over the same pool, with no connection of its own: a role the client's own may `SET ROLE` to, and settings for it, so that row-level security filters each statement as that user's own. A gateway that serves its users is the case. The role is its exact name, for a query and a live query alike: `Admin` is the role created as `"Admin"`, never `admin`.

```ts
const userDb = db.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } });

await userDb.query(listTodos, { owner });                            // as that user, and nothing after it on the connection
await userDb.transaction(async (tx) => {});                          // every statement in it as that user, savepoints included
await using live = await userDb.watch(listTodos, { owner });         // the live query reruns as that user, every time
```

A statement as an identity is sent with its role and settings in one round trip, as one implicit transaction: `set_config(…, true)` for each, then the statement, so they end with its transaction, and so what its `COMMIT` runs (a deferred trigger, a `WITH HOLD` cursor's query) still runs as the identity. Right behind it on the same connection, whatever its outcome, the session is put back as it started: its role (`RESET SESSION AUTHORIZATION`), every setting to its value at the connection's start (`RESET ALL`, so the client's `connection` options and the settings it pins for its decoders stay, and a custom setting reads as empty), and its cursors, `LISTEN`s, session advisory locks, temporary tables, sequences' `currval` and statements prepared in SQL, while postgres.js's own prepared statements stay. So nothing a statement as an identity leaves on the session (a `SET`, a `SET ROLE`, a `set_config(…, false)`, in a trigger's or a `SECURITY DEFINER` function's body too) reaches the next statement on the connection. A role it may not take refuses the statement, which does not run.

Statements as identities run on lanes: up to half of the pool's connections, each reserved while there is work for it, on which many statements and their resets are pipelined in turn. Each reset leaves a token of its own in a setting of the session, last, so that a reset that fails or is cancelled anywhere leaves the token of the one before, and the next statement names the token it expects and does not run without it: so where a reset fails part way (a cancel from elsewhere can land on it), the statements already sent behind it fail before they run, go again on another lane, and the connection is closed rather than given back. A lane with nothing to do goes back to the pool after a few milliseconds, and every lane goes back once its statements are done while anything else waits for a connection, so neither plain statements nor identities' wait out the other. That costs about 1.5 times the time of a plain statement with one in flight, 1.3 times with 10, and 3.3 times with 200 in flight on 10 connections. A statement as an identity with a `signal` takes a connection of its own, since a cancel names the connection, not the statement. A slow one holds up those pipelined behind it on its lane, as on the pool. Being a transaction, it cannot run a procedure that commits (`invalid transaction termination`). A transaction as an identity sets them once, after its `BEGIN`, and puts the session back after its `COMMIT` or `ROLLBACK`.

A plain `db.query` that sets something for its session (`SET search_path = …`) leaves it on whichever pooled connection ran it, as with any pooled client, until a statement as an identity runs there and resets it: give such settings as `connection` options instead, which every connection starts with. A setting that changes the text a value is read from is refused, with a `TypeError` naming it: `DateStyle`, `IntervalStyle`, `extra_float_digits` and `client_encoding`. Every connection starts with `DateStyle` and `extra_float_digits` pinned for the decoders, over a role's or a database's default, unless `connection` sets one. The pinned `DateStyle` takes its date order from the server's configuration, not from a role or a database: on a database set to `DMY`, the app's `'03/04/2026'` is March 4. A role's or a database's `IntervalStyle` is left alone, since it also decides how the app's own intervals read, and under a style other than `postgres` an interval reads as its text. `bytea_output` and `TimeZone` are taken, since both forms of a `bytea` and every zone's offset are read the same.

Live queries with the same statement, parameters, role and settings share one rerun in the worker. So a role that row-level security does not filter (the table's owner, or `BYPASSRLS`), watched with no per-user settings, reruns once for every subscriber, while a role a policy filters by a user's settings reruns once per user, each on one plan where it can.

Statements go through [postgres.js](https://github.com/porsager/postgres) 4.1, which kybersql depends on and does not show: pipelined, many in flight on few connections (`max`, 10 by default). Authentication is trust, cleartext, MD5 or SCRAM-SHA-256 (with channel binding over TLS where the server offers it); TLS follows libpq's `sslmode` (`prefer` by default), and the URL also takes `channel_binding`, `target_session_attrs` and `sslnegotiation`. A `BEGIN` sent outside `db.transaction` is rolled back and refused, since the connection it ran on is shared.

### Prepared statements

Each statement is prepared on a connection the first time it runs there, named and cached by its text, so that every later run skips the parsing and planning and the description of its columns: about 1.4 to 1.6 times the throughput of unnamed statements for small queries in flight together, 1.1 to 1.4 times one at a time. `prepare: false` sends every statement unnamed instead, as libpq's `PQexecParams` does.

```ts
const db = new Postgres(url, { prepare: false });   // for a pooler that hands each transaction another backend; ?prepare=false in the URL too
```

What it costs:

- **A statement fails once in a transaction after a migration.** When a table changes what a cached statement returns (a column added under `select *`, a column retyped or renamed), the server refuses the statement's plan once on each connection: `cached plan must not change result type` (`PostgresError`, code `0A000`). Outside a transaction it runs again, unseen. In a transaction it fails, and the transaction with it, since the server has aborted it; the next one succeeds, so retry it as you would a serialization failure. Three other cases fail the same way, once: a rename on a client of one connection (`max: 1`), which would otherwise run behind statements already sent; `CALL`, `DO` and `EXECUTE`, which may have run other statements already; and any statement whose refusal came from a statement nested in it, such as a function's.
- **A statement keeps its parameters' types from its first parse.** Analyzing it again after a migration keeps them, so a value that still fits the old type is read as that type and cast to the new one, with no error. So a statement that writes and has parameters is never named: it is parsed afresh every time, which costs a write about 0 to 15% of its throughput. A statement counts as writing when `INSERT`, `UPDATE`, `DELETE` or `MERGE` is a word anywhere in it outside strings, quoted names and comments, a `WITH` that writes included. What is left:
  - A read keeps them too. Run `select count(*) from t where at < $1` while `at` is a `timestamp`, then retype it to `timestamptz`: on that connection, `'2026-06-01 12:00:00+05'` is still read as a `timestamp`, its offset dropped, while a new connection compares the instant. It lasts until the connection is replaced, which postgres.js does after 30 to 60 minutes of its life; restart the client after such a migration to be sure sooner.
  - A write inside a function, which the statement calls (`select add_todo($1)`), is read as a read, and stays named.
  - `prepare: false` names nothing, and has neither.
- **Poolers.** A transaction-mode pooler without prepared-statement support (PgBouncer before 1.21, or `max_prepared_statements = 0`) hands the next transaction a backend that does not have the statement. Use `prepare: false` behind one.
- **Plans.** After five runs Postgres may keep a generic plan for a statement, as with any prepared statement, which can be worse than a custom one on skewed data. `plan_cache_mode` is the setting (`{ connection: { plan_cache_mode: "force_custom_plan" } }`).
- **Memory.** Each connection keeps 1,000 statements, closing the one it prepared longest ago however often it is used, and the client names 2,000 texts at most, so SQL with its values written into the text churns the cache, and a statement in constant use with it. Bind them as parameters.

Live queries are not affected: each runs inside the server, on a plan the worker keeps, and their calls are unnamed.

### Cancelling

Every statement takes a signal in the options after its parameters or input, a query with no input taking `undefined` for it:

```ts
await db.query(listTodos, { owner: "ada" }, { signal });
await db.query(listAll, undefined, { signal });
await tx.query<Todo>("select id, title from todos", [], { signal: AbortSignal.timeout(500) });   // a timeout for one call
```

When the signal aborts, a statement still waiting for a connection is never sent, and the server is asked to stop one that is running. Either way the promise rejects with the signal's reason, once the statement has stopped; one that finished first keeps its result.

A statement with a signal holds a connection of its own while it runs, because a cancel request names a backend rather than a statement: pipelined, it could stop another caller's statement behind this one. That gives up pipelining for it, at about 1.3 to 1.5 times the time per statement with few in flight and about 5 times with 200 in flight on 10 connections, so pass a signal where you mean to abort. Once an abort has sent a cancel request, the connection is closed rather than given back to the pool, in a transaction once it ends: the request can still arrive after the statement has stopped, and would stop whatever ran there next. For a limit on every statement, set Postgres's own: `{ connection: { statement_timeout: "5000" } }`.

In a transaction the statements share its connection, so a cancel can reach only that transaction's own statements, and a statement already sent behind another can run before its cancel arrives: its promise says which happened. A statement stopped there fails the transaction, as any failed statement does.

Plain SQL gets one value per type, as a Reylo import does: `bool` a boolean, `int2` `int4` `oid` `float4` `float8` a number, `int8` a BigInt, `numeric` its exact text, `timestamptz` the instant in UTC as ISO 8601 text (a year past 9999 or before 1 in the extended form, `+012345` or `-000001`), `date` its text and `timestamp` the wall-clock text (a year outside 0000 to 9999 in the extended form here too), `interval` an ISO 8601 duration, `json` and `jsonb` the parsed value, `bytea` a Uint8Array, every built-in array type an array, and every other type its text. No value is a Date, which cannot hold a timestamp's microseconds. Postgres takes neither the extended year form nor a negative duration's leading minus (`-P1D`) as input, so such a value bound back as a parameter is refused: bind Postgres's own text instead (`12345-01-01`, `P-1D`). Types a database creates are read from the catalog the first time a result has one, once per client: an enum's or a domain's array is an array, `hstore` an object of its keys, pgvector's `vector` and `halfvec` an array of numbers, and any other (an enum, a composite, a range) its text.

A Standard Query (`~standard.query`: `dialect`, `text`, `encode`, `decode`) decodes its own rows: kybersql binds what `encode` returns, reads every row as text, and returns what `decode` returns. A query for another database is refused.

### Read replicas

Reads can go to physical standbys of the primary, and each read still sees every commit that was visible on the primary when it was issued, from any client or process. The `replicas` option takes their URLs. Each is resolved with the client's options, as `watchUrl` is, and not with the primary URL's, so a replica URL names its own user, password and settings.

```ts
const db = new Postgres(primaryUrl, { replicas: [replica1Url, replica2Url] });

await db.query(updateProfile, { id, name });                         // the primary
const profile = await db.query(getProfile, { id });                  // a replica, which sees the update
await db.transaction(async (tx) => {});                              // always the primary
```

Before each replica read, the client asks the primary for its WAL insert position. Reads that start while an ask is on its way share the next one. On Postgres 19 the replica waits up to 50 ms to replay that position (`WAIT FOR LSN`), in the same round trip as the statement and on a connection reserved for it. Before 19 the replica polls its own replay position every millisecond for up to 50 ms instead, in the same round trip.

The checks call these functions, which Postgres grants to `PUBLIC`. Where the role may not run one, its reads run on the primary and a warning names the function.

```sql
-- on the primary
pg_current_wal_insert_lsn(), pg_walfile_name(pg_lsn), pg_control_system()
-- on each replica
pg_control_system(), pg_control_checkpoint()
-- on each replica, before Postgres 19
pg_last_wal_replay_lsn(), pg_is_in_recovery()
```

A `db.query()` or `db.as(…).query()` goes to the replicas in turn when its statement starts with `SELECT`, `WITH`, `VALUES` or `TABLE`. Everything else runs on the primary:

- transactions, writes, `SHOW`, and a text of several statements, which `sql.unsafe` sends whole;
- a read that names anything `pg_`, the server's own functions and views: advisory locks, `pg_notify`, `pg_is_in_recovery()`, `pg_stat_activity` and the like act on or describe the server they run on;
- a read that locks rows, uses a sequence or reads its `last_value`, calls `set_config`, `setseed` or dblink, or creates a table with `SELECT INTO`;
- a read that names `in_hot_standby`, `transaction_read_only` or `default_transaction_read_only`, which differ on a standby.

This is decided by the text outside comments, string literals and dollar quotes. A function the statement calls can still do one of these things inside it, on the replica, where it acts on the replica's session and server. The text cannot tell a sequence from a table either, so `SELECT * FROM s` on a sequence reads the replica's copy, up to 32 values ahead of the primary's.

The read runs again on the primary when the replica:

- has not replayed the position within 50 ms, which includes a commit made with `synchronous_commit = off` that the primary has not flushed yet, or is paused. The statement behind the check is cancelled there, not waited for.
- has all `max` of its connections busy for a second.
- refuses the statement as read-only (a function that writes), so the write happens once, on the primary.
- ends it with a recovery conflict, or with an error only a standby gives: an unlogged table, a function that needs a primary, or a table it does not have, such as a temporary one on a primary's session.

In each of those cases the replica keeps getting reads. In these it is skipped for 5 seconds:

- it is on another timeline than the primary, for a while after a failover;
- it is out of recovery;
- it is shutting down or starting;
- it cannot be reached, or its checks have not answered within a second;
- its role may not run one of the checks.

A replica's timeline is read from its last restartpoint, and from its WAL receiver when the replica URL's role has `pg_read_all_stats`. Without that role, a replica that follows a standby promoted while the old primary still takes writes can be read on until its next restartpoint, and shows that standby's history.

A replica that is not proven a standby of the primary is never read on, and a warning names it: a standby of another cluster, or a server whose system identifier the role may not read, on the primary or the replica. Any other error is the statement's own, and is returned as it is.

Each replica URL must reach one server for each connection. A transaction pooler in front of several standbys could run the check on one and the statement on another. Each replica has a pool of `max` connections. Live queries do not use `replicas`: they run where `watchUrl` says.

## Live queries

```ts
await using live = await db.watch(listTodos, { owner: "ada" }, {   // a Standard Query; resolves once its first result is in
  onAdded(e) {},                                                   // { row, newIndex, key, txids }
  onChanged(e) {},                                                 // { row, previous, oldIndex, newIndex, key, txids }
  onRemoved(e) {},                                                 // { row, oldIndex, key, txids }
  onValue(value) {},                                               // the whole result after each change, never for the first
  onError(e) {},                                                   // the live query failed, after it resolved
  key: (t) => t.id,                                                // and signal, onWaiting; for a role, db.as(identity).watch(…)
});
await using live2 = await db.watch<Row>("select id, title from todos where owner = $1 order by id", ["ada"], { key: (r) => r.id, onAdded(e) {} });   // plain SQL

live.initialData;                                 // the first result, frozen: never mutated
live.data;                                        // the result now, kept current by every change (a list in place)
for await (const e of live) …                     // the changes, from when the loop starts; ending it ends only the loop
for await (const b of live.batches()) …           // { events, value, txids, resynced } per delivery of changes
live.runCount; live.status; live.repairCount;             // how many times it ran, its state, how often its result was made again
await live.sync();                                // the result reflects every transaction committed before the call
await live.awaitTxId(txid);                       // …and this one, once it commits (pg_current_xact_id()::text)
await live.close();                               // or `await using`, or the signal
```

`watch()` resolves once the first result is in, and rejects with the query's error, or with a refusal (below). Then every commit that changes the result is delivered, in order, to the handlers, to `data`, and to the handle's readers; the first result is no event. Nothing is delivered before the handle is out, so a handler can use it, and a reader started on it misses no change. With several `watch()`es awaited together (`Promise.all`), a handler can run before the others resolve.

A live query that fails after that (its statement fails or is refused, a typed query's columns change, or its connection cannot read its results, as when its role loses the right or the extension is dropped) ends: `status` becomes `error`, `onError` is called, and every reader's next step, `sync()` and `awaitTxId()` throw the `LiveError`. With no `onError` and no reader, the client emits a process warning. A connection that is lost is not a failure: it connects again, and what it missed is read again as a resync, for as long as that takes.

| `status` | When |
| --- | --- |
| `connecting` | Before the first result, and whenever the result may not be current: the worker was replaced or restarted, the client lost its connection to the server or its lease, or the result is being made again |
| `live` | The result follows every commit |
| `closed` | After `close()` |
| `error` | The live query failed |

A worker that ends takes every result's upkeep with it, and the next one starts only once every transaction open at that moment has ended, anywhere in the server. Until its first result arrives, as a resync, `status` is `connecting` and `data` is the last result delivered.

A reader that stops reading holds what it has not read, so that a `for await` stuck on an `await` of its own, or an iterator asked for and never read, cannot fill the process: at about 256 MB behind, its changes are dropped and its next read throws a `LiveError`. The live query goes on, and `data` with it; a new loop reads the changes from there. A handler has no queue, since it runs as each change arrives.

A result that is a list gets row events, in Firestore's shape, each index counted as if the events before it in its batch had been applied: `added` (`row`, `newIndex`), `removed` (`row`, `oldIndex`), `changed` (`row`, `previous`, `oldIndex`, `newIndex`), a row that changed in place or moved. Rows are matched by the `key` option when given, else by the query's own key (a Reylo import's, which Reylo infers from the tables' unique keys: `id` for `select id, title from todos …`), else by their whole content, so a row with no key that changes is removed and added; an event's `key` is that identity, the `key` option's value or the key columns' values as an object (`{ id: 7 }`). Any other result (an object, `null`, a count) gets `changed` alone, with its `value` and `previous`; row handlers on it are a type error. Each batch names the transactions it is the first to show (`txids`, as `pg_current_xact_id()::text` prints them).

A Standard Query's `cardinality` says whether its result is a list: `many` is a list of rows, with row events, and `one`, `maybeOne` and `none` are one value, with a `changed` event, even where that value is an array (`select array_agg(id) from t`). A query with no `cardinality`, and plain SQL, is a list where its output is an array.

A watched list needs a total order, so that each row's position is the result's own: a Standard Query whose output is a list says so with `ordered: true` (Reylo sets it when the ORDER BY ends with a column unique among the rows), and one that does not is refused, by the type check and at run time, saying to end the ORDER BY with a unique column. Plain SQL is not checked: end its `ORDER BY` with a unique column yourself.

Live queries need the [kyber](../extension/README.md) extension, created in the database (`CREATE EXTENSION kyber`, with `wal_level = logical` before Postgres 19); without it, one refuses to start and says what to do. The extension's worker reruns each live query inside Postgres and sends only the edits of each changed result: one `kyber.subscribe` per query and one connection waiting in `kyber.next`, an ordinary connection each.

Read-your-writes: after a write commits, `await live.awaitTxId(txid)` (or `live.sync()`) resolves once `live.data` reflects it, whether the write changed the result, changed nothing in it, or touched nothing it read. It rejects for a transaction that rolled back, and after `timeout` (10 seconds by default).

A warning the worker sends about a live query, that its reruns take long or that its share of the worker holds it back, is a process warning (`KyberWarning`), at most once a minute for each, and the query goes on.

Live queries run on a database of any encoding. In a `SQL_ASCII` database, whose server sends its bytes as they are, a value that is not UTF-8 ends the live query that reads it, since a client would read another value.

A live query runs under the settings a query on this client would have: what the role and database set with `ALTER ROLE … SET` and `ALTER DATABASE … SET`, then this client's `connection` options and the URL's `options`, then `as.settings`. A `SET` run on one connection is not among them, so put it in `connection` or `as.settings`. A client made elsewhere and handed to `Postgres` says only what `as.settings` says.

A live query is one `SELECT`, and refuses what no commit can report, with the reason: the clock (`now()`, `CURRENT_TIMESTAMP`, and the literals `'now'`, `'today'`, `'tomorrow'` and `'yesterday'` cast to a date or time) and `random()`, in the statement, a view, a SQL function or a PL/pgSQL function's body; sequences, system catalogs, unlogged and temporary tables, materialized views, foreign tables. What it cannot see goes stale silently: a clock read by PL/Python and its like, and a column's text cast to a time at run time, such as `label::timestamptz` where `label` is `'now'`.

The worker's first slot in a database waits for every transaction running then to end. `onWaiting` hears what it waits for while that lasts, with the blockers it may name; without it, the wait is a process warning.

### On a standby

From Postgres 16, live queries can run on a physical standby, with kyber's files installed there:

```ts
const db = new Postgres(primaryUrl, { watchUrl: standbyUrl });
```

Every other statement stays on the primary. `sync()` and `awaitTxId()` take their position from the primary, then wait for the standby to get there, so a standby that falls behind makes them wait, and time out, while the result stays one Postgres returned. A restart, a promotion or a lost slot on the standby makes each live query subscribe again, delivered as a resync, not an error ([../docs/design.md](../docs/design.md#on-a-standby)).

A server in front of Postgres can route live queries to a standby itself, so the app keeps one URL. When no `watchUrl` is given and the startup reply of this client's connection carries the parameter `kyber.live = routed`, the client runs live queries as if given `{ watchUrl: <the same URL> }`, on connections whose startup packet adds the setting `kyber.live = on`, for that server to route. The setting goes only to a server that announced it, since a pooler such as PgBouncer refuses startup settings it does not know.

## Tests

```sh
KYBER_PRELOAD=1 ../scripts/cluster.sh start "$(pg_config --bindir)" 56410                   # kyber installed for that Postgres first
psql -h 127.0.0.1 -p 56410 -U postgres -c "create extension kyber"
KYBER_TEST_PG=postgres://postgres@127.0.0.1:56410/postgres nub run test                    # the driver and live queries
KYBER_ORACLE=20 KYBER_TEST_PG=… nub run test                                                # and the oracle, 20 rounds
node bench/bytes.ts                                                                         # what a live query sends (KYBER_BENCH_PG, KYBER_BENCH_WIDTH)
```

The live tests skip, saying so, without the extension created in the test database. `KYBER_TEST_BIN` and `KYBER_TEST_PORT` turn on `test/replica.test.ts` and `test/replicas.test.ts`, on clusters of their own.
