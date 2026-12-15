# kybersql

A Postgres client whose queries can also be read live.

It is part of [Kyber](../README.md), a preview for Postgres 14 to 19 (some hosted providers may not allow arbitrary extension installations), and runs in a server process, on Node 18.18 or later in the 18 line and 20.4 or later. A file that uses `await using`, as these examples do, needs Node 24 to run as written; for older Node, compile it with TypeScript to ES2022 or lower. Live queries need the [kyber](../extension/README.md) extension in the database; every other query runs on any Postgres.

```ts
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL);                      // postgres.js's options, as it reads them

const todos = await sql`select id, title from todos where owner = ${owner} order by id`;

await using live = await sql`select id, title from todos where owner = ${owner} order by id`.watch({
  key: (todo) => todo.id,                                            // what identifies a row, so an update reads as a change
  onAdded(e) {},
});
```

The client is [postgres.js](https://github.com/porsager/postgres) 4.1's `postgres()`, with live queries. The default export is the same function, so existing postgres.js imports only need a new package name.

## What kybersql adds

The client adds live queries, identities, Standard Queries, and connections to postgres.js:

```ts
const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } });
await user`select * from todos`;                                     // as that user: its transactions, reserve(), cursors and watch() too

await sql.query(listTodos, { owner: "ada" });                        // a Standard Query, such as a Reylo import
await using todos = await sql.watch(listTodos, { owner: "ada" });    // live

postgres(url, { replicas: [replica1Url, replica2Url] });             // reads on read replicas, never stale
postgres(url, { watchUrl: standbyUrl });                             // live queries on a standby

const conn = await sql.openConnection();                             // rows that end with one of the app's clients
```

Everything else is postgres.js's own code, run as it is: its helpers, `sql.begin()`, `reserve()`, `listen()`, `subscribe()`, its errors and types. Its test suite, at 4.1.1, passes against kybersql.

A live query's rows are read as the awaited query's are, with the instance's parsers, `types` and `transform`, and the query's own `.parsers()`. A parameter postgres.js sends as a type (a `Date`, a `Buffer`, `sql.json()`) is cast to that type in the live query's text. Since a live query is a query's rows, `.watch()` refuses:

- a query inside `sql.begin()`;
- a query with `.values()` or `.raw()`;
- a batch, a cursor, `forEach()`, a stream and `describe()`.

### TLS in connection URLs

To check the server's certificate and require TLS 1.3:

```ts
const sql = postgres("postgres://db.example.com/app?sslmode=verify-full&ssl_min_protocol_version=TLSv1.3");
```

The URL's `ssl_min_protocol_version` and `ssl_max_protocol_version` narrow the range in Node's `ssl` options. A limit requires TLS and defaults to `verify-full` when no mode is set. It cannot be combined with `prefer`, `allow`, `disable`, a custom socket, or a prebuilt TLS context.

For existing connection strings, `requiressl=1` requires encryption but does not by itself check the server's identity. Kybersql accepts `gssencmode=disable` because postgres.js uses no GSS encryption.

### Exact values

The `exact` types read six built-in types, and their arrays, exactly, in awaited and live rows alike. A type the database creates, such as `hstore` or a domain, is read as postgres.js reads it.

```ts
import { postgres, exact } from "kybersql";

const sql = postgres(url, { types: exact });                         // or { ...exact, ...yourTypes }
// int8         a BigInt, not a string
// timestamptz  ISO 8601 text in UTC to the microsecond, not a Date
// timestamp    ISO 8601 text with no zone, not a Date
// date         its text, not a Date
// interval     an ISO 8601 duration, not Postgres's text
// bytea        a Uint8Array, not a Buffer
```

A date, a time or an interval that the session prints in another DateStyle or IntervalStyle than Postgres's default is refused, with the setting to change.

Postgres takes neither the extended year form (`+012345`) nor a negative duration's leading minus (`-P1D`) as input, so such a value bound back as a parameter is refused. Bind Postgres's own text instead (`12345-01-01`, `P-1D`).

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

A Standard Query runs through `sql.query()`, its input in and its output back, in a transaction and as an identity too.

```ts
const todos = await sql.query(listTodos, { owner: "ada" });          // a Standard Query, such as a Reylo import: Todo[]
const todo = await sql.query(getTodo, { id: 7 });                    // Todo | null, by its cardinality

await sql.begin(async (tx) => {                                      // postgres.js's transaction
  await tx.query(addTodo, { owner: "ada", title: "Ship" });
});
```

The client binds what the query's `encode` returns, reads every row as the server's text, and returns what its `decode` returns, or what its columns' decoders and `output` make of it. A query for another database is refused, and so is a typed query whose statement returns other columns than it was typed for: the database has changed since. An instance whose `transform` has a `row` refuses it, since postgres.js hands that every row, the raw ones too.

### As an identity

An identity's client, `sql.as(identity)`, runs as someone else over the same pool. It takes a role the client's own may `SET ROLE` to, and settings for it, so that row-level security filters each statement as that user's own. The role is its exact name, for a query and a live query alike: `Admin` is the role created as `"Admin"`, never `admin`.

```ts
const user = sql.as({ role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } });

await user.query(listTodos, { owner });                              // as that user, and nothing after it on the connection
await user.begin(async (tx) => {});                                  // every statement in it as that user, savepoints included
await using live = await user.watch(listTodos, { owner });           // the live query reruns as that user, every time
```

A statement as an identity is sent with its role and settings in one round trip, as one implicit transaction: `set_config(…, true)` for each, then the statement. So they end with its transaction, and what its `COMMIT` runs (a deferred trigger, a `WITH HOLD` cursor's query) still runs as the identity.

Right behind it on the same connection, whatever its outcome, the session is put back as it started:

- its role, with `RESET SESSION AUTHORIZATION`;
- every setting, to its value at the connection's start, with `RESET ALL`, so the client's `connection` options stay and a custom setting reads as empty;
- its cursors, `LISTEN`s, session advisory locks, temporary tables, sequences' `currval` and statements prepared in SQL, while postgres.js's own prepared statements stay.

So nothing a statement as an identity leaves on the session reaches the next statement on the connection: a `SET`, a `SET ROLE` or a `set_config(…, false)`, in a trigger's or a `SECURITY DEFINER` function's body too. A role it may not take refuses the statement, which does not run.

Statements as identities run on lanes: up to half of the pool's connections, each reserved while there is work for it, on which many statements and their resets are pipelined in turn. Each reset leaves a token of its own in a setting of the session, and the next statement names the token it expects and does not run without it. So where a reset fails part way (a cancel from elsewhere can land on it), the statements sent behind it fail before they run and go again on another lane, and the connection is closed rather than given back. A lane with nothing to do goes back to the pool after a few milliseconds. A statement with a signal takes a connection of its own, since a cancel names the connection, not the statement.

As an identity, a statement that begins or ends a transaction is refused, since it would leave the transaction that sets the identity: `user.begin()` makes one, and refuses a `COMMIT` inside it. A text of several statements runs in a transaction of its own, and `COPY` is refused.

Live queries with the same statement, parameters, role and settings share one rerun in the worker. Within one client they also share one subscription, so the worker sends each change once and the client parses it once, however many `watch()`es there are ([below](#shared-subscriptions)). So a role that row-level security does not filter (the table's owner, or `BYPASSRLS`), watched with no per-user settings, reruns once for every subscriber, while a role a policy filters by a user's settings reruns once per user, each on one plan where it can.

### Connections

Rows that belong to one of the app's own clients, such as a cursor or a presence row, can end with it. Each `sql.openConnection()` is a row of `kyber.connections`, and a row written with its settings takes its id.

```sql
create table cursors (
  connection_id uuid not null default kyber.connection_id() references kyber.connections on delete cascade,
  x int,
  y int
);
```

```ts
const conn = await sql.openConnection();
await sql.as({ settings: conn.settings })`insert into cursors (x, y) values (${x}, ${y})`;  // connection_id is conn.id
socket.on("close", () => conn.close());                                                    // its cursors go too

sql.as({ role: "authenticated", settings: { "request.jwt.claims": claims, ...conn.settings } });  // beside a user's identity
```

The client opens one proxy for its connections, renews it every third of `proxyLapse` (30 s by default), and closes it at `sql.end()`. A process that dies stops renewing it, and its connections and their rows go within the lapse. A connection's `ended` resolves to `"closed"` or `"lapsed"`. It needs kyber preloaded ([the extension's rules](../extension/README.md#connections)).

### Prepared statements

Each statement is prepared on a connection the first time it runs there, named by its text, as postgres.js prepares it. A prepared statement keeps its parameters' types from its first parse.

```ts
const sql = postgres(url, { prepare: false });                       // every statement unnamed, for a pooler that hands each transaction another backend
const sql = postgres(url, { prepareWrites: false });                 // a statement that writes, with parameters, parsed afresh every time
```

After a migration retypes a column, a prepared write reads a value that still fits the old type as that type, and casts it to the new one, with no error. With `prepareWrites: false` such a write is parsed afresh, in a transaction and on a reserved connection too.

A statement counts as writing when `INSERT`, `UPDATE`, `DELETE` or `MERGE` is a word anywhere in it outside strings, quoted names and comments, a `WITH` that writes included. A write inside a function the statement calls (`select add_todo($1)`) reads as a read, and stays prepared. Live queries are not affected: each runs inside the server, on a plan the worker keeps.

### Cancelling

A query's `.signal()` cancels it when the signal aborts. A Standard Query takes the signal after its input, a query with no input taking `undefined` for it.

```ts
await sql`select id, title from todos`.signal(AbortSignal.timeout(500));    // a timeout for one call
await sql.query(listTodos, { owner: "ada" }, { signal });
await sql.query(listAll, undefined, { signal });
```

A cancel request names a backend, not a statement. It can arrive after the statement has ended, and stop whatever runs next on that connection.

```ts
const sql = postgres(url, { isolateCancels: true });                 // a statement with a signal on a connection of its own
```

With `isolateCancels: true`, outside a transaction and a reserved connection, the connection is closed rather than given back once an abort has sent a cancel. As an identity, a statement with a signal always runs so.

### Read replicas

Reads can go to physical standbys of the primary, and each read still sees every commit that was visible on the primary when it was issued, from any client or process. Each replica URL is resolved with the client's options, as `watchUrl` is, and not with the primary URL's, so it names its own user, password and settings.

```ts
const sql = postgres(primaryUrl, { replicas: [replica1Url, replica2Url] });

await sql.query(updateProfile, { id, name });                        // the primary
const profile = await sql.query(getProfile, { id });                 // a replica, which sees the update
await sql.begin(async (tx) => {});                                   // always the primary
```

Before each replica read, the client asks the primary for its WAL insert position. Reads that start while an ask is on its way share the next one. On Postgres 19 the replica waits up to 50 ms to replay that position (`WAIT FOR LSN`), in the same round trip as the statement and on a connection reserved for it. Before 19 the replica polls its own replay position every millisecond for up to 50 ms instead, in the same round trip.

The checks call these functions, which Postgres grants to `PUBLIC`. Where the role may not run one, or the host does not support it, its reads run on the primary and a warning names the function.

```sql
-- on the primary
pg_current_wal_insert_lsn(), pg_walfile_name(pg_lsn), pg_control_system()
-- on each replica
pg_control_system(), pg_control_checkpoint()
-- on each replica, before Postgres 19
pg_last_wal_replay_lsn(), pg_is_in_recovery()
```

A query outside a transaction, as the client's role or an identity's, goes to the replicas in turn when its statement starts with `SELECT`, `WITH`, `VALUES` or `TABLE`. Everything else runs on the primary:

- transactions, reserved connections, writes, `SHOW`, and a text of several statements, which `sql.unsafe` sends whole;
- a batch, a cursor, `forEach()`, a stream and `describe()`;
- a read that names anything `pg_`, the server's own functions and views: advisory locks, `pg_notify`, `pg_is_in_recovery()`, `pg_stat_activity` and the like act on or describe the server they run on;
- a read that locks rows, uses a sequence or reads its `last_value`, calls `set_config`, `setseed` or dblink, or creates a table with `SELECT INTO`;
- a read that names `in_hot_standby`, `transaction_read_only` or `default_transaction_read_only`, which differ on a standby.

This is decided by the text outside comments, string literals and dollar quotes. A function the statement calls can still do one of these things inside it, on the replica, where it acts on the replica's session and server. The text cannot tell a sequence from a table either, so `SELECT * FROM s` on a sequence reads the replica's copy, up to 32 values ahead of the primary's.

The read runs again on the primary when the replica:

- has not replayed the position within 50 ms, which includes a commit made with `synchronous_commit = off`, or to a table with a [loss window](../extension/README.md#loss-windows), that the primary has not flushed yet, or is paused. The statement behind the check is cancelled there, not waited for.
- has all `max` of its connections busy for a second.
- refuses the statement as read-only (a function that writes), so the write happens once, on the primary.
- ends it with a recovery conflict, or with an error only a standby gives: an unlogged table, a function that needs a primary, or a table it does not have, such as a temporary one on a primary's session.
- loses the connection the read is on.

In each of those cases the replica keeps getting reads. In these it is skipped for 5 seconds:

- it is on another timeline than the primary, for a while after a failover;
- it is out of recovery;
- it is shutting down or starting;
- it cannot be reached, or its checks have not answered within a second;
- its role may not run one of the checks, or the host does not support it.

A replica's timeline is read from its last restartpoint, and from its WAL receiver when the replica URL's role has `pg_read_all_stats`. Without that role, a replica that follows a standby promoted while the old primary still takes writes can be read on until its next restartpoint, and shows that standby's history.

A replica that is not proven a standby of the primary is never read on, and a warning names it: a standby of another cluster, or a server whose system identifier the role may not read, on the primary or the replica. Any other error is the statement's own, and is returned as it is.

Each replica URL must reach one server for each connection. A transaction pooler in front of several standbys could run the check on one and the statement on another. Each replica has a pool of `max` connections. Live queries do not use `replicas`: they run where `watchUrl` says.

## Live queries

For row changes alone, use `.changes()`:

```ts
type Todo = { id: number; title: string };
const todos = sql<Todo[]>`select id, title from todos where owner = ${owner} order by id`;
const key = (row: Todo) => row.id;

for await (const change of todos.changes({ key })) {
  console.log(change.kind, change.row);
  break;                                          // closes only this loop
}
```

Each loop starts on its first read and skips the initial result. A write during startup can already be in that result.

For the current rows and every change after the first result, use one watch:

```ts
await using live = await todos.watch({ key, onValue: rows => console.log(rows) });
console.log(live.initialData);                     // the callback only sees later changes
for await (const change of live) {
  console.log(change.kind, live.data);             // current rows
}
```

Start the loop before the next `await`. A separate call to `.changes()` starts from its own snapshot.

### Watch options

`sql.watch` watches a tagged template, a plain SQL string, a `sql\`…\`` query, or a Standard Query, resolving once its first result is in with a handle to it. Every `sql\`…\`` query also carries `.watch(options)`.

```ts
await using live = await sql.watch<{ id: number; title: string }[]>`
  select id, title from todos where owner = ${"ada"} order by id
`;
await using live2 = await sql.watch<{ id: number; title: string }[]>(
  "select id, title from todos where owner = $1 order by id",
  ["ada"],
  { key: (r) => r.id },                                            // optional: key, signal, onWaiting, share, together, onAdded/onChanged/onRemoved/onValue/onError
);
await using live3 = await sql.watch(listTodos, { owner: "ada" }, { // a Standard Query; resolves once its first result is in
  onAdded(e) {},                                                   // { row, newIndex, key, txids }
  onChanged(e) {},                                                 // { row, previous, oldIndex, newIndex, key, txids }
  onRemoved(e) {},                                                 // { row, oldIndex, key, txids }
  onValue(value) {},                                               // the whole result after each change, never for the first
  onError(e) {},                                                   // the live query failed, after it resolved
  key: (t) => t.id,                                                // and signal, onWaiting, share; for a role, sql.as(identity).watch(…)
});
await using live4 = await sql`select id, title from todos where owner = ${"ada"} order by id`.watch({ key: (r) => r.id, onAdded(e) {} });   // a query of postgres.js's

live.initialData;                                 // the first result, frozen: never mutated
live.data;                                        // the result now, kept current by every change (a list in place)
for await (const e of live) …                     // the changes, from when the loop starts; ending it ends only the loop
for await (const b of live.batches()) …           // { events, value, txids, resynced } per delivery of changes
live.runCount; live.status; live.repairCount;             // how many times it ran, its state, how often its result was made again
await live.sync();                                // the result reflects every transaction committed before the call
await live.awaitTxId(txid);                       // …and this one, once it commits (pg_current_xact_id()::text)
await live.close();                               // or `await using`, or the signal
```

A list's `data` is one array for the life of the live query, edited in place. A row whose values a commit changes is a new object, and every other row keeps its own, even one that moved:

```ts
const list = live.data, row = list[3], other = list[0];
// a commit changes row 3, and nothing else
live.data === list;     // true: the list is edited in place
live.data[3] === row;   // false: a changed row is a new object
live.data[0] === other; // true
```

A one-row result, `null`, or a value such as a count is replaced when it changes. `onValue` gets a new array each time, and `initialData` never changes. A result read again (a batch's `resynced`) keeps its array, but every row in it is a new object.

A watch rejects with the query's error or a refusal. The first result is not a change event. The driver delivers changes in order to the handlers, `data` and the handle's readers. Delivery waits until the handle is out, so a handler can use it. With several watches awaited together (`Promise.all`), a handler can run before the others resolve.

The live queries of one client that a commit reached deliver it together, so its handlers see the commit in all of them at once. A cheap query waits for a slower one, up to 50 ms, and one whose runs take 10 ms or more delivers on its own. A commit whose queries on one client take longer than 50 ms to run between them can arrive in more than one delivery ([../docs/design.md](../docs/design.md#delivery)). To deliver each commit as soon as one query has it:

```ts
await using unread = await sql`select count(*)::int as n from messages where to_id = ${me} and not read`.watch({ together: false });
```

A live query that fails after that (its statement fails or is refused, a typed query's columns change, or its connection cannot read its results, as when its role loses the right or the extension is dropped) ends: `status` becomes `error`, `onError` is called, and every reader's next step, `sync()` and `awaitTxId()` throw the `LiveError`. With no `onError` and no reader, the client emits a process warning. A handler that throws, or returns a promise that rejects, ends its live query the same way, with what it threw. A connection that is lost is not a failure: it connects again, and what it missed is read again as a resync, for as long as that takes.

| `status` | When |
| --- | --- |
| `connecting` | Before the first result, and whenever the result may not be current: the worker was replaced or restarted, the client lost its connection to the server or its lease, or the result is being made again |
| `live` | The result follows every commit |
| `closed` | After `close()` |
| `error` | The live query failed |

A worker that ends takes every result's upkeep with it, and the next one starts only once every transaction open at that moment has ended, anywhere in the server. Until its first result arrives, as a resync, `status` is `connecting` and `data` is the last result delivered.

A reader that stops reading holds what it has not read, so that a `for await` stuck on an `await` of its own, or an iterator asked for and never read, cannot fill the process: at about 256 MB behind, its changes are dropped and its next read throws a `LiveError`. The live query goes on, and `data` with it; a new loop reads the changes from there. A handler has no queue, since it runs as each change arrives.

A result that is a list gets row events, in Firestore's shape, each index counted as if the events before it in its batch had been applied: `added` (`row`, `newIndex`), `removed` (`row`, `oldIndex`), `changed` (`row`, `previous`, `oldIndex`, `newIndex`), a row that changed in place or moved. No more rows move than must: one row moved past a thousand others is one `changed`. Rows are matched by the `key` option when given, else by the query's own key (a Reylo import's, which Reylo infers from the tables' unique keys: `id` for `select id, title from todos …`), else by their whole content, so a row with no key that changes is removed and added; an event's `key` is that identity, the `key` option's value or the key columns' values as an object (`{ id: 7 }`). Any other result (an object, `null`, a count) gets `changed` alone, with its `value` and `previous`; row handlers on it are a type error. Each batch names the transactions it is the first to show (`txids`, as `pg_current_xact_id()::text` prints them). Under a steady stream of DDL (`CREATE TEMP TABLE` counts), or on a standby that replays faster than it decodes, a transaction can be decoded only after the run that shows it. No batch names that one, and `.awaitTxId()` still hears of it.

A Standard Query's `cardinality` says whether its result is a list: `many` is a list of rows, with row events, and `one`, `maybeOne` and `none` are one value, with a `changed` event, even where that value is an array (`select array_agg(id) from t`). A query with no `cardinality`, and a query of postgres.js's, is a list where its output is an array.

A list comes in the order Postgres returns it, a Standard Query's as SQL written by hand. Rows that tie on the `ORDER BY` are in the order a run returns them. With no `ORDER BY`, the rows are a multiset: a row that didn't change keeps its place, a changed row takes its old one's, and a new row goes last. End the `ORDER BY` with a unique column to fix every row's position.

Live queries need the [kyber](../extension/README.md) extension, created in the database (`CREATE EXTENSION kyber`, with `wal_level = logical` before Postgres 19); without it, one refuses to start and says what to do. The extension's worker reruns each live query inside Postgres and sends only the edits of each changed result: one `kyber.subscribe` per distinct query and one connection waiting in `kyber.next`, an ordinary connection each.

Read-your-writes: after a write commits, `await live.awaitTxId(txid)` (or `live.sync()`) resolves once `live.data` reflects it, whether the write changed the result, changed nothing in it, or touched nothing it read. It rejects for a transaction that rolled back, and after `timeout` (10 seconds by default). `sync()` costs one round trip. `awaitTxId()` usually costs none, since the server reports which commits its results show; otherwise it costs one.

A warning the worker sends about a live query, that its reruns take long or that its share of the worker holds it back, is a process warning (`KyberWarning`), at most once a minute for each, and the query goes on.

Live queries run on a database of any encoding. In a `SQL_ASCII` database, whose server sends its bytes as they are, a value that is not UTF-8 ends the live query that reads it, since a client would read another value.

A live query runs under the settings a query on this client would have: what the role and database set with `ALTER ROLE … SET` and `ALTER DATABASE … SET`, then the client's `connection` options, then the identity's settings. A `SET` run on one connection is not among them, so put it in `connection` or the identity's settings.

A live query is one `SELECT`, and refuses what no commit can report, with the reason: the clock (`now()`, `CURRENT_TIMESTAMP`, and the literals `'now'`, `'today'`, `'tomorrow'` and `'yesterday'` cast to a date or time) and `random()`, in the statement, a view, a SQL function or a PL/pgSQL function's body; sequences, system catalogs, temporary tables, unlogged tables that are not [tracked](../extension/README.md#unlogged-tables), foreign tables. What it cannot see goes stale silently: a clock read by PL/Python and its like, and a column's text cast to a time at run time, such as `label::timestamptz` where `label` is `'now'`.

A materialized view is read as a table. Each refresh, plain or `CONCURRENTLY`, runs the live queries on it again, so a write to a table under it shows at the next refresh.

The worker's first slot in a database waits for every transaction running then to end. `onWaiting` hears what it waits for while that lasts, with the blockers it may name; without it, the wait is a process warning.

### Drizzle and Kysely

To watch a Drizzle query, pass it through `live` from `kybersql/drizzle`. Each row comes back as Drizzle returns it:

```ts
import { eq, placeholder } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { live } from "kybersql/drizzle";

const db = drizzle(sql, { schema });

await using open = await sql.watch(live(db.select().from(todos).where(eq(todos.done, false)).orderBy(todos.id)));
await using home = await sql.watch(live(db.query.lists.findFirst({ where: eq(lists.id, 1), with: { todos: true } })));

const inList = db.select().from(todos).where(eq(todos.listId, placeholder("list"))).orderBy(todos.id);
await using mine = await sql.watch(live(inList, { placeholders: { list: 1 } }));
```

Like any `drizzle(sql)`, it makes the client read dates and times as strings, which Drizzle's columns then map. A Drizzle query can be watched from any kybersql client, so give queries that expect a `Date` a client of their own.

To watch a Kysely select, build it with `liveQueries(db)` from `kybersql/kysely`. Its rows are mapped by the database's plugins:

```ts
import { CamelCasePlugin, Kysely } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import { live, liveQueries } from "kybersql/kysely";

const db = liveQueries(new Kysely<Database>({ dialect: new PostgresJSDialect({ postgres: sql }), plugins: [new CamelCasePlugin()] }));

await using latest = await sql.watch(live(db.selectFrom("todos").select(["id", "listId"]).orderBy("id", "desc").limit(10)));
```

`drizzle-orm` 0.45 and `kysely` 0.28.17 through 0.29 are optional peers. Each one refuses what it can't map, with the reason:

| | Watched | Refused |
| --- | --- | --- |
| Drizzle | `db.select()` and its joins, set operations, `$with` and subqueries; `db.query.*.findMany` and `findFirst` | `db.$count()` (select `count()` instead), a prepared query (pass `placeholders` instead), writes, `db.execute()`, Drizzle 1.0 |
| Kysely | Selects, with `CamelCasePlugin`, `ParseJSONResultsPlugin` and the plugins that only change the SQL | Writes, and any other plugin that maps results: build those selects from `liveQueries(db.withoutPlugins())` |

### Shared subscriptions

Within a client, `.watch()` and `.changes()` share one subscription for the same query, parameters and identity:

```ts
// one per socket: one subscription for the room, however many sockets watch it
const live = await sql.watch(roomMessages, { room }, { key: (m) => m.id, onAdded: (e) => socket.send(JSON.stringify(e.row)) });
socket.on("close", () => live.close());           // the last close() unsubscribes
await sql.watch(roomMessages, { room }, { share: false });   // a subscription of its own
```

Each handle has its own `data`, events, readers, `runCount`, `repairCount` and `close()`, and its rows are objects of its own. A handle that joins a subscription already running starts from a result that reflects every commit before its `watch()`, as `sync()` would. A query is the same where its text, parameters, `sql.as()` identity and decoder are: a Standard Query shares with the same query object, SQL written by hand with the same text and values, and a Drizzle or Kysely select with the same columns and plugins, however often it is built. Handles with different `key` functions share the subscription and get the events of their own key, so a key must be a function of the row alone.

### Paging

To keep the newest rows of a large result live, end an ordered query with a `LIMIT`:

```ts
type Message = { id: number; body: string; sent_at: Date };
const newest = (rows: number) => sql<Message[]>`
  select id, body, sent_at from messages
  where room = ${room}
  order by sent_at desc, id desc
  limit ${rows}
`.watch();

let page = await newest(50);
```

Each commit edits the page by the rows it changed ([the delta path](../docs/design.md#the-delta-path)), and runs the query only to refill a page a row left.

To load more, watch a wider page and swap to it once its first result is in:

```ts
const wider = await newest(100);
await page.close();
page = wider;
```

A later page starts after the last row of the one before it, and stays incremental too:

```ts
const last = page.data.at(-1)!;
const older = await sql<Message[]>`
  select id, body, sent_at from messages
  where room = ${room} and (sent_at, id) < (${last.sent_at}, ${last.id})
  order by sent_at desc, id desc
  limit 50
`.watch();
```

A query with `OFFSET` works as well, but runs again on every commit that reaches it.

A result holds 100,000 rows and 8 MB at most by default. A superuser can raise `kyber.max_result_rows` and `kyber.max_result_bytes`, for the server or a role ([the settings](../docs/production.md#the-settings-to-know)).

### On a standby

From Postgres 16, live queries can run on a physical standby, with kyber's files installed there:

```ts
const sql = postgres(primaryUrl, { watchUrl: standbyUrl });
```

Every other statement stays on the primary. On the standby:

- A live query's first result waits for the standby to replay every commit the primary had when the query was asked for, so it shows a write made just before it, and finds a table made just before it. A standby that doesn't get there within 10 seconds refuses the live query, saying how far it got.
- A live query's `sync()` takes its position from the primary, then waits for the standby to get there, and so does an `awaitTxId()` the standby has not already answered. A standby that falls behind makes them wait, and time out, while the result stays one Postgres returned.
- A restart, a promotion or a lost slot on the standby makes each live query subscribe again, delivered as a resync, not an error ([../docs/design.md](../docs/design.md#on-a-standby)).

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
