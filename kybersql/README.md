# kybersql

A Postgres client whose queries can also be read live.

```ts
import { Postgres } from "kybersql";

const db = new Postgres(process.env.DATABASE_URL, { max: 10 });      // a URL, or { host, port, user, password, database, ssl, max }, or both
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

A nested transaction that throws, or in which a statement failed and was caught, is rolled back to its savepoint: the promise rejects, and the transaction around it goes on.

Statements go through [postgres.js](https://github.com/porsager/postgres) 4.0, which kybersql depends on and does not show: pipelined, many in flight on few connections (`max`, 10 by default). Authentication is trust, cleartext, MD5 or SCRAM-SHA-256 (with channel binding over TLS where the server offers it); TLS follows libpq's `sslmode` (`prefer` by default), and the URL also takes `channel_binding`, `target_session_attrs` and `sslnegotiation`. A `BEGIN` sent outside `db.transaction` is rolled back and refused, since the connection it ran on is shared.

### Prepared statements

Each statement is prepared on a connection the first time it runs there, named and cached by its text, so that every later run skips the parsing and planning and the description of its columns: about 1.4 to 1.6 times the throughput of unnamed statements for small queries in flight together, 1.1 to 1.4 times one at a time. `prepare: false` sends every statement unnamed instead, as libpq's `PQexecParams` does.

```ts
const db = new Postgres(url, { prepare: false });   // for a pooler that hands each transaction another backend
```

What it costs:

- **A statement fails once in a transaction after a migration.** When a table changes what a cached statement returns (a column added under `select *`, a column retyped or renamed), the server refuses the statement's plan once on each connection: `cached plan must not change result type` (`PostgresError`, code `0A000`). Outside a transaction it is prepared again and run, unseen. In a transaction it fails, and the transaction with it, since the server has aborted it; the next one succeeds, so retry it as you would a serialization failure. A client of one connection (`max: 1`) with other statements already sent fails the same way, once, rather than reorder them. A migration that keeps what each statement returns costs nothing.
- **Poolers.** A transaction-mode pooler without prepared-statement support (PgBouncer before 1.21, or `max_prepared_statements = 0`) hands the next transaction a backend that does not have the statement. Use `prepare: false` behind one.
- **Plans.** After five runs Postgres may keep a generic plan for a statement, as with any prepared statement, which can be worse than a custom one on skewed data. `plan_cache_mode` is the setting (`{ connection: { plan_cache_mode: "force_custom_plan" } }`).
- **Memory.** Each connection keeps the 1,000 statements used last, closing the oldest, and the client names 2,000 texts at most, so SQL with its values written into the text churns the cache. Bind them as parameters.

Live queries are not affected: each runs inside the server, on a plan the worker keeps, and their calls are unnamed.

### Cancelling

Every statement takes a signal in the options after its parameters or input, a query with no input taking `undefined` for it:

```ts
await db.query(listTodos, { owner: "ada" }, { signal });
await db.query(listAll, undefined, { signal });
await tx.query<Todo>("select id, title from todos", [], { signal: AbortSignal.timeout(500) });   // a timeout for one call
```

When the signal aborts, a statement still queued is never sent, and the server is asked to stop one that is running. Either way the promise rejects with the signal's reason, once the statement has stopped; one that finished first keeps its result. In a transaction, a statement stopped this way fails the transaction as any failed statement does. For a limit on every statement, set Postgres's own: `{ connection: { statement_timeout: "5000" } }`.

Plain SQL gets one value per type, as a Reylo import does: `bool` a boolean, `int2` `int4` `oid` `float4` `float8` a number, `int8` a BigInt, `numeric` its exact text, `timestamptz` the instant in UTC as ISO 8601 text (a year past 9999 or before 1 in the extended form, `+012345` or `-000001`), `date` its text and `timestamp` the wall-clock text (a year outside 0000 to 9999 in the extended form here too), `interval` an ISO 8601 duration, `json` and `jsonb` the parsed value, `bytea` a Uint8Array, every built-in array type an array, and every other type its text. No value is a Date, which cannot hold a timestamp's microseconds. Types a database creates are read from the catalog the first time a result has one, once per client: an enum's or a domain's array is an array, `hstore` an object of its keys, pgvector's `vector` and `halfvec` an array of numbers, and any other (an enum, a composite, a range) its text.

A Standard Query (`~standard.query`: `dialect`, `text`, `encode`, `decode`) decodes its own rows: kybersql binds what `encode` returns, reads every row as text, and returns what `decode` returns. A query for another database is refused.

## Live queries

```ts
await using live = await db.watch(listTodos, { owner: "ada" }, {   // a Standard Query; resolves once its first result is in
  onAdded(e) {},                                                   // { row, newIndex, key, txids }
  onChanged(e) {},                                                 // { row, previous, oldIndex, newIndex, key, txids }
  onRemoved(e) {},                                                 // { row, oldIndex, key, txids }
  onValue(value) {},                                               // the whole result after each change, never for the first
  key: (t) => t.id,                                                // and as, signal
});
await using live2 = await db.watch<Row>("select id, title from todos where owner = $1 order by id", ["ada"], { key: (r) => r.id, onAdded(e) {} });   // plain SQL

live.initialData;                                 // the first result, frozen: never mutated
live.data;                                        // the result now, kept current by every change (a list in place)
for await (const e of live) …                     // the changes, from when the loop starts; ending it ends only the loop
for await (const b of live.batches()) …           // { events, value, txids, resynced } per delivery of changes
live.runs; live.status; live.repairs;             // how many times it ran, its state, how often its result was made again
await live.sync();                                // the result reflects every transaction committed before the call
await live.awaitTxId(txid);                       // …and this one, once it commits (pg_current_xact_id()::text)
await live.close();                               // or `await using`, or the signal
```

`watch()` resolves once the first result is in, and rejects with the query's error, or with a refusal (below). Then every commit that changes the result is delivered, in order, to the handlers, to `data`, and to the handle's readers; the first result is no event.

A result that is a list gets row events, in Firestore's shape, each index counted as if the events before it in its batch had been applied: `added` (`row`, `newIndex`), `removed` (`row`, `oldIndex`), `changed` (`row`, `previous`, `oldIndex`, `newIndex`), a row that changed in place or moved. Rows are matched by the `key` option when given, else by the query's own key (a Reylo import's, which Reylo infers from the tables' unique keys: `id` for `select id, title from todos …`), else by their whole content, so a row with no key that changes is removed and added; an event's `key` is that identity, the `key` option's value or the key columns' values as an object (`{ id: 7 }`). Any other result (an object, `null`, a count) gets `changed` alone, with its `value` and `previous`; row handlers on it are a type error. Each batch names the transactions it is the first to show (`txids`, as `pg_current_xact_id()::text` prints them).

A watched list needs a total order, so that each row's position is the result's own: a Standard Query whose output is a list says so with `ordered: true` (Reylo sets it when the ORDER BY ends with a column unique among the rows), and one that does not is refused, by the type check and at run time, saying to end the ORDER BY with a unique column. Plain SQL is not checked: end its `ORDER BY` with a unique column yourself.

Live queries need the [kyber](../extension/README.md) extension in the database; without it, one refuses to start and says what to install. Where it reruns, set with `live: { mode }`; `auto`, the default, picks `server` where the extension is preloaded, else `client`:

- `server`: the extension's worker reruns each live query inside Postgres and sends only the edits of each changed result. The client opens no replication connection: one `kyber.subscribe` per query, and one connection waiting in `kyber.next`.
- `client`: the server matches each commit against the ranges and rows the query read, and the client reruns the query when one reaches it. Each client holds one replication connection, on a temporary slot that ends with it, opened at the first live query and closed after the last; it needs `wal_level = logical` and a role with `REPLICATION`. `live: { url }` sends it somewhere else than the queries, such as a direct URL when the queries go through a pooler, which does not carry replication.

Read-your-writes: after a write commits, `await live.awaitTxId(txid)` (or `live.sync()`) resolves once `live.data` reflects it, whether the write changed the result, changed nothing in it, or touched nothing it read. It rejects for a transaction that rolled back, and after `timeout` (10 seconds by default).

`as` runs a live query as someone else, every time it runs: a role this client's own may `SET ROLE` to, and settings for it, so that row-level security filters it as that subscriber's own query. A gateway subscribing for its users is the case:

```ts
await db.watch(listTodos, { owner }, { as: { role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } } });
```

A live query refuses what no commit can report, with the reason: the clock (`now()`, `CURRENT_TIMESTAMP`), `random()`, sequences, system catalogs, unlogged and temporary tables, materialized views, foreign tables.

## Tests

```sh
KYBER_PRELOAD=1 ../scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin 56410        # kyber installed for that Postgres first
psql -h 127.0.0.1 -p 56410 -U postgres -c "create extension kyber"
KYBER_TEST_PG=postgres://postgres@127.0.0.1:56410/postgres nub run test                    # the driver, and live queries in each mode the database allows
KYBER_ORACLE=20 KYBER_TEST_PG=… nub run test                                                # and the oracle, 20 rounds
node bench/bytes.ts                                                                         # what each mode sends (KYBER_BENCH_PG, KYBER_BENCH_WIDTH)
```

The live tests run in `client` mode where the extension is created in the test database, and in `server` mode too where it is also preloaded; without it they skip, saying so.
