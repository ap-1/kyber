# kybersql

A Postgres client whose queries can also be read live.

```ts
import { Postgres } from "kybersql";

const sql = new Postgres(process.env.DATABASE_URL);      // a URL, or { host, port, user, password, database, ssl, max }
```

## Queries

```ts
const users = await sql`select id, name from users where team = ${team}`;      // each value bound as a parameter
const user = await sql.query(getUser, { id: 1 });                               // any Standard Query: its input in, its output back
const rows = await sql.query("select $1::int * 2 as x", [21]);                 // text with $1, $2

await sql.transaction(async (tx) => {                                           // BEGIN; COMMIT when it resolves, ROLLBACK when it throws
  await tx`update users set name = ${name} where id = ${id}`;
}, { isolationLevel: "Serializable" });

await sql.end();
```

Statements go through [postgres.js](https://github.com/porsager/postgres) 4.0, which kybersql depends on: pipelined, many in flight on few connections (`max`, 10 by default), each prepared on its connection the first time it runs. Authentication is trust, cleartext, MD5 or SCRAM-SHA-256 (with channel binding over TLS where the server offers it); TLS follows libpq's `sslmode` (`prefer` by default), and the URL also takes `channel_binding`, `target_session_attrs` and `sslnegotiation`. A `BEGIN` sent outside `sql.transaction` is rolled back and refused, since the connection it ran on is shared.

SQL written by hand gets one value per type, as a Reylo import does: `bool` a boolean, `int2` `int4` `oid` `float4` `float8` a number, `int8` a BigInt, `numeric` its exact text, `timestamptz` the instant in UTC as ISO 8601 text (a year past 9999 or before 1 in the extended form, `+012345` or `-000001`), `date` its text and `timestamp` the wall-clock text (a year outside 0000 to 9999 in the extended form here too), `interval` an ISO 8601 duration, `json` and `jsonb` the parsed value, `bytea` a Uint8Array, every built-in array type an array, and every other type its text. No value is a Date, which cannot hold a timestamp's microseconds. Types a database creates are read from the catalog the first time a result has one, once per client: an enum's or a domain's array is an array, `hstore` an object of its keys, pgvector's `vector` and `halfvec` an array of numbers, and any other (an enum, a composite, a range) its text.

A Standard Query (`~standard.query`: `dialect`, `text`, `encode`, `decode`) decodes its own rows: kybersql binds what `encode` returns, reads every row as text, and returns what `decode` returns. A query for another database is refused.

## Live queries

```ts
await using todos = await sql.watch(listTodos, { owner }, {   // a Standard Query; resolves once its first result is in
  onAdded(e) {},                                             // { row, newIndex, key, txids }
  onChanged(e) {},                                           // { row, previous, oldIndex, newIndex, key, txids }
  onRemoved(e) {},                                           // { row, oldIndex, key, txids }
  onValue(value) {},                                         // the whole result after each change, never for the first
  key: (t) => t.id,                                          // and as, signal
});
const live2 = await sql`select id, title from todos where owner = ${owner} order by id`.watch();   // SQL written by hand

todos.initialData;                                 // the first result, frozen: never mutated
todos.data;                                        // the result now, kept current by every change (a list in place)
for await (const e of todos) …                     // the changes, from when the loop starts; ending it ends only the loop
for await (const b of todos.batches()) …           // { events, value, txids, resynced } per delivery of changes
todos.runs; todos.status; todos.repairs;           // how many times it ran, its state, how often its result was made again
await todos.sync();                                // the result reflects every transaction committed before the call
await todos.awaitTxId(txid);                       // …and this one, once it commits (pg_current_xact_id()::text)
await todos.close();                               // or `await using`, or the signal
```

`watch()` resolves once the first result is in, and rejects with the query's error, or with a refusal (below). Then every commit that changes the result is delivered, in order, to the handlers, to `data`, and to the handle's readers; the first result is no event.

A result that is a list gets row events, in Firestore's shape, each index counted as if the events before it in its batch had been applied: `added` (`row`, `newIndex`), `removed` (`row`, `oldIndex`), `changed` (`row`, `previous`, `oldIndex`, `newIndex`), a row that changed in place or moved. Rows are matched by the `key` option when given, else by the query's own key (a Reylo import's, which Reylo infers from the tables' unique keys: `id` for `select id, title from todos …`), else by their whole content, so a row with no key that changes is removed and added; an event's `key` is that identity, the `key` option's value or the key columns' values as an object (`{ id: 7 }`). Any other result (an object, `null`, a count) gets `changed` alone, with its `value` and `previous`; row handlers on it are a type error. Each batch names the transactions it is the first to show (`txids`, as `pg_current_xact_id()::text` prints them).

A watched list needs a total order, so that each row's position is the result's own: a Standard Query whose output is a list says so with `ordered: true` (Reylo sets it when the ORDER BY ends with a column unique among the rows), and one that does not is refused, by the type check and at run time, saying to end the ORDER BY with a unique column. SQL written by hand is not checked.

Live queries need the [kyber](../extension/README.md) extension in the database; without it, one refuses to start and says what to install. Where it reruns, set with `live: { mode }`; `auto`, the default, picks `server` where the extension is preloaded, else `client`:

- `server`: the extension's worker reruns each live query inside Postgres and sends only the edits of each changed result. The client opens no replication connection: one `kyber.subscribe` per query, and one connection waiting in `kyber.next`.
- `client`: the server matches each commit against the ranges and rows the query read, and the client reruns the query when one reaches it. Each client holds one replication connection, on a temporary slot that ends with it, opened at the first live query and closed after the last; it needs `wal_level = logical` and a role with `REPLICATION`. `live: { url }` sends it somewhere else than the queries, such as a direct URL when the queries go through a pooler, which does not carry replication.

Read-your-writes: after a write commits, `await todos.awaitTxId(txid)` (or `todos.sync()`) resolves once `todos.data` reflects it, whether the write changed the result, changed nothing in it, or touched nothing it read. It rejects for a transaction that rolled back, and after `timeout` (10 seconds by default).

`as` runs a live query as someone else, every time it runs: a role this client's own may `SET ROLE` to, and settings for it, so that row-level security filters it as that subscriber's own query. A gateway subscribing for its users is the case:

```ts
await sql.watch(listTodos, { owner }, { as: { role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } } });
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
