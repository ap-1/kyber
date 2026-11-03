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
const live = sql.watch(listTodos, { owner }, { key: (t) => t.id });              // a Standard Query
const live2 = sql`select id, title from todos where owner = ${owner}`.watch();   // SQL written by hand

for await (const e of live) …                      // events: snapshot, then added, changed, removed
for await (const todos of live.values()) …         // the whole result after every change; a slow reader gets the latest
for await (const b of live.batches()) …            // { events, value, txids, resynced } per delivery
live.value; live.runs; live.status;                // the latest result, how many times it ran, its state
await live.sync();                                 // the result reflects every transaction committed before the call
await live.awaitTxId(txid);                        // …and this one, once it commits (pg_current_xact_id()::text)
await live.close();                                // or break out of the loop, or `await using`
```

A result that is a list gets row events, each index into the list as the events before it left it: `added` (`index`, `row`), `removed` (`index`, `row`), `changed` (`from`, `index`, `row`, `previous`), a row that changed in place or moved. Rows are matched by the `key` option when given, else by the query's own key (a Reylo import's, which Reylo infers from the tables' unique keys: `id` for `select id, title from todos …`), else by their whole content, so a row with no key that changes is removed and added. Any other result (an object, `null`, a count) gets `snapshot` and `changed` with its `value`. Each batch names the transactions it is the first to show (`txids`, as `pg_current_xact_id()::text` prints them).

Live queries need the [kyber](../extension/README.md) extension in the database; without it, one refuses to start and says what to install. Where it reruns, set with `live: { mode }`; `auto`, the default, picks `server` where the extension is preloaded, else `client`:

- `server`: the extension's worker reruns each live query inside Postgres and sends only the edits of each changed result. The client opens no replication connection: one `kyber.subscribe` per query, and one connection waiting in `kyber.next`.
- `client`: the server matches each commit against the ranges and rows the query read, and the client reruns the query when one reaches it. Each client holds one replication connection, on a temporary slot that ends with it, opened at the first live query and closed after the last; it needs `wal_level = logical` and a role with `REPLICATION`. `live: { url }` sends it somewhere else than the queries, such as a direct URL when the queries go through a pooler, which does not carry replication.

Read-your-writes: after a write commits, `await live.awaitTxId(txid)` (or `live.sync()`) resolves once `live.value` reflects it, whether the write changed the result, changed nothing in it, or touched nothing it read. It rejects for a transaction that rolled back, and after `timeout` (10 seconds by default). Either starts the live query when nothing reads it yet, so `await live.sync(); live.value` works without a loop.

`as` runs a live query as someone else, every time it runs: a role this client's own may `SET ROLE` to, and settings for it, so that row-level security filters it as that subscriber's own query. A gateway subscribing for its users is the case:

```ts
sql.watch(listTodos, { owner }, { as: { role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } } });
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
