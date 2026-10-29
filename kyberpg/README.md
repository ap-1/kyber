# kyberpg

A Postgres driver whose queries can also be read live.

```ts
import { kyberpg } from "kyberpg";

const sql = kyberpg(process.env.DATABASE_URL);          // a URL, or { host, port, user, password, database, ssl, max }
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

Statements are pipelined: many in flight on few connections (`max`, 10 by default). Authentication is trust, cleartext, MD5 or SCRAM-SHA-256; TLS follows libpq's `sslmode` (`prefer` by default).

SQL written by hand gets one value per type, as a Reylo import does: `bool` a boolean, `int2` `int4` `oid` `float4` `float8` a number, `int8` a BigInt, `numeric` its exact text, `timestamptz` the instant in UTC as ISO text, `timestamp` the wall-clock text, `json` and `jsonb` the parsed value, `bytea` a Uint8Array, arrays of these as arrays, and every other type its text. No value is a Date, which cannot hold a timestamp's microseconds.

A Standard Query (`~standard.query`: `dialect`, `text`, `encode`, `decode`) decodes its own rows: kyberpg binds what `encode` returns, reads every row as text, and returns what `decode` returns. A query for another database is refused.

## Live queries

```ts
const live = sql.live(listTodos, { owner }, { key: (t) => t.id });              // a Standard Query
const live2 = sql`select id, title from todos where owner = ${owner}`.live();   // SQL written by hand

for await (const e of live) …                      // events: snapshot, then added, changed, removed
for await (const todos of live.values()) …         // the whole result after every change; a slow reader gets the latest
for await (const b of live.batches()) …            // { events, value, txids, resynced } per delivery
live.value; live.runs; live.status;                // the latest result, how many times it ran, its state
await live.close();                                // or break out of the loop, or `await using`
```

A result that is a list gets row events, each index into the list as the events before it left it: `added` (`index`, `row`), `removed` (`index`, `row`), `changed` (`from`, `index`, `row`, `previous`), a row that changed in place or moved. Rows are matched by `key` when given, else by their whole content, so an unkeyed row that changes is removed and added. Any other result (an object, `null`, a count) gets `snapshot` and `changed` with its `value`. Each batch names the transactions it is the first to show (`txids`, as `pg_current_xact_id()::text` prints them).

Where it reruns, set with `live: { mode }`; `auto`, the default, picks the first the database allows:

- `server`, where pgkyber is preloaded: the extension's worker reruns each live query inside Postgres and sends only the edits of each changed result. The client opens no replication connection: one `kyber.subscribe` per query, and one connection waiting in `kyber.next`.
- `pgkyber`, where the extension is installed: the server matches each commit against the ranges and rows the query read, and only commits that change the result come back.
- `pgoutput`, everywhere else: Postgres's own logical decoding of the tables the query read, through the publication `kyber` (`live: { publication }`), which kyberpg creates empty and adds tables to as live queries read them. It needs `wal_level = logical` and a role with `REPLICATION`. A table without a replica identity is refused, since publishing it would make its `UPDATE`s and `DELETE`s fail.

Without the preload, each kyberpg client holds one replication connection, on a temporary slot that ends with it, opened at the first live query and closed after the last. `live: { url }` sends it somewhere else than the queries, such as a direct URL when the queries go through a pooler, which does not carry replication.

`as` runs a live query as someone else, every time it runs: a role this client's own may `SET ROLE` to, and settings for it, so that row-level security filters it as that subscriber's own query. A gateway subscribing for its users is the case:

```ts
sql.live(listTodos, { owner }, { as: { role: "authenticated", settings: { "request.jwt.claims": JSON.stringify(claims) } } });
```

A live query refuses what no commit can report, with the reason: the clock (`now()`, `CURRENT_TIMESTAMP`), `random()`, sequences, system catalogs, unlogged and temporary tables, materialized views, foreign tables.

## Tests

```sh
../scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin 56410
KYBER_TEST_PG=postgres://postgres@127.0.0.1:56410/postgres nub run test                         # the driver, and live queries over pgoutput
KYBER_TEST_PG=… KYBER_TEST_PGKYBER=1 nub run test                                                # and over pgkyber, created in that database
KYBER_TEST_PG=… KYBER_TEST_PGKYBER=1 KYBER_TEST_SERVER=1 nub run test                            # and inside the server, pgkyber preloaded
KYBER_ORACLE=20 KYBER_TEST_PG=… nub run test                                                     # the oracle, 20 rounds, in every mode set above
node bench/bytes.ts                                                                              # what each mode sends (KYBER_BENCH_PG, KYBER_BENCH_WIDTH)
```
