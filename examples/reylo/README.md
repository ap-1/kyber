# Kyber example: Reylo's `.sql` imports, live

Run Reylo's typed `.sql` file imports as one-shot or live queries with `kybersql`. The driver calls each import's Standard Query interface (`~standard.query`) without importing Reylo itself, preserving the exact input and output types of `.run()` across live events:

```ts
const todos = await sql.query(listTodos, { owner: "ada" });                       // { id: string; title: string; done: boolean; created_at: string }[]
const todo = await sql.query(getTodo, { id });                                    // { id: string; title: string; … } | null, by its cardinality
await using live = await sql.watch(listTodos, { owner: "ada" }, {
  onAdded: (e) => console.log(e.newIndex, e.row.title),                           // e.row has the same type
});
live.initialData;                                                                 // the first result, frozen
live.data;                                                                        // the result now
```

## Run it

This example links against Reylo's `main` branch, whose imports expose `~standard.query` with per-column decoders and `output` (Reylo 0.7.0 predates this). Clone Reylo beside this repo at `../reylo`, build it with `nub run build` per Reylo's `AGENTS.md`, then run `nub install` here:

```sh
make -C ../../extension install                                # the extension live queries need, for the pg_config on PATH
../../scripts/cluster.sh start "$(pg_config --bindir)" 56410   # a throwaway Postgres with logical decoding on
createdb -h 127.0.0.1 -p 56410 -U postgres kyber_example
psql -h 127.0.0.1 -p 56410 -U postgres -d kyber_example -c "create extension kyber"
cp .env.example .env
nub install
nub run setup        # created todos
nub run typecheck    # no output: every import typed from the database, every call checked
nub run test         # 8 tests pass
nub run start        # the demo below
```

```text
ada has 2 open: Ship the driver, Write the engine
first result: 2 rows
added in transaction 781
added at 0: Write the docs
removed at 2: Write the engine
open: 2
```

Lists arrive in Postgres's own order, including ties (`list_recent.sql` orders by `created_at desc`) and `.extend()` variants. With `kyber` installed, live queries rerun inside Postgres and send only changed rows. Without it, `sql.watch` refuses to start with a clear message while `sql.query` keeps working.

## What is checked

- **`src/types.ts` (`nub run typecheck`):** verifies `sql.query` return types by cardinality (`get_todo.sql` returns a row or `null`), row types on every live event handler, rejection of invalid or missing inputs, lists with tying `ORDER BY` (`list_recent.sql`), and single-row value queries (`count_open.sql`, which disallow row handlers).
- **`src/live.test.ts` (`nub run test`):** verifies parity with `.run()`, hand-typed plain SQL (one-shot and live), initial results, `added`/`removed` events keyed by `id` with writer `txids`, tie ordering against `.run()`, `.extend()` filters and sorts, and live single-value updates.
