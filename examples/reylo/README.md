# Kyber example: Reylo's `.sql` imports, live

A Node project whose queries are `.sql` files typed by Reylo, run on `kybersql` once and then live. `kybersql` runs an import through its Standard Query member, `~standard.query`, and imports nothing of Reylo's: the import's input goes in, its output comes back, the same values `.run()` returns. A live query resolves with that output, then delivers every commit that changes it as events whose rows have the import's row type.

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

This example links a build of Reylo's `main`, whose imports carry `~standard.query` with each column's decoder and an `output`, so kybersql decodes each value once. Reylo 0.7.0 predates these members. Clone Reylo beside this repository, at `../reylo` from its root, and build it there as Reylo's `AGENTS.md` describes: `nub run build` writes `dist/reylo` and the engine binary's package beside it. Then run `nub install` here.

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

A list comes in the order Postgres returns it, as SQL written by hand does. `list_recent.sql` orders by `created_at desc`, which can tie, and is live like any other list. So is an import's `.extend()`.

With `kyber` created, the live queries rerun inside Postgres and only the rows that change reach the client. Without it, `sql.watch` refuses to start, saying what to do, and `sql.query` runs as before.

## What is checked

- `src/types.ts`, by `nub run typecheck`: an import's output on `sql.query`, by its cardinality (`get_todo.sql`, the row or null), its row type on every live handler and event, an input of the wrong type or missing a key refused, a list whose ORDER BY can tie (`list_recent.sql`) live like any other, and a query with exactly one row (`count_open.sql`) live as a value, with no row handlers.
- `src/live.test.ts`, by `nub run test`: the output equals `.run()`'s, plain SQL once and live with its row typed by hand, the first result, an `added` and a `removed` event keyed by id with the writer's transaction id on its batch, a list whose ORDER BY can tie held to `.run()`, an import's `.extend()` with a filter and a sort, and a value that changes.
