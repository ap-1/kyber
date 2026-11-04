# Kyber example: Reylo's `.sql` imports, live

A Node project whose queries are `.sql` files typed by Reylo, run on `kybersql` once and then live. `kybersql` runs an import through its Standard Query member, `~standard.query`, and imports nothing of Reylo's: the import's input goes in, its output comes back, the same values `.run()` returns. A live query resolves with that output, then delivers every commit that changes it as events whose rows have the import's row type.

```ts
const todos = await db.query(listTodos, { owner: "ada" });                        // { id: string; title: string; done: boolean; created_at: string }[]
const todo = await db.query(getTodo, { id });                                     // { id: string; title: string; … } | null, by its cardinality
await using live = await db.watch(listTodos, { owner: "ada" }, {
  onAdded: (e) => console.log(e.newIndex, e.row.title),                           // e.row has the same type
});
live.initialData;                                                                 // the first result, frozen
live.data;                                                                        // the result now
```

## Run it

This example links a build of Reylo's `main`, whose imports carry `~standard.query` with each column's decoder and an `output`, so kybersql decodes each value once: build Reylo's `main` in a worktree at `~/Documents/reylo/.frizz/worktrees/kyber-typed` first (`cargo build --release -p reylo`, then `nub run build`, which writes `dist/reylo` and the engine binary's package beside it), then `nub install` here. Reylo 0.7.0 predates these members.

```sh
make -C ../../extension install PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config      # the extension live queries need
KYBER_PRELOAD=1 ../../scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin 56410   # a throwaway Postgres with logical decoding on, kyber preloaded
createdb -h 127.0.0.1 -p 56410 -U postgres kyber_example
psql -h 127.0.0.1 -p 56410 -U postgres -d kyber_example -c "create extension kyber"
cp .env.example .env
nub install
nub run setup        # created todos
nub run typecheck    # no output: every import typed from the database, every call checked
nub run test         # 7 tests pass
nub run start        # the demo below
```

```text
ada has 2 open: Ship the driver, Write the engine
first result: 2 rows
added in transaction 2185
added at 0: Write the docs
removed at 2: Write the engine
open: 2
```

A watched list needs a total order, which a Standard Query says with `ordered: true`: Reylo infers it from the ORDER BY. `list_todos.sql` orders by `created_at desc, id`, which is total, so its import carries it; a list whose order Reylo can't show to be total fails the type check.

With `kyber` preloaded, the live queries rerun inside Postgres and only the rows that change reach the client; created but not preloaded, the client reruns a query when a commit reaches the ranges and rows it read. Without the extension, `db.watch` refuses to start, and `db.query` runs as before.

## What is checked

- `src/types.ts`, by `nub run typecheck`: an import's output on `db.query`, by its cardinality (`get_todo.sql`, the row or null), its row type on every live handler and event, an input of the wrong type or missing a key refused, a list without a total order (`list_recent.sql`) refused, and a query with exactly one row (`count_open.sql`) live as a value, with no row handlers.
- `src/live.test.ts`, by `nub run test`: the output equals `.run()`'s, plain SQL once and live with its row typed by hand, the first result, an `added` and a `removed` event keyed by id with the writer's transaction id on its batch, a list without a total order refused, and a value that changes.
