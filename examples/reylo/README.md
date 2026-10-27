# Kyber example: Reylo's `.sql` imports, live

A Node project whose queries are `.sql` files typed by Reylo, run on `kyberpg` once and then live. `kyberpg` runs an import through its Standard Query member, `~standard.query`, and imports nothing of Reylo's: the import's input goes in, its output comes back, the same values `.run()` returns. A live query delivers that output again after every commit that changes it, as events whose rows have the import's row type.

```ts
const todos = await sql.query(listTodos, { owner: "ada" });                       // { id: string; title: string; done: boolean; created_at: string }[]
for await (const e of sql.live(listTodos, { owner: "ada" }, { key: (t) => t.id })) {
  if (e.kind === "added") console.log(e.index, e.row.title);                       // e.row has the same type
}
```

## Run it

Reylo's imports gain `~standard.query` on its branch `standard-query`, which this example links until a release carries it: build it first with `nub run build` in `~/Documents/reylo/.frizz/worktrees/standard-query`.

```sh
../../scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin 56410   # a throwaway Postgres with logical decoding on
createdb -h 127.0.0.1 -p 56410 -U postgres kyber_example
cp .env.example .env
nub install
nub run setup        # created todos
nub run typecheck    # no output: every import typed from the database, every call checked
nub run test         # 3 tests pass
nub run start        # the demo below
```

```text
ada has 2 open: Ship the driver, Write the engine
snapshot: 2 rows
added in transaction 2185
removed at 1: Write the engine
added at 0: Write the docs
open: 2
```

Without the extension the live queries run over Postgres's own logical decoding, which works on any Postgres with `wal_level = logical`. With it (`CREATE EXTENSION pgkyber` in `kyber_example`, after `make install` in `../../pgkyber`), the same code runs over pgkyber's observer, and only the commits that reach a query come back from the server.

## What is checked

- `src/types.ts`, by `nub run typecheck`: an import's output on `sql.query`, its row type on every live event, an input of the wrong type or missing a key refused, and a query with exactly one row (`count_open.sql`) live as a value, with no row events.
- `src/live.test.ts`, by `nub run test`: the output equals `.run()`'s, the snapshot, an `added` and a `removed` event keyed by id with the writer's transaction id on its batch, and a value that changes.
