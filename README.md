# Kyber

Any Postgres query, live: its result now, then again after every commit that changes it, as events.

```ts
import { kyberpg } from "kyberpg";
import listTodos from "./queries/list_todos.sql"; // a Reylo import, or any Standard Query

const sql = kyberpg(process.env.DATABASE_URL);

const todos = await sql.query(listTodos, { owner: me });

for await (const e of sql.live(listTodos, { owner: me }, { key: (t) => t.id })) {
  switch (e.kind) {
    case "snapshot": list = e.rows; break;
    case "added": list.splice(e.index, 0, e.row); break;
    case "changed": list.splice(e.from, 1); list.splice(e.index, 0, e.row); break;
    case "removed": list.splice(e.index, 1); break;
  }
}
```

SQL written by hand works too: `` sql`select id, title from todos where owner = ${me}`.live() ``.

| Part | What it is |
| --- | --- |
| [`kyberpg/`](kyberpg/README.md) | The driver: a Postgres client in TypeScript (pipelined, SCRAM, TLS), which runs SQL written by hand or any Standard Query, and reads any of them live |
| [`pgkyber/`](pgkyber/README.md) | The extension: records what each live query read and matches every committed change against it inside the server; preloaded, it reruns live queries inside Postgres, as each subscriber's role, so only the rows that change leave it |
| [`examples/reylo/`](examples/reylo/README.md) | Reylo's `.sql` imports on `kyberpg`, typed from the database, run and live |
| [`docs/design.md`](docs/design.md) | How it works, what it refuses, and what was measured |

The driver picks the best the database allows. With `pgkyber` preloaded, queries rerun inside Postgres, and the client needs only an ordinary connection. With the extension installed but not preloaded, the client reruns a query only when a commit touched the ranges and rows it read. With no extension, on any Postgres with `wal_level = logical` (Supabase, Neon, RDS), the client reads Postgres's own logical decoding, table by table.

MIT.
