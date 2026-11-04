# Kyber

Any Postgres query, live: its result now, then again after every commit that changes it, as events.

```ts
import { Postgres } from "kybersql";
import listTodos from "./queries/list_todos.sql"; // a Reylo import, or any Standard Query

const db = new Postgres(process.env.DATABASE_URL);

const todos = await db.query(listTodos, { owner: me });

await using live = await db.watch(listTodos, { owner: me }, {
  onAdded: (e) => console.log(`added at ${e.newIndex}: ${e.row.title}`),
  onRemoved: (e) => console.log(`removed at ${e.oldIndex}: ${e.row.title}`),
});
live.initialData; // the first result, frozen
live.data;        // the result now, kept current by every change
```

Plain SQL works too, its row typed by hand: `db.query<Todo>("select id, title from todos where owner = $1", [me])`, and the same with `db.watch`.

| Part | What it is |
| --- | --- |
| [`kybersql/`](kybersql/README.md) | The driver: a Postgres client in TypeScript over postgres.js, which runs plain SQL or any Standard Query, and reads any of them live |
| [`extension/`](extension/README.md) | The extension live queries need: records what each one read and matches every committed change against it inside the server; preloaded, it reruns them inside Postgres, as each subscriber's role, so only the rows that change leave it |
| [`examples/reylo/`](examples/reylo/README.md) | Reylo's `.sql` imports on `kybersql`, typed from the database, run and live |
| [`docs/design.md`](docs/design.md) | How it works, what it refuses, and what was measured |

Live queries need `kyber` in the database. Preloaded, it reruns them inside Postgres, and the client needs only an ordinary connection; installed without the preload, the client reruns a query only when a commit touched the ranges and rows it read. Without the extension a live query refuses to start, saying what to install, and every other query runs on any Postgres.

MIT.
