# Kyber

Live queries for Postgres. A query's result arrives once, then again as row events after every commit that changes it.

> [!IMPORTANT]
> Kyber is a preview. It runs on self-hosted Postgres 14 to 19, as an extension you install yourself. It is server-side only: your app's server holds each live query, and your app serves the results to its own clients.

```ts
import { Postgres } from "kybersql";

const db = new Postgres(process.env.DATABASE_URL);

await using live = await db.watch<{ id: number; title: string }>(
  "select id, title from todos where owner = $1 order by id",
  ["ada"],
  {
    key: (todo) => todo.id, // what identifies a row, so an update reads as a change
    onAdded: (e) => console.log("added", e.newIndex, e.row),
    onChanged: (e) => console.log("changed", e.oldIndex, e.newIndex, e.row),
    onRemoved: (e) => console.log("removed", e.oldIndex, e.row),
  },
);
console.log("first result", live.data); // live.data stays current as commits change it
```

With that running, these writes in `psql` print the lines below. Bob's row is outside the result, so it prints nothing.

```sql
insert into todos values (2, 'ada', 'Ship it');
update todos set title = 'Write the quickstart' where id = 1;
insert into todos values (3, 'bob', 'Not for ada');
delete from todos where id = 2;
```

```
first result [ { id: 1, title: 'Write the docs' } ]
added 1 { id: 2, title: 'Ship it' }
changed 0 0 { id: 1, title: 'Write the quickstart' }
removed 1 { id: 2, title: 'Ship it' }
```

## How it works

The `kyber` extension does the work inside Postgres. The `kybersql` driver reads the results over an ordinary connection.

- **What a query read.** Each run records the index ranges its scans covered and the keys of the rows it returned, inside row-level security policies and function bodies too.
- **What a commit wrote.** One background worker per database decodes the WAL and matches each commit against those records. A commit that touches nothing a query read runs nothing.
- **What reaches the client.** The worker runs each query a commit reached again, as the subscriber's role, whole or for the changed rows alone, and sends only the rows that changed.

Any `SELECT` can be live. A query that reads something no commit reports, such as `now()` or `random()`, is refused with the reason.

## Server-side by design

Kyber stops at the server. A live query is held by your app's server process, which serves its results to browsers and other clients through the API it already has, such as a WebSocket or server-sent events. Kyber has no browser client, no auth layer and no API framework. Who may watch what is decided by your app, and by Postgres's own roles and row-level security, which `db.as()` runs each live query under.

## Install

Build the extension against your Postgres, then create it in each database that runs live queries:

```sh
make -C extension && sudo make -C extension install    # the pg_config on PATH picks the Postgres
```

```sql
ALTER SYSTEM SET wal_level = logical;   -- before Postgres 19, then restart Postgres
CREATE EXTENSION kyber;
```

The [quickstart](docs/quickstart.md) goes from nothing to a live query, every step with its output.

## Docs

| Page | What it covers |
| --- | --- |
| [Quickstart](docs/quickstart.md) | Install, create the extension, watch a query |
| [Should I use this?](docs/should-i-use-this.md) | Kyber beside polling, LISTEN/NOTIFY, Supabase Realtime, Neon Realtime, Electric, Zero, Convex and Hasura |
| [Production](docs/production.md) | The settings to know, who may run live queries, a standby, memory, monitoring, upgrades |
| [Many subscribers and games](docs/many-subscribers.md) | One live query for thousands of sockets, access at join, per-tick state |
| [The driver](kybersql/README.md) | `kybersql`: queries, transactions, identities, and live queries in full |
| [The extension](extension/README.md) | Its functions, every setting, and what each part does |
| [Design](docs/design.md) | How live queries work, what they refuse, and what was measured |

## Typed queries from `.sql` files

The driver also runs any Standard Query, such as a Reylo `.sql` import, typed from the database, live or once. [`examples/reylo`](examples/reylo/README.md) shows it. It needs a Reylo build newer than its latest release.

MIT.
