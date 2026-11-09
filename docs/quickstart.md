# Quickstart

This page goes from a Postgres server with nothing installed to a live query printing row events. Every command below was run on Postgres 18.6 from PGDG's packages on Debian 13, and every output is what it printed.

You need:

- Postgres 14 to 19 on a server you run, and a superuser on it;
- a C compiler, `make`, and the server's development headers (`pg_config`);
- Node 24 or later on the machine that runs your app;
- a checkout of this repository.

## Install the extension

<!-- SLOT(packages): a Docker image, kyber-postgres:<major>, and Debian packages, postgresql-<major>-kyber, are being built. When they are published, their install lines go here, above the from-source path. -->

> [!NOTE]
> A Docker image and Debian packages are planned. Until they are published, build the extension from source.

On Debian or Ubuntu with Postgres from [PGDG](https://wiki.postgresql.org/wiki/Apt), install the build tools and headers for your Postgres major version, then build and install from the checkout's root:

```sh
sudo apt-get install -y build-essential postgresql-server-dev-18
make -C extension
sudo make -C extension install
```

The build uses the first `pg_config` on `PATH`. To build for another installation, such as Homebrew's, name it: `make -C extension PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config`, and the same for `install`.

## Turn on logical WAL

Before Postgres 19, the server needs `wal_level = logical`, which takes a restart. Postgres 19 switches it on by itself at the first live query, so skip this step there.

```sh
sudo -u postgres psql -c "ALTER SYSTEM SET wal_level = logical"
# then restart Postgres the way your system does, such as: sudo systemctl restart postgresql
sudo -u postgres psql -c "SHOW wal_level"
```

```
ALTER SYSTEM
 wal_level 
-----------
 logical
(1 row)
```

## Create the extension

Run this as a superuser, in each database that will have live queries:

```sh
sudo -u postgres psql -c "CREATE EXTENSION kyber"
sudo -u postgres psql -c "SELECT kyber.version()"
```

```
CREATE EXTENSION
 version 
---------
 0.1.0
(1 row)
```

No preload and no further restart are needed. A database with no live queries runs no worker and holds no slot.

## A table to watch

```sh
sudo -u postgres psql \
  -c "create table todos (id int primary key, owner text not null, title text not null)" \
  -c "create index on todos (owner)" \
  -c "insert into todos values (1, 'ada', 'Write the docs')"
```

```
CREATE TABLE
CREATE INDEX
INSERT 0 1
```

The index matters. A live query that filters through an index is woken only by commits to the rows in its range. Without one, its scan reads the whole table, and every write to the table runs it again.

## Watch it from Node

The driver, `kybersql`, is not on npm yet. Install its one dependency in the checkout, then install it into a new project from there:

```sh
(cd /path/to/kyber/kybersql && npm install --omit=dev)
mkdir todo-live && cd todo-live
npm init -y && npm pkg set type=module
npm install /path/to/kyber/kybersql
```

Save this as `live.ts`:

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
console.log("first result", live.data);

await new Promise((resolve) => process.once("SIGINT", resolve)); // until Ctrl-C
await db.end();
```

Run it with your database's URL. Node 24 runs the TypeScript as it is:

```sh
DATABASE_URL=postgres://postgres@localhost:5432/postgres node live.ts
```

```
first result [ { id: 1, title: 'Write the docs' } ]
```

## Write and watch the events

In a second terminal, change the table:

```sh
sudo -u postgres psql \
  -c "insert into todos values (2, 'ada', 'Ship it')" \
  -c "update todos set title = 'Write the quickstart' where id = 1" \
  -c "insert into todos values (3, 'bob', 'Not for ada')" \
  -c "delete from todos where id = 2"
```

The first terminal prints one event for each change to Ada's todos, and nothing for Bob's:

```
added 1 { id: 2, title: 'Ship it' }
changed 0 0 { id: 1, title: 'Write the quickstart' }
removed 1 { id: 2, title: 'Ship it' }
```

Each index is the row's position in the result. Without the `key` option, rows are matched by their whole content, so the update would arrive as a `removed` and an `added`.

## When it does not start

A live query that cannot start rejects with a `LiveError` that says what to do:

| Message | Fix |
| --- | --- |
| `Live queries need the kyber extension, which this database does not have: …` | Install the files and run `CREATE EXTENSION kyber` in that database |
| `Live queries need wal_level = logical, and this server has wal_level = replica: set it, and restart.` | The step above, before Postgres 19 |

The first live query in a database also waits for every transaction open at that moment to end, since the worker's replication slot cannot start until then. The driver reports the wait to the `onWaiting` option, or as a process warning without one, naming the sessions it waits for:

```
(node:316) KyberWarning: A live query has waited 5 s for its worker's slot, which waits for the transactions running now to end: session 133 (kybersql), its transaction open 5 s.
```

## Next

- [Production](production.md): the settings to know, who may run live queries, a standby, memory and monitoring.
- [The driver](../kybersql/README.md): identities with `db.as()`, `sync()` and `awaitTxId()` for read-your-writes, and every event.
- [Should I use this?](should-i-use-this.md): when Kyber fits, and when something else fits better.
