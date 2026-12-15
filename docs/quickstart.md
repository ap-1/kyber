# Quickstart

This page goes from nothing to a live query printing row events. You need:

- Postgres 14 to 19, with Kyber installed (via Docker, PGXN, a `.deb` package, or from source)
- Node 24 or later, to run this page's TypeScript as it is

## A Postgres with Kyber

Pick Docker for the quickest local setup, or install the extension into an existing Postgres 14–19 server via PGXN, a `.deb` package, or from source.

### Docker

The published multi-arch images (`amd64` and `arm64`, tags `14` through `19` and `<major>-0.1.1`) extend the official `postgres` image with Kyber installed, `CREATE EXTENSION kyber` run in `POSTGRES_DB` at first start, and `wal_level = logical` set on Postgres 14–18:

```sh
docker run -d --name kyber -p 5432:5432 -e POSTGRES_PASSWORD=postgres ghcr.io/reylosql/kyber:18
docker exec kyber psql -U postgres -c "SELECT kyber.version()" -c "SHOW wal_level"
```

```
 version 
---------
 0.1.1
(1 row)

 wal_level 
-----------
 logical
(1 row)
```

Its URL is `postgres://postgres:postgres@localhost:5432/postgres`. In the steps below, run `psql` as `docker exec kyber psql -U postgres` where they show `sudo -u postgres psql`.

### PGXN or `.deb` package

On an existing Postgres 14–19 server, install from PGXN (0.1.1 is published with `testing` status) or download the `.deb` package for PGDG's `postgresql-<major>` (Debian 12 and 13, Ubuntu 22.04 and 24.04, `amd64` and `arm64`) from the [v0.1.1 release](https://github.com/reylosql/kyber/releases/tag/v0.1.1):

```sh
# PGXN
pgxn install --testing kyber

# Or Debian / Ubuntu (.deb from GitHub Releases)
sudo apt install ./postgresql-18-kyber_0.1.1-1_amd64.deb
```

Then enable logical WAL (on Postgres 14–18) and run `CREATE EXTENSION kyber` as shown below.

### From source

On Debian or Ubuntu with Postgres from [PGDG](https://wiki.postgresql.org/wiki/Apt), install the build tools and headers for your Postgres major version, then build and install from a checkout of this repository. This was run on Debian 13:

```sh
sudo apt-get install -y build-essential postgresql-server-dev-18
make -C extension
sudo make -C extension install
```

The build uses the first `pg_config` on `PATH`. To build for another installation, such as Homebrew's, name it: `make -C extension PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config`, and the same for `install`. Debian packages for each major version can also be built from the checkout ([packaging](../packaging/README.md)).

Before Postgres 19, the server needs `wal_level = logical`, which takes a restart. Postgres 19 switches logical WAL on by itself at the first live query, so skip this there:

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

Then create the extension, as a superuser, in each database that will have live queries:

```sh
sudo -u postgres psql -c "CREATE EXTENSION kyber"
sudo -u postgres psql -c "SELECT kyber.version()"
```

```
CREATE EXTENSION
 version 
---------
 0.1.1
(1 row)
```

No preload and no further restart are needed. A database with no live queries runs no worker and holds no slot. To upgrade an existing installation, install the new files, restart Postgres, and run `ALTER EXTENSION kyber UPDATE`.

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

## A live query from Node

Create a new project and install `kybersql`:

```sh
mkdir todo-live && cd todo-live
npm init -y && npm pkg set type=module
npm install kybersql
```

Save this as `live.ts`:

```ts
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL);
const owner = "ada";

await using live = await sql<{ id: number; title: string }[]>`select id, title from todos where owner = ${owner} order by id`.watch({
  key: (todo) => todo.id, // what identifies a row, so an update reads as a change
  onAdded: (e) => console.log("added", e.newIndex, e.row),
  onChanged: (e) => console.log("changed", e.oldIndex, e.newIndex, e.row),
  onRemoved: (e) => console.log("removed", e.oldIndex, e.row),
});
console.log("first result", live.data);

await new Promise((resolve) => process.once("SIGINT", resolve)); // until Ctrl-C
await sql.end();
```

Run it with your database's URL. Node 24 runs the TypeScript as it is:

```sh
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres node live.ts
```

```
first result [ { id: 1, title: 'Write the docs' } ]
```

## Events from writes

In a second terminal, change the table:

```sh
sudo -u postgres psql \
  -c "insert into todos values (2, 'ada', 'Ship it')" \
  -c "update todos set title = 'Write the quickstart' where id = 1" \
  -c "insert into todos values (3, 'bob', 'Not for ada')" \
  -c "delete from todos where id = 2"
```

The first terminal prints one event for each change to Ada's todos, and nothing for Bob's. Commits that reach the worker together arrive as one batch, so the order of the lines can differ from one run to the next:

```
added 1 { id: 2, title: 'Ship it' }
changed 0 0 { id: 1, title: 'Write the quickstart' }
removed 1 { id: 2, title: 'Ship it' }
```

Each index is the row's position in the result. Without the `key` option, rows are matched by their whole content, so the update would arrive as a `removed` and an `added`.

## Errors at the start

A live query that cannot start rejects with a `LiveError` that says what to do:

| Message | Fix |
| --- | --- |
| `Live queries need the kyber extension, which this database does not have: …` | Install the files and run `CREATE EXTENSION kyber` in that database |
| `Live queries need wal_level = logical, and this server has wal_level = replica: set it, and restart.` | The step above, before Postgres 19 |

The first live query in a database also waits for every transaction open at that moment to end, since the worker's replication slot cannot start until then. The driver reports the wait to the `onWaiting` option, or as a process warning without one, naming the sessions it waits for:

```
(node:316) KyberWarning: A live query has waited 5 s for its worker's slot, which waits for the transactions running now to end: session 133 (kybersql), its transaction open 5 s.
```

## Next steps

- [Production](production.md): the settings to know, who may run live queries, a standby, memory and monitoring.
- [Many subscribers and games](many-subscribers.md): one live query for thousands of sockets, and what belongs in a table.
- [The driver](../kybersql/README.md): identities with `sql.as()`, `sync()` and `awaitTxId()` for read-your-writes, and every event.
- [Should I use this?](should-i-use-this.md): when Kyber fits, and when something else fits better.
