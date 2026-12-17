# Quickstart

Go from zero to a live Postgres query printing row events. Prerequisites:

- Postgres 14 to 19 with Kyber installed (via Docker, PGXN, a `.deb` package, or from source)
- Node 24 or later to run the TypeScript examples directly

## A Postgres with Kyber

Pick Docker for the fastest local setup, or install the extension into an existing Postgres 14–19 server via PGXN, a `.deb` package, or from source.

### Docker

The multi-arch images (`amd64` and `arm64`, tags `14` through `19` and `<major>-0.2.0`) extend the official `postgres` image. They come with Kyber installed, `CREATE EXTENSION kyber` run in `POSTGRES_DB`, and `wal_level = logical` enabled on Postgres 14–18:

```sh
docker run -d --name kyber -p 5432:5432 -e POSTGRES_PASSWORD=postgres ghcr.io/reylosql/kyber:18
docker exec kyber psql -U postgres -c "SELECT kyber.version()" -c "SHOW wal_level"
```

```
 version 
---------
 0.2.0
(1 row)

 wal_level 
-----------
 logical
(1 row)
```

Connect with `postgres://postgres:postgres@localhost:5432/postgres`. In the steps below, replace `sudo -u postgres psql` with `docker exec kyber psql -U postgres`.

### PGXN or `.deb` package

On an existing Postgres 14–19 server, grab a PGDG `.deb` package (Debian 12/13, Ubuntu 22.04/24.04, `amd64`/`arm64`) from the [v0.2.0 release](https://github.com/reylosql/kyber/releases/tag/v0.2.0) or install from PGXN (`testing` status):

```sh
# Debian / Ubuntu (.deb from GitHub Releases)
sudo apt install ./postgresql-18-kyber_0.2.0-1_amd64.deb

# Or PGXN
pgxn install --testing kyber
```

Next, enable logical WAL (on Postgres 14–18) and run `CREATE EXTENSION kyber` as shown below.

### From source

On Debian or Ubuntu with [PGDG](https://wiki.postgresql.org/wiki/Apt) Postgres, build from the [`release` branch](https://github.com/reylosql/kyber/tree/release):

```sh
sudo apt-get install -y build-essential postgresql-server-dev-18
make -C extension
sudo make -C extension install
```

The build uses the first `pg_config` on `PATH`. For another installation (such as Homebrew), pass `PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config` to both `make` commands. See [packaging](../packaging/README.md) to build `.deb` packages from source.

Before Postgres 19, set `wal_level = logical` and restart Postgres. Postgres 19 turns logical WAL on automatically at the first live query, so skip this step there:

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

Create the extension as a superuser in every database that will run live queries:

```sh
sudo -u postgres psql -c "CREATE EXTENSION kyber"
sudo -u postgres psql -c "SELECT kyber.version()"
```

```
CREATE EXTENSION
 version 
---------
 0.2.0
(1 row)
```

No preload or extra restart is required. Databases without active live queries run no worker and hold no slot. To upgrade later, install the new files, restart Postgres (even without preloading), and run `ALTER EXTENSION kyber UPDATE` in each database. Upgrading from `v0.1.x` to `v0.2.0`? Remove `kyber.delta_probation` from Postgres config and `probation_passes` / `probation_failures` from dashboards first — release builds no longer expose them. For CloudNativePG, use `ghcr.io/reylosql/kyber-cnpg:18-0.2.0` or `:19-0.2.0` — update the `Cluster` extension image and wait for pods to roll before updating the `Database` extension version.

## A table to watch

Create a sample `todos` table with an index on `owner` and one starter row:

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

The index keeps each run fast. A live query of one owner's todos wakes only when a commit touches that owner's rows, with or without the index, but without it each run reads the whole table.

## A live query from Node

Create a fresh directory and install `kybersql`:

```sh
mkdir todo-live && cd todo-live
npm init -y && npm pkg set type=module
npm install kybersql
```

Save this script as `live.ts`:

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

Run it against your database. Node 24 executes the TypeScript file directly:

```sh
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres node live.ts
```

```
first result [ { id: 1, title: 'Write the docs' } ]
```

## Events from writes

In a second terminal, mutate the table:

```sh
sudo -u postgres psql \
  -c "insert into todos values (2, 'ada', 'Ship it')" \
  -c "update todos set title = 'Write the quickstart' where id = 1" \
  -c "insert into todos values (3, 'bob', 'Not for ada')" \
  -c "delete from todos where id = 2"
```

The first terminal prints one event for each change to Ada's todos and ignores Bob's row. Commits reaching the worker together arrive in one batch, so line order can vary between runs:

```
added 1 { id: 2, title: 'Ship it' }
changed 0 0 { id: 1, title: 'Write the quickstart' }
removed 1 { id: 2, title: 'Ship it' }
```

Each index is the row's position in the result. Without `key`, rows match by full content, so an update arrives as a `removed` followed by an `added`.

## Errors at the start

If a live query cannot start, `.watch()` rejects with a `LiveError` explaining the fix:

| Message | Fix |
| --- | --- |
| `Live queries need the kyber extension, which this database does not have: …` | Install the extension files and run `CREATE EXTENSION kyber` in that database |
| `Live queries need wal_level = logical, and this server has wal_level = replica: set it, and restart.` | Set `wal_level = logical` and restart Postgres (before Postgres 19) |

The first live query in a database also waits for any in-progress transactions to finish, because Postgres cannot create the worker's replication slot until they end. Pass `onWaiting` to observe the wait; otherwise the driver logs a process warning naming the blocking sessions:

```
(node:316) KyberWarning: A live query has waited 5 s for its worker's slot, which waits for the transactions running now to end: session 133 (kybersql), its transaction open 5 s.
```

## Next steps

- [Production](production.md): settings, per-role access and limits, standbys, memory sizing, and monitoring.
- [Many subscribers and games](many-subscribers.md): sharing one live query across thousands of sockets, and what belongs in Postgres.
- [The driver](../kybersql/README.md): identities with `sql.as()`, `sync()` and `awaitTxId()` for read-your-writes, and the full event API.
- [Should I use this?](should-i-use-this.md): where Kyber fits, and when another tool fits better.
