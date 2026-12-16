# Presence

Socket-bound presence stored in a tracked `UNLOGGED` table and tied to `kyber.connections` with `ON DELETE CASCADE`.

## What it shows

- Tracking an `UNLOGGED` table with `kyber.track('presence')` so presence skips row WAL while staying live.
- Binding rows to client sockets with `sql.openConnection()` and `DEFAULT kyber.connection_id()`.
- Automatic row cleanup when a socket closes (`conn.close()`) or when a process exits (`sql.end()`).

## Run it

Start Postgres with `kyber` installed (for example `ghcr.io/reylosql/kyber:18`), set `DATABASE_URL`, and load the schema:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
psql "$DATABASE_URL" -f setup.sql
```

Build the workspace `kybersql` package once (when running from this repository), install dependencies, and run the script:

```sh
nub install -C ../../kybersql && nub run -C ../../kybersql build
nub install
nub run start
```

Expected output:

```text
joined: Ada (online)
joined: Bob (online)
status: Ada online → typing
left: Bob
joined: Lin (online)
left: Lin
left: Ada
```

When Postgres preloads Kyber (`shared_preload_libraries = 'kyber'`), Kyber's background sweeper also deletes rows after `proxyLapse` seconds if an app process crashes without calling `sql.end()`.
