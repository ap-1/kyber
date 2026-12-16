# Drizzle

Live queries for Drizzle ORM (`0.45.x`) over a shared `kybersql` client using `live()` from `kybersql/drizzle`.

## What it shows

- Sharing one `kybersql` pool with `drizzle(sql)` from `drizzle-orm/postgres-js`.
- Wrapping a Drizzle `db.select()` query with `live()` for typed `added`, `changed`, and `removed` events.
- Matching Drizzle's own row mapping across live updates.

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
initial open todos: 0
added: #1 Try kybersql/drizzle
renamed: Try kybersql/drizzle → Ship kybersql/drizzle
completed: #1 Ship kybersql/drizzle
```

The `kybersql/drizzle` adapter targets `drizzle-orm` `0.45.x`.
