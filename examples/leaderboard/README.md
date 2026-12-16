# Leaderboard

Live top-10 leaderboard backed by a single grouped `SELECT` watched with `kybersql` and streamed to browsers over Server-Sent Events (SSE).

## What it shows

- Watching a grouped `ORDER BY ... LIMIT 10` aggregate query with `sql.watch(..., { key })`.
- Sharing one Postgres subscription across every connected SSE client in `server.ts`.
- Logging row-level `added`, `changed`, and `removed` events as commits land.

## Run it

Start Postgres with `kyber` installed (for example `ghcr.io/reylosql/kyber:18`), set `DATABASE_URL`, and load the schema:

```sh
export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
psql "$DATABASE_URL" -f setup.sql
```

Build the workspace `kybersql` package once (when running from this repository), install dependencies, and start the server:

```sh
nub install -C ../../kybersql && nub run -C ../../kybersql build
nub install
nub run start
```

Open `http://127.0.0.1:3000` in your browser, then submit points in the form or insert directly from `psql`:

```sh
psql "$DATABASE_URL" -c "insert into scores (player, points) values ('Jo', 25), ('Ada', 5)"
```

Every open tab updates on commit without polling.
