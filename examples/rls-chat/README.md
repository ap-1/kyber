# RLS chat

Multi-user chat with Postgres Row-Level Security evaluated per subscriber over a single shared `kybersql` connection pool.

## What it shows

- Scoping queries, writes, and live subscriptions per user with `sql.as({ role, settings })`.
- Enforcing room membership in Postgres RLS policies (`authenticated` role + `request.jwt.claims`).
- Live permission changes: inserting or deleting a `room_members` row updates affected feeds immediately.

## Run it

Start Postgres with `kyber` installed (for example `ghcr.io/reylosql/kyber:18`), set `DATABASE_URL` (using a role permitted to `SET ROLE authenticated`), and load the schema:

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
[ada] + #general ada: Hello everyone
[bob] + #general ada: Hello everyone
[ada] + #secret ada: Launch plans
--- adding bob to #secret ---
[bob] + #secret ada: Launch plans
--- removing bob from #secret ---
[bob] - #secret ada: Launch plans
```
