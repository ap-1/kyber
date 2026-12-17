<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="brand/readme-logo-dark.svg">
    <img alt="Kyber" src="brand/readme-logo-light.svg" width="209">
  </picture>
</h1>

<p align="center">
  <strong>Live queries for Postgres</strong>
</p>

<p align="center">
  <a href="https://github.com/reylosql/kyber"><img src="https://img.shields.io/github/stars/reylosql/kyber?style=social" alt="GitHub stars"></a>
</p>

<p align="center">
  <a href="docs/quickstart.md">Quickstart</a> &nbsp;·&nbsp;
  <a href="https://kybersql.com/docs">Docs</a> &nbsp;·&nbsp;
  <a href="https://kybersql.com/whitepaper">Whitepaper</a> &nbsp;·&nbsp;
  <a href="https://draw.kybersql.com">Live demo</a>
</p>

Kyber is a Postgres extension designed to make any `SELECT` live, including joins, aggregates, CTEs, and window functions. Subscribe over ordinary SQL from any Postgres driver, or use the first-party TypeScript driver.

- ⚡ **No polling.** Postgres pushes updates on commit.
- 🎯 **Smart invalidation.** Kyber skips unrelated writes by tracking the rows and index ranges each query reads.
- 🌊 **Granular change streams.** Postgres sends only row-level edits on commit, not the full result.
- 🔐 **Row-level security.** Postgres applies each subscriber's access policies.
- 🌐 **Any language or driver.** Subscribe over plain SQL from any Postgres client.
- 🔌 **First-party TypeScript driver.** Use `kybersql` as a drop-in for postgres.js to add typed `.watch()` streams.

## How it works

Everything runs inside Postgres, with no sidecar or sync engine. A background worker decodes the write-ahead log, reruns affected queries as each subscriber's role, and sends row edits.

For [eligible single-table queries](docs/design.md#the-delta-path), Postgres probes changed rows and merges them into the previous result. Full runs verify merged states and repair any mismatch, since Postgres did not return them whole. Read the [whitepaper](https://kybersql.com/whitepaper) for architecture and benchmarks.

## Install

Kyber pairs the `kyber` Postgres extension with any Postgres driver or the first-party `kybersql` TypeScript driver.

### Docker and Node

Start Postgres 18 with Kyber preinstalled and install the TypeScript driver:

```sh
docker run -d --name kyber -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres \
  ghcr.io/reylosql/kyber:18

export DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres
npm install kybersql
```

Multi-arch images (`amd64` and `arm64`) cover Postgres 14 through 19 (`ghcr.io/reylosql/kyber:<major>` and `<major>-0.2.0`; CloudNativePG ImageVolume images are at `ghcr.io/reylosql/kyber-cnpg:18-0.2.0` and `:19-0.2.0`). Each sets `wal_level = logical` on Postgres 14–18 and creates the extension on first start.

### Existing Postgres 14–19 server

Install the extension with a `.deb` package from the [v0.2.0 release](https://github.com/reylosql/kyber/releases/tag/v0.2.0), PGXN, or a source build:

```sh
# Debian / Ubuntu (PGDG Postgres 14–19, amd64 and arm64)
sudo apt install ./postgresql-18-kyber_0.2.0-1_amd64.deb

# Or PGXN (testing status)
pgxn install --testing kyber

# Or build from a checkout of this repository
make -C extension && sudo make -C extension install
```

On Postgres 14–18, enable logical WAL and restart Postgres; Postgres 19 enables it automatically on the first live query. Then create the extension as a superuser in each database:

```sql
ALTER SYSTEM SET wal_level = logical; -- Postgres 14–18 only, then restart Postgres
CREATE EXTENSION kyber;
```

To upgrade an existing installation, install the new files, restart Postgres (even without preloading), and run `ALTER EXTENSION kyber UPDATE` in each database. Upgrading from `v0.1.x` to `v0.2.0`? Remove `kyber.delta_probation` from Postgres config and `probation_passes` / `probation_failures` from dashboards first — release builds no longer expose them. On CloudNativePG, update the `Cluster` extension image (`ghcr.io/reylosql/kyber-cnpg:18-0.2.0` or `:19-0.2.0`), wait for the pods to roll, and then update the `Database` extension version.

## TypeScript driver

The first-party driver, [`kybersql`](kybersql/README.md), is a drop-in replacement for postgres.js. It manages subscriptions, decodes Postgres types, and turns raw edits into typed row events.

### Streaming row changes

Watch the top two players by total score. A `key` lets Kyber recognize a player when their score changes:

```ts
// leaderboard.ts
import { postgres } from "kybersql";

const sql = postgres(process.env.DATABASE_URL);
type Score = { player: string; total: number };

const query = sql<Score[]>`
  select player, sum(points)::int as total
  from scores
  group by player
  order by total desc, player
  limit 2
`;

for await (const event of await query.watch({ key: row => row.player })) {
  const row = event.row;
  if (event.kind === "added") console.log("added", row.player, row.total);
  if (event.kind === "removed") console.log("removed", row.player, row.total);
  if (event.kind === "changed") {
    console.log("changed", row.player, event.previous.total, "→", row.total);
  }
}
```

<details>
<summary>Setup for this example</summary>

Save the code above as `leaderboard.ts`, make sure Kyber is installed (see [Install](#install) or the [quickstart](docs/quickstart.md)), and export `DATABASE_URL` in both terminals. Create the table and add three scores:

```sql
create table scores (
  player text not null,
  points int not null
);

insert into scores values
  ('Ada', 90), ('Lin', 80), ('Jo', 75);
```

</details>

Run `node leaderboard.ts` with Node 24 or later. In another terminal, give Jo 25 points and Ada 5:

```sh
psql "$DATABASE_URL" -c \
  "insert into scores values ('Jo', 25), ('Ada', 5)"
```

The first terminal prints three changes for that one insert:

```console
$ node leaderboard.ts
removed Lin 80
added Jo 100
changed Ada 90 → 95
```

### Reading the full result

The driver keeps `live.data` up to date. Replace the loop with this to print the initial result and each new one:

```ts
const live = await query.watch({
  onValue: rows => console.table(rows),
});

console.table(live.data);
```

<details>
<summary>Output for the same insert</summary>

```text
┌─────────┬────────┬───────┐
│ (index) │ player │ total │
├─────────┼────────┼───────┤
│ 0       │ 'Ada'  │ 90    │
│ 1       │ 'Lin'  │ 80    │
└─────────┴────────┴───────┘
┌─────────┬────────┬───────┐
│ (index) │ player │ total │
├─────────┼────────┼───────┤
│ 0       │ 'Jo'   │ 100   │
│ 1       │ 'Ada'  │ 95    │
└─────────┴────────┴───────┘
```

</details>

### Using callbacks

To handle each kind of row change separately, pass callbacks to `.watch()`:

```ts
const live = await query.watch({
  key: row => row.player,
  onAdded: event => console.log(event.row, event.newIndex),
  onChanged: event => console.log(event.previous, "→", event.row),
  onRemoved: event => console.log(event.row, event.oldIndex),
});
```

To stop watching before your process exits, keep the handle and call `await live.close()`. Ending a loop only stops that reader.

## Any language or driver

Kyber's subscription interface is plain SQL, so you can [watch a query with any Postgres driver](https://kybersql.com/docs#driver-examples). Clients never speak the replication protocol or hold a slot because the extension decodes the WAL inside Postgres.

Pick a 64-bit integer channel for your process, subscribe on any connection, and loop on `kyber.next()` on a dedicated connection:

```sql
-- 1. Subscribe on any connection (returns id, epoch, lease)
select id, epoch, lease
from kyber.subscribe(
  42,
  $$
    select player, sum(points)::int as total
    from scores
    group by player
    order by total desc, player
    limit 2
  $$
);

-- 2. Block for updates on a dedicated connection, passing the last seq as after
select seq, sub, body
from kyber.next(42, 0, 5000, <epoch>);

-- 3. Stop the subscription
select kyber.unsubscribe(<id>);
```

Optional arguments to `kyber.subscribe()` pass query parameters, session settings, and a role to run as. Each `kyber.next()` call blocks up to its timeout for changes and acknowledges everything through `after`.

<details>
<summary>JSON payloads for the same insert</summary>

Initial result:

```json
{
  "cols": [["player", 25], ["total", 23]],
  "rows": [["Ada", "90"], ["Lin", "80"]],
  "txids": [],
  "n": 1,
  "digest": "2:895bb93a7a526a16:60dc120abfeb4065:e987ab30c5b92a73"
}
```

Update after inserting `('Jo', 25)` and `('Ada', 5)`:

```json
{
  "edits": [["r", 1], ["r", 0], ["a", 0, ["Jo", "100"]], ["a", 1, ["Ada", "95"]]],
  "txids": ["756"],
  "n": 2,
  "digest": "2:05cd4b3cdb75ca98:65114636649efd7e:60dc0d0abfeb37e6"
}
```

</details>

Unlike `kybersql`, the SQL interface returns raw JSON edits with text-encoded values rather than typed change events. A client built on it handles three things:

- **Local row state:** store the initial rows, apply positional remove, add, and move edits in order, and check the digest.
- **Types and keys:** decode Postgres text values using the type OIDs in `cols`, and diff by a row key if you want `changed` events.
- **Resync on reset:** resubscribe when a control message (`sub = 0`) reports a worker restart or expired lease, or when a newer lease comes back.

See the [extension function reference](extension/README.md#what-it-does), [delivery design](docs/design.md#delivery), and [`kybersql/src/live.ts`](kybersql/src/live.ts) for the full protocol.

## Documentation

Kyber is in preview for Postgres 14–19 (some hosted providers may not allow arbitrary extension installations). Anything commits cannot track, such as clocks, catalogs, or foreign and temporary tables, is [refused with a reason](docs/design.md#refused-with-the-reason).

- **Guides**
  - [Quickstart](docs/quickstart.md)
  - [Application recipes](https://kybersql.com/docs#recipes) and [agent skill](skills/using-kyber/SKILL.md)
  - [Kyber and the alternatives](docs/should-i-use-this.md)
  - [Sharing a live query across many subscribers](docs/many-subscribers.md)
  - [Running Kyber in production](docs/production.md)
- **Examples**
  - [Live top-10 leaderboard](examples/leaderboard/README.md)
  - [Multi-user chat with Row-Level Security](examples/rls-chat/README.md)
  - [Socket-bound presence](examples/presence/README.md)
  - [Drizzle ORM live queries](examples/drizzle/README.md)
  - [A shared drawing canvas](examples/draw/README.md)
  - [Typed SQL files with Reylo](examples/reylo/README.md)
- **Reference**
  - [Whitepaper](https://kybersql.com/whitepaper)
  - [TypeScript driver](kybersql/README.md)
  - [Postgres extension](extension/README.md)
  - [Query tracking and delivery](docs/design.md)

---

Support Kyber by [starring the repository](https://github.com/reylosql/kyber).

[MIT License](LICENSE)
