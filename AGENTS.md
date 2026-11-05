# Working on Kyber

Kyber makes any Postgres query live: its result now, then again after every commit that changes it, as typed events. It has two parts: `kybersql`, a Postgres client whose queries can also be read live, and `kyber`, the Postgres extension live queries need, which works out inside the server which queries a commit reaches and, preloaded, reruns them there. Without the extension a live query refuses to start; every other query runs on any Postgres.

## What is where

| Path | What it is |
| --- | --- |
| `kybersql/` | The driver, TypeScript, whose client is the class `Postgres`: the connection, through postgres.js 4.0 (`src/client.ts`), `sql` (`src/index.ts`), values (`src/values.ts`), Standard Query (`src/standard.ts`), and live queries (`src/live.ts`, `src/replication.ts`, `src/diff.ts`, `src/snapshot.ts`) |
| `extension/` | The extension, C with PGXS: the observer that records what each live query read, the logical decoding output plugin that matches each committed change against those read sets, and the worker that reruns live queries inside the server |
| `examples/` | Projects that use Kyber, Reylo's `.sql` imports among them |
| `scripts/cluster.sh` | A throwaway Postgres cluster with logical decoding on, for the tests |
| `docs/design.md` | How live queries work, and why |

## Setup

- Node 24 or later and nub: `nub install` in `kybersql/`. On this Mac, agent shells inherit `NODE_COMPAT=1`; run nub as `env -u NODE_COMPAT nub …` when its own behavior matters.
- A throwaway Postgres: `scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin <port>` prints its URL; `scripts/cluster.sh stop <port>` deletes it. Pick a free port in 56000 to 59999, never 5432.
- The extension: `make -C extension PG_CONFIG=<pg_config> && make -C extension install PG_CONFIG=<pg_config>`, then `CREATE EXTENSION kyber` in the test database. Reruns inside the server need it preloaded: start the cluster with `KYBER_PRELOAD=1 scripts/cluster.sh start …` (after installing it), or add `shared_preload_libraries = 'kyber'` and restart. A `make` for one Postgres version leaves objects another version's build would reuse: `make clean PG_CONFIG=…` between versions.

## Checks

- `nub run typecheck` in `kybersql/`.
- `KYBER_TEST_PG=<url> nub run test` in `kybersql/`: the driver, and live queries rerun in the client where the extension is created in that database, and inside the server too where it is also preloaded. `KYBER_ORACLE=<rounds>` runs the oracle in each of those modes. Some tests make and drop databases of their own on that server (`kyber_test_bare`, `kyber_test_precision`, `kyber_test_shared`). `test/slot-server.test.ts` takes that server's binaries from `pg_config` and starts a cluster of its own on the server's port plus 50 (and plus 60 for a copy of it), which it deletes: restarts, crashes, invalidation and the settings they need would reach every other test on a shared server. It takes about five minutes.
- `make -C extension installcheck PG_CONFIG=<pg_config>` against a running server with the extension installed.

## Rules

- Nothing is published: no npm, crates.io or PGXN release, no GitHub repository, and no handle taken, without the maintainer's say-so.
- Kyber depends on Reylo's interfaces and never the reverse: the driver runs any Standard Query, a Reylo `.sql` import among them, and imports nothing of Reylo's.
- A live query is correct before it is fast: every state it delivers is a result Postgres returned, and a change it cannot track is refused with a reason, never missed.
- Every test that needs a database names it in an environment variable and skips without one; nothing writes to a server it did not create.
- MIT, every package (`license` in each `package.json`, `extension/META.json`).
