# Working on Kyber

Kyber makes any Postgres query live: its result now, then again after every commit that changes it, as typed events. It has two parts: `kybersql`, a Postgres client whose queries can also be read live, and `kyber`, the Postgres extension live queries need, which works out inside the server which queries a commit reaches and reruns them there. Without the extension, a live query refuses to start; every other query runs on any Postgres.

## What is where

| Path | What it is |
| --- | --- |
| `kybersql/` | The driver, TypeScript, whose client is the class `Postgres`: the connection, through postgres.js 4.0 (`src/client.ts`), the public client (`src/index.ts`), values (`src/values.ts`), Standard Query (`src/standard.ts`), and live queries (`src/live.ts`, `src/diff.ts`, `src/digest.ts`) |
| `extension/` | The extension, C with PGXS: the observer that records what each live query read, the logical decoding output plugin that matches each committed change against those read sets, and the worker that runs it and reruns live queries inside the server |
| `examples/` | Projects that use Kyber, Reylo's `.sql` imports among them |
| `scripts/cluster.sh` | A throwaway Postgres cluster with logical decoding on, for the tests |
| `docs/design.md` | How live queries work, and why |
| `docs/quickstart.md`, `docs/should-i-use-this.md`, `docs/production.md` | The pages a new user reads: install to a first live query, Kyber beside the alternatives, and running it. Every command and output in them was run, so a change to what they show is run again |

## Setup

- Node 24 or later and nub: `nub install` in `kybersql/`. On this Mac, agent shells inherit `NODE_COMPAT=1`; run nub as `env -u NODE_COMPAT nub …` when its own behavior matters.
- A throwaway Postgres: `scripts/cluster.sh start /opt/homebrew/opt/postgresql@18/bin <port>` prints its URL; `scripts/cluster.sh stop <port>` deletes it. Pick a free port in 56000 to 59999, never 5432.
- The extension: `make -C extension PG_CONFIG=<pg_config> && make -C extension install PG_CONFIG=<pg_config>`, then start the cluster with `scripts/cluster.sh start …`, then `CREATE EXTENSION kyber` in the test database. `KYBER_PRELOAD=1` preloads it too: live queries run without it, and it changes what the extension's README lists under Preloading, `DROP DATABASE` among them. A `make` for one Postgres version leaves objects another version's build would reuse: `make clean PG_CONFIG=…` between versions.

## Checks

- `nub run typecheck` in `kybersql/`.
- `KYBER_TEST_PG=<url> nub run test` in `kybersql/`: the driver, and live queries where the extension is created in that database, preloaded or not. `KYBER_ORACLE=<rounds>` runs the oracle too. Some tests make and drop databases of their own on that server (`kyber_test_bare`, `kyber_test_precision`, `kyber_test_shared`, `kyber_test_family`, `kyber_test_prepared`, `kyber_test_types`, `kyber_test_catalog`, `kyber_test_matcher`, `kyber_test_settings`, `kyber_test_delivery`, `kyber_test_limits`, `kyber_test_budget`, `kyber_test_budget_full`, `kyber_test_budget_reload`, `kyber_test_relations`, `kyber_test_recycle`, `kyber_test_recycle_anon`, `kyber_test_delta`, `kyber_test_delta_oracle`, `kyber_test_hazards`, `kyber_test_streamed`, `kyber_test_default`, `kyber_test_handle`, `kyber_test_revoked`, `kyber_test_dropped`, `kyber_test_failed`, `kyber_test_timeout`, `kyber_test_quiet`, `kyber_test_latin1`, `kyber_test_eucjp`, `kyber_test_sqlascii`, `kyber_test_slot_*`), and `test/server.test.ts` runs a throwaway cluster of its own, of that server's Postgres, on the first free port from 50 above it, for settings no other test may meet. The files run one at a time: a role changed in one reruns every live query in every database, in the others' counts.
- `test/slot-server.test.ts` in `kybersql/` takes that server's binaries from `pg_config` and starts a cluster of its own on a free port from the server's plus 60, which it deletes: restarts, crashes, invalidation and the settings they need would reach every other test on a shared server. It takes about five minutes.
- `test/wraparound.test.ts` in `kybersql/` takes Postgres's test module `xid_wraparound`, built from that version's `src/test/modules` and installed for that server, and skips without it: on a cluster of its own, like `test/server.test.ts`, it spends two billion xids under live queries.
- `test/slot.test.ts` in `kybersql/` again with every transaction streamed as it is written, from Postgres 16: `alter system set debug_logical_replication_streaming = immediate`, a reload, the file, and `alter system reset`. A rolled-back stream's crash came up only this way, or at a very small `logical_decoding_work_mem`, in 200 fuzz seeds that had missed it.
- `test/replica.test.ts` in `kybersql/` runs with `KYBER_TEST_BIN=<bin directory>` and `KYBER_TEST_PORT=<a free port>`, on clusters it makes: a streaming standby, and a crashed and a copied server. It skips without them, so a run that leaves them out has not checked a standby. `KYBER_TEST_NO_PRELOAD=1` leaves the preload off the standby.
- A build with `-DKYBER_FAULTS` (`make … COPT=-DKYBER_FAULTS`) plants the bug the delta path's check must find (`kyber.delta_faults`) and a leak outside any memory context (`kyber.memory_faults`), for the tests in `test/delta.test.ts` and `test/memory.test.ts` that skip on a release build. Never install it anywhere but a test server.
- `make -C extension installcheck PG_CONFIG=<pg_config>` against a running server with the extension installed.
- Memory and files over a long life, on a throwaway preloaded server, each as long as you give it and each printing a slope per operation with its raw series in `--out`: `node --expose-gc kybersql/bench/leak-soak.ts --url <url> --minutes 3` (the driver's heap, 3 minutes a scenario); `node kybersql/bench/leak-server.ts --url <url> --log <its log> --minutes 6` (ordinary backends, the delivery area, the disk); `nub extension/test/hunt/leak.ts --url <url> --log <its log> --workloads mixed --mixed-minutes 60` (the worker, on `shared_buffers = 16MB` and `max_prepared_transactions` above 0). Run them on any change that could keep what it allocates; a run that finds growth exits nonzero, and says whether it is a linear leak or the end of a warm-up. Each costs real time, so none is in `nub run test`.
- `extension/test/hunt/hunt.sh <version> <work directory> <port>`, the crash hunt, for a change to `extension/src` that could crash a server: assertions, sanitizers, Postgres's regression suite as a corpus, hostile inputs and a seeded fuzzer ([its README](extension/test/hunt/README.md)).

## Rules

- Nothing is published: no npm, crates.io or PGXN release, no GitHub repository, and no handle taken, without the maintainer's say-so.
- Kyber depends on Reylo's interfaces and never the reverse: the driver runs any Standard Query, a Reylo `.sql` import among them, and imports nothing of Reylo's.
- A live query is correct before it is fast, and a change it cannot track is refused with a reason, never missed. A state it delivers from a run, or from a change on probation, is a result Postgres returned. A state the delta path builds is the last one with every row a commit named replaced by what Postgres's executor returned for that row's key: the statement's own plan with one more equality, as the query's role and settings, at a snapshot with nothing undecoded in it. A row no commit named is carried over by the same read-set argument that lets a run be skipped, and each row's place comes from the statement's own sort operators on values the executor returned, a tie going to a run. Postgres did not return such a state whole, so runs check it: on probation, at each check period, and in the worker's spare time. Any difference is logged, repaired by a run, and takes the statement off the delta path until the server restarts. The docs state this guarantee as it is, wherever they describe what a live query delivers.
- Every test that needs a database names it in an environment variable and skips without one; nothing writes to a server it did not create.
- MIT, every package (`license` in each `package.json`, `extension/META.json`).
- `extension/README.md` ships alone in the PGXN zip, which holds only `extension/` and leaves out `test/hunt`, so its links to anything outside that are absolute URLs to the repository's `main` branch.
