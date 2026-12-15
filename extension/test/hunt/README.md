# The crash hunt

Kyber is a C extension. Because Postgres treats any abnormal child exit (`SIGSEGV`/`SIGABRT`) as potential shared-memory corruption, a crash in Kyber's worker or observer terminates every session and restarts the server. This harness systematically hunts for those bugs; see [RESULTS.md](./RESULTS.md) for the last full run, findings, and scope limits.

```sh
extension/test/hunt/hunt.sh 18.6 <work directory> <free port>
extension/test/hunt/hunt.sh 14.24 <work directory> <free port>
HUNT_NO_PRELOAD=1 extension/test/hunt/hunt.sh 19rc1 <work directory> <free port>   # with nothing preloaded
```

The script builds Postgres from its release tarball and runs every phase below on one version, exiting nonzero on any finding (each script can also run standalone; check its top comments). Run only on a throwaway machine: it kills started processes and runs unprotected servers.

## What runs

| Part | What it does | What a failure means |
| --- | --- | --- |
| `build-postgres.sh` | Builds checksum-verified Postgres from source with `--enable-cassert --enable-debug`, ASan, and UBSan (matching Postgres CI). Uses `valgrind/` hooks so Postgres memory contexts report chunk bounds and lifetimes to ASan. | Build or instrumentation broke |
| `canary.sh` | Runs five deliberate bugs (`canary/`): use-after-`pfree`, out-of-bounds write, reset-context read, failed assertion, and UB. Every one must trigger. | Sanitizer/assertion net is broken, invalidating clean runs below |
| `install.sh` | Builds the extension from a copy for that server and fails if ASan is missing from the `.so`. | Extension ran unsanitized under a sanitized server |
| `corpus.ts` | Runs Postgres's regression suite plus 19 contrib modules via `psql`, subscribing every read query live under its session role/settings while mutating its tables (`corpus-probe.sql`). `--compare` diffs live results against fresh runs (up to 2,000 rows); `--untemp` converts temp tables to regular tables for wider coverage. | Crash, assertion, sanitizer hit, or wrong live result under `--compare` (explicit refusals and normal SQL errors are ignored) |
| `hostile.ts` | Fuzzes every SQL entry point with `NULL`s, extremes, wrong owners, forged decoding messages, deep stacks, hostile settings, concurrent DDL, dropped roles/extensions, and random signals, verifying a fresh live query still delivers after each case. | Crash, assertion, sanitizer hit, failed invariant, or wedged worker |
| `fuzz.ts` | Seeded grammar fuzzer running concurrent queries and writes with optional `--ddl`, `--chaos` (worker kills/cancels), `--crash`, `--loss-windows`, `--expiry`, `--standby`, and `--promote`. Exercises shared-plan families across RLS and mid-family errors, verifying events, digests, post-`sync()` parity, errors, and zero leaked shared memory. | Wrong result, premature `sync()`, stream repair, unexpected worker error, or shared-memory leak |
| `history.ts` | Checks every delivered state live with delta checks disabled (`--oracle serial` checks against exact commit history; `--oracle invariants` runs 4 writers checking ledger sums, paired rows, and parent/child counts). Modes: `plain`, `streaming`, `chaos`, `prepared`, `held`, `overflow`, `crash`; `--tables unlogged`, `mixed`, `loss-window`. | Impossible state, torn transaction, rolled-back txid, stale state, or unreflected `sync()` |
| `delta.ts` | Tests 60 column types and all TOAST cases under normal and hostile settings with delta verification disabled (`delta_check_seconds`, `delta_probation`, `delta_scrub_share` = 0), comparing every delta-built state byte-for-byte against fresh runs. | Delta mismatch or zero changes taking the delta path |
| `standby.sh` | Runs `fuzz.ts` against primary/standby and cascading standby chains with `max_standby_streaming_delay = 0` under chaos, DDL, and promotions. | Wrong result on standby, across promotion, or under recovery conflicts |
| `discard.sh` | Runs fuzzer (DDL/chaos) and `delta.ts` with assertions and server-wide `debug_discard_caches = 1`. Slow, so run separately. (Must be server-wide, not role-scoped, so subscriber settings don't mask it; see `RESULTS.md`.) | Crash or wrong result from reading evicted cache entries |
| `soak.ts` | Runs 2,000 live queries under 8 concurrent writers while tracking worker memory and verifying every final result. | Leak, stall, or mismatched result |
| `leak.ts` | Runs 24 isolated workloads plus a mixed phase in state-returning rounds on one worker (subscription churn, distinct queries/identities, reruns/delta/families, error paths, limits, DDL/reloads, dead clients, streamed/aborted/prepared txns, TOAST), fitting per-op slopes across memory contexts, malloc zones, FDs, and undelivered bytes. | Linear memory/FD leak or untested workload path |
| `mutants.py` | Injects deliberate bugs (delta path, family rules, etc.) one at a time and runs `fuzz.ts` against each. | Fuzzer failed to catch the mutant |
| `linux.sh` | Runs `hunt.sh` inside a Linux container. `jit` mode tests release builds with forced LLVM JIT (ASan and LLVM cannot coexist in one process). | Crash/signal under Linux or LLVM JIT |

How failures and triage work:

- **Strict delta checks:** The hunt enables `kyber.delta_probation = 64` (off by default) to compare early delta updates against full runs at the same snapshot; any mismatch fails the run.
- **Evidence and replay:** `report.ts` parses server and sanitizer logs (`KYBER_HUNT_SANITIZER_LOG`, `env.sh`). Fuzz failures print the `--seed`, statement, settings, and prior writes — replay with the same `--seed` and `--only-query` (concurrent race failures may take multiple rounds to reproduce).
- **Isolated runs and timing:** Driver tests that spawn clusters use fixed ports, so run one `hunt.sh` at a time. Sanitized builds under load can trip timing assertions: inspect sanitizer/crash logs first and re-run timing failures on a quiet machine.
- **Regression tests:** Every confirmed bug gets a failing-before-fix test in `test/sql/` (SQL layer), `kybersql/test/` (worker layer), or `hostile.ts`.

## In CI

A full run takes ~90 minutes per Postgres version on a loaded laptop (mostly `corpus.ts`), and far less on a quiet host. In Linux CI (with built Postgres servers cached by version), run `canary`, `regress`, driver tests, `corpus`, `hostile`, and a few `fuzz` seeds nightly and on every `extension/src` PR; run `soak`, `leak`, and `mutants` before releases or grammar/oracle changes. See [RESULTS.md](./RESULTS.md) for platform coverage.
