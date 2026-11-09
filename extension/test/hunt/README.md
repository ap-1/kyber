# The crash hunt

Kyber is a C extension. Postgres treats any child that dies abnormally as possible shared-memory corruption: a SIGSEGV or SIGABRT in its worker, or in a backend running its observer, ends every session on the server and reinitializes it. So every remaining bug in its C is an outage of the customer's whole database, and this directory is how they are looked for. [RESULTS.md](./RESULTS.md) is the last full run, what it found, and what it does not prove.

```sh
extension/test/hunt/hunt.sh 18.6 <work directory> <free port>
extension/test/hunt/hunt.sh 14.24 <work directory> <free port>
HUNT_NO_PRELOAD=1 extension/test/hunt/hunt.sh 19rc1 <work directory> <free port>   # with nothing preloaded
```

That builds everything from the release tarball and runs every part below on one version, exiting nonzero on any finding. Each part also runs alone; its first lines say how. On a throwaway machine only: it stops and kills what it starts, and its servers are unprotected.

## What runs

| Part | What it does | What a failure means |
| --- | --- | --- |
| `build-postgres.sh` | Postgres from its release tarball, checksum checked, with `--enable-cassert --enable-debug` and the whole server under AddressSanitizer and UBSan, as Postgres's own CI builds it. `valgrind/` makes Postgres's memory contexts report each chunk's bounds and life to AddressSanitizer, which alone cannot see inside a context's blocks | |
| `canary.sh` | Five bugs on purpose (`canary/`): a use after `pfree`, a write past a chunk, a read of a reset context, a failed assertion, undefined behavior. Each must be reported | The build no longer catches that kind of bug, and every clean run below means less |
| `install.sh` | Builds the extension for that server, from a copy, and refuses a result with no AddressSanitizer in it | A sanitized server is running an unsanitized extension: nothing would watch Kyber's own code |
| `corpus.ts` | Postgres's own regression suite and 19 contrib modules' run through psql as written. After each statement that reads, the same statement goes live through `kyber.subscribe`, with the session's settings and role, and the tables its plan reads are written (`corpus-probe.sql`), so the decoder and the diff run on those shapes. `--untemp` makes the suite's temporary tables ordinary, so that more statements reach the worker | A crash, an assertion or a sanitizer report on a query shape. A statement refused with a reason, or failing as it fails anywhere, is not one |
| `hostile.ts` | Every SQL entry point with NULLs, extremes and wrong owners, forged decoding messages, statements past the stack depth limit, every setting that could change a run, DDL under live queries, roles and extensions dropped, signals at random moments. After every case, a fresh live query must still get a commit's result | A crash, an assertion, a sanitizer report, an assertion of the case itself, or a wedged worker |
| `fuzz.ts` | Queries and writes from a grammar, seeded, live at once, with DDL (`--ddl`), the worker killed and reruns cancelled (`--chaos`), the server crashed (`--crash`), or read on a standby (`--standby`, `--promote`). Each seed also holds families: one statement many times over, with other parameters, settings and identities, across every node that keeps state, under row-level security, and with an error partway through. Each batch's events must rebuild its value, the stream's digest must hold, after `sync()` the result must equal a fresh run, an error must be one a fresh run gives, and at the end nothing is left behind | A wrong result, an early `sync()`, a stream that needed repair, an error of the worker's own, a leak of shared memory |
| `delta.ts` | Sixty column types and every TOAST case, each under ordinary and hostile settings, written with the delta path on, and `kyber.delta_check_seconds`, `kyber.delta_probation` and `kyber.delta_scrub_share` at 0, so that the probe answers every change and nothing repairs what it builds: every result the path builds is compared with a fresh run's whole result, byte for byte, and it says how many changes took the path | A result the delta path built that a run would not have, or a run in which no change took the path |
| `standby.sh` | A primary and a standby, or a chain, with `max_standby_streaming_delay` at 0, running `fuzz.ts` on the standby: chaos, DDL, promotion, promotion under DDL, a chain, and a chain's middle promoted | A wrong result on a standby, or across a promotion or a recovery conflict |
| `discard.sh` | Worker and clients on a server with assertions and `debug_discard_caches = 1` for the worker's role, each cache entry gone at each chance: the fuzzer with DDL and with chaos, and part of `delta.ts`. Very slow, so it runs apart | A read of a cache entry after it can be gone: a crash, or a wrong result |
| `soak.ts` | Two thousand live queries under eight writers, the worker's memory watched, every result checked at the end | A leak, a stall, a result that differs |
| `leak.ts` | Each of 24 workloads alone, then all of them mixed, in rounds that return to the same state on a worker that stays up: subscriptions churned; always-distinct texts, parameters and identities; reruns, the delta path and families under writes; every way a rerun ends in an error; limits met; DDL, roles and reloads; clients that vanish or stop reading; streamed, aborted and prepared transactions and TOAST. After each round it fits a slope, per operation, to the worker's contexts (blocks and bytes in use), its malloc zones, its descriptors and the undelivered bytes, and names the context that grew. A workload that did not reach the paths it is for fails too | Memory or descriptors that grow with operations: a leak, or something that only grows, past what its workload says Postgres itself keeps per name |
| `mutants.py` | Breaks Kyber on purpose, a rule at a time, among them the delta path's and the families', and runs the fuzzer on each | The fuzzer is blind to that rule: a clean fuzz run proves nothing about it |
| `linux.sh` | `hunt.sh`'s parts in a Linux container. `jit` runs them on the release image with LLVM compiling every statement and the server's log kept: LLVM and AddressSanitizer refuse to share a process, so a bug there shows only as a signal | |

Any failure leaves its evidence: `report.ts` reads the server's log and the sanitizer logs (`KYBER_HUNT_SANITIZER_LOG`, `env.sh`), and a fuzz failure is written out with its seed, statement, settings and the writes before it. To replay one: the same `--seed`, with `--only-query` for its statement. What runs at once races, as it must to find races, so a failure from a concurrent phase can take some rounds to come back.

The driver's tests that start a server of their own use fixed ports, so run one `hunt.sh` at a time, or give the driver suite a turn alone. Timing assertions in that suite fail on a sanitized build under load: read the run's sanitizer and crash lines first, and run a failing test again on a quiet machine before believing it.

Each bug found gets a regression test that fails without its fix: in `test/sql/` where the SQL interface reaches it, `kybersql/test/` where only the worker does, and a case in `hostile.ts` otherwise.

## In CI

The whole run takes about an hour and a half per version on a loaded laptop, most of it the corpus, and much less on a quiet machine. It belongs in CI on Linux, nightly and on every pull request that changes `extension/src`, with the built server cached by version: `canary`, `regress`, the driver suite, `corpus`, `hostile`, and `fuzz` with a handful of seeds. `soak`, `leak` and `mutants` are for a release, or when the oracle or the grammar changes. The scripts are written for Linux too, but see RESULTS.md for what has run where.
