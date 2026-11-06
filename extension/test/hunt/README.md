# The crash hunt

Kyber is a preloaded C extension. Postgres treats any child that dies abnormally as possible shared-memory corruption: a SIGSEGV or SIGABRT in its worker, or in a backend running its observer, ends every session on the server and reinitializes it. So every remaining bug in its C is an outage of the customer's whole database, and this directory is how they are looked for. [RESULTS.md](./RESULTS.md) is the last full run, what it found, and what it does not prove.

```sh
extension/test/hunt/hunt.sh 18.6 <work directory> <free port>
extension/test/hunt/hunt.sh 14.24 <work directory> <free port>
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
| `fuzz.ts` | Queries and writes from a grammar, seeded, live at once, with DDL (`--ddl`) and the worker killed (`--chaos`). Each batch's events must rebuild its value, the stream's digest must hold, and after `sync()` the result must equal a fresh run | A wrong result, an early `sync()`, a stream that needed repair |
| `soak.ts` | Two thousand live queries under eight writers, the worker's memory watched, every result checked at the end | A leak, a stall, a result that differs |
| `leak.ts` | Each of 24 workloads alone, then all of them mixed, in rounds that return to the same state on a worker that stays up: subscriptions churned; always-distinct texts, parameters and identities; reruns, the delta path and families under writes; every way a rerun ends in an error; limits met; DDL, roles and reloads; clients that vanish or stop reading; streamed, aborted and prepared transactions and TOAST. After each round it fits a slope, per operation, to the worker's contexts (blocks and bytes in use), its malloc zones, its descriptors and the undelivered bytes, and names the context that grew. A workload that did not reach the paths it is for fails too | Memory or descriptors that grow with operations: a leak, or something that only grows, past what its workload says Postgres itself keeps per name |
| `mutants.py` | Breaks Kyber on purpose, a rule at a time, and runs the fuzzer on each | The fuzzer is blind to that rule: a clean fuzz run proves nothing about it |

Any failure leaves its evidence: `report.ts` reads the server's log and the sanitizer logs (`KYBER_HUNT_SANITIZER_LOG`, `env.sh`), and a fuzz failure is written out with its seed, statement, settings and the writes before it. To replay one: the same `--seed`, with `--only-query` for its statement. What runs at once races, as it must to find races, so a failure from a concurrent phase can take some rounds to come back.

Each bug found gets a regression test that fails without its fix: in `test/sql/` where the SQL interface reaches it, `kybersql/test/` where only the worker does, and a case in `hostile.ts` otherwise.

## In CI

The whole run takes about an hour and a half per version on a loaded laptop, most of it the corpus, and much less on a quiet machine. It belongs in CI on Linux, nightly and on every pull request that changes `extension/src`, with the built server cached by version: `canary`, `regress`, the driver suite, `corpus`, `hostile`, and `fuzz` with a handful of seeds. `soak`, `leak` and `mutants` are for a release, or when the oracle or the grammar changes. The scripts are written for Linux too, but see RESULTS.md for what has run where.
