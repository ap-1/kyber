# Results of the last full hunt

Run 2026-11-04 on the `crash-hunt` branch (`next` at a1119f2 plus the fixes below), macOS on arm64 and Linux in a container, on a machine shared with other builds: load averages of 40 to 290 on ten cores, so timings say little. How to run it again is in [README.md](./README.md). This branch does not hold the work of the branches landing beside it (shared-memory delivery, rerun limits, memory budgets, slots and streaming, the fast path, query families). The hunt must run again over those, since most of the code that had findings is rewritten there.

## What it found

Ordered by how bad. "Next" is `next` at a1119f2. Every crash below ends every session on the server.

| # | Severity | Who can do it | What | Status |
| --- | --- | --- | --- | --- |
| 1 | Server crash | Any role that can log in, with no rights on anything, whenever a worker runs | `pg_logical_emit_message` is open to `PUBLIC`, and the plugin believed the message's role, slot and lengths: a forged length overflowed a pointer in `read_value` | Fixed: messages are signed, lengths checked |
| 2 | Server crash | Any subscriber | `c = any('{}'::text[])`, or a NULL array, on a hash or other index that cannot search arrays: `datumCopy` of a null pointer. Also an ordinary session inside a capture | Fixed |
| 3 | Server crash | Anyone running DDL under live queries, by timing | A rerun rebuilds a table's descriptor in the present, and decoding then reads a row from before an `ALTER TYPE` with it. The fuzzer found this; `hostile.ts` reproduces it every time | Fix on the slots branch; **still crashes on this branch** |
| 4 | Superuser's code by any role | A role with `CREATE` on a schema | `kyber.next` ran SPI as the bootstrap superuser with the caller's `search_path`: an operator in the caller's schema ran as superuser. Verified: the role came out `rolsuper` | Gone with SPI on the shared-memory branch; **still open on this branch** |
| 5 | Superuser's code by any role | A role that can create a domain and an index | Reading a domain value while decoding ran its check as the worker's superuser role | Fixed |
| 6 | Server crash, or any function run | A role with `REPLICATION`, through `kyber.watch` | A read set could name any function: one of the wrong types read an int as a pointer | Fixed |
| 7 | Bad read | A session that decodes through SQL | An error in decoding left the plugin's state pointer dangling, read at the next plugin's invalidations (heap use after free under AddressSanitizer) | Fixed |
| 8 | Wrong result | Past about 120 transactions in progress | A read set's snapshot line was cut at 1,024 bytes, so a commit it did not show counted as shown | Fixed |
| 9 | Wrong result | Any subscriber | A function replaced under a live query, with no table written, did not rerun it. The fuzzer found this | Fixed |
| 10 | Wrong result | Any subscriber | `lo_get()`, `pg_relation_size()`, `pg_stat_*` read through no plan: the query stayed on its first result, unrefused | Fixed: refused |
| 11 | Wrong result | Any subscriber | `kyber.capture_begin()` inside a live query restarted its own capture, so it watched nothing, past every refusal | Fixed: refused |
| 12 | Privilege | A role granted another `WITH SET FALSE` | `kyber.subscribe` checked membership, not `SET`: it read what that role can read (16 and later) | For the shared-memory branch; **open here** |
| 13 | Assertion | A superuser | `as_role` of 0 trips an assertion in the worker. On a production build it does not crash | For the shared-memory branch; **open here** |
| 14 | Memory | Any subscriber | A capture's memory grew with every row returned, 32 bytes each, however few its keys: a nested loop returning one row a hundred million times takes gigabytes, and an out-of-memory kill ends every session | Fixed |
| 15 | Wedged | Any subscriber | A chain of thousands of CTEs plans for minutes with no interrupt check, ignoring SIGTERM and timeouts, and holds every live query in the database | Limited on the rerun-limits branch; **open here** |
| 16 | Lost subscribers | Any subscriber | A result over a gigabyte ends the worker, and every subscriber in the database loses it, and a client that resubscribes would end it again | Capped on the memory-budget branch; **open here**, in `--big` |
| 17 | Wedged | A database with connections off for a moment | A worker refused its connection left the slot marked as starting: no live query in that database until the server restarted | Fixed |
| 18 | Error | At a worker's restart | A new worker can start before the old one's temporary slot is gone: `replication slot already exists`, and subscribers get `kyber's worker did not start` | Sent to the slots branch; **open here** |
| 19 | Hang | A subscribe on a hot standby | Waits forever for a worker that never starts | Fixed on the shared-memory branch; **open here** |
| 20 | Undefined behavior | Every rerun on a snapshot with no transactions in progress | `memcpy` from a null array. Harmless on these compilers | Fixed |

## What ran

| Part | Postgres 18.6 on macOS | Postgres 14.24 on macOS | Postgres 18.6 on Linux | Postgres 18.6 on Linux, JIT on every statement, no sanitizer |
| --- | --- | --- | --- | --- |
| Canaries, each kind of bug reported | 5 of 5 | 5 of 5 | 5 of 5 | n/a |
| pg_regress | 3 of 3 | 3 of 3 | 3 of 3 | 3 of 3 |
| Driver suite with the oracle | 125 of 125 | 125 of 125 | 125 of 125 | 125 of 125 |
| Corpus, statements fed through `kyber.subscribe` (files) | 24,316 (320) | 19,359 (296) | 24,316 (320) | 24,316 (320) |
| Corpus with temporary tables made ordinary | 24,316 | 19,359 | not run | not run |
| Corpus: assertions, abnormal exits, reports in Kyber | 0, 0, 0 | 0, 0, 0 | 0, 0, 1 (#20, 34 times) | 0, 0, no sanitizer |
| Hostile cases passing, of 67 | 63 (#3, #12, #13, #15) | 64 (#3, #13, #15) | 63 (#12, #13, #15, and an out-of-memory kill) | 64 (#3, a SIGSEGV on a production build; #12, #15) |
| Soak: two thousand live queries, eight writers, 10 minutes | 566,897 writes, 0 mismatches, 0 repairs | 722,611 writes, 0 mismatches, 0 repairs | not run | not run |
| Fuzz, server, with DDL | 30 seeds with #3's fix: 0 failures. Without: crashes at seed 3 | 30 seeds: 0 failures | 8 seeds: stopped by an out-of-memory kill, see below | seed 1 of 8 before the time limit: 3 `sync()` timeouts at 60 s and 1 lost connection, not explained |
| Fuzz, server, worker terminated at random | 30 seeds with #3's fix: 0 failures | 30 seeds: 1 `sync()` timed out at 60 s (see below) | not run | not run |
| Fuzz, client, with DDL | 30 seeds with #3's fix: 0 failures | 30 seeds: 0 failures | not run | not run |

On `next` itself, the same hostile suite on Postgres 18.6: 57 of 67 pass; 5 cases crash the server (reports: `read_value` 7 times, SEGV twice, BUS once), 1 trips an assertion, and 4 fail. That run predates the `WITH SET FALSE` check, which would fail too.

Across the 180 seeds of fuzzing: 448,177 comparisons of a live result with a fresh run, 111,589 writes, 97,672 batches rebuilt, and 1,325 DDL statements.

In the corpus on Postgres 18.6, of 24,316 statements: 16,076 ran and were written under, 5,363 failed as they fail anywhere (most of them meant to, or reading a session's temporary table, which `--untemp` brings to 4,193), 1,870 were refused with a reason, 12 did not finish within 10 seconds under AddressSanitizer and were cancelled. A statement's failure is not a finding; a crash, an assertion or a report is.

`mutants.py`: 9 of 9 rules broken on purpose were caught by the fuzzer in 6 seeds, the unbroken control clean. The first version of the grammar caught 5 of 9, which is what the mutants are for: it had no row that moves with its content unchanged, too few array terms, and always a write behind each DDL.

## What this does and does not prove

- **A clean corpus says every query shape in Postgres's own suite and 19 contrib modules ran through the observer, the worker, the decoder and the diff with no crash, assertion or report.** It says nothing of whether their results were right: it writes under each, but the only check of results is that the worker kept running. The fuzzer checks results, on its own grammar of about 50 statement shapes and 50 predicates, over one small schema. A wrong result on a shape only the corpus reaches would not be seen.
- **Statements that use a session's state reach the worker less than they appear to.** Inside a transaction block a statement cannot see that block's tables, and a prepared statement's `EXECUTE` is not fed. Statements with psql variables are skipped, and so are those that take advisory locks, sleep, or kill backends.
- **No sanitizer sees a logic error, and the sanitizers see only what runs.** The worker's branches for a full channel table, a lost slot, and running out of disk were reached rarely or never.
- **The soak's latency numbers mean little here:** the machine's load average was over 200 for much of it, and one probe on Postgres 14 took 263 seconds. I did not establish why, and I cannot rule out a real stall. The one `sync()` timeout in the worker-terminated fuzz on Postgres 14 is in the same position: it may be load, and it may be #18.
- **Races were found by running them, not by proving them absent.** Two races (#3 and #18) came up only under the fuzzer's concurrency, and the same seed that crashed on #3 in one run had passed in an earlier one. A clean run of a race proves little about the next.
- **`debug_discard_caches = 1`** ran only the live tests and the oracle, on Postgres 18.6, cut off at its time limit: no crash, assertion or report, and most tests timed out. That is a weak result.
- **Postgres 15, 16 and 17 did not run sanitized.** 17 ran the matrix without sanitizers: in two runs of it, one test of the worker's edits failed once on 17 (`the worker's edits match rows by content…`, `kybersql/test/integrity.test.ts`) and passed in three more runs of the suite and six of the test alone. Its output was filtered away, so the cause is unknown; that test waits at most 10 seconds for a body, and the machine's load was high. 15 and 16 did not run at all.
- **JIT:** the Linux run with `jit_above_cost = 0` compiled every statement, the worker's reruns included, with LLVM, on a server without sanitizers (LLVM and AddressSanitizer refuse to share a process), so a bug there shows only as a signal. Its one crash was #3. Its fuzz was cut off by the time limit after one seed, with three `sync()` timeouts and a lost connection whose server log was not kept: unexplained, and worth running again with the log.
- **Not run:** Linux beyond the columns above, x86-64, a server under real memory pressure with a production `shared_buffers`, or a client gone at every instant of delivery (only three at random moments, per case).
- **Linux's virtual machine had 3.8 GB.** An out-of-memory kill of a sanitized worker (2.2 GB and 1.5 GB resident, against about 36 MB for the same fuzz seeds on a build without sanitizers on macOS) ended the Linux fuzz, and a hostile case. It reads as the sanitizer's overhead, not a leak, from those samples alone.
