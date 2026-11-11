# Results of the hunts

## 2026-11-09 and 2026-11-10: the keyed probe, the plan walk, and live queries without preload

This hunt ran in two places:

- **On macOS on arm64:** on the `hunt-4` branch, which is `integration-5` at 48ad513 plus the fixes below, at load averages of 30 to 150 on ten cores.
- **In GitHub Actions on ubuntu-latest:** with the `hunt` workflow, on `integration-6` at 9ed75d9 merged with the workflow (0daade9), with ICU.

Every build used AddressSanitizer, UBSan and assertions. The macOS run stopped after 17.11's corpus to leave the machine to other work, and the rest of it moved to Actions.

### What it found

| # | Severity | What | Status |
| --- | --- | --- | --- |
| 1 | Stale and lost results | Two workers could run for one database. A client that started the worker while another did, with a cancel or a statement timeout landing in between, launched a second worker. The two then split the database's changes between them. Found by 18.6's standby chaos and its fuzz with DDL. `raceWorkerStart` reproduces it with and without preload on 14, 18 and 19 RC1 | Fixed: a worker claims its database under the shared lock once it has connected, and a duplicate leaves. The first form of the fix left before connecting, which tripped an assertion in lock release on 16 (`MyProc->backendId != InvalidBackendId`, found in Actions) |
| 2 | Heap use after free in the worker | The keyed probe's catch-up read the WAL in a batch's memory context. On 14, the reader keeps a record's buffers across reads, so the next record was written into freed memory. AddressSanitizer reported it twice in `DecodeXLogRecord` on 14.24 | Fixed: the WAL is read in the decoding context |
| 3 | Wrong result caught on probation | A `TRUNCATE` or a table rewrite that committed after a batch's snapshot, and before the probe accepted invalidations, left the probe reading the new file under the old snapshot. Found as probation reports on 18.6's fuzz and on 19 RC1's crash fuzz | Fixed: that batch's probes go to runs |
| 4 | Wrong result | A bitmap scan over stepped array keys (`t = any(array[$1, $2])` on a hash index) widened the read set only for the run at hand, not for the plan. A family's later queries and a probe's later keys then missed changes to the table. Found on 14.24 by every fuzz mode. It reproduces with `kyber.delta_path = off` | Fixed: widened for the plan |
| 5 | Wrong result delivered | The delta path built a wrong result for a keyed live query whose rows change in concurrent two-row transactions. Once, a client received five batches holding half of one transaction. The worker's check found the difference and a run repaired it. Seen first as a probation report from the driver suite's ledger test on 19 RC1 in Actions. It reproduces on plain builds of 19 RC1, from both `integration-6` and this branch, in about half of one-minute runs | Open |
| 6 | Lost commit | In 19 RC1's crash fuzz (seed 2003, round 6), after the worker was cancelled amid server crashes, six live queries on table `b` lacked its last updates. Three runs of the same seed on a plain 19 RC1 did not show it again. It may share #5's cause | Open, not reproduced |

### What ran

| Part | 18.6, macOS | 14.24, macOS | 17.11, macOS | 16.15, Actions | 17.11, Actions | 19 RC1, Actions | 19 RC1 not preloaded, Actions |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Canaries, pg_regress | not run again (a) | not run again (a) | pass, pass | pass, pass | pass, pass | pass, pass | pass, pass |
| Driver suite with the oracle | not run again (a) | not run again (a) | pass | 584 of 588, 10 skipped: #1's first fix | 588 of 588, 10 skipped | 590 of 590, 8 skipped | 590 of 590, 8 skipped |
| Corpus, and with temporary tables made ordinary | not run again (a) | not run again (a) | pass, pass | pass, pass | pass, pass | pass, pass | pass, pass |
| Hostile cases | not run again (a) | not run again (a) | not run | 92 of 92 | 92 of 92 | 92 of 92 | 92 of 92 |
| Delta oracle: compared, failures | 15,052, 0 | not run | not run | 15,160, 0 | 15,160, 0 | 15,172, 0 | 15,172, 0 |
| Soak: writes, mismatches | 1,536,486, 0 | 5,042,222, 0 | not run | 508,770, 0 | 476,368, 0 | 673,991, 0 | 594,058, 0 |
| Leak harness | 24 workloads, 0 | pass | not run | not run | not run | not run | not run |
| Fuzz with DDL, chaos, streaming, crash, limits: seeds | 60, 60, 31, 31, 31 | 20 each: #4, #2 | not run | 10, 10, 6, 6, 6 | 10, 10, 6, 6, 6 | 10, 10, 6, 6, 6: crash found #6 | 10, 10, 6, 6, 6 |
| Delta fuzz, and streamed: seeds | harness failed (b) | 20, 11 | not run | 10, 6 | 10, 6 | 10, 6 | 10, 6 |
| Standby chaos | found #1 | not run | not run | found #1's first fix | 3 seeds | 3 seeds | 3 seeds |
| Probation reports | 17: #3 | 30: #4 | none | 2: likely #3 | none | 1: #5 | none |
| Assertions, sanitizer reports in Kyber | 0, 0 | 0, 2: #2 | 0, 0 | 1: #1's first fix, 0 | 0, 0 | 0, 0 | 0, 0 |

(a) The previous hunt ran these on `next` at 5cecc0e on 2026-11-07, and they passed. (b) The sanitized builds had no ICU, and the delta fuzz made ICU collations, so every seed failed at setup and nothing was fuzzed. It now uses libc and `C` stand-ins when ICU is missing. Its 20 probe-fuzz seeds ran clean.

- **#2, #3 and #4 came in during the run.** 14.24 ran without the fixes for #1, #2 and #3, and 18.6 without the fixes for #2 and #3. Actions ran `integration-6`, which has #1's first fix and #2's fix, but not the fixes for #3 and #4. With all four fixes, a plain build of 14 was clean on every fuzz mode, including the seeds that found #4.
- **Not run:** 18.6's delta fuzz on a build with ICU (Actions ran it on 16, 17 and 19), the leak harness on 16, 17 and 19, Postgres 15, and x86-64 on macOS.

## The hunt of 2026-11-05 and 2026-11-06

Run 2026-11-05 and 2026-11-06 on the `hunt-2` branch (`next` at 4bd02ea, with the query families, the delta path, shared-memory delivery, the kept slot and the limits all merged, plus the fixes below), on macOS on arm64, on a machine shared with other builds: load averages of 40 to 410 on ten cores, so timings say little. How to run it again is in [README.md](./README.md).

### What it found

Ordered by how bad. Every crash below ends every session on the server. Each has a regression test that fails without its fix.

| # | Severity | Who can do it | What | Status |
| --- | --- | --- | --- | --- |
| 1 | Server crash, on production builds of Postgres 14 to 18 | Any session that can write a table with a live query on it, with a transaction past `logical_decoding_work_mem` (64 MB by default) that rolls back while the worker is behind | A term of a read set was marked ready before its catalog reads. A streamed transaction that has rolled back fails a catalog read, Postgres takes that failure for the rollback and goes on, and the next change to reach the term called a null function pointer. From 18, Postgres drops a transaction it already knows rolled back, so there it takes a rollback during the stream. The fuzzer found it once it streamed every transaction; `slot.test.ts` reproduces it on a build without sanitizers | Fixed |
| 2 | Server crash on a build with assertions; on a production build, the worker ends | A subscriber, or on a production build one with `REPLICATION` | `pg_replication_slot_advance`, `pg_logical_slot_*` and the rest take a slot, and the worker holds one: Postgres asserts it holds none, some before it looks at who is calling | Fixed: refused where it is planned, through an aggregate's final function too |
| 3 | Wrong result | Any subscriber, Postgres 18 and later | A virtual generated column on the delta path: a change holds NULL for it, and the digest agreed | Fixed: not on the path |
| 4 | Wrong result | A client of the driver | A reply can hold a first result and the edits after it, which were applied before the caller of `watch()` could run: a reader begun at once did not rebuild the result. The fuzzer found it on a standby | Fixed |
| 5 | Every live query on a standby lost for good | Timing, under vacuums on the primary | A recovery conflict while the worker made its slot told every client it could not start. Seen first as a flaky driver test | Fixed: they subscribe again |
| 6 | Isolation | Any role that can log in, with no rights | `kyber.next` naming about 4,200 channels in a loop filled the table all roles and databases share, which took the longest silent, and ended every other client on the server | Fixed: a role pushes out its own, and another's only down to an equal share |
| 7 | Isolation | Any role that can log in | One statement the size of `kyber.delivery_memory` passed to `kyber.subscribe` evicted channels until it fit | Fixed: it takes what is free |
| 8 | Wedged | Any subscriber | Working out one change on the delta path ran outside `kyber.rerun_timeout`: one expensive target held the worker 68 s, with every query in the database behind it | Fixed |
| 9 | Limit not held | Any subscriber | `kyber.max_result_bytes` counted only runs, so changes on the delta path could grow a result past it | Fixed |
| 10 | Reporting | None | `kyber.server()` went on counting the queries of a worker that had ended by an error | Fixed |

Merged since with the branches beside it. Where they fixed the same thing, theirs stayed and both tests did: #3, #8 and #9 are the delta path's own fixes, which go further (any column not stored, one limit a turn, delivery's limit too), #4 the driver's hold of everything until the handle is out, #5 the slot's test of where the error was raised, and #6 and #7 delivery's fair sharing, under which no request evicts anyone. The slot is temporary since this run, so a slot kept across a shutdown, and what it did to `pg_upgrade`, are gone. The numbers below are this branch's own run; [Again on the merged tree](#again-on-the-merged-tree) says what ran again after.

### What ran

Under AddressSanitizer and UBSan, with assertions, the whole server and the extension, with Postgres's memory contexts reporting each chunk (see [README.md](./README.md)).

| Part | 18.6 | 14.24 | 17.11 | 16.15 | 19 RC1 |
| --- | --- | --- | --- | --- | --- |
| Canaries, each kind of bug reported | 5 of 5 | 5 of 5 | 5 of 5 | 5 of 5 | 5 of 5 |
| pg_regress | 3 of 3 | 3 of 3 | 3 of 3 | 3 of 3 | 3 of 3 |
| Driver suite with the oracle, the run alone | 352 of 352 | 351 of 351 | 352 of 352 | 351 of 352 (a) | 350 of 352 (b) |
| Corpus, and again with temporary tables made ordinary: sanitizer reports in Kyber | 0, 0 | 0, 0 | 0, 0 | 0, 0 | 0, 0 |
| Hostile cases passing, with `--big`, of 85 | 84 (c) | 84 (c) | 85 | 85 | 85 |
| Delta oracle: compared with a run, changes on the path, failures | 15,052, 15,077, 0 | 15,021, 15,027, 0 | 15,028, 15,011, 0 | 15,040, 15,032, 0 | 15,052, 15,059, 0 |
| Soak: two thousand live queries, eight writers | 10 min, 1,048,892 writes | 10 min, 925,312 writes | 5 min, 394,216 writes | 5 min, 490,848 writes | 5 min, 603,731 writes |
| Soak: mismatches, repairs | 0, 0 | 0, 0 | 0, 0 | 0, 0 | 0, 0 |
| Fuzz with DDL: seeds, comparisons | 100, 651,474 | 100, 651,444 | 20, 133,224 | 20, 133,956 | 20, 133,374 |
| Fuzz, worker killed and reruns cancelled: seeds, kills, cancels | 100, 399, 1,572 | 100, 411, 1,644 | 20, 72, 340 | 20, 73, 280 | 20, 75, 340 |
| Fuzz, every transaction streamed: seeds | 51 with #1's fix; found #1 without it | no such setting | 15 with the fix; found #1 without it | 11 | 11 |
| Fuzz, server crashed: seeds, crashes | 51, 200 | 51, 200 | 11, 40 | 11, 47 | 11, 41 |
| Fuzz, every limit tight: seeds | 51 | 51 | 11 | 11 | 11 |
| Fuzz on standbys, chains and promotions: seeds, promotions | 126, 3 | no such thing before 16 | 26, 3 | 30, 3 | 30, 3 |
| Fuzz failures, past #1 and the one below | 0 | 0 | 0 | 0 | 0 |
| Assertions, abnormal exits, reports in Kyber, past #1 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |

(a) A test that weighs the delta path's CPU time against a run's: AddressSanitizer changes the two by different amounts. (b) Two tests that first wait for a worker to hold under 3 MB: a sanitized worker on 19 holds 3.16 MB doing nothing. (c) One case failed on each, on what a slow build does, and each was then made to take it: on 18, `kyber.rerun_timeout` passed by a statement with five thousand parameters; on 14, a subscribe that came between a worker saying it runs and making its slot, where its channel says why.

On a build without sanitizers, on Postgres 18, 14 and 17: the same driver suite with the oracle at five rounds, 367 of 369, 356 of 357 and 368 of 369, and the delta path's fault-injection test on 18. Each of the four that failed is a measure of time, under a load average of about 170 (`a storm on one query's rows…`, `a cheap query does not wait…`, `a 64 MiB value arrives whole, in linear time`, `a client told it lagged…`, whose client goes silent near its lease), and each passed three times of three alone.

`mutants.py`: 17 of 17 rules broken on purpose were caught by the fuzzer in 6 seeds, the unbroken control clean. They now include the delta path's window and `WHERE`, and what a family's next member could inherit from the last. Two more were left out: nothing a result shows follows from them, as the file says.

#### `debug_discard_caches = 1`

On integration-6 at d59ba9c, on CI (run 42943713866, one machine a part): Postgres 18.6 with assertions and no sanitizers, `debug_discard_caches = 1` for the whole server, and each part's worker first shown to discard by reading the setting through a live query. The fuzzer with DDL, 6 seeds: 743 live queries, 12,108 comparisons of a result with a fresh run, 735 writes and 21 DDL statements. With chaos, 6 seeds: 743 live queries, 11,952 comparisons, 855 writes, the worker killed 12 times and reruns cancelled 28 times. No failure, no late `sync()`, no crash, no assertion, no probation failure. The delta oracle's types and TOAST cases agree with a run, 1,452 comparisons, but with every cache gone at every chance the path never holds a classification, so **the delta path itself did not run under this setting**. The driver's catalog, delta, family, hazards, live, settings, precision, matcher and integrity tests ran on the same server for three hours with no crash or assertion; 74 of their 242 failed and 5 timed out on their clocks, everything running some fifty times slower, which the job reports and does not count. A planted read of a catalog tuple after its release, which only a discarding worker frees, turned each part red within minutes (run 42943770455).

**Every discard run of a commit from f4d3e54 until 9be4731 was void.** From f4d3e54 the worker undoes its own login's role settings and runs each live query under its subscriber's, so `discard.sh`'s `alter role postgres set debug_discard_caches = 1` never reached the worker: such a run discarded no cache in the worker, and its clean result said nothing. 9be4731 set it for the whole server, and each run now reads it back through a live query first. The run before that range, on `next` at 4bd02ea, set it for the worker's role, where it did reach the worker then: ten and a half hours under load, the same two fuzzers, 1,479 live queries, 23,779 comparisons, 1,599 writes and 26 DDL statements, with no crash, no assertion and no wrong result.

#### JIT

On Postgres 18 in Linux, on the release image, with `jit_above_cost = 0` and no sanitizer (LLVM and AddressSanitizer refuse to share a process), the server's log kept: the fuzzer with DDL and with chaos, 6 seeds each, on `next` at 661f7da with the fixes of that moment. 58,829 comparisons, 0 failures, 0 `sync()` timeouts, no signal. The earlier run's 3 `sync()` timeouts and 1 lost connection did not come back. That run's virtual machine had 3.8 GB and this one 10 GB, and it kept no log, so I did not establish their cause; memory is the likely one, not a proven one.

### What this does and does not prove

- **A clean corpus says every query shape in Postgres's own suite and 19 contrib modules ran through the observer, the worker, the decoder and the diff with no crash, assertion or report.** It says nothing of whether their results were right: it writes under each and does not compare. The fuzzer compares, on its own grammar, which the mutants test.
- **What found #1 was a new setting, not more seeds.** 200 seeds without `debug_logical_replication_streaming = immediate` on 18 did not reach it; with it, the fuzzer did within three. Other paths that only a setting reaches may still be there.
- **Fixes came during the runs.** 14.24's whole run, and 18.6's corpus, hostile cases, soak and first two fuzz parts, ran before #1 and #5 were fixed, which those parts do not reach; 16.15 and 19 RC1 ran with #1 fixed and #5 not. The driver suite, on every version, and 18.6's streaming, crash, limit and standby parts ran with both.
- **The delta path through a TOASTed transaction that streams was never reached**: that group runs at the smallest `logical_decoding_work_mem`, and a streamed transaction is not on the path, so it says only that a run is right.
- **Once, on 17.11, with #1 not fixed and the worker crashing around it, a live query ended with `expected partdefid N, but got 0`**, which a fresh run did not give. It has not come back in 67 seeds streamed on 17 since, sanitized and not. I did not establish its cause.
- **No sanitizer sees a logic error, and the sanitizers see only what runs.** The worker's branches for running out of disk were never reached.
- **The soak's latency numbers mean little here:** load averages over 200 for much of it.
- **Races were found by running them, not by proving them absent.** #1 and #5 need a transaction and the worker in a certain order; their tests arrange it, and without their fix they fail most runs, not all.
- **Not run:** Postgres 15; Linux with sanitizers on the merged code, which ran only on the code of the earlier hunt; x86-64; a server under real memory pressure with a production `shared_buffers`; a client gone at every instant of delivery; connection poolers in front of a client.

### Again on the merged tree

The merged tree, with the guard for a new slot's stale snapshot too, ran again on 2026-11-06 at load averages of 30 to 240 on 10 cores.

| Part | 18.6 | 14.24 |
| --- | --- | --- |
| `pg_regress` | pass | pass |
| Driver suite, with the oracle | 419 of 422, 3 skipped, none failed | not run |
| Hostile inputs | 85 of 85 | 85 of 85 at a load of 40 to 60, 84 of 85 at 160 to 240 |
| Streaming fuzz, with `debug_logical_replication_streaming = immediate` | 21 seeds from 4000, no failure | not run: the setting needs 16 |
| The server's log and the sanitizers | no assertion, abnormal exit or report | no assertion, abnormal exit or report |

- **The one hostile failure comes from load, and from what the observer costs on a large constant.** `query-sized hazards` subscribes `select repeat('x', 8 * 1024 * 1024)`, which the planner folds into an 8 MB constant. The observer prints the whole plan with `nodeToString` twice, once for what it refuses and once for the slot functions, and searches each text, with no interrupt check: about 1.5 s of CPU on the sanitized build. At a load over about 150 that ran past `kyber.rerun_timeout` and its 10 s of grace, and the limit's last resort ended the worker. On a production build of 17 at a load of 75 it took 0.7 s of CPU for 8 MB and 5.5 s for 64 MB, and 128 MB ended the worker at the default limit of 1 s. Fixed since: the observer walks the plan's trees for what it calls, and prints nothing. On a production 18, the first run of a statement with a constant of 8 MB took 0.07 s of the worker's CPU where it took 0.68 s, and 128 MB 1.0 s, against 0.45 s for a plain session's run of it. On the sanitized 14 with its server at background priority, the size hazards passed 8 of 8 rounds, where the build before passed 1 of 6.

### The earlier hunt

Run 2026-11-04, before the branches merged. All are fixed in the code above; each has its test.

| # | Severity | What |
| --- | --- | --- |
| 1 | Server crash, by any role that can log in | `pg_logical_emit_message` is open to `PUBLIC`, and the plugin believed the message's role, slot and lengths |
| 2 | Server crash, by any subscriber | `c = any('{}'::text[])`, or a NULL array, on an index that cannot search arrays |
| 3 | Server crash, under DDL by timing | A rerun rebuilt a table's descriptor in the present, and decoding read a row from before an `ALTER TYPE` with it |
| 4 | Superuser's code by any role with `CREATE` on a schema | `kyber.next` ran SPI as the bootstrap superuser with the caller's `search_path` |
| 5 | Superuser's code by a role that can create a domain and an index | Reading a domain value while decoding ran its check as the worker's superuser role |
| 6 | Server crash, or any function run, by a role with `REPLICATION` | A read set could name any function |
| 7 | Bad read | An error in decoding left the plugin's state pointer dangling |
| 8 | Wrong result past about 120 transactions in progress | A read set's snapshot line was cut at 1,024 bytes |
| 9 | Wrong result | A function replaced under a live query did not rerun it |
| 10 | Wrong result | `lo_get()`, `pg_relation_size()`, `pg_stat_*` read through no plan and stayed on their first result |
| 11 | Wrong result | `kyber.capture_begin()` inside a live query restarted its own capture |
| 12 | Privilege | `kyber.subscribe` checked membership, not `SET`, for a role granted `WITH SET FALSE` |
| 13 | Assertion | `as_role` of 0 |
| 14 | Memory | A capture's memory grew with every row returned |
| 15 | Wedged | A chain of thousands of CTEs planned for minutes with no interrupt check |
| 16 | Lost subscribers | A result over a gigabyte ended the worker |
| 17 | Wedged | A worker refused its connection left the slot marked as starting |
| 18 | Error | A new worker could start before the old one's temporary slot was gone |
| 19 | Hang | A subscribe on a hot standby waited for a worker that never starts |
| 20 | Undefined behavior | `memcpy` from a null array |
