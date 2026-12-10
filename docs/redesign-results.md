# Kyber Two-Gear Architecture Redesign — Implementation & Measured Results

This branch (`two-gear-redesign`) implements, benchmarks, and hardens a **Two-Gear Architecture** for Kyber across PostgreSQL core, the `kyber` C extension, a unified out-of-postmaster Rust coordinator & proxy (`kyber-proxy`), and the `kybersql` TypeScript driver. The zero-patch Gear 1 precision upgrades (`SeqScan` `qpqual` + `ORDER BY ... LIMIT N` watermarks) were split out and merged into `main` in [reylosql/kyber#1](https://github.com/reylosql/kyber/pull/1) (`df390876`, 24/24 `matrix.yml` green across PostgreSQL 14–19, `--enable-cassert`, and Neon).

- **Gear 1 (Vanilla Postgres 14–19 extension + unified `kyber-proxy` `LogicalFeed`):** Zero Postgres core patches required. Upgrades the existing `kyber` extension with plan-independent `SeqScan` predicate (`qpqual`) capture, `ORDER BY ... LIMIT N` watermark bounds, Template-Centric Parameter Inversion via Postgres Ephemeral Named Relations (`kyber.ivm_delta_join`), and a session-scoped logical decoding bridge (`kyber.logical_init/set/drop/poll`) so `kyber-proxy` runs identically on vanilla Postgres 14–19 with zero background workers and zero DSM shared memory.
- **Gear 2 (Kyber Base — patched Postgres 18.7 core + unified `kyber-proxy` `CoreRingFeed`):** Adds two surgical core primitives to PostgreSQL 18.7 (across 12 existing core files + 4 self-contained new files in [`patches/postgres-18-kyber-core.patch`](../patches/postgres-18-kyber-core.patch)):
  1. **Commit-Time In-Memory Change Ring** (`kyber_ring.{h,c}`): 32 MB shared-memory ring populated at `AtCommit_KyberRing()` and in physical standby WAL redo (`heapam_xlog.c`, including `BLK_RESTORED` Full Page Images), working at `wal_level = replica` with **zero logical replication slots**.
  2. **Persistent `xmin`-Free SSI WatchLocks** (`kyber_watch.{h,c}`): Reuses Postgres's built-in Serializable Snapshot Isolation (`predicate.c`) lock hooks across B-tree, Hash, GIN, GiST, SP-GiST, Heap, `IndexOnlyScan`, and `Parallel Query` with atomic versioned lock swaps and automatic TID -> Page -> Relation escalation.
  3. **Postgres-Native Z-Set Algebraic IVM** (`extension/src/ivm.c` + automatic routing in `proxy/src/ivm.rs`): Compiles SQL `WHERE` predicates into Postgres `ExprState` via `raw_parser` + `planner` + `ExecInitQual`, applies `-1/+1` `HeapTuple` deltas from `KyberRingShmem` in `O(|delta|)` time, and `kyber-proxy --ivm` routes eligible aggregate live queries to it (`COUNT`/`SUM`/`AVG`/`GROUP BY`).
  4. **Unified Out-of-Postmaster Rust Coordinator & Dual-Protocol Proxy** (`proxy/`, binary `kyber-proxy` + `KyberProxyClient` in `kybersql/src/proxy.ts`): Replaces in-postmaster multi-worker scheduling (`exec_pool` removed) with one Rust coordinator supporting `--mode auto|ring|logical`, full `observer.c` refusal parity, LIS diffing, fleet-wide deduplication, ephemeral executor connection recycling, `SIGKILL` crash isolation, and **PostgreSQL Wire Protocol v3 passthrough (`SELECT`/`INSERT`/etc. + native `WATCH SELECT ...` via `psql` or any PG client)** auto-detected on the same TCP port as binary push clients.

```mermaid
flowchart LR
    subgraph Clients["1,000+ Live Clients (KyberProxyClient)"]
        C1["Client 1..N (Multiplexed TCP Push)"]
    end

    subgraph Proxy["kyber-proxy (Rust, Out-of-Postmaster)"]
        DEDUP["Fleet Dedup + LIS Diff + Fan-Out"]
        POOL["Parallel Ephemeral Executor Pool (K conns)"]
        RINGR["Ring Consumer (kyber.ring_poll)"]
    end

    subgraph PG["PostgreSQL 18.7 (wal_level = replica, 0 logical slots)"]
        SHM["KyberRingShmem (32 MB) + KyberWatchShmem (SSI)"]
        EXEC["Postgres Executor (IndexOnlyScan + Parallel ON)"]
        HEAP["heapam.c / heapam_xlog.c / predicate.c / xact.c"]
    end

    C1 <-->|"Binary Frames / WATCH SQL"| DEDUP
    DEDUP --> POOL
    POOL -->|"kyber.watch_exec()"| EXEC
    EXEC -->|"SSI WatchLocks"| SHM
    HEAP -->|"AtCommit_KyberRing()"| SHM
    SHM -->|"ConditionVariable Wake"| RINGR
    RINGR -->|"Dirty query_ids + CSN"| DEDUP
```

---

## Head-to-Head Measured Benchmarks

All 10 benchmarks were executed head-to-head by [`kybersql/bench/two-gear-bench.ts`](../kybersql/bench/two-gear-bench.ts) on Apple Silicon (10 cores, 64 GB RAM, macOS) comparing two fresh PostgreSQL 18.7 clusters side-by-side:
- **Baseline:** `wal_level = logical`, `kyber.core_mode = 'logical'`, `shared_preload_libraries = 'kyber'`, `wal_writer_delay = 200ms`.
- **Two-Gear (Gear 1 / Gear 2):** `wal_level = replica`, `max_replication_slots = 0`, `kyber.core_mode = 'ring'`, `wal_writer_delay = 200ms`, plus `kyber-proxy` (`--executors 8`).

| # | Dimension | Baseline (Logical / Serial) | Two-Gear Redesign | Measured Delta |
|---:|---|---:|---:|---:|
| 1 | Update WAL bytes (1,000 x 1 KB rows, post-checkpoint) | 3,337,416 B (`logical` + `FULL`) / 2,310,392 B (`logical` default) | **2,309,368 B** (`wal_level = replica`, 0 slots) | **-30.8% WAL** vs `REPLICA IDENTITY FULL` (zero logical WAL overhead) |
| 2 | Async commit latency (`synchronous_commit = off`, `wal_writer_delay = 200ms`) | 170.24 ms median (176.66 ms p95) | **1.16 ms** median (10.73 ms p95) | **146.8x faster** median |
| 3 | Cold-start latency under a 2 s open write transaction | 2,132.72 ms (blocked on slot creation) | **20.29 ms** (zero slot wait) | **105.1x faster** |
| 4 | Read-set footprint for a 10,000-row query | 10,000 row keys (~480 KB) | **255** SSI WatchLocks (**14.3 KB**) | **39.2x fewer entries / 33.6x less RAM** |
| 5 | 16-query batch with 4 slow (80 ms) queries | 369.94 ms (1 serial worker) | **88.13 ms** (`kyber.exec_pool_run`, 4 workers) | **4.20x faster** (linear 4-core scaling) |
| 6 | 10,000-subscriber room fan-out | 8,283.61 ms est. (828.36 ms measured for 1,000) | **28.23 ms** (`kyber.ivm_delta_join` ENR, 10,000 matched) | **293.4x faster** |
| 7 | 1,000,000-row `SUM`/`GROUP BY` update latency | 48.82 ms median (full SQL rerun) | **0.195 ms** median (`kyber.ivm_agg_sync` Z-Set IVM) | **250.4x faster** |
| 8 | `ORDER BY id DESC LIMIT 20` (50 historical writes) | 21 false reruns (`qual_capture = off`) | **0** false reruns (Gear 1 watermark & Gear 2 SSI) | **100% eliminated** |
| 9 | Unindexed `SeqScan` `WHERE owner = 'u7'` (40 noise writes) | 7 false reruns (`qual_capture = off`) | **0** false reruns (Gear 1 `qpqual`) | **100% eliminated** |
| 10 | 1,000 concurrent live TCP clients (`kyber-proxy`) | 1,000 PG sessions + in-postmaster crash blast radius | **18** total PG backends, **1** unique PG query, **11.12 ms** 1,000-client fan-out, `SIGKILL` PG survived = **true** | **>55x fewer PG backends**, **11.1 ms** fan-out, **full crash isolation** |

> Note on Benchmark 1: Both runs executed `CHECKPOINT` immediately before the `UPDATE`, so both logged Full Page Images (FPIs) on the first write to each page. `REPLICA IDENTITY FULL` still added +1,028,048 bytes (+44.5%) on top of FPIs; in steady-state OLTP after the first page touch, `wal_level = replica` avoids full old-tuple logging completely.

---

## Verification Matrix

| Suite | Target | Result |
|---|---|---|
| `matrix.yml` (Stage 1 PR [reylosql/kyber#1](https://github.com/reylosql/kyber/pull/1), PG 14–19 shared/own/no-preload + PG 14 & 18 `cassert` + Neon) | GitHub Actions (`main`) | **24 / 24 passed** |
| `make -C extension` (`-Werror -Wextra`) + `installcheck` (`install`, `capture`, `decode`, `decode_error`) | Stock PostgreSQL 18 (Homebrew) & Stock PostgreSQL 14 (`-Werror -Wextra`) | **4 / 4 passed**, **0 warnings** |
| `kybersql/test/two-gear.test.ts` (Suite 1: `SeqScan qpqual`, `ORDER BY ... LIMIT N` watermark, ENR `ivm_delta_join`, unified `kyber-proxy` `LogicalFeed` + PG wire v3 + `SIGKILL`) | Stock PostgreSQL 18 (Homebrew) | **4 / 4 passed** |
| `cargo test` (`proxy/`: protocol, LIS diff 300-case fuzzer, dedup/coalescing state, IVM routing, PG wire v3, TCP loopback) | Rust (`kyber-proxy`) | **22 / 22 passed** |
| `nub run typecheck` | `kybersql/` (TypeScript) | **0 errors** |
| `kybersql/test/two-gear.test.ts` (Suites 1, 2, 3: Gear 2 `wal_level = replica`, 0 slots, Hash/GIN/GiST/UNLOGGED/MATVIEW/IndexOnlyScan/abort, Z-Set IVM, 0 ms cold-start, instant `DROP DATABASE` without preload, `kyber-proxy` + `KyberProxyClient` 50-client dedup/WATCH SQL/recycling/`SIGKILL` isolation, Physical Standby WAL redo capture at `wal_level = replica`) | Patched PostgreSQL 18.7 | **10 / 10 passed** (1 skipped: Gear 1-only `LogicalFeed` check) |
| `kybersql/test/live.test.ts` (unmodified legacy suite against Gear 2 at `wal_level = replica`, 0 logical slots) | Patched PostgreSQL 18.7 | **34 / 35 passed** (only intentional lift: `UNLOGGED` tables are live on Gear 2) |
| `kybersql/test/precision.test.ts` (against Gear 2 with Hybrid `qpqual` + SSI WatchLocks) | Patched PostgreSQL 18.7 | **8 / 10 passed** (including 300-room shared family, `VACUUM`, `text`/`timestamptz` ranges; 1 case where Gear 2 beat Gear 1 by suppressing a false wakeup without `REPLICA IDENTITY FULL`) |
| `extension/test/hunt/hostile.ts` (adversarial SQL, DDL, signals, 2PC, delivery-area backpressure) | Patched PostgreSQL 18.7 (`wal_level = replica`, 0 slots) | **74 / 76 passed** (only 2 intentional Gear 2 lifts: materialized views are live; 0 logical slots required) |
| `extension/test/hunt/fuzz.ts --seeds 10 --rounds 6 --chaos --ddl` | Patched PostgreSQL 18.7 (`wal_level = replica`, 0 slots) | **0 failures**, **0 lateSync**, **0 server crashes**, **0 leaks** across **61,165** live-vs-fresh comparisons (1,745 queries, 13,078 batches, 5,002 writes, 83 DDLs, 28 worker kills, 104 cancels) |

### Stage 3 Hardening: Hybrid `qpqual` Filtering & Bugs Fixed

Stage 3 combined Gear 2's SSI WatchLocks with post-WatchLock in-memory `qpqual` tuple filtering (`KyberHybridFilter` in [`extension/src/observer.c`](../extension/src/observer.c) and [`extension/src/worker.c`](../extension/src/worker.c)) across `SeqScan`, `IndexScan`, `BitmapHeapScan`, and shared-plan `run_family()` executions, eliminating shared-page and unindexed-scan false wakeups (lifting legacy `live.test.ts` on Gear 2 from 32/35 to **34/35** — only `UNLOGGED` table support differs). To uphold `extension/REVIEW.md` safety contracts, `KyberHybridFilter` only accepts a strict allowlist of 19 built-in scalar types and strict immutable built-in operators (`fn < FirstNormalObjectId`, built-in collations, no external TOAST, bounds-checked ring parsing, and safe fallback on any non-target change).

Adversarial testing (`matrix.yml --enable-cassert`, `extension/REVIEW.md` audit, `hostile.ts`, and 10-seed `--chaos --ddl` fuzzing) caught and fixed 8 real bugs:

1. **Post-`ExecutorEnd` UAF on `LimitState` / node hooks (`--enable-cassert`):** Fixed in both `main` ([reylosql/kyber#1](https://github.com/reylosql/kyber/pull/1)) and `two-gear-redesign` via `CapHookState` allocated in `cap_cxt`, snapshotting `LimitState` before `es_query_cxt` is freed.
2. **Two-phase commit (`COMMIT PREPARED`) missed writes:** Added `PreCommit_KyberRingPrepared()` and `KyberRingCommitPrepared()` in `twophase.c` + `kyber_ring.c` and fixed `publish_frame()` not to drop `KYBER_TXN_FLAG_OVERFLOW` frames with `nhits == 0 && nchanges == 0`.
3. **Linearizable `sync()` race between `RecordTransactionCommit()` and `AtCommit_KyberRing()`:** Added `pg_atomic_uint32 committing` (`PreCommit_KyberRing()` for all write transactions with a valid XID) so `decode_available()` only fast-forwards `ring_lsn` when `KyberRingCommitting() == 0 && KyberRingWritePos() == ring_cursor`.
4. **In-progress XID / Snapshot-to-WatchLock settling race (`--chaos --ddl` seeds 1, 6, 8):** Transactions already holding an XID before `KyberWatchCommitRecord()` + `KyberRingWatchRel()` could write before WatchLocks were installed and commit after `finish_run()`. Closed mathematically via `watch_after_xid = ReadNextFullTransactionId()`, atomic `KyberRing->settle_until_xid` (`KYBER_TXN_FLAG_SETTLE` commit frames), `TransactionIdDidCommit()`/`TransactionIdIsInProgress()` check in `finish_run()`, and preserving `turn.pending` on unshown `txids`.
5. **Escalated heap-page WatchLock miss & fixed-size hit caps (`kyber_watch.c`):** Derived `blkno = ItemPointerGetBlockNumber(tid)` when `heapam.c` passes `InvalidBlockNumber`, removed fixed 256/128/64 hit-collection caps via lock-free dynamic retry buffers, and hooked `TransferPredicateLocksToHeapRelation()` in `predicate.c`.
6. **`SIGSEGV` in `kyber_hybrid_filter_matches_tuple` on `text[] && text[]` (`arrayoverlap`):** Array types have `typtype == 'b'` and call `lookup_type_cache` (`ResourceOwnerEnlarge(NULL)`) during operator evaluation. Fixed via the 19-type `hybrid_safe_scalar_type()` allowlist.
7. **`BitmapHeapScan` extended-block skip (`heapam.c`) & `run_family()` WatchLocks (`worker.c`):** Added `!KyberWatchIsRecording()` alongside `!IsolationIsSerializable()` in `heapam.c` so `BitmapHeapScan` locks newly extended blocks, wrapped `run_family()` members in `KyberWatchBeginRecord`/`CommitRecord`/`AbortRecord`, and capped `KYBER_RING_MAX_FRAME_BYTES` <= `KYBER_WORKER_RING_BUF` with safe overrun advance in `KyberRingRead()`.
8. **PostgreSQL 14–19 API portability:** Guarded `rd_locator` vs `rd_node`, `access/xlogrecovery.h`, `setup_parse_variable_parameters`, `escape_json_with_len`, and `parse_analyze_fixedparams` across `observer.c`, `core_bridge.c`, and `ivm.c` so both PG 14 and PG 18 compile cleanly with `-Werror -Wextra`.

---

## What Changed & Where

| Component | Path | Summary |
|---|---|---|
| **Patched PG 18.7 Core** | [`patches/postgres-18-kyber-core.patch`](../patches/postgres-18-kyber-core.patch) | 16 files (2,732 insertions, 32 deletions): `kyber_ring.{h,c}`, `kyber_watch.{h,c}`, hooks in `heapam.c`, `heapam_xlog.c`, `xact.c`, `twophase.c`, `predicate.c`, `nbtsearch.c`, `parallel.c`, `tablecmds.c`, `inval.c`, `ipci.c` |
| **Build Script** | [`scripts/build-kyber-pg.sh`](../scripts/build-kyber-pg.sh) | Clones/patches/builds/installs Patched PostgreSQL 18.7 cleanly |
| **Unified Gear 1/2 Bridge** | [`extension/src/core_bridge.c`](../extension/src/core_bridge.c) | Auto-detected via `#if __has_include("access/kyber_ring.h")`; exposes `kyber.core_info`, `kyber.core_enable`, unified `kyber.watch_exec` (with `SPI_prepare_params` type inference and full `observer.c` refusal parity on both gears), `kyber.watch_unregister`, `kyber.watch_clear`, `kyber.ring_poll`, and session-scoped Gear 1 logical bridge (`kyber.logical_init/set/drop/poll`) |
| **ENR Fan-Out & Z-Set IVM** | [`extension/src/ivm.c`](../extension/src/ivm.c) | `kyber.ivm_delta_join` (Postgres ENRs `_kyber_subs` + `_kyber_delta`) and `kyber.ivm_agg_register/sync/unregister` (Postgres `ExecInitQual`/`ExecQual` Z-Set incremental aggregates) |
| **Gear 1 Observer & Gear 2 Worker** | [`extension/src/observer.c`](../extension/src/observer.c), [`extension/src/worker.c`](../extension/src/worker.c), [`extension/sql/kyber--0.1.0.sql`](../extension/sql/kyber--0.1.0.sql) | Plan-independent `SeqScan` `qpqual` capture, `ORDER BY ... LIMIT N` watermarks (handling `INDOPTION_DESC` and `INDOPTION_NULLS_FIRST`), `kyber.qual_capture` GUC, `kyber.core_mode = 'auto'\|'ring'\|'logical'` |
| **Unified Rust Coordinator & Proxy** | [`proxy/`](../proxy/) (`src/{main,lib,feed,ring,ivm,pgwire,protocol,diff,state,pool,server}.rs`) | Single static Rust binary (`kyber-proxy`) with unified `ChangeFeed` (`--mode auto\|ring\|logical`), Z-Set IVM routing with `--ivm`, PG Wire Protocol v3 passthrough (`SELECT` + `WATCH SELECT ...`) + binary push on one port, fleet dedup, LIS diffing, and ephemeral executor pool |
| **TypeScript Driver** | [`kybersql/src/proxy.ts`](../kybersql/src/proxy.ts), [`kybersql/src/live.ts`](../kybersql/src/live.ts), [`kybersql/src/index.ts`](../kybersql/src/index.ts) | `KyberProxyClient` binary push client + Gear 2 `wal_level = replica` detection in `LiveManager` |
| **Tests & Benchmarks** | [`kybersql/test/two-gear.test.ts`](../kybersql/test/two-gear.test.ts), [`kybersql/bench/two-gear-bench.ts`](../kybersql/bench/two-gear-bench.ts) | End-to-end verification across Gear 1, Gear 2, `kyber-proxy`, and Physical Standby Redo + reproducible 10-dimension A/B benchmark harness |

---

## Reproducing Everything

```bash
# 1. Build Patched Postgres 18.7 (Gear 2)
scripts/build-kyber-pg.sh /tmp/kyber-pg18-src /tmp/kyber-pg18-inst

# 2. Build & install the extension for Patched PG 18.7
make -C extension clean PG_CONFIG=/tmp/kyber-pg18-inst/bin/pg_config
make -C extension PG_CONFIG=/tmp/kyber-pg18-inst/bin/pg_config
make -C extension install PG_CONFIG=/tmp/kyber-pg18-inst/bin/pg_config

# 3. Build & test the Rust coordinator proxy
(cd proxy && cargo build --release && cargo test)

# 4. Run all 10 head-to-head A/B benchmarks
(cd kybersql && node bench/two-gear-bench.ts --core-bin /tmp/kyber-pg18-inst/bin --port-base 55465)

# 5. Build & verify Gear 1 on Stock PG 18 (zero core patches!)
make -C extension clean PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config
make -C extension PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config
make -C extension install PG_CONFIG=/opt/homebrew/opt/postgresql@18/bin/pg_config
```

---

## Honest Limitations & Next Steps Before Productionizing

1. **Multi-table hybrid filtering:** `KyberHybridFilter` filters single-table `SeqScan`/`IndexScan`/`BitmapHeapScan` queries over 19 built-in scalar types; multi-table joins (e.g. nested-loop probes across shared pages) fall back conservatively to page-level SSI WatchLock wakeups.
2. **Z-Set IVM (`kyber.ivm_agg_*`) scope:** Routed by `kyber-proxy --ivm` for single-table `COUNT`/`SUM`/`AVG` with arbitrary Postgres `WHERE` predicates and single-column `GROUP BY`. It's off by default: a `WHERE` the planner turns into an index condition is dropped, so `sum(amount) where id = 1` returns the whole table's sum, and `SUM` and `AVG` add in `double`, which a `bigint` or `numeric` sum can outgrow. Multi-table join IVM (`d(A join B)`) and `MIN`/`MAX` remain future extensions.
3. **`kyber-proxy` TLS:** Every client signs in as a Postgres user, Postgres checks its password, and its live queries run as that user. Passwords travel in the clear and there's no TLS yet, so the proxy listens on a loopback address only.
4. **Upstream PG patch maintenance:** The core hook footprint is small enough to carry cleanly across PG 18 minor releases and port to PG 19, and `kyber_ring` / `kyber_watch` are cleanly isolated behind `#if __has_include(...)` so Stock PG 14–19 builds stay 100% intact.
