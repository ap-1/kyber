# How Kyber's live queries work

A live query is its statement's result, read again after every commit that can change it and compared with the last one. Every state it delivers is one Postgres returned: nothing is computed from change events, so any SQL Postgres runs can be live, with the exceptions refused below. Two halves decide when to read again: what the statement read (the read half) and what each commit wrote (the write half). Kyber runs one design in three placements; the driver picks the best the database allows.

| | Inside the server (`server`) | The extension's filter (`pgkyber`) | Without the extension (`pgoutput`) |
| --- | --- | --- | --- |
| Install | The extension in `shared_preload_libraries` (a restart), then `CREATE EXTENSION pgkyber` | The extension's files, `CREATE EXTENSION pgkyber`, `pgkyber` in `output_plugin_libraries`; no restart | `wal_level = logical` and a role with `REPLICATION` |
| Read half | The observer: the index ranges each scan covered, as operator terms on any type, and the replica identity keys of the rows it returned; the whole table where a scan covered no range | The observer | The tables the statement scanned, from its own transaction's scan counters |
| Write half | One worker per database decodes the WAL on the database's one slot | A replication stream per client process, filtered inside the server | A replication stream per client process, `pgoutput` over a publication of the tables live queries read |
| Who reruns | The worker, inside Postgres: one snapshot per batch, a subtransaction per subscription as its role | The client | The client |
| What reaches the client | The edits of each result that changed | `H <xid> <lsn> <subscriptions>` per commit that reached a query, then each rerun's rows | Every change to those tables, then each rerun's rows |
| The client needs | An ordinary connection | A replication connection and role | A replication connection and role |
| Runs on | Self-hosted Postgres 14 to 18, until a host preloads the extension | Self-hosted Postgres 14 to 18 | Any Postgres 14 or later with logical decoding: Supabase, Neon, RDS, Cloud SQL, self-hosted |

## Inside the server

With `pgkyber` preloaded, the first `kyber.subscribe(channel, query, params, settings, as_role)` in a database starts a background worker for it. The worker holds the database's one logical slot and decodes the WAL itself, through the same output plugin the client streams use, so a commit reaches exactly the subscriptions whose read sets it touches, and registrations take effect between the records it decodes rather than as WAL messages. It then reruns those subscriptions inside the server:
- all of them in one `REPEATABLE READ` transaction, sharing one snapshot;
- each in a subtransaction, as the subscription's role and with its settings (claims, `TimeZone`), so row-level security filters each as that subscriber's own query;
- each with the observer capturing what it read.

Each result is compared with the last by row content. The edits (remove at, add at, move from to) go to the client through an unlogged outbox, which `kyber.next(channel, after, wait_ms, epoch)` reads, waiting on a condition variable until there is something. A subscriber may only subscribe as a role it could `SET ROLE` to. A client acknowledges what it has by its next `after`, and a channel whose client stops calling is dropped after 60 seconds. Leases and acknowledgements live in shared memory, so a waiting client holds no row lock and no transaction id. The worker keeps every subscription in its memory: when it restarts (its epoch changes), clients subscribe again.

The same visibility rules as below apply inside: a commit the worker decodes is skipped for a subscription whose snapshot already shows it, and a registration reports every recent commit its snapshot does not show.

## One run, from the client

With the filter or without the extension, each run of a live query is one round trip from the client, its statements pipelined:

```text
pgoutput:  BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; snapshot + scan counters; the statement; scan counters; COMMIT
pgkyber:   kyber.watch(slot, sub, provisional); BEGIN ISOLATION LEVEL REPEATABLE READ; snapshot + kyber.capture_begin(); the statement; kyber.capture_end(slot, sub); COMMIT
```

The snapshot is `pg_current_snapshot()`, taken by the transaction's first statement. A commit the stream reports is skipped when the snapshot already shows it (its xid is visible), and makes the query dirty again when it does not. So no commit is missed between two runs, and none counts twice.

The stream's order is not quite the snapshots' order: a backend writes its commit record before it leaves the proc array, so a commit can be in the stream and still not visible to a snapshot taken just after (for a network round trip under synchronous replication). Two rules cover it:
- the driver keeps every recent commit and checks each new read set against all of them, rerunning the query (after waiting for the commit to become visible) where its snapshot does not show one that reaches it;
- the plugin keeps the tables each recent commit wrote, and a captured read set carries its snapshot, so every recent commit the snapshot does not show that wrote a table the query depends on is reported to it the moment the read set arrives.

With `pgkyber`, a read set reaches the walsender as a non-transactional logical decoding message, decoded at its place in the WAL. A transaction is replayed at its commit, so it is matched against every read set written before its commit record and none after. Values and row keys travel in each type's binary form (its send function), which no session setting changes. A date's text depends on `DateStyle`, a `timestamptz`'s on `TimeZone`. The provisional read set (every table the first time, then each table the last run read, whole) is written before the snapshot, and the captured one after the statement. A commit between the two meets the provisional set, so the window is covered. A table the new run read that the provisional set did not name triggers one more run.

Without the extension, a table a live query reads is added to the publication when it first does (`ALTER PUBLICATION … ADD TABLE`). The driver then waits for every transaction that was running at that moment to end, because one of them may have written the table before the change. Then it runs the query again. It never creates a publication `FOR ALL TABLES`: that would make every `UPDATE` and `DELETE` fail on any table without a replica identity, the application's own included.

## Why the observer's read set is enough

A commit changes a result only by making some scan return something else. The first such scan, in plan order, ran with the keys recorded, since every scan before it returned the same rows. So the commit must do one of three things:

- insert a row that satisfies the scan's terms;
- update a row into them, where the new row is in the change;
- update or delete a row the scan returned, whose replica identity key is in the change and in the read set.

A row in a range that no scan returned failed the scan's other conditions, so changing it alters nothing. A bitmap `AND` records only its first child, which always runs, and whose rows hold the `AND`'s. A nested loop's inner scan records one range per distinct key it was run with, so a write to a key it never probed reaches nothing. Under `REPLICA IDENTITY FULL` the old row is whole, and its terms are checked too. A table with no replica identity is watched whole, because a change to it says nothing of the old row. The observer turns parallel plans and index-only scans off for the run: workers' scans are invisible to it, and an index-only scan returns no row key.

DDL changes results without changing rows: a partition attached with rows in it, a column added with a default, a view replaced, a column retyped. The observer records every relation each plan depends on (`relationOids`: partitioned parents and views included). The plugin learns of DDL through the relation cache invalidations that decoding replays with the DDL's transaction, and reaches every query that depends on the relation. A term or key whose column changed type since the capture counts as a match rather than being compared.

## Refused, with the reason

A live query that reads something no commit can report ends with a `LiveError` naming it. That covers:

- the clock and other values that change with no write: `now()`, `CURRENT_TIMESTAMP`, `random()`, `nextval()`;
- system catalogs, unlogged and temporary tables, materialized views and foreign tables;
- writes.

Sequences and sampled scans (`TABLESAMPLE`) are refused as well.

The observer detects the clock wherever the executor plans it, an inlined SQL function's body included. It does not see a clock read inside a PL/pgSQL simple expression, which PL/pgSQL evaluates without the executor, nor a literal such as `'now'::timestamptz`, which is a constant by the time it is planned.

Without the extension nothing observes a run. The statement's plan is read once (`EXPLAIN (VERBOSE)`) for the clock functions, catalogs, sequences, foreign tables and sampled scans, but a function body's own statements are not in that plan. DDL is not tracked in that mode. A table without a replica identity is refused too, since publishing it would make its `UPDATE`s and `DELETE`s fail.

## Measured

On Postgres 18.6 on this Mac, one subscriber reading the rows of one owner out of 100, while 1,002 single-row updates ran to a 10,000-row table, 12 of them to that owner's rows (`kyberpg/bench/bytes.ts`), bytes to the client:

| Row width | `pgoutput` | `pgkyber` filter | Inside the server |
| --- | --- | --- | --- |
| 40 bytes | 252,118 | 46,416 | 1,568 |
| 1,000 bytes | 1,212,141 | 46,439 | 11,170 |

Through `pgoutput` every commit reached the query, through the filter and inside the server 12 did. The filter's bytes are the walsender's keepalives, about 46 per commit in the database, which it sends while the client's confirmed position trails a stream of writes. They do not grow with the rows. Inside the server the client gets only the changed rows, each with its edit.

From commit to event, on the same machine: about 1 to 2 ms through the filter or `pgoutput` (the client reruns as soon as the stream reports the commit) and 4 to 10 ms inside the server (the worker looks for new WAL every 10 ms); from subscribing to the first result, 5 to 11 ms in every mode once its stream or worker runs.

## Tested

- `pgkyber/test/`, pg_regress on Postgres 14, 17 and 18: what the observer records for each shape of query and each refusal (a bitmap `AND` that stops early, enum and array keys among them), and which commits the output plugin reports to which subscriptions. That includes a rollback, another role's read set (ignored), a date captured under another `DateStyle`, a column retyped under a watched query, a partition attached under one, and a commit its snapshot does not show reported for it at once.
- `kyberpg/test/`, against a server, on Postgres 14, 17 and 18: the driver, SCRAM and MD5, and every live test in all three modes (53 tests), row-level security per subscriber among them. Those cover keyed and unkeyed events, writes that change nothing, rollbacks, reads inside a PL/pgSQL function, refusals, and an oracle that runs four writers at once and checks that every delivered batch's events rebuild its value and that the final value equals a fresh run. Through `pgkyber` they add precision on text and timestamptz ranges, a row moved out of its range, nested-loop probes, `REPLICA IDENTITY FULL`, and tables without a replica identity.
- `kyberpg/test/oracle.test.ts`, with `KYBER_ORACLE=<rounds>`: eight statements live at once (an index range, a date window, a join probed by a nested loop, `EXISTS`, an aggregate, an `ORDER BY … LIMIT` window, a PL/pgSQL function, a count) under four concurrent writers. The writers run transactions with savepoints, some rolled back, followed in every round by single writes, each checked alone, so that a missed change cannot hide behind a later commit. It passed 20 to 30 rounds on Postgres 18 and 10 each on 14 and 17, in all three modes. A driver, or a worker, that drops one commit in two fails it.
- `examples/reylo/`: Reylo's `.sql` imports typed by the content mapper and run on `kyberpg` as Standard Queries, once and live.

An independent review on 2026-10-27 found three crashes (a bitmap `AND` stopping early, enum, array and range keys, a column retyped under a watched query) and the two missed-change windows above. Each has a fix and a test.

## Not built yet

- **Browsers and serverless functions.** A gateway that holds WebSockets or SSE for browsers and subscribes for them (`as` each user), with grants that name a statement and `awaitTxId`. Inside the server a client needs only an ordinary connection, so the gateway is a thin process over `kyberpg`; without the preload each driver process holds one temporary slot.
- **Sharing reruns across subscribers.** Inside the server, two subscriptions with the same statement, parameters, role and settings each rerun; they could share one.
- **The engine's static live plan.** Routes, keys and refusals at build time, which would give the extension-free mode row-level precision and type the event key.
- **Coalescing and budgets under load.** Batching reruns of one statement across subscribers, conflation for slow readers, and a cap on result size.
