# How Kyber's live queries work

A live query is its statement's result, read again after every commit that can change it and compared with the last one. Every state it delivers is one Postgres returned: nothing is computed from change events, so any SQL Postgres runs can be live, with the exceptions refused below. Two halves decide when to read again: what the statement read (the read half) and what each commit wrote (the write half). Kyber has one design and two ways to supply each half.

| | Without the extension | With `pgkyber` |
| --- | --- | --- |
| Read half | The tables the statement scanned, from its own transaction's scan counters (`pg_stat_xact_user_tables`, read before and after it runs) | The observer: the index ranges each scan covered, as operator terms on any type, and the replica identity keys of the rows it returned; the whole table where a scan covered no range |
| Write half | `pgoutput` over a publication of the tables live queries read | `pgkyber`'s output plugin, which matches each change against the registered read sets inside the server |
| What leaves the server | Every change to those tables, rows included | One line per commit that reached a query: `H <xid> <lsn> <subscriptions>` |
| A commit reruns a query when | It wrote a table the query read | It wrote a row into one of the query's ranges, or changed or deleted a row the query returned |
| Install | `wal_level = logical` and a role with `REPLICATION` | Also the extension's files, `CREATE EXTENSION pgkyber`, and `pgkyber` in `output_plugin_libraries`; no preload, no restart |
| Runs on | Any Postgres 14 or later with logical decoding: Supabase, Neon, RDS, Cloud SQL, self-hosted | Self-hosted Postgres 14 to 18, until a host allows the extension |

The driver reruns and compares in both: the extension makes the decision to rerun precise and keeps the rows of unrelated writes in the server.

## One run

Each run of a live query is one round trip, its statements pipelined:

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

On Postgres 18.6 on this Mac, one subscriber reading the rows of one owner out of 100, while 1,002 single-row updates ran to a 10,000-row table, 12 of them to that owner's rows (`kyberpg/bench/bytes.ts`):

| Row width | pgoutput: bytes to the client | pgkyber: bytes to the client | Commits that reached the query |
| --- | --- | --- | --- |
| 40 bytes | 251,244 | 45,909 | pgoutput 1,002, pgkyber 12 |
| 1,000 bytes | 1,211,980 | 45,752 | pgoutput 1,002, pgkyber 12 |

`pgkyber`'s bytes are the walsender's keepalives, about 46 per commit in the database, which it sends while the client's confirmed position trails a stream of writes. They do not grow with the rows.

## Tested

- `pgkyber/test/`, pg_regress on Postgres 14, 17 and 18: what the observer records for each shape of query and each refusal (a bitmap `AND` that stops early, enum and array keys among them), and which commits the output plugin reports to which subscriptions. That includes a rollback, another role's read set (ignored), a date captured under another `DateStyle`, a column retyped under a watched query, a partition attached under one, and a commit its snapshot does not show reported for it at once.
- `kyberpg/test/`, against a server, on Postgres 14, 17 and 18: the driver, SCRAM and MD5, and every live test in both modes. Those cover keyed and unkeyed events, writes that change nothing, rollbacks, reads inside a PL/pgSQL function, refusals, and an oracle that runs four writers at once and checks that every delivered batch's events rebuild its value and that the final value equals a fresh run. Through `pgkyber` they add precision on text and timestamptz ranges, a row moved out of its range, nested-loop probes, `REPLICA IDENTITY FULL`, and tables without a replica identity.
- `kyberpg/test/oracle.test.ts`, with `KYBER_ORACLE=<rounds>`: eight statements live at once (an index range, a date window, a join probed by a nested loop, `EXISTS`, an aggregate, an `ORDER BY … LIMIT` window, a PL/pgSQL function, a count) under four concurrent writers. The writers run transactions with savepoints, some rolled back, followed in every round by single writes, each checked alone, so that a missed change cannot hide behind a later commit. It passed 30 rounds on Postgres 18 and 10 each on 14 and 17, in both modes. A driver that drops one commit in two fails it in both.
- `examples/reylo/`: Reylo's `.sql` imports typed by the content mapper and run on `kyberpg` as Standard Queries, once and live.

An independent review on 2026-10-27 found three crashes (a bitmap `AND` stopping early, enum, array and range keys, a column retyped under a watched query) and the two missed-change windows above. Each has a fix and a test.

## Not built yet

- **Browsers and serverless functions.** A shared consumer that holds one slot for many processes and serves browsers: grants that name a statement, WebSocket and SSE, `awaitTxId`. Each driver process holds one temporary slot today.
- **Row-level security per subscriber.** A rerun runs as the driver's role, which is correct for that role.
- **Reruns inside the server**, where only result changes would leave: a preloaded worker on top of the same observer and plugin.
- **The engine's static live plan.** Routes, keys and refusals at build time, which would give the extension-free mode row-level precision and type the event key.
- **Coalescing and budgets under load.** Batching reruns of one statement across subscribers, conflation for slow readers, and a cap on result size.
