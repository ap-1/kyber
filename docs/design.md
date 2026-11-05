# How Kyber's live queries work

A live query is its statement's result, read again after every commit that can change it and compared with the last one. Every state it delivers is one Postgres returned, or, on [the delta path](#the-delta-path), the one it would return, worked out from the commit by the statement's own WHERE, targets and ORDER BY and held against real runs. So any SQL Postgres runs can be live, with the exceptions refused below. Two halves decide when to read again: what the statement read (the read half) and what each commit wrote (the write half). Both are the `kyber` extension's, and a query reruns in one of two places; the driver picks inside the server where the extension is preloaded. Without the extension, a live query refuses to start and says what to install.

| | Inside the server (`server`) | In the client (`client`) |
| --- | --- | --- |
| Install | The extension in `shared_preload_libraries` (a restart), then `CREATE EXTENSION kyber` | The extension's files, `CREATE EXTENSION kyber`, `kyber` in `output_plugin_libraries`; no restart |
| Read half | The observer: the index ranges each scan covered, as operator terms on any type, and the replica identity keys of the rows it returned; the whole table where a scan covered no range | The observer |
| Write half | One worker per database decodes the WAL on the database's one slot | A replication stream per client process, filtered inside the server |
| Who reruns | The worker, inside Postgres: one snapshot per batch, a subtransaction per subscription as its role | The client |
| What reaches the client | The edits of each result that changed | `H <xid> <lsn> <subscriptions>` per commit that reached a query, then each rerun's rows |
| The client needs | An ordinary connection | A replication connection and role |
| Runs on | Self-hosted Postgres 14 to 18, until a host ships the extension | Self-hosted Postgres 14 to 18, until a host ships the extension |

## What a live query delivers

`watch()` resolves once the first result is in: the live query's `initialData`, frozen, and its `data`, which every later delivery keeps current. A delivery is the events that bring the last result to the new one, computed by the driver from the two (the worker sends edits, which the driver applies to the rows it holds, then compares as the client does): for a list, `added`, `removed` and `changed` rows, each index counted as if the events before it in its batch had been applied, as Firestore counts them; for any other result, one `changed` with the value and the previous one. There is no event for the first result. A list's rows keep positions only if its order is total, so a Standard Query whose result is a list must say its ORDER BY is (`ordered: true`), and one that does not is refused, by its type and at its first result.

## Why the extension is required

The observer sees what Postgres executed: the scans inside row-level security policies and function bodies, the rows a scan under an `ORDER BY … LIMIT` returned before it stopped, and the keys a nested loop probed at run time. It does not record where such a scan stopped: its range is its scan keys, and with none the whole table, so a write below a window reaches the query, which then finds nothing changed. A plan read before the query runs (`EXPLAIN`) or a statement's text sees none of those, so without the extension a live query could only be tracked table by table: every commit to a table it read reruns it, and every change to that table crosses the network ([Measured](#measured)). With the extension, a commit reaches only the queries whose ranges and rows it touched, and inside the server only the edits of a changed result leave Postgres.

## Inside the server

With `kyber` preloaded, the first `kyber.subscribe(channel, query, params, settings, as_role)` in a database starts a background worker for it. The worker holds the database's one logical slot and decodes the WAL itself, through the same output plugin the client streams use, so a commit reaches exactly the queries whose read sets it touches, and registrations take effect between the records it decodes rather than as WAL messages. Subscriptions to the same statement with the same parameters, role and settings share one query: one rerun, one result kept, and its edits written to each. A thousand clients on one chat room cost one rerun per message. The worker reruns the queries a commit reached inside the server:
- the oldest first, up to 1,000 queries or 50 ms of reruns at a time, each such batch in one `REPEATABLE READ` transaction sharing one snapshot; the rest wait, first in line, for the next batch, so that no snapshot holds vacuum back for long and no batch holds more than its own results;
- each in a subtransaction, as the query's role and with its settings (claims, `TimeZone`), so row-level security filters each as that subscriber's own query, and read-only, though the batch writes the outbox;
- each on a plan kept across reruns and shared by every query with the same statement, role, settings and parameter types; after a cache invalidation, a fresh parse first checks that it still infers those types, so each result is the one a fresh parse gives;
- each with the observer capturing what it read.

Each result is compared with the last by row content, a repeated row by its occurrence, through a hash table of the rows, so the comparison takes time linear in the rows. The edits (remove at, add at, move from to) go to each subscription through an unlogged outbox, which `kyber.next(channel, after, wait_ms, epoch)` reads, waiting on a condition variable until there is something. A subscription that joins a query running already gets its whole result from the query's next run, which it causes, so its first result is as new as the subscription. A rerun that changes nothing still names the commits it saw, in an empty edit. A subscriber may only subscribe as a role it could `SET ROLE` to. A client acknowledges what it has by its next `after`, and a channel whose client stops calling is dropped after 60 seconds. When such a client calls again (a paused process, a starved event loop), `kyber.next` says its lease had lapsed, and the client drops what the worker may still hold and subscribes each query again, rather than waiting on results that will never come. Leases and acknowledgements live in shared memory, so a waiting client holds no row lock and no transaction id. The worker keeps every query in its memory: when it restarts, its epoch changes (a timestamp, so a server restart, which starts shared memory over, gives a new one too), and clients subscribe again and read the outbox from its start; `sync()` waits for each subscription's new result. The worker reads every subscription in a batch of requests before any unsubscription, since a deletion returns rows in heap order: a live query opened and closed at once has both rows there. A minute after its last subscription, it ends, and its slot with it: an active logical slot keeps a database from being dropped, even `WITH (FORCE)`.

The worker decodes and also writes (the outbox, and its requests), and creating a decoding context flags the process as one that decodes (`PROC_IN_LOGICAL_DECODING`), which leaves it out of every other backend's snapshot. A backend that read a row the worker was still writing would take it for one of an aborted transaction and mark it so, and the row would be lost, to the worker too. So the worker clears the flag once, and decodes without it, as the SQL functions that decode do: it holds no xid and no xmin while it decodes. The oracle found this: under concurrent writers, about one run in ten lost a batch of results.

## The delta path

For the simplest statements the change itself says what the new result is, so the worker applies it to the result it holds and the query does not run. `select * from profiles where user_id = $1` is the cheapest case: a change to that one row is the new result. Which statements those are comes from the rewritten query tree of the plan that just ran (`extension/src/delta.c`), so it holds for any SQL from any driver. A statement is on the path when:

- it is one `SELECT` of one ordinary table, with no row-level security, inheritance children or sampling: its rows are that table's, and no policy filters them unseen;
- it has no aggregate, window function, `DISTINCT`, `GROUP BY`, set operation, CTE, sublink, locking or `OFFSET`;
- its `WHERE` calls only built-in immutable functions that cannot fail on a value (leakproof, or numeric, enum and text comparisons), so it answers the same in any order a plan tests it; its targets are columns or built-in immutable expressions;
- its replica identity columns are among its targets, so a change finds its row, or it has at most one row and its scan's read set says that row's key;
- its order is total, its `ORDER BY` taking in those columns in their index's own ordering, or a unique index pinned by equalities in its `WHERE` gives it at most one row.

Every sort column must be among the targets, since a run's rows are all the worker reads them from. Every statement that shares a kept plan shares one classification, so ten thousand queries on one statement cost one, and it lasts until the next cache invalidation: then the next of them to take a change runs, as a run always may, and classifies it again; the rest apply theirs. Decoding hands a query on the path every change that reaches it, in commit order, and the commit makes it dirty as for any query, so its place in line, `processed`, `sync()` and `awaitTxId()` hold as they do for a run. Its turn applies the changes of the commits the batch's snapshot shows, as one state, and the rest wait, as a run waits for a commit it cannot show yet. A commit a run showed is skipped when decoded, so nothing is applied twice and a run and a delta never disagree on what a result holds.

A change is a row leaving, by the replica identity of what it replaced, and a row arriving if its new values pass the `WHERE`, at the place its sort columns give it, through each type's output function and under the query's role and settings. The edits and digest are those a run would write; a change that leaves the result as it was writes nothing, since no state is new, and a client waiting on that commit learns of it by how far the worker has gotten. What it holds per query is 216 bytes, a key per row and a value per sort column per row, measured at 288 bytes more per query for a one-row result and 752 for ten rows; a query off the path pays nothing.

**`ORDER BY … LIMIT` is a window, with nothing held beyond it.** A row above the last of a full window pushes that one out; a row that sorts after it cannot enter, and changes nothing. A row leaving a full window, or falling below where its last row stood, makes room for a row only a run can find, so the query runs. A window with room holds every row. Under a `LIMIT` the targets must be unable to fail too, since a plan may project rows it discards.

**It runs instead wherever it cannot be sure.** Each of these makes the query's next turn a run: DDL or a `TRUNCATE` on the table; a subscription that needs a whole result; an unchanged TOASTed value the query reads, which is not in the change; a tuple of another shape than the classification's; an evaluation that fails, whose error the run then gives or does not; a result past `kyber.max_result_rows`; more than 64 changes held for one query, or 64 MB for all. A permission revoked is one of them: a `GRANT` or `REVOKE` on the table reaches it as DDL, and one through a role's membership moves the worker's count of invalidations, so the next change finds the classification stale and the run fails as it should. The cost breaker is another: a run costs the same however many commits it answers for and each change costs its own, so a turn whose changes would cost more than the query's last run runs. `kyber.delta_path = off` turns the path off.

**A built result is held against a real one.** With the path on, a delivered state is expected to equal a result Postgres returned, which the stream's digest cannot say: it checks the client against the worker, not the worker against the truth. So each `kyber.delta_check_seconds` (300; 0 for never) after a query takes a change, its turn runs it read-only and compares rows by hash, with no change to its read set or result and nothing sent to any client. Its snapshot can show a commit not decoded yet, and then it rightly differs, so a difference says nothing until decoding passes the check's position: a commit that reached the query from before there is a reason, and the check comes again; with none, the result built is not the result. That is a bug, or a change no commit reports (an enum's value renamed): it is logged as a warning with the statement, counted as `delta_mismatches` in `kyber.server()`, and the query runs, which repairs every client.

`kyber.server()` counts `deltas` beside `reruns`, and says `delta_queries` (on the path now), `delta_breaks`, `delta_revalidations` (runs because an invalidation made a classification stale), `delta_checks` and `delta_mismatches`.

Measured on Postgres 18 on the machine below, at load averages of 65 to 185 from other work, so read these as ranges: 10,000 live queries of a statement each on one owner's or one row's result, pgbench updating at random, this build against the one before it, alternating. At 5,000 writes a second, worker CPU per write fell from 66 to 80 µs to 26 to 34 for ten-row lists, from 56 to 84 to 24 to 30 for a `LIMIT 3` window, and from 36 to 24 to 34 for single rows. At 25,000 writes a second the worker before it saturates and conflates: 3,700 to 15,000 reruns a second, commit to reflected at a median of 140 to 3,100 ms; with the path, deltas keep up at 10 to 19 µs per write, 40 to 150 ms at the median, what is left being the test's own client. Holding every query against a run each 5 seconds, 2,000 checks a second, costs about 0.05 of a core; at the default period that is 0.1% of one.

## Checking the stream

Inside the server, a client holds each result as the worker's edits built it, so a body it lost, saw twice or applied wrongly would leave it wrong, silently, until the next whole result. Two checks catch it. Every body of a subscription carries its delivery number, 1 for its first whole result and one more each time, and the client expects the next. Every result body also carries the result's digest as the worker holds it: the row count, the XOR of every row's 64-bit hash (FNV-1a over each value's length and UTF-8 bytes, NULL its own marker, the same in C and in TypeScript), and the hashes of the first and last rows. The client keeps the XOR as it applies the edits, hashing only the rows that come and go, and the first and last; the worker hashes each row as it writes it. A gap, a repeat or a digest that differs makes the client drop that subscription and subscribe again: the new whole result is delivered as a resync, its events those that turn what the client delivered last into it, and the live query counts it in `repairs`. What the digest does not see: rows exchanged between positions that are neither the first nor the last, with nothing else wrong, and alterations whose hashes cancel in the XOR, a chance of 2^-64 when nothing chooses them to.

In the client, there is nothing to check: the client reruns the query itself and holds every result whole, so no edit travels to be lost; a commit the stream misses is what the visibility rules below cover.

## Catching up

`live.sync()` resolves once the result reflects every transaction committed before the call, read or not, and `live.awaitTxId(txid)` once it reflects that transaction, after waiting for it to commit (and rejecting if it rolls back). The target is `kyber.position()`: the WAL inserted when it was called, flushed, so past the commit of every transaction visible then (a commit made with `synchronous_commit = off` is visible before its record is flushed). Inside the server, the worker publishes how far it has gotten: every commit before that position is decoded, and every query it reached has run again and written its results, but for queries still waiting on one. `kyber.next(…, until_lsn)` returns when the worker passes the target and ends with that position, every result before it among its rows. In the client, a keepalive the client asks for says how far the walsender has decoded, and the subscription then has no rerun left. A write the query never read resolves at once: nothing is waiting on it. Neon's `awaitTxId` resolves only when a batch names the transaction, so a write that changed nothing, or one the query never read, waits out its timeout.

The same visibility rules as below apply inside: a commit the worker decodes is skipped for a subscription whose snapshot already shows it, and a registration reports every recent commit its snapshot does not show.

## One run, from the client

In `client` mode, each run of a live query is one round trip from the client, its statements pipelined:

```text
kyber.watch(slot, sub, provisional); BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; snapshot + kyber.capture_begin(); the statement; kyber.capture_end(slot, sub); COMMIT
```

The snapshot is `pg_current_snapshot()`, taken by the transaction's first statement. A commit the stream reports is skipped when the snapshot already shows it (its xid is visible), and makes the query dirty again when it does not. So no commit is missed between two runs, and none counts twice.

The stream's order is not quite the snapshots' order: a backend writes its commit record before it leaves the proc array, so a commit can be in the stream and still not visible to a snapshot taken just after (for a network round trip under synchronous replication). Two rules cover it:
- the driver keeps every recent commit and checks each new read set against all of them, rerunning the query (after waiting for the commit to become visible) where its snapshot does not show one that reaches it;
- the plugin keeps the tables each recent commit wrote, and a captured read set carries its snapshot, so every recent commit the snapshot does not show that wrote a table the query depends on is reported to it the moment the read set arrives.

Inside the server, a run names only the commits its snapshot shows, and a query every one of whose commits its snapshot does not show yet waits, still dirty, without running, until one is visible: the commit's callback wakes the worker. Rerunning at once would only report the commit again, a full-speed loop for as long as a synchronous standby does not answer, and would name a commit the result does not show.

A read set reaches the walsender as a non-transactional logical decoding message, decoded at its place in the WAL. A transaction is replayed at its commit, so it is matched against every read set written before its commit record and none after. Values and row keys travel in each type's binary form (its send function), which no session setting changes. A date's text depends on `DateStyle`, a `timestamptz`'s on `TimeZone`. The provisional read set (every table the first time, then each table the last run read, whole) is written before the snapshot, and the captured one after the statement. A commit between the two meets the provisional set, so the window is covered. A table the new run read that the provisional set did not name triggers one more run.

## Why the observer's read set is enough

A commit changes a result only by making some scan return something else. The first such scan, in plan order, ran with the keys recorded, since every scan before it returned the same rows. So the commit must do one of three things:

- insert a row that satisfies the scan's terms;
- update a row into them, where the new row is in the change;
- update or delete a row the scan returned, whose replica identity key is in the change and in the read set.

A row in a range that no scan returned failed the scan's other conditions, so changing it alters nothing. A bitmap `AND` records only its first child, which always runs, and whose rows hold the `AND`'s. A nested loop's inner scan records one range per distinct key it was run with, so a write to a key it never probed reaches nothing. Under `REPLICA IDENTITY FULL` the old row is whole, and its terms are checked too. A table with no replica identity is watched whole, because a change to it says nothing of the old row. The observer turns parallel plans and index-only scans off for the run: workers' scans are invisible to it, and an index-only scan returns no row key.

DDL changes results without changing rows: a partition attached with rows in it, a column added with a default, a view replaced, a column retyped. The observer records every relation each plan depends on (`relationOids`: partitioned parents and views included). The plugin learns of DDL through the relation cache invalidations that decoding replays with the DDL's transaction, and reaches every query that depends on the relation. A term or key whose column changed type since the capture counts as a match rather than being compared.

## Matching at scale

The plugin keeps every registered read set in an index by relation, updated as each is registered and dropped. A read set keyed by row, whose every range has an equality on a column of `bool`, `int2`, `int4`, `int8`, `oid`, `date`, `timestamp`, `timestamptz` or `uuid` (`room = $1`, `owner_id = $1`), is also put in two indexes: by the value of that equality, and by each row key its scans returned. A change looks up its new row's values and its row key there, and checks only those read sets and the relation's others (whole-table scans, ranges without such an equality, `text` keys, `REPLICA IDENTITY FULL`) one by one. Each candidate is still checked whole, so a hash that collides costs a check, never a miss; a change the indexes cannot place (a column retyped since the capture, an unchanged TOASTed value, a key that cannot be made) is checked against every read set on the relation. These types' binary forms are equal exactly when their values are, and no session setting changes them, which is why `text` is not among them: its binary form follows the client's encoding.

Measured inside the server on Postgres 18 (`kybersql/bench/scale.ts`), N live queries on the rows of one owner each, 300 single-row updates:

| Live queries | Worker CPU per write | Commit to reflected, median (p99) | Subscribing them all |
| --- | --- | --- | --- |
| 100 | 0.2 ms | 0.5 ms (2.7 ms) | 0.2 s |
| 1,000 | 0.2 ms | 0.5 ms (1.3 ms) | 0.1 s |
| 10,000 | 0.8 ms | 0.8 ms (1.3 ms) | 1.0 s |

Before the index, the same 10,000 cost 6.7 ms of worker CPU per write and 5.2 s to subscribe: every change was checked against every read set on its table, and every registration rebuilt the index. Before the wakeup below, the median was 12 ms, most of it the worker's wait between looks at the WAL.

**The worker wakes at each commit.** Every backend loads the preloaded extension, and one that commits a transaction which wrote sets its database's worker's latch, once the commit is durable and visible. The worker reads the WAL at once, and a pass that did anything looks again at once, so its own commit is decoded and a client waiting for a position past it is answered without a wakeup. With nothing to do, it waits 100 ms; that covers an asynchronous commit, which the wakeup does not flush.

**DDL counts in its own transaction.** Decoding executes a transaction's invalidations as it replays the transaction, command by command, and then again after the commit callback, along with others (an `ANALYZE`'s statistics, which change no result). Only the first reach the queries that depend on the relation, at that transaction; the rest, counted, would reach them at whatever transaction came next, which made precision depend on when autovacuum ran.

## Refused, with the reason

A live query that reads something no commit can report ends with a `LiveError` naming it. That covers:

- the clock and other values that change with no write: `now()`, `CURRENT_TIMESTAMP`, `random()`, `nextval()`;
- system catalogs, unlogged and temporary tables, materialized views and foreign tables;
- writes: every run is read-only, inside the server as in the client, so Postgres itself refuses a write anywhere in the query, in a function's body or through `nextval()`, and nothing is written.

Sequences and sampled scans (`TABLESAMPLE`) are refused as well. Inside the server, a result with more rows than `kyber.max_result_rows` (10,000 by default) ends the live query too: the worker keeps every result in memory, and the setting, which only a superuser may change, bounds what one subscriber holds there.

The observer detects the clock wherever the executor plans it, an inlined SQL function's body included. It does not see a clock read inside a PL/pgSQL simple expression, which PL/pgSQL evaluates without the executor, nor a literal such as `'now'::timestamptz`, which is a constant by the time it is planned.

## Measured

On Postgres 18.6 on this Mac, one subscriber reading the rows of one owner out of 100, while 1,002 single-row updates ran to a 10,000-row table, 12 of them to that owner's rows (`kybersql/bench/bytes.ts`), bytes to the client:

| Row width | Table by table (`pgoutput`) | In the client | Inside the server |
| --- | --- | --- | --- |
| 40 bytes | 252,118 | 46,416 | 1,568 |
| 1,000 bytes | 1,212,141 | 46,439 | 11,170 |

The first column is what tracking without the extension received, through Postgres's own logical decoding of the table, measured on 2026-10-27 before that mode was removed: every commit reached the query, and every change crossed the network. In the client and inside the server 12 did. In the client, the bytes are the walsender's keepalives, about 46 per commit in the database, which it sends while the client's confirmed position trails a stream of writes. They do not grow with the rows. Inside the server the client gets only the changed rows, each with its edit.

From commit to event, on the same machine: about 1 to 2 ms in the client (it reruns as soon as the stream reports the commit) and under 1 ms inside the server at the median (the commit wakes the worker); from subscribing to the first result, 5 to 11 ms in every mode once its stream or worker runs.

## Tested

- `extension/test/`, pg_regress on Postgres 14, 17 and 18: what the observer records for each shape of query and each refusal (a bitmap `AND` that stops early, enum and array keys among them), and which commits the output plugin reports to which subscriptions. That includes a rollback, another role's read set (ignored), a date captured under another `DateStyle`, a column retyped under a watched query, a partition attached under one, and a commit its snapshot does not show reported for it at once.
- `kybersql/test/`, against a server, on Postgres 14, 17 and 18: the driver on postgres.js, SCRAM and MD5, the client's hardening (`hardening.test.ts`: connect and TLS deadlines, verify-full against an IP address, SCRAM's server proof, channel binding, a NUL in a startup parameter, BEGIN on the shared pool, COPY, `end()`, large values, FATAL errors, several hosts, the types a database creates), a live query refused in a database without the extension, `sync()` and `awaitTxId()` (an asynchronous commit among them), one rerun per shared query inside the server, a worker restart, and every live test in both modes (109 tests with the oracle), row-level security per subscriber among them. Those cover keyed and unkeyed events, writes that change nothing, rollbacks, reads inside a PL/pgSQL function, refusals, and an oracle that runs four writers at once and checks that every delivered batch's events rebuild its value and that the final value equals a fresh run. Counting the client's reruns, in a database of their own, they add precision on text and timestamptz ranges, a row moved out of its range, nested-loop probes, `REPLICA IDENTITY FULL`, and tables without a replica identity.
- `kybersql/test/delta.test.ts`, against a preloaded server: which statements take the delta path, and that each hazard gives what a run would: a row out of and into the filter and to another place in the order, a key changed, a transaction's changes as one state, TOAST, text under a query's settings, a permission revoked, DDL, a window's rows entering and leaving, the breaker, and a check that finds a difference. Each counts reruns and deltas, so that the path taken is part of what passes.
- `kybersql/test/oracle.test.ts`, the delta path's half: a dozen statements on the path under writers whose commits take one order, every delivered state held against that statement run on a table of the same shape filled with the rows as that order leaves them, so that a state passes only if Postgres itself returns it from the commits up to some point, and those points only move forward. Then writers with no order among them, each result ending as its statement's. `kybersql/bench/delta-soak.ts` is the same under sustained load, with the digest and the checks on.
- `kybersql/test/oracle.test.ts`, with `KYBER_ORACLE=<rounds>`: eight statements live at once (an index range, a date window, a join probed by a nested loop, `EXISTS`, an aggregate, an `ORDER BY … LIMIT` window, a PL/pgSQL function, a count) under four concurrent writers. The writers run transactions with savepoints, some rolled back, followed in every round by single writes, each checked alone, so that a missed change cannot hide behind a later commit. It passed 20 rounds on Postgres 18 and 10 each on 14 and 17, in both modes. A driver, or a worker, that drops one commit in two fails it.
- `examples/reylo/`: Reylo's `.sql` imports typed by the content mapper and run on `kybersql` as Standard Queries, once and live.

An independent review on 2026-10-27 found three crashes (a bitmap `AND` stopping early, enum, array and range keys, a column retyped under a watched query) and the two missed-change windows above. Each has a fix and a test.

## Not built yet

- **Browsers and serverless functions.** A gateway that holds WebSockets or SSE for browsers and subscribes for them (`as` each user), with grants that name a statement and `awaitTxId`. Inside the server a client needs only an ordinary connection, so the gateway is a thin process over `kybersql`; in the client, each driver process holds one temporary slot.
- **An inferred result key.** Reylo's engine could infer which columns identify a row of a result, so that `key` is typed and needs no function.
- **Coalescing and budgets under load.** Batching reruns of one statement across subscribers, conflation for slow readers, and a cap on result size.
