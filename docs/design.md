# How Kyber's live queries work

A live query is its statement's result, read again after every commit that can change it and compared with the last one. Every state it delivers is one Postgres returned: nothing is computed from change events, so any SQL Postgres runs can be live, with the exceptions refused below. Two halves decide when to read again: what the statement read (the read half) and what each commit wrote (the write half). Both are the `kyber` extension's, and a query reruns in one of two places; the driver picks inside the server where the extension is preloaded. Without the extension, a live query refuses to start and says what to install.

| | Inside the server (`server`) | In the client (`client`) |
| --- | --- | --- |
| Install | The extension in `shared_preload_libraries` (a restart), `wal_level = logical` before Postgres 19, then `CREATE EXTENSION kyber` | The extension's files, `CREATE EXTENSION kyber`, `kyber` in `output_plugin_libraries`; no restart |
| Read half | The observer: the index ranges each scan covered, as operator terms on any type, and the replica identity keys of the rows it returned; the whole table where a scan covered no range | The observer |
| Write half | One worker per database decodes the WAL on the database's one slot | A replication stream per client process, filtered inside the server |
| Who reruns | The worker, inside Postgres: one snapshot per batch, a subtransaction per subscription as its role | The client |
| What reaches the client | The edits of each result that changed | `H <xid> <lsn> <subscriptions>` per commit that reached a query, then each rerun's rows |
| The client needs | An ordinary connection | A replication connection and role |
| Runs on | Self-hosted Postgres 14 to 19, until a host ships the extension | Self-hosted Postgres 14 to 19, until a host ships the extension |

## What a live query delivers

`watch()` resolves once the first result is in: the live query's `initialData`, frozen, and its `data`, which every later delivery keeps current. A delivery is the events that bring the last result to the new one, computed by the driver from the two (the worker sends edits, which the driver applies to the rows it holds, then compares as the client does): for a list, `added`, `removed` and `changed` rows, each index counted as if the events before it in its batch had been applied, as Firestore counts them; for any other result, one `changed` with the value and the previous one. There is no event for the first result. A list's rows keep positions only if its order is total, so a Standard Query whose result is a list must say its ORDER BY is (`ordered: true`), and one that does not is refused, by its type and at its first result.

## Why the extension is required

The observer sees what Postgres executed: the scans inside row-level security policies and function bodies, the window an `ORDER BY … LIMIT` read, and the keys a nested loop probed at run time. A plan read before the query runs (`EXPLAIN`) or a statement's text sees none of those, so without the extension a live query could only be tracked table by table: every commit to a table it read reruns it, and every change to that table crosses the network ([Measured](#measured)). With the extension, a commit reaches only the queries whose ranges and rows it touched, and inside the server only the edits of a changed result leave Postgres.

## Inside the server

With `kyber` preloaded, the first `kyber.subscribe(channel, query, params, settings, as_role)` in a database starts a background worker for it. The worker holds the database's one logical slot and decodes the WAL itself, through the same output plugin the client streams use, so a commit reaches exactly the queries whose read sets it touches, and registrations take effect between the records it decodes rather than as WAL messages. Subscriptions to the same statement with the same parameters, role and settings share one query: one rerun, one result kept, and its edits written to each. A thousand clients on one chat room cost one rerun per message. The worker reruns the queries a commit reached inside the server:
- the oldest first, up to 1,000 queries or 50 ms of reruns at a time, each such batch in one `REPEATABLE READ` transaction sharing one snapshot; the rest wait, first in line, for the next batch, so that no snapshot holds vacuum back for long and no batch holds more than its own results;
- each in a subtransaction, as the query's role and with its settings (claims, `TimeZone`), so row-level security filters each as that subscriber's own query, and read-only, though the batch writes the outbox;
- each on a plan kept across reruns and shared by every query with the same statement, role, settings and parameter types; after a cache invalidation, a fresh parse first checks that it still infers those types, so each result is the one a fresh parse gives;
- each with the observer capturing what it read.

Each result is compared with the last by row content, a repeated row by its occurrence, through a hash table of the rows, so the comparison takes time linear in the rows. The edits (remove at, add at, move from to) go to each subscription through an unlogged outbox, which `kyber.next(channel, after, wait_ms, epoch)` reads, waiting on a condition variable until there is something. A subscription that joins a query running already gets its whole result from the query's next run, which it causes, so its first result is as new as the subscription. A rerun that changes nothing still names the commits it saw, in an empty edit. A subscriber may only subscribe as a role it could `SET ROLE` to. A client acknowledges what it has by its next `after`, and a channel whose client stops calling is dropped after 60 seconds. When such a client calls again (a paused process, a starved event loop), `kyber.next` says its lease had lapsed, and the client drops what the worker may still hold and subscribes each query again, rather than waiting on results that will never come. Leases and acknowledgements live in shared memory, so a waiting client holds no row lock and no transaction id. The worker keeps every query in its memory: when it restarts, its epoch changes (a timestamp, so a server restart, which starts shared memory over, gives a new one too), and clients subscribe again and read the outbox from its start; `sync()` waits for each subscription's new result. The worker reads every subscription in a batch of requests before any unsubscription, since a deletion returns rows in heap order: a live query opened and closed at once has both rows there. A minute after its last subscription, it ends and drops its slot ([The slot](#the-slot)).

Where the server has `output_plugin_libraries` (the minor releases of 2026 on), the worker lists `kyber` in it for its own session while it makes its decoding contexts, and puts the value back before it runs anything: the list limits what a user with the replication privilege may load, and an extension in `shared_preload_libraries` has already been trusted with more. So inside the server, the install is the preload and `CREATE EXTENSION`.

The worker decodes as of each commit it replays and reruns as of now, in one process, with one set of catalog caches. They agree except while a catalog change is committed and not yet decoded: a relation cached by a rerun with the column's new type would read a row decoded from before the change with the wrong layout (the old row's int read as a text's length, which crashed the server), and one cached by decoding would give a rerun the layout from before it, with nothing left to invalidate it. So from an invalidation until decoding has passed the WAL as it stood then, the worker empties its caches between decoding and rerunning, as the SQL functions that decode do at each end. Reruns replan for that long, and only then.

A commit that decoding fails on would meet any worker that resumed the slot, so a worker that fails to decode drops its slot, and its clients subscribe again on a new one. Under a burst of DDL at the moment a slot is made, Postgres itself occasionally cannot read a catalog row for the first commits decoded (`could not map filenumber`, `pg_attribute catalog is missing`), which ends the worker that way: the first result takes one more worker, and nothing is missed, since nothing had been decoded for a query yet.

The worker decodes and also writes (the outbox, and its requests), and creating a decoding context flags the process as one that decodes (`PROC_IN_LOGICAL_DECODING`), which leaves it out of every other backend's snapshot. A backend that read a row the worker was still writing would take it for one of an aborted transaction and mark it so, and the row would be lost, to the worker too. So the worker clears the flag once, and decodes without it, as the SQL functions that decode do: it holds no xid and no xmin while it decodes. The oracle found this: under concurrent writers, about one run in ten lost a batch of results.

## The slot

A database with no live queries costs nothing: no worker runs for it, no slot holds WAL or a `catalog_xmin`, and on Postgres 19 at `wal_level = replica` no slot keeps logical WAL on. While it has live queries, its slot outlives a restart. So there are three lifetimes.

- **While a query is live**, the worker holds a persistent slot and confirms what it decodes as it goes. A long rerun holds the position back, since one process does both: bound it with `max_slot_wal_keep_size`, which Kyber does not set. A logical slot also holds WAL back to the first change of the oldest transaction in progress, whoever wrote it.
- **The last subscription gone**, a minute later the worker drops its slot and ends. So does a worker with no subscriptions that is told to stop. The next `kyber.subscribe` makes a new slot, which waits for the transactions running then to end.
- **A worker with subscriptions that ends** (a restart, a crash, `pg_terminate_backend`) leaves the slot. Clients see the epoch change and subscribe again, which starts a worker that resumes the slot with no wait on the transactions running now. Whichever transaction ends first in the server once this can have happened looks at the slots: nothing runs in a process of its own, and nothing kept on disk starts a worker. A minute on, a slot no client has come back for is dropped, in that same way, by a transaction that ends. While none does, little WAL is written for the slot to hold.

A resumed slot starts from the position the last worker confirmed, so no decoding reports a commit before it, and that commit can still be invisible to a run's snapshot, for as long as a synchronous standby does not answer. So every transaction running when the slot resumed counts, once it has ended and if it committed, as reaching each query whose snapshot does not show it.

**Making a slot waits.** Every transaction holding an xid when it is made has to end, in any database, which only one left open makes long. The worker says it is running first, so `kyber.subscribe` returns, and it goes on waiting in the background for as long as a client keeps asking. `kyber.next` reports it at the end of a wait with nothing to read, `{"waiting": {"for": "transactions", "seconds": …, "blockers": [{"pid": …, "application_name": …, "xact_seconds": …}]}}`, and so does `kyber.server()`; the driver passes it to `onWaiting`, or emits a process warning without one. A wait no client has asked after for a lease (60 s) ends, and leaves nothing. What stops the worker making one altogether (`max_replication_slots` used up, `wal_level`) reaches the client as the live query's error. The first subscription in a transaction that has written is refused at once, since its slot would wait on that very transaction.

**Past `max_slot_wal_keep_size`**, Postgres sends the worker `SIGTERM` and invalidates the slot once it lets go. The worker ends as for any stop, clients see the epoch change, and the next worker drops the invalid slot and makes a new one: every live query reads again, as a resync.

**The name says whose it is:** `kyber_worker_<database oid>_<timeline>_<16 hex digits>`, the digits a hash of the data directory's device and inode and the machine's boot. A copy of a stopped cluster holds the same files and system identifier, and its slot would pin the copy's WAL and `catalog_xmin`, so a worker only ever looks for its own exact name; a slot under another name, in `kyber_worker_`, is another copy's or another timeline's. The first transaction to end in a copy drops those at once, without starting anything (connecting is one). An operator may also delete `pg_replslot/kyber_worker_*` from a copy before its first start. A stopped cluster's copy contains: such a slot and only if a live query was running when it stopped, and nothing else of Kyber's that runs or holds anything. A reboot looks like a copy, which costs a wait for a new slot; so does a promotion, a new timeline. `CREATE DATABASE … STRATEGY FILE_COPY` copies no slot, since a slot is not in the database's files.

**`DROP DATABASE`** works at once in every state. A logical slot that is active refuses it, even `WITH (FORCE)`, and an inactive one is dropped with the database, so a hook on the statement stops the worker first, keeps another from starting until the statement ends, and leaves the rest to Postgres. `CREATE DATABASE … TEMPLATE` does the same for a worker with no subscriptions, which would otherwise count as a session in its source.

**Postgres 19.** At `wal_level = replica`, the first logical slot switches logical WAL on with no restart, and the worker asks for that after making its slot (`EnsureLogicalDecodingEnabled()`, which `CreateInitDecodingContext` does not do, and nothing errors if it is skipped on a primary). Dropping the last slot switches it off, lazily, at the checkpointer's next look. So the idle exit is what ends the roughly 5% of extra WAL per update for a database with no live queries. Switching on waits for every process to absorb a barrier, which a backend blocked writing to a client that stopped reading does not do until the write ends; the caller sees `{"waiting": {"for": "logical_wal", "blockers": [those backends]}}` meanwhile, and the barrier can only be absorbed once they unblock or are ended.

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

**A large transaction is matched as it writes.** Decoding replays a transaction at its commit, in commit order, so a large one used to hold every commit behind it for as long as its replay took. Past `logical_decoding_work_mem` (64 MB by default) the plugin takes the transaction as a stream instead, as Postgres 14 and later offer any output plugin, in process too: its changes are matched while it writes, what they reached is kept by subtransaction, and nothing goes dirty until its commit, which only says which queries it reached. An abort forgets what the transaction reached, a subtransaction's abort its own. A read set registered while the transaction is open was never matched against the changes streamed before it, so it counts as reached at the commit where the transaction wrote a table it depends on, and its snapshot does not show the transaction: one rerun that may change nothing, rather than a miss. The replay also spilled 904 MB to disk, and the stream nothing.

Measured on Postgres 18.6 at a load of 70 to 80 on this Mac, alternating builds in the same window, three rounds each, one unrelated live query while a 2,000,000-row update ran to a table nothing watches:

| Commit to the unrelated query's edit | Replayed at commit | Streamed |
| --- | --- | --- |
| Before the update | 1 ms | 1 ms |
| While it wrote, median (worst) | 10 to 13 ms (3.3 to 4.1 s) | 3 to 9 ms (32 to 134 ms) |
| Right after its commit | 2.6 to 2.9 s | 1 to 6 ms |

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

- `extension/test/`, pg_regress on Postgres 14, 17, 18 and 19: what the observer records for each shape of query and each refusal (a bitmap `AND` that stops early, enum and array keys among them), and which commits the output plugin reports to which subscriptions. That includes a rollback, another role's read set (ignored), a date captured under another `DateStyle`, a column retyped under a watched query, a partition attached under one, and a commit its snapshot does not show reported for it at once.
- `kybersql/test/`, against a server, on Postgres 14, 17, 18 and 19: the driver on postgres.js, SCRAM and MD5, the client's hardening (`hardening.test.ts`: connect and TLS deadlines, verify-full against an IP address, SCRAM's server proof, channel binding, a NUL in a startup parameter, BEGIN on the shared pool, COPY, `end()`, large values, FATAL errors, several hosts, the types a database creates), a live query refused in a database without the extension, `sync()` and `awaitTxId()` (an asynchronous commit among them), one rerun per shared query inside the server, a worker restart, and every live test in both modes (109 tests with the oracle), row-level security per subscriber among them. Those cover keyed and unkeyed events, writes that change nothing, rollbacks, reads inside a PL/pgSQL function, refusals, and an oracle that runs four writers at once and checks that every delivered batch's events rebuild its value and that the final value equals a fresh run. Counting the client's reruns, in a database of their own, they add precision on text and timestamptz ranges, a row moved out of its range, nested-loop probes, `REPLICA IDENTITY FULL`, and tables without a replica identity.
- `kybersql/test/slot-server.test.ts`, on a server of its own at default settings but for the preload: a live query there; a first subscribe with a transaction open; a slot resumed with one open, and a commit behind its position; invalidation past `max_slot_wal_keep_size`; `DROP DATABASE` in each state; a server restart and a crash, with clients back and with none; a copy of the stopped cluster; a new timeline; and, on 19, `wal_level = replica`.
- `kybersql/test/oracle.test.ts`, with `KYBER_ORACLE=<rounds>`: eight statements live at once (an index range, a date window, a join probed by a nested loop, `EXISTS`, an aggregate, an `ORDER BY … LIMIT` window, a PL/pgSQL function, a count) under four concurrent writers. The writers run transactions with savepoints, some rolled back, followed in every round by single writes, each checked alone, so that a missed change cannot hide behind a later commit. It passed 20 rounds on Postgres 18 and 10 each on 14 and 17, in both modes. A driver, or a worker, that drops one commit in two fails it.
- `examples/reylo/`: Reylo's `.sql` imports typed by the content mapper and run on `kybersql` as Standard Queries, once and live.

An independent review on 2026-10-27 found three crashes (a bitmap `AND` stopping early, enum, array and range keys, a column retyped under a watched query) and the two missed-change windows above. Each has a fix and a test.

## Not built yet

- **Browsers and serverless functions.** A gateway that holds WebSockets or SSE for browsers and subscribes for them (`as` each user), with grants that name a statement and `awaitTxId`. Inside the server a client needs only an ordinary connection, so the gateway is a thin process over `kybersql`; in the client, each driver process holds one temporary slot.
- **An inferred result key.** Reylo's engine could infer which columns identify a row of a result, so that `key` is typed and needs no function.
- **Decoding in its own process.** A long rerun holds the slot's position back, since one process does both.
- **Coalescing and budgets under load.** Batching reruns of one statement across subscribers, conflation for slow readers, and a cap on result size.
