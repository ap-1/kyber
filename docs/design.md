# How Kyber's live queries work

A live query is its statement's result, read again after every commit that can change it and compared with the last one. Every state it delivers is one Postgres returned, or, on [the delta path](#the-delta-path), the one it would return, worked out from the commit by the statement's own WHERE, targets and ORDER BY and held against real runs. So any SQL Postgres runs can be live, with the exceptions refused below. Two halves decide when to read again: what the statement read (the read half) and what each commit wrote (the write half). Both are the `kyber` extension's, and it is a pure extension: installed and preloaded (`shared_preload_libraries`, a restart, then `CREATE EXTENSION kyber`), it works, and nothing runs outside Postgres but the driver, over an ordinary connection. A server without it refuses a live query, saying what to do.

- **Read half:** the observer records the index ranges each scan covered, as operator terms on any type, and the replica identity keys of the rows it returned; the whole table where a scan covered no range.
- **Write half:** one worker per database decodes the WAL on the database's one slot.
- **Who reruns:** the worker, inside Postgres: one snapshot per batch, a subtransaction per subscription as its role.
- **What reaches the client:** the edits of each result that changed.
- **Runs on:** self-hosted Postgres 14 to 18, until a host ships the extension; on a physical standby from 16 ([On a standby](#on-a-standby)).

## What a live query delivers

`watch()` resolves once the first result is in: the live query's `initialData`, frozen, and its `data`, which every later delivery keeps current. A delivery is the events that bring the last result to the new one, computed by the driver from the two (the worker sends edits, which the driver applies to the rows it holds, then compares): for a list, `added`, `removed` and `changed` rows, each index counted as if the events before it in its batch had been applied, as Firestore counts them; for any other result, one `changed` with the value and the previous one. There is no event for the first result. A list's rows keep positions only if its order is total, so a Standard Query whose result is a list must say its ORDER BY is (`ordered: true`), and one that does not is refused, by its type and at its first result.

## Why the extension is required

The observer sees what Postgres executed: the scans inside row-level security policies and function bodies, the rows a scan under an `ORDER BY … LIMIT` returned before it stopped, and the keys a nested loop probed at run time. It does not record where such a scan stopped: its range is its scan keys, and with none the whole table, so a write below a window reaches the query, which then finds nothing changed. A plan read before the query runs (`EXPLAIN`) or a statement's text sees none of those, so without the extension a live query could only be tracked table by table: every commit to a table it read reruns it, and every change to that table crosses the network ([Measured](#measured)). With the extension, a commit reaches only the queries whose ranges and rows it touched, and only the edits of a changed result leave Postgres.

## Inside the server

With `kyber` preloaded, the first `kyber.subscribe(channel, query, params, settings, as_role)` in a database starts a background worker for it. The worker holds the database's one logical slot and decodes the WAL itself, through kyber's output plugin in its own process, so a commit reaches exactly the queries whose read sets it touches, and registrations take effect between the records it decodes. Subscriptions to the same statement with the same parameters, role and settings share one query: one rerun, one result's hashes kept, and its edits written to each. A thousand clients on one chat room cost one rerun per message. The worker reruns the queries a commit reached inside the server:
- the cheap ones first, then those that have not run yet, then the expensive (10 ms or more) each alone in its own batch, every queue oldest first; up to 1,000 queries or 50 ms of reruns at a time, each such batch in one `REPEATABLE READ` transaction sharing one snapshot; the rest wait for the next batch, so that no snapshot holds vacuum back for long and no batch holds more than its own results;
- each in a subtransaction, as the query's role and with its settings (claims, `TimeZone`), so row-level security filters each as that subscriber's own query, and read-only;
- each on a plan kept across reruns and shared by every query with the same statement, role, settings and parameter types; after a cache invalidation, a fresh parse first checks that it still infers those types, so each result is the one a fresh parse gives;
- each with the observer capturing what it read.

Each result is compared with the last by row content, a repeated row by its occurrence, through a hash table of the rows, so the comparison takes time linear in the rows. The worker keeps no row's text between runs, only a hash per row: the clients hold the rows, and an edit needs only positions and the new run's rows. So that a changed row cannot read as unchanged, by accident or by a row's author, that hash is SipHash-2-4 with 128 bits of output under a key each worker draws at random and never shows, not the digest's FNV-1a, whose collisions anyone can compute. It costs about 25 ns plus 0.67 ns a byte, measured on an M1 Max: 80 ns for a 100-byte row, about what the digest's FNV-1a costs on such a row. The edits (remove at, add at, move from to) go to each subscription through a queue in shared memory ([Delivery](#delivery)), which `kyber.next(channel, after, wait_ms, epoch)` reads, waiting on a condition variable until there is something. A subscription that joins a query running already gets its whole result from the query's next run, which it causes, so its first result is as new as the subscription. A rerun that changes nothing still names the commits it saw, in an empty edit. A subscriber may only subscribe as a role it could `SET ROLE` to. A client acknowledges what it has by its next `after`, and a channel whose client stops calling is dropped after 60 seconds. When such a client calls again (a paused process, a starved event loop), `kyber.next` says its lease had lapsed, and the client drops what the worker may still hold and subscribes each query again, rather than waiting on results that will never come. Leases and acknowledgements live in shared memory, so a waiting client holds no row lock and no transaction id. The worker keeps every query in its memory: when it restarts, its epoch changes (a timestamp, so a server restart, which starts shared memory over, gives a new one too), and clients subscribe again and read from the beginning; `sync()` waits for each subscription's new result. A minute after its last subscription (on a primary), it ends, and its slot with it: an active logical slot keeps a database from being dropped, even `WITH (FORCE)`.

Creating a decoding context flags the process as one that decodes (`PROC_IN_LOGICAL_DECODING`), which leaves it out of the horizons vacuum goes by, so a rerun's snapshot would not hold back the rows it reads. So the worker clears the flag once, and decodes without it, as the SQL functions that decode do: it holds no xmin while it decodes.

## What one live query can do to the others

The worker reruns one query at a time, inside the customer's Postgres, and it is one session shared by every subscriber in the database. So a rerun is held to limits only a superuser can change, by `ALTER SYSTEM` and a reload, or by `ALTER DATABASE … SET` for its next worker:

| Setting | Default | What it does |
| --- | --- | --- |
| `kyber.rerun_timeout` | 1 s, 0 for none | A rerun that passes it ends its live query with an error naming the setting. A lower `statement_timeout` in the subscriber's settings applies too; none lifts it. |
| `kyber.rerun_lock_timeout` | 50 ms, 0 for none | The longest a rerun waits for a lock. A rerun that waits this long is no failure: the query stays dirty, tries again 200 ms later, and its subscribers see nothing until it runs. |
| `kyber.rerun_max_share` | 10 %, 100 for none | The most of the worker's time one query's reruns may take: at 10, a rerun of 100 ms runs again no sooner than 900 ms later, however many commits reached it. |

The timeout is Postgres's own, armed around each rerun after the subscriber's settings. A cancel (`pg_cancel_backend` on the worker) ends the rerun running, as the timeout does, and does nothing when none runs: outside a rerun the worker holds cancels off, since an error there would end it. `pg_stat_activity` shows the statement it is running, with no parameters, to those who may read another role's queries, and `idle` between batches. Commits that reach a query during its rerun make it dirty once.

**A migration.** While an `ALTER TABLE` waits for its lock, every new query on the table queues behind it. Measured on Postgres 18 with the migration behind a long transaction: a rerun queued there does not delay the migration, which ran about 1 ms after the transaction ended at every lock timeout, 0 included, since it is first in the queue. What a queued rerun stops is the worker: with no lock timeout, a live query on another table got no edit for as long as the migration waited; at 50 ms its median stayed at 0.6 ms. The first rerun to meet the timeout makes the next 5 seconds' reruns look first (each kept plan's tables, by a conditional lock, which fails while a migration is queued), so 2,000 queries on the blocked table cost no wait each. 1 to 1,000 ms all keep the other table's median under a millisecond and bound its worst wait by about the value; 50 ms lets an ordinary brief lock pass without a retry.

**What a rerun leaves behind.** Every run's subtransaction rolls back, which undoes the settings it changed (`set_config(…, false)`, `search_path` among them), its cursors, its transaction's advisory locks and its `NOTIFY`s. `LISTEN` is refused in a background worker, a write by the read-only run, and `SET ROLE` and `SET SESSION AUTHORIZATION` by Postgres, which refuses both under a changed user id. What a rollback leaves is reset after each run: session advisory locks (`LockReleaseSession`), prepared statements, and `random()`'s seed. `session_user` and `is_superuser` read the query's role, not the worker's superuser. dblink is refused where it is called: its connection would outlive the rollback, and the next subscriber's `dblink('name', …)` would run as whoever logged it in. A function that takes the process's replication slot, which a role with `REPLICATION` can, would crash the server: the worker ends cleanly instead, and the next worker refuses that query.

What cannot be reset: a custom setting any rerun has named stays defined, empty, for the worker's life, so `current_setting('app.user', true)` reads `''` rather than NULL once another subscriber has set it, as on a pooled connection (`nullif(…, '')` reads both alike). The value does not cross. State an extension keeps per process is out of reach: `plpython`'s `GD`, `plperl`'s `%_SHARED`, which is per role, not per identity under one role, and any other library's.

**What the timer cannot reach.** A timeout takes effect where Postgres checks for interrupts. The planner's CTE inlining does not check: 1,000 chained CTEs take minutes and gigabytes, and 30 that each read the last one twice take far longer, and nothing but SIGKILL, which restarts the server, ends it. So a rerun's planner gets such CTEs materialized, past 100 of them or 100 copies, which changes no result. The other shapes measured (nested subqueries, `UNION ALL`, sublinks, joins, long `OR`s and `IN` lists) each reached a 300 ms timeout within about 100 ms of it. A statement of 30,000 CTEs, a megabyte of text, spends about 17 s without a check. A query that has passed its limit by 10 s or by as much again, whichever is more, whether it caught the error (`EXCEPTION WHEN query_canceled`) or never saw it, ends the worker, cleanly, and the next worker refuses it. Every client subscribes again.

**What is left.** With one serial worker, a query just under the timeout delays every other query by that long when it runs. Measured with queries of 700 ms under constant writes, beside a cheap one: its median stays at 1 ms with one of them and with five, and from ten on, when they fill the worker's time between them, it is 600 ms; its worst wait is about 1.4 s with twenty, two of their runs, not their sum. `kyber.rerun_timeout` is that bound, and a host that wants a tighter one lowers it. `sync()` waits for every dirty query, so a query put off by its share or a lock holds up `sync()` on the others until it runs.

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

**It runs instead wherever it cannot be sure.** Each of these makes the query's next turn a run: DDL or a `TRUNCATE` on the table; a subscription that needs a whole result; an unchanged TOASTed value the query reads, which is not in the change; a tuple of another shape than the classification's; an evaluation that fails, whose error the run then gives or does not; a result past `kyber.max_result_rows`; more than 64 changes held for one query, or 64 MB for all. A permission revoked is one of them: a `GRANT` or `REVOKE` on the table reaches it as DDL, and one through a role's membership moves the worker's count of invalidations, so the next change finds the classification stale and the run fails as it should. The cost breaker is another: a run costs the same however many commits it answers for and each change costs its own, so a turn whose changes would cost more than the query's last run runs. A catalog change or a reload, which sweep every query, are others. A standby stays on runs: its runs have no subtransaction to work a change out in. `kyber.delta_path = off` turns the path off.

A change applies with no lock on the table, so a query on the path keeps up while a migration waits for its lock, where a run waits for it (`kyber.rerun_lock_timeout`). Each row a run returns is seeded for the path as it arrives, from the plan the run uses, so that no result's tuples outlive the run.

**A built result is held against a real one.** With the path on, a delivered state is expected to equal a result Postgres returned, which the stream's digest cannot say: it checks the client against the worker, not the worker against the truth. So each `kyber.delta_check_seconds` (300; 0 for never) after a query takes a change, its turn runs it read-only and compares rows by hash, with no change to its read set or result and nothing sent to any client. Its snapshot can show a commit not decoded yet, and then it rightly differs, so a difference says nothing until decoding passes the check's position: a commit that reached the query from before there is a reason, and the check comes again; with none, the result built is not the result. That is a bug, or a change neither a commit nor the catalog's sweep reports (time zone or collation rules upgraded under a running server): it is logged as a warning with the statement, counted as `delta_mismatches` in `kyber.server()`, and the query runs, which repairs every client. A catalog change that reaches the statement (an enum's label renamed, a function replaced) sends every query to a run first, as it does any query. A build with `-DKYBER_FAULTS`, for the tests alone, plants such a bug (`kyber.delta_faults`), which a release build does not have.

`kyber.server()` counts `deltas` beside `reruns`, and says `delta_queries` (on the path now), `delta_breaks`, `delta_revalidations` (runs because an invalidation made a classification stale), `delta_checks` and `delta_mismatches`.

Measured on Postgres 18 on the machine below, at load averages of 65 to 185 from other work, so read these as ranges: 10,000 live queries of a statement each on one owner's or one row's result, pgbench updating at random, this build against the one before it, alternating. At 5,000 writes a second, worker CPU per write fell from 66 to 80 µs to 26 to 34 for ten-row lists, from 56 to 84 to 24 to 30 for a `LIMIT 3` window, and from 36 to 24 to 34 for single rows. At 25,000 writes a second the worker before it saturates and conflates: 3,700 to 15,000 reruns a second, commit to reflected at a median of 140 to 3,100 ms; with the path, deltas keep up at 10 to 19 µs per write, 40 to 150 ms at the median, what is left being the test's own client. Holding every query against a run each 5 seconds, 2,000 checks a second, costs about 0.05 of a core; at the default period that is 0.1% of one.

## Delivery

Results and requests travel through shared memory, never a table (`extension/src/delivery.c`), so delivering them writes no WAL, leaves nothing for vacuum, and needs no server that can write: a rerun's batch holds no transaction id. A body is readable as soon as it is queued, and the client's wakeups go out every 2 ms and at the end of a batch. A client's acknowledgement frees what it acknowledged at once.

| | |
| --- | --- |
| What holds it | One dynamic shared memory area for the server, made at its first subscription and growing on use. A server that preloads kyber and runs no live query reserves a few hundred bytes more at startup than it would otherwise, and maps nothing |
| The limit | `kyber.delivery_memory`, 64 MB by default (`SIGHUP`): what bodies may hold in the area, over every database. The area maps at most twice that, since it grows by doubling and a large body needs one piece. A channel, one client process's, may hold a quarter of the limit |
| A channel past its share | Evicted, as a channel silent for a lease is: its bodies are freed, its subscriptions dropped, and its next `kyber.next` says `{"expired":true}`, once, so the client subscribes again and gets each result whole, as a resync. No other channel notices |
| A first result | Waits for room rather than evicting anyone, and does not hold back the position others wait for. A client subscribing to more than a channel holds gets its results as fast as it reads them |
| A result larger than a channel's share | Arrives alone, when its channel has nothing else queued; with `kyber.max_result_bytes` at its 8 MB default, no result is that large |
| A result larger than the area | Refused: the live query ends with the sizes in its `LiveError` |
| The area is full | Any body but a first result evicts the channel holding the most. A full shared memory device (Docker's `/dev/shm` is 64 MB unless told otherwise) counts as a full area |
| `kyber.server()` | `undelivered_bytes` and `evictions`, for watching it |

A body's text is stored once for every subscription it goes to with the same delivery number, so a large result going to many new subscribers of one query costs one copy, though it counts in full against each channel's share.

A channel belongs to the database and role that called it, so a role reads and acknowledges only its own, and another role's use of the same number is another channel.

A request (`kyber.subscribe`, `kyber.unsubscribe`) follows its transaction: it gets its shared memory before the commit, where a lack of room can still abort the transaction with the reason, and reaches the worker after the commit, so a first result shows what its transaction wrote. A savepoint rolled back takes its requests with it. A request carries the worker's epoch: another worker knows nothing of the client's channel, and the client learns the new epoch first. A transaction holding a request cannot be prepared.

## On a standby

Reruns only read and delivery writes nothing, so from Postgres 16, which can decode WAL during recovery, the worker runs on a physical standby, and live queries cost the primary nothing but WAL it writes anyway. It is an option for topologies that have one, never a requirement. A logical replica is not one of them.

| | Primary | Standby |
| --- | --- | --- |
| Files | Installed: `CREATE EXTENSION kyber` runs here, and its catalogs replicate. Its validator loads the library into that session, which does nothing beyond defining the settings | Installed |
| Settings | `wal_level = logical`, on Postgres 19 or `effective_wal_level` logical through a logical slot. Preload not needed: `kyber.subscribe` here says `live queries inside the server need kyber preloaded` and hints at `shared_preload_libraries`. Preloaded, `kyber.worker = off` keeps the worker off, and it says `live queries are turned off on this server (kyber.worker = off)` | `shared_preload_libraries = 'kyber'`, `output_plugin_libraries` naming `kyber`, `wal_level = logical`, `hot_standby_feedback = on`, and a physical slot from the primary |
| Who talks to it | Everything else, and `sync()`'s position | `new Postgres(url, { live: liveUrl })`: `kyber.subscribe`, `kyber.unsubscribe`, `kyber.next` |

What differs from a primary:

- **Waking.** No backend commits on a standby, so the worker waits on the condition variable replay wakes a logical walsender with (`max_wal_senders` above 0), and reads only what was replayed, so a commit it decodes is visible.
- **Snapshots.** A standby's snapshot keeps the xids in progress with its subtransactions', and each run's record of what it did not show reads them from there.
- **Runs.** A recovery conflict that meets a subtransaction ends the process, so each run has a transaction and a snapshot of its own rather than sharing one batch's. A conflict that cancels a run (one holding a snapshot past `max_standby_streaming_delay`) is a retry: the query stays dirty, nothing is delivered, and `conflicts` in `kyber.server()` counts it. A query that raises the same SQLSTATE itself fails as usual: a conflict is told apart by where the error was raised.
- **Catching up.** `sync()` and `awaitTxId()` take `kyber.position()` and the transaction's status from the primary, then `kyber.next(…, until_lsn)` waits for the standby's worker to pass that position. A standby that falls behind makes them wait, and time out, with the result still one Postgres returned, an older one.
- **The slot.** It starts at the standby's last restartpoint, and is ready at the next record of running transactions after it. After a clean restart of a quiet primary there may be none, and only the primary can log one, with `pg_log_standby_snapshot()`, which is for superusers. So the extension has `kyber.log_standby_snapshot()`, for any role, and the driver calls it on its primary connection until the worker first answers. Without the driver, `kyber.subscribe` says after 30 seconds what it waits for. For this reason a worker on a standby does not end when idle.
- **Losing the slot.** Vacuum on the primary can remove catalog rows the slot still needs, which `hot_standby_feedback` prevents, and recovery must then invalidate the slot, blocking replay until its holder lets go. The worker checks for that on every pass and ends, and clients subscribe again, as after any restart.
- **Promotion** is a restart too: the worker ends, clients subscribe again, and the next worker is a primary's.
- **Before Postgres 16**, `kyber.subscribe` on a standby says `live queries on a standby need Postgres 16 or later`.

What it costs the primary and the standby's disk: with `hot_standby_feedback`, a slow rerun's snapshot holds vacuum back on the primary for as long as it runs, as any long query on the standby would. The worker's slot keeps the WAL it has not decoded on the standby's disk, so a worker far behind fills that disk rather than the primary's; `max_slot_wal_keep_size` on the standby bounds it, at the price of the slot, and clients subscribing again.

## What the worker holds

The worker is one process per database, and a worker the OOM killer takes restarts the whole server, so its memory has a limit of its own. Between runs it holds, for each live query, a hash per row (16 bytes), its read set, and its statement and parameters, and for one on [the delta path](#the-delta-path) each row's key, sort values and digest hash too; for each statement a kept plan, with the delta path's classification of it; and for itself the catalog caches and the decoding state. `kyber.max_worker_memory` (64 MB by default, 0 for no limit) bounds the sum, per database's worker. `kyber.server()` shows it: `memory` is what the worker's memory contexts hold, the allocator's free space in their blocks included, and `max_memory` the limit, both in bytes. The setting takes an absolute size, for an operator who writes it into `postgresql.conf` as a share of the box's memory when it is provisioned or resized: a reload reaches a running worker, with no restart. Only a superuser may change it; `ALTER DATABASE … SET` overrides the file for one database, and takes effect when its worker next starts.

Past the limit a new subscription is refused without running, with the reason. What a query will cost is only known once it has run, so a query that grows past the limit, at its first run or any later one, is told the same way and ends, and what it held goes with it: the others never notice. A query whose result and read set do not grow runs on. A setting lowered below what the worker holds behaves the same: nothing is dropped for it, new subscriptions are refused and a query that grows is told, until what closes brings the worker under it. Both errors name the setting, with SQLSTATE 53400.

A query's own memory is counted at each run; everything else by a walk of every memory context, once a second and whenever the queries have grown by a thirty-second of the limit. It costs 1.3 ms at 20,000 queries and lands within about 1% of the limit under a burst of subscriptions. Two things are outside the limit, each bounded by its own setting: the decoding of a transaction (`logical_decoding_work_mem`, shown as `decoding`), since a large transaction no query read must not end a query that grows; and one run in progress, which holds its rows' text, up to `kyber.max_result_bytes`, and the bodies it writes, at most about four times that. A batch holds one run's text at a time.

Measured on Postgres 18.6 on an M1 Max, `select id, pad from d where owner = $1 order by id` over rows of about 100 bytes (`10,000` reads `id > $1`, whose read set has no index entries), bytes per live query from the worker's contexts, with the count the default limit holds:

| Rows in each result | Before (text kept) | Now | Live queries in 64 MB |
| --- | --- | --- | --- |
| 1 | 7.0 KB | 7.0 KB | 9,400 |
| 20 | 16.2 KB | 13.2 KB | 5,100 |
| 100 | 44.4 KB | 28.6 KB | 2,400 |
| 10,000 | 1,888 KB | 515 KB | 125 |

What is left per row is mostly the read set's: about 32 bytes per row key, and about 270 bytes more per row where the keys are indexed, against 16 for the hash. A worker's RSS is about 1.5 times what the budget counts, before the shared buffers it has touched, which RSS also shows.

The limit is per worker, so per database: three databases with live queries can hold three times it. Set it from the box's memory, at about 6%: 64 MB at 1 GB of RAM, the default, where a worker at the limit has an RSS of 95 to 140 MB, a tenth of the machine; 256 MB at 4 GB, about 20,000 live queries of 20 rows by the figures above; 2 GB at 32 GB, about 160,000, past what one worker's core reruns if many change at once.

## Checking the stream

A client holds each result as the worker's edits built it, so a body it lost, saw twice or applied wrongly would leave it wrong, silently, until the next whole result. Two checks catch it. Every body of a subscription carries its delivery number, 1 for its first whole result and one more each time, and the client expects the next. Every result body also carries the result's digest as the worker holds it: the row count, the XOR of every row's 64-bit hash (FNV-1a over each value's length and UTF-8 bytes, NULL its own marker, the same in C and in TypeScript), and the hashes of the first and last rows. The client keeps the XOR as it applies the edits, hashing only the rows that come and go, and the first and last; the worker hashes each row as it writes it. A gap, a repeat or a digest that differs makes the client drop that subscription and subscribe again: the new whole result is delivered as a resync, its events those that turn what the client delivered last into it, and the live query counts it in `repairs`. What the digest does not see: rows exchanged between positions that are neither the first nor the last, with nothing else wrong, and alterations whose hashes cancel in the XOR, a chance of 2^-64 when nothing chooses them to. It checks the delivery end to end and decides nothing: which rows changed is the worker's keyed hash's decision, and a pair of rows crafted to collide under FNV-1a is delivered as the change it is.

## Catching up

`live.sync()` resolves once the result reflects every transaction committed before the call, read or not, and `live.awaitTxId(txid)` once it reflects that transaction, after waiting for it to commit (and rejecting if it rolls back). The target is `kyber.position()`: the WAL inserted when it was called, flushed, so past the commit of every transaction visible then (a commit made with `synchronous_commit = off` is visible before its record is flushed). The worker publishes how far it has gotten: every commit before that position is decoded, and every query it reached has run again and written its results, but for queries still waiting on one. `kyber.next(…, until_lsn)` returns when the worker passes the target and ends with that position, every result before it among its rows. A write the query never read resolves at once: nothing is waiting on it. Neon's `awaitTxId` resolves only when a batch names the transaction, so a write that changed nothing, or one the query never read, waits out its timeout.

The visibility rules below apply: a commit the worker decodes is skipped for a subscription whose snapshot already shows it, and a registration reports every recent commit its snapshot does not show.

## Commits and snapshots

Each run has a snapshot, shared by its batch, and each commit the worker decodes either is shown by a query's last snapshot, and skipped, or reaches it, and makes it dirty. So no commit is missed between two runs, and none counts twice.

The WAL's order is not quite the snapshots' order: a backend writes its commit record before it leaves the proc array, so a commit can be decoded and still not be visible to a snapshot taken just after (for a network round trip under synchronous replication). Two rules cover it:
- the plugin keeps the tables each recent commit wrote, and a read set carries its snapshot, so every recent commit the snapshot does not show that wrote a table the query depends on is reported to it the moment the read set is registered;
- a run names only the commits its snapshot shows, and a query every one of whose commits its snapshot does not show yet waits, still dirty, without running, until one is visible: the commit's callback wakes the worker. Rerunning at once would only report the commit again, a full-speed loop for as long as a synchronous standby does not answer, and would name a commit the result does not show.

A transaction is replayed at its commit, so it is matched against every read set registered before its commit is decoded. No logical decoding message reaches the plugin: any role can write one with any prefix (`pg_logical_emit_message` is open to `PUBLIC`), and the plugin has no callback for them, so one forged with Kyber's prefix, naming a live query, changes nothing. A read set says what the worker's own capture wrote, and is held to it all the same: its lengths are checked against what is left, a term calls only a C function, not volatile, that takes the column and the value, and a domain's value is read as its base type, so reading it runs no check, which in the worker would be any role's function run as a superuser. Any other term counts as a match. Values and row keys are held in each type's binary form (its send function), which no session setting changes. A date's text depends on `DateStyle`, a `timestamptz`'s on `TimeZone`. A query's read set is the one its last run captured, its first run's registered with the first result, so a commit between its snapshot and the registration is what the first rule above reports.

## Why the observer's read set is enough

A commit changes a result only by making some scan return something else. The first such scan, in plan order, ran with the keys recorded, since every scan before it returned the same rows. So the commit must do one of three things:

- insert a row that satisfies the scan's terms;
- update a row into them, where the new row is in the change;
- update or delete a row the scan returned, whose replica identity key is in the change and in the read set.

A row in a range that no scan returned failed the scan's other conditions, so changing it alters nothing. A bitmap `AND` records only its first child, which always runs, and whose rows hold the `AND`'s. A nested loop's inner scan records one range per distinct key it was run with, so a write to a key it never probed reaches nothing. Under `REPLICA IDENTITY FULL` the old row is whole, and its terms are checked too. A table with no replica identity is watched whole, because a change to it says nothing of the old row. The observer turns parallel plans and index-only scans off for the run: workers' scans are invisible to it, and an index-only scan returns no row key.

DDL changes results without changing rows: a partition attached with rows in it, a column added with a default, a view replaced, a column retyped. The observer records every relation each plan depends on (`relationOids`: partitioned parents and views included). The plugin learns of DDL through the relation cache invalidations that decoding replays with the DDL's transaction, and reaches every query that depends on the relation. A term or key whose column changed type since the capture counts as a match rather than being compared.

Some catalogs change results with no relation's invalidation to say so: a function's body, a role's memberships and attributes, a schema's grants, an operator or cast a fresh parse would choose, an enum's labels, a text search configuration. No read set can say which of these a query reached, since a PL/pgSQL body calls functions no plan names, so a message on one of them makes every query run again, on new plans: the plan cache knows only the functions a plan names, nothing of an immutable function folded into it, and, on Postgres 18.6 and earlier, nothing of a role's `BYPASSRLS`. A role changing also ends a subscription whose subscriber could no longer subscribe as the query's role.

These are read from the queue of invalidation messages, on each pass of the worker, not from decoding. A backend sends them after its commit is visible and before it reports the commit, so a run after one shows the change; a commit record can come before visibility, and a role changed from another database is not in this database's decoding at all. An idle worker looks every 100 ms. Decoding can pass a commit before its message is sent, so the position alone does not cover `sync()`: a client asking `kyber.next` for a position takes a number, and is answered only once the worker has read the queue after that number and rerun every query that sweep queued. By then its message is in the queue, since the client saw the commit first. Catalogs that other sessions write all the time are compared instead of swept on: `pg_type` and `pg_class` messages count only for a domain a plan coerces to or a parameter has, and a relation's name in a schema before its own on the search path, so `CREATE TEMP TABLE` costs nothing.

Measured with 10,000 live queries on Postgres 18 (each kind of DDL for 8 s, alternating with a build without this, load 40 to 53): temporary tables at 50 a second, tables created and dropped, and an `ANALYZE` of a table that had not changed rerun nothing and cost under 0.1 s of worker CPU, but for one sweep the first time a connection slot makes its temporary schema, so at most one per `max_connections` over a database's life. A sweep costs about 0.09 s: an unrelated function replaced once a second takes 6 to 8 percent of a core, and ten times a second 45 percent. Queries already waiting are not queued twice, so a transaction of function changes is one sweep and a burst of them never queues more than the queries there are.

A reloaded `postgresql.conf` reruns every query too: the worker reads it at a reload, for its own settings, and a rerun after one reads the new values of any other (`search_path`, a default the subscriber did not set). What this does not track: `ALTER ROLE … SET` and `ALTER DATABASE … SET`, which the worker reads only when it starts, so a first run and a rerun agree until it restarts; and a new table taking a name on the search path that a function's body resolved, a plan PL/pgSQL keeps.

## Matching at scale

The plugin keeps every registered read set in an index by relation, updated as each is registered and dropped. A read set keyed by row, each of whose ranges has an equality on a column whose equality is equality of bytes (`room = $1`, `tenant = 1 and owner = $1`), is also put in two indexes: by the values of all those equalities together, and by each row key its scans returned. A change looks up its new row's values and its row key there, and checks only those read sets and the relation's others (whole-table scans, ranges without such an equality, `REPLICA IDENTITY FULL`) one by one. Each candidate is still checked whole by its own operators, so a hash that collides costs a check, never a miss; a change the indexes cannot place (a column retyped since the capture, an unchanged TOASTed value, a key that cannot be made) is checked against every read set on the relation.

A value taken for a non-match would be a missed update, so the index takes a type only where equal values have equal bytes:

| Column | Indexed | Why |
| --- | --- | --- |
| `bool`, `int2`, `int4`, `int8`, `oid`, `date`, `timestamp`, `timestamptz`, `uuid` | Yes | One representation per value |
| `text`, `varchar`, under a deterministic collation | Yes | Their equality compares bytes; a compressed or TOASTed value is hashed as its bytes |
| `bytea` | Yes | Its equality compares bytes |
| `text`, `varchar`, under a nondeterministic collation | No | `'a' = 'A'` |
| `citext` | No | `'a' = 'A'`, and no built-in type promises anything of an extension's |
| `char(n)`, `bpchar` | No | `'a' = 'a  '` |
| `numeric` | No | `1.0 = 1.00` |
| `interval`, `float4`, `float8` | No | `'1 day' = '24 hours'`, `0 = -0` |
| A domain, an enum, `name`, and any other type | No | Not checked; they stay on the scan list |

A term dropped from the hash only makes a bucket larger, so a range with one equality on such a type and one on an indexed type is placed by the second. `= ANY` is not an equality here. Text terms are in the server's encoding: the worker sets `client_encoding` to it, and the observer writes values in it whatever a function's `SET` clause says.

Measured on Postgres 18 (`kybersql/bench/scale.ts`), N live queries on the rows of one owner each, 300 single-row updates:

| Live queries | Worker CPU per write | Commit to reflected, median (p99) | Subscribing them all |
| --- | --- | --- | --- |
| 100 | 0.2 ms | 0.5 ms (2.7 ms) | 0.2 s |
| 1,000 | 0.2 ms | 0.5 ms (1.3 ms) | 0.1 s |
| 10,000 | 0.8 ms | 0.8 ms (1.3 ms) | 1.0 s |

Worker CPU per write that reaches none of 10,000 live queries, on Postgres 18, a build before these keys and one with them alternating, 4 rounds of 10 s at 100 writes a second, load 38 to 117 (`kyber.server()`'s `checks` counts the read sets checked, which is exact where CPU is noisy):

| Read set | Before | With every equality hashed, and text |
| --- | --- | --- |
| `owner = $1`, `int4` | 0.040 to 0.042 ms | 0.040 to 0.043 ms |
| `owner = $1`, `text` | 3.0 to 3.9 ms | 0.040 to 0.051 ms |
| `owner = $1`, `varchar` | 2.6 to 3.6 ms | 0.042 to 0.051 ms |
| `tenant = 1 and owner = $1`, `int4`, index on both, one tenant | 5.0 to 5.5 ms | 0.039 to 0.051 ms |
| `tenant = 1 and owner = $1`, `text` owner, one tenant | 5.8 to 6.7 ms | 0.041 to 0.050 ms |

Precision follows the plan, so a plan change can move a query from row-level to table-level with no sign in its result. A query that loses it is never refused, but `kyber.server()` says so: `coarse` counts the queries whose last run read a table whole, and `coarse_queries` names the commonest statements, with their tables and how many queries run each, the first 200 bytes of each, as many as fit in 2 kB. The report is made again at most once a second.

Three of the twenty rounds with the new build read 0.16 to 0.18 ms: a table's `ANALYZE` that changes its statistics runs every query on it again, on either build, about 0.09 s of CPU at 10,000 queries. A write that reaches one query reran it once in every shape.

Before the index, the same 10,000 cost 6.7 ms of worker CPU per write and 5.2 s to subscribe: every change was checked against every read set on its table, and every registration rebuilt the index. Before the wakeup below, the median was 12 ms, most of it the worker's wait between looks at the WAL.

**The worker wakes at each commit.** Every backend loads the preloaded extension, and one that commits a transaction which wrote sets its database's worker's latch, once the commit is durable and visible. The worker reads the WAL at once, and a pass that did anything looks again at once, so its own commit is decoded and a client waiting for a position past it is answered without a wakeup. With nothing to do, it waits 100 ms; that covers an asynchronous commit, which the wakeup does not flush.

**DDL counts in its own transaction.** Decoding executes a transaction's invalidations as it replays the transaction, command by command, and then again after the commit callback, along with others. Only the first reach the queries that depend on the relation, at that transaction; the rest, counted, would reach them at whatever transaction came next, which made precision depend on when autovacuum ran. An `ANALYZE` is a transaction of its own, and one that changes a table's `relpages` or `reltuples` writes them to `pg_class`, whose invalidation reaches every query that depends on the table: they all run again, their results unchanged (200 of 200 queries in a probe, about 0.09 s of worker CPU at 10,000), each time autovacuum's analyze moves those numbers.

## Refused, with the reason

A live query that reads something no commit can report ends with a `LiveError` naming it. That covers:

- the clock and other values that change with no write: `now()`, `CURRENT_TIMESTAMP`, `random()`, `nextval()`;
- catalog reads no message reaches it through: `has_table_privilege()` and the like on an object the query does not read, `to_regclass()` of a table not there yet;
- system catalogs, unlogged and temporary tables, materialized views and foreign tables;
- functions that read what the executor does not: any volatile function written in C (`lo_get()`, `pg_relation_size()`), and the statistics functions (`pg_stat_*`). A function in a procedural language is not one of these, since what it reads goes through the executor;
- dblink, wherever it is called, a PL/pgSQL body included: what it reads is another server's, and its connection would reach other subscribers;
- kyber's own functions but `kyber.version()`: `kyber.next()` would have the worker wait on itself, and what the others read changes with no write;
- writes: every run is read-only, so Postgres itself refuses a write anywhere in the query, in a function's body or through `nextval()`, and nothing is written.

Sequences and sampled scans (`TABLESAMPLE`) are refused as well. A result with more rows than `kyber.max_result_rows` (10,000 by default), or whose rows' JSON text takes more than `kyber.max_result_bytes` (8 MB by default), ends the live query too: a run holds its rows' text until its edits are written, and a whole result goes to each subscriber that needs one. Only a superuser may change either, so they bound what one subscriber can make the server hold. The worker counts the bytes as each row arrives and stops the run at the limit, so a result past it is never held, and a value whose stored size is eight times the limit is refused before it is read back from TOAST.

The observer detects the clock wherever the executor plans it, an inlined SQL function's body included. It does not see a clock read inside a PL/pgSQL simple expression, which PL/pgSQL evaluates without the executor, nor a literal such as `'now'::timestamptz`, which is a constant by the time it is planned. Other stable functions that read the catalog through its caches (`pg_get_indexdef()`, `pg_table_is_visible()`) are not refused: a result that depends on one can go stale when a definition changes with no change to a table the query reads.

## Measured

On Postgres 18.6 on this Mac, one subscriber reading the rows of one owner out of 100, while 1,002 single-row updates ran to a 10,000-row table, 12 of them to that owner's rows (`kybersql/bench/bytes.ts`), bytes to the client:

| Row width | Table by table (`pgoutput`) | With kyber |
| --- | --- | --- |
| 40 bytes | 252,118 | 2,559 |
| 1,000 bytes | 1,212,141 | 12,159 |

The first column is what tracking without the extension received, through Postgres's own logical decoding of the table, measured on 2026-10-27 before that mode was removed: every commit reached the query, and every change crossed the network. With kyber, the client gets only the changed rows, each with its edit.

From commit to event, on the same machine: under 1 ms at the median (the commit wakes the worker); from subscribing to the first result, 5 to 11 ms once the worker runs.

## Tested

- `extension/test/`, pg_regress on Postgres 14, 17 and 18, through `kyber.subscribe` and `kyber.next`: what each shape of query returns or is refused for (a bitmap `AND` that stops early on a rerun's generic plan, enum and array keys among them), and which commits reach which queries. That includes a rollback, a date read under another `DateStyle`, a column retyped under a query, in the same transaction as a change to it, and a partition attached under one.
- `kybersql/test/matcher.test.ts`, against a preloaded server: a write that reaches no query checks no read set, on `text`, `varchar` and compound indexes, and one that reaches a query reruns it. With `KYBER_ORACLE`, a fuzz writes values equal under each column's operator with other bytes (a nondeterministic collation, `citext`, `bpchar`, `numeric`, `interval`, floats, a domain, compressed and TOASTed text, compound indexes) and holds every result equal to a fresh run. A build with `-DKYBER_CHECK_INDEX` also checks, at every change, that the indexes left out no read set the change reaches.
- `kybersql/test/catalog.test.ts`, against a preloaded server: each of 48 catalog changes with no row written (functions in a statement, a policy, a view and another function's body; operators, casts, enums, domains, text search; schemas and the search path; roles, memberships and the database's owner; grants, policies, views, partitions and columns) leaves the result equal to a fresh run once `sync()` resolves; a subscriber that can no longer subscribe as its role stops getting rows; a role changed from another database arrives with no write and no `sync()`; and DDL nothing depends on reruns nothing.
- `kybersql/test/`, against a server, on Postgres 14, 17 and 18: the driver on postgres.js, SCRAM and MD5, the client's hardening (`hardening.test.ts`: connect and TLS deadlines, verify-full against an IP address, SCRAM's server proof, channel binding, a NUL in a startup parameter, BEGIN on the shared pool, COPY, `end()`, large values, FATAL errors, several hosts, the types a database creates, named statements across a migration), a live query refused in a database without the extension and on a server that does not preload it, `sync()` and `awaitTxId()` (an asynchronous commit among them), one rerun per shared query, a worker restart, delivery at its limits (`delivery.test.ts`: a channel that stops reading, first results past a channel's share, a result past the area, a request in a transaction, another role's use of a channel), and every live test, row-level security per subscriber among them. Those cover keyed and unkeyed events, writes that change nothing, rollbacks, reads inside a PL/pgSQL function, refusals, a column retyped under a live query, and an oracle that runs four writers at once and checks that every delivered batch's events rebuild its value and that the final value equals a fresh run. Counting the reruns, in a database of their own, they add precision on text and timestamptz ranges, a row moved out of its range, nested-loop probes, `REPLICA IDENTITY FULL`, and tables without a replica identity.
- `kybersql/test/limits.test.ts`, inside the server: a rerun's timeout, a real `ALTER TABLE` waiting behind a long transaction, a cancel on an idle worker and on a rerun, `pg_stat_activity`, each thing a rerun could leave behind, the query share, and a query that takes no notice of its timeout.
- `kybersql/test/delta.test.ts`, against a preloaded server: which statements take the delta path, and that each hazard gives what a run would: a row out of and into the filter and to another place in the order, a key changed, a transaction's changes as one state, TOAST, text under a query's settings, a permission revoked, DDL, a window's rows entering and leaving, the breaker, and a check that finds a difference. Each counts reruns and deltas, so that the path taken is part of what passes.
- `kybersql/test/oracle.test.ts`, the delta path's half: a dozen statements on the path under writers whose commits take one order, every delivered state held against that statement run on a table of the same shape filled with the rows as that order leaves them, so that a state passes only if Postgres itself returns it from the commits up to some point, and those points only move forward. Then writers with no order among them, each result ending as its statement's. `kybersql/bench/delta-soak.ts` is the same under sustained load, with the digest and the checks on.
- `kybersql/test/oracle.test.ts`, with `KYBER_ORACLE=<rounds>`: eight statements live at once (an index range, a date window, a join probed by a nested loop, `EXISTS`, an aggregate, an `ORDER BY … LIMIT` window, a PL/pgSQL function, a count) under four concurrent writers. The writers run transactions with savepoints, some rolled back, followed in every round by single writes, each checked alone, so that a missed change cannot hide behind a later commit. A worker that drops one commit in two fails it.
- `kybersql/test/replica.test.ts`, with `KYBER_TEST_BIN` and `KYBER_TEST_PORT`, on clusters it makes: a primary that never loads kyber and a streaming standby that runs it (a quiet primary, a transaction open across a first result, the standby falling behind, recovery conflicts, slot invalidation, a restart, `kyber.worker = off`, promotion, and the refusal before Postgres 16), and a preloaded server crashed and copied. On Postgres 14 to 18, the oracle too (`KYBER_TEST_LIVE`), from 16.
- `examples/reylo/`: Reylo's `.sql` imports typed by the content mapper and run on `kybersql` as Standard Queries, once and live.

- `extension/test/hunt/`, the crash hunt: a Postgres built with assertions, AddressSanitizer and UBSan, with canaries that show it catches each kind of bug; Postgres's own regression suite fed through `kyber.subscribe`; hostile inputs at every entry point; DDL and signals under live queries; a seeded fuzzer with the oracle; and mutants that show what the fuzzer can see. Its README says how to run it, and its RESULTS.md what the last run found and what that does not prove.

An independent review on 2026-10-27 found three crashes (a bitmap `AND` stopping early, enum, array and range keys, a column retyped under a watched query) and the two missed-change windows above. Each has a fix and a test.

## Not built yet

- **Browsers and serverless functions.** A gateway that holds WebSockets or SSE for browsers and subscribes for them (`as` each user), with grants that name a statement and `awaitTxId`. A client needs only an ordinary connection, so the gateway is a thin process over `kybersql`.
- **An inferred result key.** Reylo's engine could infer which columns identify a row of a result, so that `key` is typed and needs no function.
- **More under load.** Batching reruns of one statement across subscribers.
