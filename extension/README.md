# kyber

A Postgres extension for live queries: it records what each live query read, matches every committed change against it inside the server, and reruns it inside Postgres, as each subscriber's role, so only the rows that change leave it. `kybersql` needs it for live queries.

## Install

```sh
make PG_CONFIG=/path/to/pg_config && make install PG_CONFIG=/path/to/pg_config     # Postgres 14 to 19
```

```sql
-- as a superuser, in each database
CREATE EXTENSION kyber;
```

That is the whole install on Postgres 19, where the first live query switches logical WAL on by itself at the default `wal_level = replica`, and needs no restart. Before 19, the server needs `wal_level = logical`, which takes a restart if it is not on already.

Each database with live queries then runs one background worker and holds one logical slot, so `max_worker_processes` and `max_replication_slots` need one for each, beside what the server uses them for otherwise; a database with none runs and holds nothing. `kyber.max_databases` (32 by default, set at server start, and a setting of the preload: 32 without it) is how many may have a worker at once, and each takes 7,496 bytes of shared memory at startup whether it is used or not, and 72 more preloaded. A subscriber past either limit gets an error naming the setting. Set `max_slot_wal_keep_size` too: Postgres then bounds the WAL a slot may hold, ending the worker past it, and the next worker makes a new slot and every live query reads again. Without it, a rerun that never ends holds WAL until the disk is full. The worker needs nothing in `output_plugin_libraries`: that setting says what a user with the replication privilege may load, and the worker lists `kyber` for its own session while it makes its decoding contexts, since only a superuser can create the extension, who could set that list anyway.

Results waiting to be read sit in shared memory, which grows on use from nothing: `kyber.delivery_memory` (64 MB by default, reloadable) is the most it may hold across the server, and a channel, one client process's, a quarter of that. A client that falls further behind is told and subscribes again; a result larger than the whole is refused with the reason ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#delivery)). Nothing is set aside per tenant: when the server runs short of channels (4,096) or memory, a role in a database takes from whoever holds more than it would then hold, and otherwise from itself, so one tenant's backlog does not stop another's ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#delivery)).

`kyber.max_result_rows` (10,000 by default, 0 for no limit) is the most rows a live query's result may have, and `kyber.max_result_bytes` (8 MB by default, 0 for no limit) the most bytes of JSON text its rows may take: a subscription keeps the limits in force when it subscribed, and a result past either ends it with an error naming the setting. Only a superuser may change them, for the server, a role (`ALTER ROLE … SET`) or a session, so a role cannot raise its own.

`kyber.max_worker_memory` (a sixteenth of the server's memory by default, at least 16 MB; 0 for no limit) is the most one database's worker may hold in live queries: its read sets, a hash per row of each result, its plans and caches. Past it a new subscription is refused, and a query that grows past it ends, each with an error naming the setting; the others are unaffected. `kyber.server()` shows `memory` and `max_memory` in bytes. Only a superuser may change it, in the server's configuration, where a reload reaches a running worker, or with `ALTER DATABASE … SET`, which takes effect when the worker next starts. The server's memory is the machine's, or a container's or systemd unit's limit below it, read when the worker starts and at each reload. 64 MB, the default at 1 GB, holds about 4,300 to 6,800 live queries of 20 rows or 104 to 325 of 10,000 rows, the lower figure on the delta path ([the measurements](https://github.com/reylosql/kyber/blob/main/docs/design.md#what-the-worker-holds)).

A worker that holds memory no live query uses ends by itself. The first line is Postgres's caches, everything beyond its queries, plans and decoding, past half of `kyber.max_worker_memory` with the budget full, and grown by a quarter of it since the worker's first batch, or by 1 GB with no limit. On Linux a second line is `kyber.max_worker_memory`, at least 256 MB, outside any memory context. The worker logs a `WARNING` with the amounts, clients subscribe again, and each live query runs once more, at most once in ten minutes per database. The `recycles` and `last_recycle` fields of `kyber.server()` say how often and when ([why](https://github.com/reylosql/kyber/blob/main/docs/design.md#a-worker-that-holds-too-much)).

A rerun runs inside your server, so one live query's reruns are limited, by settings only a superuser may change (for the server with `ALTER SYSTEM` and a reload, or for a database with `ALTER DATABASE … SET`, which its next worker reads):

| Setting | Default | What it limits |
| --- | --- | --- |
| `kyber.rerun_timeout` | 10 s, 0 for none | How long one rerun may take. One that passes it ends its live query with an error naming the setting; the others carry on. With none, a slow rerun holds every other live query in the database for as long as it runs. |
| `kyber.rerun_warn_after` | 1 s, 0 for never | How long a rerun takes before it is warned of: its subscribers' driver logs a warning, and so does the server's log, naming the statement's hash and its time, each at most once a minute. |
| `kyber.rerun_delay_warn_after` | 5 s, 0 for never | How long a live query is held back from rerunning, by `kyber.rerun_max_share` or a lock, before it is warned of in the same way: its result is that far behind its commits. |
| `kyber.rerun_lock_timeout` | 50 ms, 0 for none | How long a rerun waits for a lock, so that none queues behind a migration. One that waits this long is no failure: its live query catches up afterward. |
| `kyber.rerun_max_share` | 10 %, 100 for none | How much of the worker's time one live query's reruns may take. At 10, a rerun of 100 ms runs again no sooner than 900 ms later, however many commits reached it. The runs of changes on probation (`kyber.delta_probation`) are not counted. |

`pg_stat_activity` shows the statement the worker is running (`backend_type = 'kyber worker'`). `pg_cancel_backend` on the worker ends that rerun and its live query, and does nothing when none runs; the worker carries on. A worker still waiting to make its slot is ended and replaced, and its live queries wait on. A rerun that takes no notice of its timeout for 10 s more, or for as long again where that is more (it catches `query_canceled`, or Postgres never checks for interrupts), ends the worker, and every client subscribes again; the next worker refuses that query. dblink is refused inside the server.

### Preloading

Live queries run without it. Adding `shared_preload_libraries = 'kyber'`, keeping any other library already listed, takes a restart and changes eight things:

| | Without the preload | Preloaded |
| --- | --- | --- |
| `DROP DATABASE` | Refused while that database has live queries and for 5 s after, even `WITH (FORCE)`. `ALTER DATABASE … ALLOW_CONNECTIONS false` ends its worker, and the drop works | Works at once |
| Commits in other databases | Wake each worker, 12 µs per commit | Wake nothing |
| Commit to event on Postgres 14 and 15, or at `max_wal_senders = 0` | About 9 ms, looking every 10 ms | Under a millisecond |
| [Loss windows](#loss-windows) | Refused | Available |
| [Expiry and connections](#expiry-and-connections) | Refused | Available |
| [Coalesced writes](#coalesced-writes) | Refused | Available |
| [Unlogged tables](#unlogged-tables), once tracked | Each write reaches every live query on the table | Each row matched |
| A commit that writes only tracked unlogged tables | Waits for its WAL flush, as a commit to a logged table does | Doesn't wait: the worker flushes for it |

Before Postgres 17, `ALTER SYSTEM SET kyber.…` needs `LOAD 'kyber'` first in that session, since the server knows no such setting until the library loads. `postgresql.conf` takes one at any time.

### On a standby

From Postgres 16, live queries can run on a physical standby instead of the primary: run `CREATE EXTENSION kyber` on the primary, with its files installed there, and on the standby set `wal_level = logical` and `hot_standby_feedback = on`, with a physical slot from the primary (these are the standby's own settings: `ALTER SYSTEM` does not replicate). The primary needs `wal_level = logical` too. `kyber.worker = off` (on by default, reloadable) on the primary keeps live queries on the standby. Point the driver's live traffic there with `postgres(url, { watchUrl: standbyUrl })`. Families and the delta path below run there as on a primary. With `hot_standby_feedback`, a slow rerun holds vacuum back on the primary while it runs, and the worker's slot keeps undecoded WAL on the standby's disk ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#on-a-standby)).

A query whose result is, row by row, a function of one table's rows does not run whole when that table changes: the worker runs its statement for the changed rows alone, and puts what comes back in the result it holds ([the delta path](https://github.com/reylosql/kyber/blob/main/docs/design.md#the-delta-path)). A statement whose commits keep changing every row of its results leaves the path and runs, until its commits change part of one. `kyber.delta_path` (on) turns that off. An aggregate statement that groups one table's rows by its columns goes by group: a change replaces the rows of the groups it names, from aggregate states the worker keeps and Postgres's own functions move, or by running the statement for those groups. Over a join, a change to a joined table names the groups its row reaches. `kyber.delta_aggregates` (`maintain`; `probe` for the statement alone, `off` for runs) says which. `kyber.delta_members` (100000, 0 for none) is how many rows of a table the worker remembers the group of, for one query, where the table's replica identity is neither `FULL` nor holds the grouping columns, or the values a sublink's equalities or an aggregate's joins read, where it does not hold those: with more, an update or a delete there runs the query. `kyber.delta_probation` (64, 0 for none) is how many of a statement's changes, after each time it is classified for the path, are run as well and held against what the path built, the run's result being the one delivered: a difference keeps the statement on runs while the server is up. `kyber.delta_check_seconds` (60, 0 for never) is how often the worker runs a query that took changes since its last check, to hold the result it built against a real one: a difference is logged, counted and repaired. `kyber.delta_scrub_share` (2, in percent; 0 for none) is the share of its time the worker spends, when it has nothing else to do, making those checks before their time. `kyber.pass_gap_ms` is the most the worker waits after a pass while commits come at two or more to that gap, so that they share a batch, a commit then waiting up to that long more to be reflected; with fewer, nothing waits. At -1, the default, the worker waits 5 ms while its passes take a fifth of its core or more and some of them take in two commits or more, which about halves its CPU, and none once they take less than 8% or each takes in one, as for a writer that waits for each commit's result before the next; 0 never waits. `pass_gap_ms` in `kyber.server()` is the gap in force. Preloaded, the worker flushes the WAL at its next pass after a commit made with `synchronous_commit = off` that wrote no table with a [loss window](#loss-windows), so that commit reaches live queries as a synchronous one does, rather than when the WAL writer flushes it. All five are read by the worker: set them with `ALTER DATABASE … SET` and start a new worker, or in the configuration file and reload.

### On a managed host

A host that runs Postgres for its users can let a role that is not a superuser create the extension. The host does the rest of the install:

- installs the files, built against its own Postgres; live queries need no preload;
- marks the control file `trusted = true`, or lists `kyber` where its own tooling does (Supabase's `supautils.privileged_extensions`);
- sets `wal_level = logical` before Postgres 19, and leaves room in `max_worker_processes` and `max_replication_slots` for one of each per database with live queries;
- grants the role that runs a database the limits a superuser sets otherwise: `GRANT SET ON PARAMETER kyber.rerun_timeout, kyber.rerun_max_share, kyber.max_result_rows, kyber.max_result_bytes TO <role>` from Postgres 15, or `kyber.*` in Supabase's `supautils.privileged_role_allowed_configs`. A role holding them can raise its own.

The install script makes schema `kyber` itself and refuses one that is there already, so whoever runs `CREATE EXTENSION`, its functions sit in a schema no other role owns.

The role that owns a database can dump it and restore it into another, with its tables' expiry and loss windows and its proxies and connections. `pg_restore --no-comments` leaves out the extension's comment, which only the extension's owner may set.

## Loss windows

A table's loss window is how long a crash may take back its acknowledged commits. A transaction that writes only such tables commits without waiting for its WAL flush, and kyber flushes by the end of each window.

```sql
SELECT kyber.loss_window('positions', '50 ms');  -- from 1 ms to 1 minute
SELECT kyber.loss_window('positions');           -- 00:00:00.05, or 0 for none
SELECT kyber.loss_window('positions', null);     -- ends it, as 0 does
```

- **Who may set one:** the table's owner, or a member of the owning role, on a logged table that is neither partitioned nor a partition. The preload is needed.
- **What waits as before:** a transaction that writes any other table, changes a catalog, or sets `synchronous_commit` itself. Temporary and unlogged tables count as neither.
- **The flusher:** one background worker for the server, started by the first such commit, and one of `max_worker_processes`. Until it runs, commits wait for their flush.
- **Live queries:** decoding reads only flushed WAL, so a commit reaches them within its window. A state they show is one a crash keeps.
- **Failover:** these commits do not wait for a synchronous standby either, so a failover can lose up to a window of them.

The windows are rows of `kyber.loss_windows`, which `pg_dump` keeps, and a dropped table's row goes with it ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#loss-windows)).

## Coalesced writes

A coalesced table holds its writes for up to its loss window, then writes the newest row for each key in one commit. A key written a hundred times in a window costs one row version.

```sql
SELECT kyber.loss_window('cursors', '50 ms', coalesced => true);

INSERT INTO cursors (id, x, y) VALUES (7, 10, 20);  -- held
INSERT INTO cursors (id, x, y) VALUES (7, 11, 20)   -- replaces the held row
  ON CONFLICT (id) DO UPDATE SET x = excluded.x, y = excluded.y;
DELETE FROM cursors WHERE id = 7;                    -- replaces it too: 7 is deleted
```

- **The table:** a primary key that is not deferrable, no inheritance and no rules, besides what a loss window needs.
- **Writes it takes:** an `INSERT`, whose row replaces the one with its key, and a `DELETE` with one equality for each key column. An `ON CONFLICT` is on the primary key and sets every other column from `EXCLUDED`. `UPDATE`, `MERGE`, `RETURNING` and any other `DELETE` are refused, each with what to write instead.
- **Privileges:** an `INSERT` needs `SELECT` on the key and `UPDATE` on the other columns, as an upsert does.
- **Its transaction:** writes no other table, locks no row, runs no DDL and is not prepared. A rolled-back savepoint takes back its writes.
- **Landing:** the database's sweeper writes them in one transaction, within a window of their commit. Each is written as the role that wrote it, under its `search_path`, `kyber.connection` and the custom settings it gave a value, so privileges, policies, constraints and triggers apply then. Nobody, the writer included, reads a write before it lands.
- **A write the table refuses then:** dropped, counted in `kyber.server()`, and logged once a minute per table. One it cannot take yet, behind another session's lock or a serialization failure, waits for the sweeper's next try and holds back no other table.
- **Written at once, as on any table:** `COPY`, `TRUNCATE`, and a foreign key's cascade.
- **Memory:** held writes take shared memory, at most `kyber.coalesce_memory` across the server (64 MB by default, reloadable), from at most 8,192 transactions, whose places take 256 kB at startup. A transaction past either fails.
- **A crash:** loses what is held, as it may a window of commits. A clean shutdown writes it first.

## Expiry and connections

A table's rows can expire at the time in one of their columns. Kyber deletes each row once that time has passed, and live queries see the delete as they see any other commit.

```sql
CREATE INDEX ON sessions (expires_at);
SELECT kyber.expiry('sessions', 'expires_at');  -- the timestamptz column rows expire by
SELECT kyber.expiry('sessions');                -- expires_at, or null for none
SELECT kyber.expiry('sessions', null);          -- ends it
```

- **Who may set one:** the table's owner, or a member of the owning role, on a table that is not temporary and does not force row-level security. The column is a `timestamptz`, an index leads with it, and the preload is needed.
- **The sweeper:** one background worker in each database with something to expire, deleting as each table's owner every `kyber.sweep_interval` (100 ms by default, reloadable). It ends once its database has nothing to expire, and the next commit that adds something starts it again. A launcher, one more worker for the server, starts them, and each is one of `max_worker_processes`. At most `kyber.max_databases` run at once, and a database left waiting for one is logged by name.
- **What holds a delete back:** a table locked for more than a second is passed over until the next sweep. A row locked that long stays until the next sweep, and so does a row whose delete cascades to one, while the rest go. In a deadlock with a client's statement, the sweeper gives way. A row that refuses to go, held by a foreign key with no `ON DELETE` or by a trigger that raises, stays, and the rest go one at a time, the newest first, up to 1,000 a sweep. The next sweep goes on from the last row tried, so held rows never hide the ones behind them. Deferred constraints are checked at each delete. Each table's failure is logged at most once a minute.
- **ALTER TABLE:** a rename of the column is followed, and a change that leaves it no longer a `timestamptz` is refused. Dropping the column or the table ends its expiry.

The tables are rows of `kyber.expirations`, which `pg_dump` keeps by table and column name ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#expiry-and-connections)).

### Connections

A row that lasts as long as one of the app's clients references a row of `kyber.connections`. Each connection is under a proxy, the server process its client talks to, which renews the proxy within its lapse. When the process stops renewing it, the proxy lapses, and the sweeper deletes it, its connections and every row that references them.

```sql
CREATE TABLE cursors (
  connection_id uuid NOT NULL DEFAULT kyber.connection_id() REFERENCES kyber.connections ON DELETE CASCADE,
  x int,
  y int
);
SELECT kyber.open_proxy('30 seconds');           -- its token, renewed within 30 s
SELECT kyber.renew_proxy(proxy_token);            -- false once it has lapsed or closed
SELECT * FROM kyber.open_connection(proxy_token); -- (id, token)
SET kyber.connection = '<the connection token>';  -- kyber.connection_id() is now its id
SELECT kyber.close_connection(token);             -- deletes it, and the rows that reference it
SELECT kyber.close_proxy(proxy_token);            -- deletes it, its connections, and their rows
```

- **Tokens:** 64 random hex digits. Only their SHA-256 is kept, which any role may read, and a token is what writes for its connection or renews its proxy.
- **A session's own connection:** a policy `WITH CHECK (connection_id = kyber.connection_id())` keeps a session from writing rows for a connection whose token it does not hold.
- **A session's connection id:** what `kyber.connection_id()` returns, null when the setting is empty and an error when its token names no open connection. A live query cannot call it.
- **A lapse is final:** `kyber.renew_proxy` returns false, and `kyber.open_connection` refuses the proxy.

kybersql's `sql.openConnection()` opens one proxy for its client and renews it.

## Unlogged tables

An unlogged table writes no WAL for its rows, so logical decoding never sees them. Once tracked, live queries read it as they read any other table.

```sql
CREATE UNLOGGED TABLE presence (user_id int PRIMARY KEY, room int NOT NULL);
SELECT kyber.track('presence');  -- called again, it enables a trigger disabled since
```

The table's owner, or a member of the owning role, may track it. A partitioned table is refused, and each of its unlogged partitions is tracked on its own.

- **The triggers:** `kyber_capture`, after each row an `INSERT`, `UPDATE` or `DELETE` writes, and `kyber_capture_truncate`, after a `TRUNCATE`. Both are enabled `ALWAYS`, so `session_replication_role = replica` fires them too, and `pg_dump` keeps them.
- **A trigger disabled or dropped:** every live query on the table ends with the reason, and new ones are refused until `kyber.track` runs again.
- **The writer:** each row is copied with its out-of-line values read in, and a rolled-back savepoint takes back its own. At commit the rows go to shared memory for the worker, and a logical message of a few bytes names the tables. Preloaded, a transaction that writes only unlogged tables commits without waiting for a flush. Without the preload it waits for one, so that its commit reaches live queries at once.
- **The key:** each message is signed with a key that the first write makes in the data directory, `kyber_track.key`, so one that any other session logs under its name reaches nothing.
- **Matching:** each row is matched as a decoded change would be, with its whole old row whatever the table's replica identity.
- **A crash:** empties every unlogged table, as Postgres does, and clients subscribe again. A clean restart keeps the rows.
- **A standby:** Postgres reads no unlogged table during recovery, so a live query that reads one can run only on the primary.

When a transaction's rows cannot wait in shared memory, its commit reaches every live query on its tables:

- Without the preload, or with no worker running for the database
- Past `kyber.tracked_memory` across the server (64 MB by default, reloadable), or past 4,096 transactions waiting, whose places take 224 kB at startup
- A prepared transaction

## Upgrading and uninstalling

Nothing of the worker outlives it: its slot is temporary, so a stopped server has none, and what a crash leaves goes at the next start.

- **To update the extension:** install the new files, restart, and run `ALTER EXTENSION kyber UPDATE` in each database that has it.
- **To upgrade with `pg_upgrade`:** stop the server and run it as usual, with the extension's files installed for the new version, and `kyber` in the new cluster's `shared_preload_libraries` if the old one preloaded it. No slot is in its way.
- **To uninstall:** `DROP EXTENSION kyber` in each database that has it, then take `kyber` out of `shared_preload_libraries` and restart. Lower `wal_level` too if nothing else needs it. A restart without the preload is safe in any order, since no slot stays behind.

## What it does

- **The observer** (`src/observer.c`). Around each rerun, every plan the worker starts is walked. An index or bitmap heap scan records the range of its scan keys each time they change, as terms that apply the index operator's own function to the column (so any type an index orders: text with its collation, uuid, timestamptz), and the replica identity key of each row it returns. Only an immutable operator is a term: the matcher calls it in the worker's session, where a stable one would read the server's settings in place of the query's. Any other scan records the whole table. Parallel plans and index-only scans are turned off for the run. The clock, `random()`, sequences, catalogs, temporary tables, unlogged tables that are not [tracked](#unlogged-tables), materialized views, foreign tables and writes are refused, with the reason in the subscription's `error`.
- **The worker** (`src/worker.c`). One per database, started by the first `kyber.subscribe`: it holds the database's one logical slot, decodes the WAL itself through the matcher below, reruns the queries a commit reaches in one `REPEATABLE READ` transaction with a subtransaction per query (its role, its settings, the observer), or per family of queries on one kept plan where the plan allows ([design](https://github.com/reylosql/kyber/blob/main/docs/design.md#inside-the-server)), compares each result with the last, and queues the edits in shared memory (`src/delivery.c`) for `kyber.next` to read. Queries that differ by parameters or placeholder settings share one plan. Subscriptions to the same statement, parameters, role and settings share one query and one rerun. Leases and acknowledgements live in shared memory. A minute after its last subscription, or five seconds without the preload, the worker drops its slot and ends, and the next `kyber.subscribe` starts another. The slot is a temporary one, `kyber_worker_<database oid>`, and goes with its worker. See [the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#the-slot).
- **The delta path** (`src/delta.c`), with the worker. Which statements take it, from the kept plan's analysis, the probe that runs a statement for one key, and how what it returns goes into a result held.
- **Tracked tables** (`src/track.c`). The trigger `kyber.track` installs copies each row a transaction writes to an unlogged table. At pre-commit the transaction puts the rows in shared memory under its transaction id, and logs a transactional logical message naming the tables, which decoding replays at its commit, in commit order, for the plugin to match the rows. The message is signed with a key in the data directory, and the plugin reads no message that is not.
- **The output plugin** (`src/decoder.c`), named `kyber`, which the worker loads in its own process. The worker registers each run's read set directly, between the records it decodes. Each change is matched inside the server: a new row in a range, an old row in one under `REPLICA IDENTITY FULL`, or the key of a row a scan returned. Read sets are indexed by the values of their equalities and the keys of the rows they returned, so a change is checked against the read sets it can reach rather than all of them ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#matching-at-scale)).

| Function | What it does |
| --- | --- |
| `kyber.subscribe(channel, query, params, settings, as_role) → (id, epoch, lease)` | Makes a query live inside the server, as the caller or a role it may `SET ROLE` to, with settings (`{name, value, …}`), which can only tighten what the worker allows ([design](https://github.com/reylosql/kyber/blob/main/docs/design.md#what-one-live-query-can-do-to-the-others)); its results go to the channel. `kyber.deliver_together` off, in the settings or the caller's session, delivers each commit as soon as this query has it, rather than with the other queries the commit reached on the channel ([design](https://github.com/reylosql/kyber/blob/main/docs/design.md#delivery)). A client holding subscriptions of an older lease than the one returned has lost them |
| `kyber.next(channel, after, wait_ms, epoch, until_lsn, for_sub) → setof (seq, sub, body)` | The channel's results after `after`, waiting up to `wait_ms` for one, or, given `until_lsn`, until the worker has queued every result of every commit before it, of every live query on the channel or, given `for_sub`, of that subscription's, which a last row for sub `-1` says (`{"processed": lsn}`); a negative `for_sub` there names subscription `-for_sub` and makes the channel's waiting reader return. With no `until_lsn`, a negative `for_sub`, `-1 - (serial << 1 | wake)`, adds a last row for sub `-1` once the worker's proof is newer than `serial` (`serial`, `newest`, `mask`, `except`: bit `i` of `mask` is the commit of full xid `newest - i`), and with `wake` set returns for one. Acknowledges everything up to `after`. A body is the first result (`cols`, `rows`), a change (`edits`, empty when commits reached it and changed nothing, or when it names commits an earlier body showed), or an `error`; with `txids`. A last body for sub `-2` gives other subscriptions a body of that read, word for word, each with its own `n`: `{"same":"<seq> <sub>:<n> <sub>:<n>;<seq> …"}` |
| `kyber.unsubscribe(id)` | Ends a subscription |
| `kyber.feed(channel, query, params, settings, as_role) → (id, epoch, lease)` | Makes a query a live feed: its rows loaded as the client asks, in its ORDER BY and then its table's key, and each row a commit changes within what is loaded sent with the key of the row before it. The worker holds no row. A statement it cannot follow row by row is refused with the reason ([design](https://github.com/reylosql/kyber/blob/main/docs/design.md#live-feeds)) |
| `kyber.feed_read(id, read, max_rows, until)` | Asks a feed for up to `max_rows` more rows, or for those up to the bound `until`. They arrive on its channel, among its changes where the read's snapshot falls |
| `kyber.feed_mismatch(id, chunk)` | Says the client's rows of a chunk differ from the worker's check of it: logs it, takes the statement off the delta path while the server is up, and ends the feed |
| `kyber.position() → pg_lsn` | A WAL position past the commit of every transaction visible now, flushed: a live query has caught up once the worker passes it |
| `kyber.log_standby_snapshot() → pg_lsn` | On a primary: logs its running transactions, which a logical slot being made on a standby waits for; `pg_log_standby_snapshot()` for any role, at most once a second across the server and only with a standby connected |
| `kyber.server() → text` | Whether the extension is preloaded here (`preloaded`), and its worker for this database: its pid and what it waits for, if it has no slot yet (`worker`, `waiting`), its `epoch`, its live queries and the subscriptions sharing them (`queries`, `subscriptions`), the runs so far (`reruns`), the batches the worker ran (`batches`), the transactions they ran in (`turns`: one a batch on a primary, more on a standby), and the gap it waits between them (`pass_gap_ms`), the families reruns ran in and the queries those ran (`families`, `family_queries`), the plans it keeps (`plans`), the read sets its changes were checked against one by one (`checks`) and how far it has processed (`processed`), what it holds against its limit (`memory`, `max_memory`, and `decoding` beside it), what waits in shared memory (`undelivered_bytes`, `request_bytes`, `evictions`), whether it runs on a standby and is enabled here (`standby`, `enabled`), the work a recovery conflict cancelled (`conflicts`), the turns that waited for replay to finish a record their snapshot may show and those that did not catch up, a probe's query running instead (`replay_waits`, `replay_misses`), and the queries whose last run read a table whole, so that every write to it reruns them: their count (`coarse`) and the commonest statements (`coarse_queries`, each with its tables and how many queries run it, the statement and tables shown as `<insufficient privilege>` to a role `pg_stat_activity` would not show them to), the delta path's `deltas` (results changed without a run), `probes` (keys run), `probe_ms` and `run_ms` (what probes and runs took, in milliseconds), `probe_wait_ms` and `run_wait_ms` (how long their charges under `kyber.rerun_max_share` put their queries off for), `probation_passes` and `probation_failures` (changes on probation a run agreed with, and those it did not), `off_path` (statements a result built wrong took off the path), `off_path_statements` (the latest eight of them, each with `why`: `probation`, `check` or `scrub`, its text shown as `coarse_queries` shows a statement's), `scrubs` (checks made early, while the worker had nothing else to do), `delta_queries` (queries on the path now), `delta_breaks` (turns a query ran because applying its changes would have cost more), `delta_rests` (times a statement's queries left the path because its commits kept changing every row of their results) and `delta_returns` (times they came back), `delta_revalidations` (runs a cache invalidation cost queries on the path), `delta_checks` (runs that held a built result against a real one) and `delta_mismatches` (of those, found to differ), for aggregates the group rows made from kept states (`maintained`), the groups read again (`folds`), the reads of every group at once (`whole_folds`), and the maps of rows to groups filled (`member_seeds`), live feeds' `feeds` (open now), `feed_events` (rows sent for changes), `feed_reads` and `feed_read_rows` (reads, and the rows they returned), `feed_checks` (chunks checked), `feed_resets` (times a feed started over, its client loading again what it had) `feed_refills` (times a feed read every row it had loaded again, for commits that changed more rows than it holds), and `feed_mismatches` (chunks a client found to differ), the workers that ended to give back memory Postgres keeps for good (`recycles`, and when the last did, `last_recycle`), and, preloaded, what loss windows did since the server started (`loss_windows`: `commits` that did not wait for their flush, the flusher's `flushes`, and its pid while it runs, `flusher`) this database's sweeper (`expiry`: its pid while it runs, `sweeper`, and the rows it has deleted since it started, `swept`), coalesced writes across the server (`coalesced`: the bytes `waiting`, and the writes `written` and `dropped` since the server started), and tracked tables' rows across the server (`tracked`: the bytes `waiting`, and the transactions since the server started whose rows went through shared memory, `queued`, or reached every query on their tables, `whole`) |
| `kyber.loss_window(table, interval, coalesced) → interval` | Sets how long a crash may take back the table's acknowledged commits, from 1 ms to 1 minute; null or 0 ends it ([loss windows](#loss-windows)). With `coalesced`, holds the table's writes for the window, and a call without it stops ([coalesced writes](#coalesced-writes)) |
| `kyber.loss_window(table) → interval` | The table's loss window, 0 for none |
| `kyber.expiry(table, column) → name` | Names the `timestamptz` column at whose time each of the table's rows is deleted; null ends it ([expiry](#expiry-and-connections)) |
| `kyber.expiry(table) → name` | The column the table's rows expire by, null for none |
| `kyber.track(table)` | Tracks an unlogged table, so that live queries read it: installs its triggers, enabled `ALWAYS`, and enables one disabled since ([unlogged tables](#unlogged-tables)) |
| `kyber.open_proxy(lapse) → text` | Opens a proxy that lapses unless renewed within `lapse` (30 s by default, from 1 s to 1 day), and returns its token ([connections](#connections)) |
| `kyber.renew_proxy(token) → boolean` | Renews a proxy for another lapse: false once it has lapsed or closed |
| `kyber.close_proxy(token) → boolean` | Deletes a proxy, its connections and every row that references them |
| `kyber.open_connection(proxy_token) → (id, token)` | Opens a connection under a proxy |
| `kyber.close_connection(token) → boolean` | Deletes a connection and every row that references it |
| `kyber.connection_id() → uuid` | The connection whose token the setting `kyber.connection` holds: null when it is empty, an error when it names no open connection |
| `kyber.version() → text` | The extension's version |

The read set's text is documented in `src/kyber.h`; how it is used in [the design](https://github.com/reylosql/kyber/blob/main/docs/design.md).

## Test

```sh
make installcheck PG_CONFIG=… PGHOST=127.0.0.1 PGPORT=<port> PGUSER=postgres   # pg_regress: test/sql/capture.sql, decode.sql, decode_error.sql
```

`test/hunt/` is the crash hunt: a Postgres built with assertions and sanitizers, hostile inputs and a seeded fuzzer ([its README](https://github.com/reylosql/kyber/blob/main/extension/test/hunt/README.md)).
