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

Each database with live queries then runs one background worker and holds one logical slot, so `max_worker_processes` and `max_replication_slots` need one for each, beside what the server uses them for otherwise; a database with none runs and holds nothing. `kyber.max_databases` (32 by default, set at server start, and a setting of the preload: 32 without it) is how many may have a worker at once, and each takes 7,496 bytes of shared memory at startup whether it is used or not. A subscriber past either limit gets an error naming the setting. Set `max_slot_wal_keep_size` too: Postgres then bounds the WAL a slot may hold, ending the worker past it, and the next worker makes a new slot and every live query reads again. Without it, a rerun that never ends holds WAL until the disk is full. The worker needs nothing in `output_plugin_libraries`: that setting says what a user with the replication privilege may load, and the worker lists `kyber` for its own session while it makes its decoding contexts, since only a superuser can create the extension, who could set that list anyway.

Results waiting to be read sit in shared memory, which grows on use from nothing: `kyber.delivery_memory` (64 MB by default, reloadable) is the most it may hold across the server, and a channel, one client process's, a quarter of that. A client that falls further behind is told and subscribes again; a result larger than the whole is refused with the reason ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#delivery)). Nothing is set aside per tenant: when the server runs short of channels (4,096) or memory, a role in a database takes from whoever holds more than it would then hold, and otherwise from itself, so one tenant's backlog does not stop another's ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#delivery)).

`kyber.max_result_rows` (10,000 by default, 0 for no limit) is the most rows a live query's result may have, and `kyber.max_result_bytes` (8 MB by default, 0 for no limit) the most bytes of JSON text its rows may take: a subscription keeps the limits in force when it subscribed, and a result past either ends it with an error naming the setting. Only a superuser may change them, for the server, a role (`ALTER ROLE … SET`) or a session, so a role cannot raise its own.

`kyber.max_worker_memory` (a sixteenth of the server's memory by default, at least 16 MB; 0 for no limit) is the most one database's worker may hold in live queries: its read sets, a hash per row of each result, its plans and caches. Past it a new subscription is refused, and a query that grows past it ends, each with an error naming the setting; the others are unaffected. `kyber.server()` shows `memory` and `max_memory` in bytes. Only a superuser may change it, in the server's configuration, where a reload reaches a running worker, or with `ALTER DATABASE … SET`, which takes effect when the worker next starts. The server's memory is the machine's, or a container's or systemd unit's limit below it, read when the worker starts and at each reload. 64 MB, the default at 1 GB, holds about 4,400 to 5,200 live queries of 20 rows or 67 to 130 of 10,000 rows, the lower figure on the delta path ([the measurements](https://github.com/reylosql/kyber/blob/main/docs/design.md#what-the-worker-holds)).

A worker that holds memory no live query uses ends by itself. The first line is Postgres's caches, everything beyond its queries, plans and decoding, past half of `kyber.max_worker_memory` with the budget full, and grown by a quarter of it since the worker's first batch, or by 1 GB with no limit. On Linux a second line is `kyber.max_worker_memory`, at least 256 MB, outside any memory context. The worker logs a `WARNING` with the amounts, clients subscribe again, and each live query runs once more, at most once in ten minutes per database. The `recycles` and `last_recycle` fields of `kyber.server()` say how often and when ([why](https://github.com/reylosql/kyber/blob/main/docs/design.md#a-worker-that-holds-too-much)).

A rerun runs inside your server, so one live query's reruns are limited, by settings only a superuser may change (for the server with `ALTER SYSTEM` and a reload, or for a database with `ALTER DATABASE … SET`, which its next worker reads):

| Setting | Default | What it limits |
| --- | --- | --- |
| `kyber.rerun_timeout` | 10 s, 0 for none | How long one rerun may take. One that passes it ends its live query with an error naming the setting; the others carry on. With none, a slow rerun holds every other live query in the database for as long as it runs. |
| `kyber.rerun_warn_after` | 1 s, 0 for never | How long a rerun takes before it is warned of: its subscribers' driver logs a warning, and so does the server's log, naming the statement's hash and its time, each at most once a minute. |
| `kyber.rerun_delay_warn_after` | 5 s, 0 for never | How long a live query is held back from rerunning, by `kyber.rerun_max_share` or a lock, before it is warned of in the same way: its result is that far behind its commits. |
| `kyber.rerun_lock_timeout` | 50 ms, 0 for none | How long a rerun waits for a lock, so that none queues behind a migration. One that waits this long is no failure: its live query catches up afterward. |
| `kyber.rerun_max_share` | 10 %, 100 for none | How much of the worker's time one live query's reruns may take. At 10, a rerun of 100 ms runs again no sooner than 900 ms later, however many commits reached it. |

`pg_stat_activity` shows the statement the worker is running (`backend_type = 'kyber worker'`). `pg_cancel_backend` on the worker ends that rerun and its live query, and does nothing when none runs; the worker carries on. A worker still waiting to make its slot is ended and replaced, and its live queries wait on. A rerun that takes no notice of its timeout for 10 s more, or for as long again where that is more (it catches `query_canceled`, or Postgres never checks for interrupts), ends the worker, and every client subscribes again; the next worker refuses that query. dblink is refused inside the server.

### Preloading

Live queries run without it. Adding `shared_preload_libraries = 'kyber'`, keeping any other library already listed, takes a restart and changes three things:

| | Without the preload | Preloaded |
| --- | --- | --- |
| `DROP DATABASE` | Refused while that database has live queries and for 5 s after, even `WITH (FORCE)`. `ALTER DATABASE … ALLOW_CONNECTIONS false` ends its worker, and the drop works | Works at once |
| Commits in other databases | Wake each worker, 12 µs per commit | Wake nothing |
| Commit to event on Postgres 14 and 15, or at `max_wal_senders = 0` | About 9 ms, looking every 10 ms | Under a millisecond |

Before Postgres 17, `ALTER SYSTEM SET kyber.…` needs `LOAD 'kyber'` first in that session, since the server knows no such setting until the library loads. `postgresql.conf` takes one at any time.

### On a standby

From Postgres 16, live queries can run on a physical standby instead of the primary: run `CREATE EXTENSION kyber` on the primary, with its files installed there, and on the standby set `wal_level = logical` and `hot_standby_feedback = on`, with a physical slot from the primary (these are the standby's own settings: `ALTER SYSTEM` does not replicate). The primary needs `wal_level = logical` too. `kyber.worker = off` (on by default, reloadable) on the primary keeps live queries on the standby. Point the driver's live traffic there with `postgres(url, { watchUrl: standbyUrl })`. With `hot_standby_feedback`, a slow rerun holds vacuum back on the primary while it runs, and the worker's slot keeps undecoded WAL on the standby's disk ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#on-a-standby)).

A query whose result is, row by row, a function of one table's rows does not run whole when that table changes: the worker runs its statement for the changed rows alone, and puts what comes back in the result it holds ([the delta path](https://github.com/reylosql/kyber/blob/main/docs/design.md#the-delta-path)). `kyber.delta_path` (on) turns that off. `kyber.delta_probation` (64, 0 for none) is how many of a statement's changes, after each time it is classified for the path, are run as well and held against what the path built, the run's result being the one delivered: a difference keeps the statement on runs while the server is up. `kyber.delta_check_seconds` (60, 0 for never) is how often the worker runs a query that took changes since its last check, to hold the result it built against a real one: a difference is logged, counted and repaired. `kyber.delta_scrub_share` (2, in percent; 0 for none) is the share of its time the worker spends, when it has nothing else to do, making those checks before their time. `kyber.pass_gap_ms` is the most the worker waits after a pass while commits come at two or more to that gap, so that they share a batch, a commit then waiting up to that long more to be reflected; with fewer, nothing waits. At -1, the default, the worker waits 5 ms while its passes take a fifth of its core or more and some of them take in two commits or more, which about halves its CPU, and none once they take less than 8% or each takes in one, as for a writer that waits for each commit's result before the next; 0 never waits. `pass_gap_ms` in `kyber.server()` is the gap in force. All five are read by the worker: set them with `ALTER DATABASE … SET` and start a new worker, or in the configuration file and reload.

### On a managed host

A host that runs Postgres for its users can let a role that is not a superuser create the extension. The host does the rest of the install:

- installs the files, built against its own Postgres; live queries need no preload;
- marks the control file `trusted = true`, or lists `kyber` where its own tooling does (Supabase's `supautils.privileged_extensions`);
- sets `wal_level = logical` before Postgres 19, and leaves room in `max_worker_processes` and `max_replication_slots` for one of each per database with live queries;
- grants the role that runs a database the limits a superuser sets otherwise: `GRANT SET ON PARAMETER kyber.rerun_timeout, kyber.rerun_max_share, kyber.max_result_rows, kyber.max_result_bytes TO <role>` from Postgres 15, or `kyber.*` in Supabase's `supautils.privileged_role_allowed_configs`. A role holding them can raise its own.

The install script makes schema `kyber` itself and refuses one that is there already, so whoever runs `CREATE EXTENSION`, its functions sit in a schema no other role owns.

## Upgrading and uninstalling

Nothing of the worker outlives it: its slot is temporary, so a stopped server has none, and what a crash leaves goes at the next start.

- **To upgrade with `pg_upgrade`:** stop the server and run it as usual, with the extension's files installed for the new version, and `kyber` in the new cluster's `shared_preload_libraries` if the old one preloaded it. No slot is in its way.
- **To uninstall:** `DROP EXTENSION kyber` in each database that has it, then take `kyber` out of `shared_preload_libraries` and restart. Lower `wal_level` too if nothing else needs it. A restart without the preload is safe in any order, since no slot stays behind.

## What it does

- **The observer** (`src/observer.c`). Around each rerun, every plan the worker starts is walked. An index or bitmap heap scan records the range of its scan keys each time they change, as terms that apply the index operator's own function to the column (so any type an index orders: text with its collation, uuid, timestamptz), and the replica identity key of each row it returns. Only an immutable operator is a term: the matcher calls it in the worker's session, where a stable one would read the server's settings in place of the query's. Any other scan records the whole table. Parallel plans and index-only scans are turned off for the run. The clock, `random()`, sequences, catalogs, unlogged and temporary tables, materialized views, foreign tables and writes are refused, with the reason in the subscription's `error`.
- **The worker** (`src/worker.c`). One per database, started by the first `kyber.subscribe`: it holds the database's one logical slot, decodes the WAL itself through the matcher below, reruns the queries a commit reaches in one `REPEATABLE READ` transaction with a subtransaction per query (its role, its settings, the observer), or per family of queries on one kept plan where the plan allows ([design](https://github.com/reylosql/kyber/blob/main/docs/design.md#inside-the-server)), compares each result with the last, and queues the edits in shared memory (`src/delivery.c`) for `kyber.next` to read. Queries that differ by parameters or placeholder settings share one plan. Subscriptions to the same statement, parameters, role and settings share one query and one rerun. Leases and acknowledgements live in shared memory. A minute after its last subscription, or five seconds without the preload, the worker drops its slot and ends, and the next `kyber.subscribe` starts another. The slot is a temporary one, `kyber_worker_<database oid>`, and goes with its worker. See [the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#the-slot).
- **The delta path** (`src/delta.c`), with the worker. Which statements take it, from the kept plan's analysis, the probe that runs a statement for one key, and how what it returns goes into a result held.
- **The output plugin** (`src/decoder.c`), named `kyber`, which the worker loads in its own process. The worker registers each run's read set directly, between the records it decodes. Each change is matched inside the server: a new row in a range, an old row in one under `REPLICA IDENTITY FULL`, or the key of a row a scan returned. Read sets are indexed by the values of their equalities and the keys of the rows they returned, so a change is checked against the read sets it can reach rather than all of them ([the design](https://github.com/reylosql/kyber/blob/main/docs/design.md#matching-at-scale)).

| Function | What it does |
| --- | --- |
| `kyber.subscribe(channel, query, params, settings, as_role) → (id, epoch, lease)` | Makes a query live inside the server, as the caller or a role it may `SET ROLE` to, with settings (`{name, value, …}`), which can only tighten what the worker allows ([design](https://github.com/reylosql/kyber/blob/main/docs/design.md#what-one-live-query-can-do-to-the-others)); its results go to the channel. A client holding subscriptions of an older lease than the one returned has lost them |
| `kyber.next(channel, after, wait_ms, epoch, until_lsn, for_sub) → setof (seq, sub, body)` | The channel's results after `after`, waiting up to `wait_ms` for one, or, given `until_lsn`, until the worker has queued every result of every commit before it, of every live query on the channel or, given `for_sub`, of that subscription's, which a last row for sub `-1` says (`{"processed": lsn}`); acknowledges everything up to `after`. A body is the first result (`cols`, `rows`), a change (`edits`, empty when commits reached it and changed nothing), or an `error`; with `txids` |
| `kyber.unsubscribe(id)` | Ends a subscription |
| `kyber.position() → pg_lsn` | A WAL position past the commit of every transaction visible now, flushed: a live query has caught up once the worker passes it |
| `kyber.log_standby_snapshot() → pg_lsn` | On a primary: logs its running transactions, which a logical slot being made on a standby waits for; `pg_log_standby_snapshot()` for any role, at most once a second across the server and only with a standby connected |
| `kyber.server() → text` | Whether the extension is preloaded here (`preloaded`), and its worker for this database: its pid and what it waits for, if it has no slot yet (`worker`, `waiting`), its `epoch`, its live queries and the subscriptions sharing them (`queries`, `subscriptions`), the runs so far (`reruns`), the batches the worker ran (`batches`) and the gap it waits between them (`pass_gap_ms`), the families reruns ran in and the queries those ran (`families`, `family_queries`), the plans it keeps (`plans`), the read sets its changes were checked against one by one (`checks`) and how far it has processed (`processed`), what it holds against its limit (`memory`, `max_memory`, and `decoding` beside it), what waits in shared memory (`undelivered_bytes`, `request_bytes`, `evictions`), whether it runs on a standby and is enabled here (`standby`, `enabled`), the reruns a recovery conflict cancelled (`conflicts`), and the queries whose last run read a table whole, so that every write to it reruns them: their count (`coarse`) and the commonest statements (`coarse_queries`, each with its tables and how many queries run it, the statement and tables shown as `<insufficient privilege>` to a role `pg_stat_activity` would not show them to), the delta path's `deltas` (results changed without a run), `probes` (keys run), `probe_ms` and `run_ms` (what probes and runs took, in milliseconds), `probe_wait_ms` and `run_wait_ms` (how long their charges under `kyber.rerun_max_share` put their queries off for), `probation_passes` and `probation_failures` (changes on probation a run agreed with, and those it did not), `off_path` (statements a result built wrong took off the path), `off_path_statements` (the latest eight of them, each with `why`: `probation`, `check` or `scrub`, its text shown as `coarse_queries` shows a statement's), `scrubs` (checks made early, while the worker had nothing else to do), `delta_queries` (queries on the path now), `delta_breaks` (turns a query ran because applying its changes would have cost more), `delta_revalidations` (runs a cache invalidation cost queries on the path), `delta_checks` (runs that held a built result against a real one) and `delta_mismatches` (of those, found to differ), and the workers that ended to give back memory Postgres keeps for good (`recycles`, and when the last did, `last_recycle`) |
| `kyber.version() → text` | The extension's version |

The read set's text is documented in `src/kyber.h`; how it is used in [the design](https://github.com/reylosql/kyber/blob/main/docs/design.md).

## Test

```sh
make installcheck PG_CONFIG=… PGHOST=127.0.0.1 PGPORT=<port> PGUSER=postgres   # pg_regress: test/sql/capture.sql, decode.sql, decode_error.sql
```

`test/hunt/` is the crash hunt: a Postgres built with assertions and sanitizers, hostile inputs and a seeded fuzzer ([its README](https://github.com/reylosql/kyber/blob/main/extension/test/hunt/README.md)).
