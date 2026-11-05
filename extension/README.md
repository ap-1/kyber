# kyber

A Postgres extension for live queries: it records what each live query read, and matches every committed change against it inside the server. Preloaded, it also reruns live queries inside Postgres, as each subscriber's role, and only the rows that change leave it. `kybersql` needs it for live queries, and reruns them inside the server where it is preloaded.

## Install

```sh
make PG_CONFIG=/path/to/pg_config && make install PG_CONFIG=/path/to/pg_config     # Postgres 14 to 18
```

```sql
-- wal_level = logical, then, as a superuser:
CREATE EXTENSION kyber;
-- Replication connections may load only the output plugins this setting lists:
ALTER SYSTEM SET output_plugin_libraries = 'pgoutput', 'test_decoding', 'kyber';
SELECT pg_reload_conf();
```

That is enough for the observer and the filter: the hooks load in a backend when it first calls the extension, and the output plugin loads in the walsender that streams it. To rerun live queries inside the server, preload it too, which needs a restart:

```sql
ALTER SYSTEM SET shared_preload_libraries = 'kyber';   -- keeping any other library already listed
```

Each database with live queries then runs one background worker, so `max_worker_processes` needs one for each.

Results waiting to be read sit in shared memory, which grows on use from nothing: `kyber.delivery_memory` (64 MB by default, reloadable) is the most it may hold across the server, and a channel, one client process's, a quarter of that. A client that falls further behind is told and subscribes again; a result larger than the whole is refused with the reason ([../docs/design.md](../docs/design.md#delivery)).

The worker keeps each live query's latest result in memory. `kyber.max_result_rows` (10,000 by default, 0 for no limit) is the most rows one may have: a subscription keeps the limit in force when it subscribed, and a result with more rows ends it with an error naming the setting. Only a superuser may change it, for the server, a role (`ALTER ROLE … SET`) or a session, so a role cannot raise its own.

### On a standby

From Postgres 16, live queries can run on a physical standby instead of the primary: run `CREATE EXTENSION kyber` on the primary, with its files installed there and no need to preload it, and on the standby set `shared_preload_libraries = 'kyber'`, `output_plugin_libraries` with `kyber` in it, `wal_level = logical` and `hot_standby_feedback = on`, with a physical slot from the primary (these are the standby's own settings: `ALTER SYSTEM` does not replicate). The primary needs `wal_level = logical` too. If you preload kyber on both, `kyber.worker = off` on the primary keeps live queries on the standby. Point the driver's live traffic there with `new Postgres(url, { live: standbyUrl })`. With `hot_standby_feedback`, a slow rerun holds vacuum back on the primary while it runs, and the worker's slot keeps undecoded WAL on the standby's disk ([../docs/design.md](../docs/design.md#on-a-standby)).

## What it does

- **The observer** (`src/observer.c`). Between `kyber.capture_begin()` and `kyber.capture_end(slot, sub)`, every plan the backend starts is walked. An index or bitmap heap scan records the range of its scan keys each time they change, as terms that apply the index operator's own function to the column (so any type an index orders: text with its collation, uuid, timestamptz), and the replica identity key of each row it returns. Any other scan records the whole table. Parallel plans and index-only scans are turned off for the capture. The clock, `random()`, sequences, catalogs, unlogged and temporary tables, materialized views, foreign tables and writes are refused, with the reason in the capture's JSON.
- **The worker** (`src/worker.c`), with the extension preloaded. One per database, started by the first `kyber.subscribe`: it holds the database's one logical slot, decodes the WAL itself through the same matcher, reruns the queries a commit reaches in one `REPEATABLE READ` transaction with a subtransaction per query (its role, its settings, the observer), compares each result with the last, and queues the edits in shared memory (`src/delivery.c`) for `kyber.next` to read. Subscriptions to the same statement, parameters, role and settings share one query and one rerun. Leases and acknowledgements live in shared memory. A minute after its last subscription the worker ends, releasing its slot, and the next `kyber.subscribe` starts another.
- **The output plugin** (`src/decoder.c`), named `kyber`. A read set arrives as a non-transactional logical decoding message, written by `capture_end` or `kyber.watch`, and is applied at its place in the WAL. Each change is matched inside the server: a new row in a range, an old row in one under `REPLICA IDENTITY FULL`, or the key of a row a scan returned. One line goes out per commit that reached a subscription, `H <xid> <lsn> <sub>,<sub>`. Only the slot's own login role registers read sets on it; another role's are ignored, and a malformed one is answered `X <sub> <reason>` and watches everything. Read sets are indexed by the values of their equalities and the keys of the rows they returned, so a change is checked against the read sets it can reach rather than all of them ([../docs/design.md](../docs/design.md#matching-at-scale)).

| Function | What it does |
| --- | --- |
| `kyber.capture_begin()` | Starts recording what this backend's queries read |
| `kyber.capture_end(slot, sub) → text` | Stops, registers the read set on the slot for the subscription, returns it as JSON (`relations`, `refused`) |
| `kyber.capture_reset()` | Forgets a capture, as after an error |
| `kyber.watch(slot, sub, readset)` | Registers a read set given as text, such as a provisional one |
| `kyber.unwatch(slot, sub)` | Forgets a subscription |
| `kyber.subscribe(channel, query, params, settings, as_role) → (id, epoch)` | Preloaded: makes a query live inside the server, as the caller or a role it may `SET ROLE` to, with settings (`{name, value, …}`); its results go to the channel |
| `kyber.next(channel, after, wait_ms, epoch, until_lsn) → setof (seq, sub, body)` | The channel's results after `after`, waiting up to `wait_ms` for one, or, given `until_lsn`, until the worker has queued every result of every commit before it, which a last row for sub `-1` says (`{"processed": lsn}`); acknowledges everything up to `after`. A body is the first result (`cols`, `rows`), a change (`edits`, empty when commits reached it and changed nothing), or an `error`; with `txids` |
| `kyber.unsubscribe(id)` | Ends a subscription |
| `kyber.position() → pg_lsn` | A WAL position past the commit of every transaction visible now, flushed: a live query has caught up once the worker (or the stream) passes it |
| `kyber.log_standby_snapshot() → pg_lsn` | On a primary: logs its running transactions, which a logical slot being made on a standby waits for; `pg_log_standby_snapshot()` for any role |
| `kyber.server() → text` | Whether the extension is preloaded here, and its worker for this database: its pid, epoch, queries, subscriptions, reruns so far and how far it has processed, what waits in shared memory (`undelivered_bytes`, `evictions`), whether it runs on a standby and is enabled here (`standby`, `enabled`), and the reruns a recovery conflict cancelled (`conflicts`) |
| `kyber.version() → text` | The extension's version |

The read set's text is documented in `src/kyber.h`; the protocol around it in [../docs/design.md](../docs/design.md).

## Test

```sh
make installcheck PG_CONFIG=… PGHOST=127.0.0.1 PGPORT=<port> PGUSER=postgres   # pg_regress: test/sql/capture.sql, test/sql/decode.sql
```
