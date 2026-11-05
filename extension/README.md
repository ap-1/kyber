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

`kyber.max_result_rows` (10,000 by default, 0 for no limit) is the most rows a live query's result may have, and `kyber.max_result_bytes` (8 MB by default, 0 for no limit) the most bytes of JSON text its rows may take: a subscription keeps the limits in force when it subscribed, and a result past either ends it with an error naming the setting. Only a superuser may change them, for the server, a role (`ALTER ROLE … SET`) or a session, so a role cannot raise its own.

`kyber.max_worker_memory` (64 MB by default, 0 for no limit) is the most one database's worker may hold in live queries: its read sets, a hash per row of each result, its plans and caches. Past it a new subscription is refused, and a query that grows past it ends, each with an error naming the setting; the others are unaffected. `kyber.server()` shows `memory` and `max_memory` in bytes. Only a superuser may change it, in the server's configuration, where a reload reaches a running worker, or with `ALTER DATABASE … SET`, which takes effect when the worker next starts. 64 MB holds about 5,000 live queries of 20 rows or 125 of 10,000 rows ([the measurements](../docs/design.md#what-the-worker-holds)).

## What it does

- **The observer** (`src/observer.c`). Between `kyber.capture_begin()` and `kyber.capture_end(slot, sub)`, every plan the backend starts is walked. An index or bitmap heap scan records the range of its scan keys each time they change, as terms that apply the index operator's own function to the column (so any type an index orders: text with its collation, uuid, timestamptz), and the replica identity key of each row it returns. Any other scan records the whole table. Parallel plans and index-only scans are turned off for the capture. The clock, `random()`, sequences, catalogs, unlogged and temporary tables, materialized views, foreign tables and writes are refused, with the reason in the capture's JSON.
- **The worker** (`src/worker.c`), with the extension preloaded. One per database, started by the first `kyber.subscribe`: it holds the database's one logical slot, decodes the WAL itself through the same matcher, reruns the queries a commit reaches in one `REPEATABLE READ` transaction with a subtransaction per query (its role, its settings, the observer), compares each result with the last, and writes the edits to an unlogged outbox that `kyber.next` reads. Subscriptions to the same statement, parameters, role and settings share one query and one rerun. Leases and acknowledgements live in shared memory. A minute after its last subscription the worker ends, releasing its slot, and the next `kyber.subscribe` starts another.
- **The output plugin** (`src/decoder.c`), named `kyber`. A read set arrives as a non-transactional logical decoding message, written by `capture_end` or `kyber.watch`, and is applied at its place in the WAL. Each change is matched inside the server: a new row in a range, an old row in one under `REPLICA IDENTITY FULL`, or the key of a row a scan returned. One line goes out per commit that reached a subscription, `H <xid> <lsn> <sub>,<sub>`. Only the slot's own login role registers read sets on it; another role's are ignored, and a malformed one is answered `X <sub> <reason>` and watches everything. Read sets are indexed by the values of their equalities and the keys of the rows they returned, so a change is checked against the read sets it can reach rather than all of them ([../docs/design.md](../docs/design.md#matching-at-scale)).

| Function | What it does |
| --- | --- |
| `kyber.capture_begin()` | Starts recording what this backend's queries read |
| `kyber.capture_end(slot, sub) → text` | Stops, registers the read set on the slot for the subscription, returns it as JSON (`relations`, `refused`) |
| `kyber.capture_reset()` | Forgets a capture, as after an error |
| `kyber.watch(slot, sub, readset)` | Registers a read set given as text, such as a provisional one |
| `kyber.unwatch(slot, sub)` | Forgets a subscription |
| `kyber.subscribe(channel, query, params, settings, as_role) → (id, epoch)` | Preloaded: makes a query live inside the server, as the caller or a role it may `SET ROLE` to, with settings (`{name, value, …}`); its results go to the channel |
| `kyber.next(channel, after, wait_ms, epoch, until_lsn) → setof (seq, sub, body)` | The channel's results after `after`, waiting up to `wait_ms` for one, or, given `until_lsn`, until the worker has written every result of every commit before it, which a last row for sub `-1` says (`{"processed": lsn}`); acknowledges everything up to `after`. A body is the first result (`cols`, `rows`), a change (`edits`, empty when commits reached it and changed nothing), or an `error`; with `txids` |
| `kyber.unsubscribe(id)` | Ends a subscription |
| `kyber.position() → pg_lsn` | A WAL position past the commit of every transaction visible now, flushed: a live query has caught up once the worker (or the stream) passes it |
| `kyber.server() → text` | Whether the extension is preloaded here, and its worker for this database: its pid, epoch, queries, subscriptions, reruns so far, and how far it has processed |
| `kyber.version() → text` | The extension's version |

The read set's text is documented in `src/kyber.h`; the protocol around it in [../docs/design.md](../docs/design.md).

## Test

```sh
make installcheck PG_CONFIG=… PGHOST=127.0.0.1 PGPORT=<port> PGUSER=postgres   # pg_regress: test/sql/capture.sql, test/sql/decode.sql
```
