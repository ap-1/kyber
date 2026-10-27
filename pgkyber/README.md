# pgkyber

A Postgres extension for live queries: it records what each live query read, and matches every committed change against it inside the server, so only the commits that change a result leave it. `kyberpg` uses it when the database has it; without it, `kyberpg` falls back to Postgres's own logical decoding at table level.

## Install

```sh
make PG_CONFIG=/path/to/pg_config && make install PG_CONFIG=/path/to/pg_config     # Postgres 14 to 18
```

```sql
-- wal_level = logical, then, as a superuser:
CREATE EXTENSION pgkyber;
-- Replication connections may load only the output plugins this setting lists:
ALTER SYSTEM SET output_plugin_libraries = 'pgoutput', 'test_decoding', 'pgkyber';
SELECT pg_reload_conf();
```

No `shared_preload_libraries` and no restart: the observer's hooks load in a backend when it first calls the extension, and the output plugin loads in the walsender that streams it.

## What it does

- **The observer** (`src/observer.c`). Between `kyber.capture_begin()` and `kyber.capture_end(slot, sub)`, every plan the backend starts is walked. An index or bitmap heap scan records the range of its scan keys each time they change, as terms that apply the index operator's own function to the column (so any type an index orders: text with its collation, uuid, timestamptz), and the replica identity key of each row it returns. Any other scan records the whole table. Parallel plans and index-only scans are turned off for the capture. The clock, `random()`, sequences, catalogs, unlogged and temporary tables, materialized views, foreign tables and writes are refused, with the reason in the capture's JSON.
- **The output plugin** (`src/decoder.c`), named `pgkyber`. A read set arrives as a non-transactional logical decoding message, written by `capture_end` or `kyber.watch`, and is applied at its place in the WAL. Each change is matched inside the server: a new row in a range, an old row in one under `REPLICA IDENTITY FULL`, or the key of a row a scan returned. One line goes out per commit that reached a subscription, `H <xid> <lsn> <sub>,<sub>`. Only the slot's own role registers read sets on it; another's are refused with `X <sub> <reason>`.

| Function | What it does |
| --- | --- |
| `kyber.capture_begin()` | Starts recording what this backend's queries read |
| `kyber.capture_end(slot, sub) → text` | Stops, registers the read set on the slot for the subscription, returns it as JSON (`relations`, `refused`) |
| `kyber.capture_reset()` | Forgets a capture, as after an error |
| `kyber.watch(slot, sub, readset)` | Registers a read set given as text, such as a provisional one |
| `kyber.unwatch(slot, sub)` | Forgets a subscription |
| `kyber.version() → text` | The extension's version |

The read set's text is documented in `src/pgkyber.h`; the protocol around it in [../docs/design.md](../docs/design.md).

## Test

```sh
make installcheck PG_CONFIG=… PGHOST=127.0.0.1 PGPORT=<port> PGUSER=postgres   # pg_regress: test/sql/capture.sql, test/sql/decode.sql
```
