# Running Kyber in production

Kyber is a preview, and runs inside your Postgres. This page covers what to set, who may start live queries, where the worker runs, what it holds, how to watch it, and what happens when it fails.

## The settings to know

Most of Kyber's settings can stay at their defaults. These six are the ones to look at before live queries see real traffic:

| Setting | Default | What it bounds | When to change it |
| --- | --- | --- | --- |
| `kyber.rerun_timeout` | none (0) | How long one run of a live query may take. One past it ends that live query with an error naming the setting | Set it. Each database's worker runs one query at a time, so with no limit, one slow query holds back every other live query in its database for as long as it runs |
| `kyber.max_worker_memory` | 64 MB | What one database's worker may hold: read sets, a hash per row of each result, plans and caches. Past it, a new live query is refused and one that grows ends, each with an error naming the setting | Raise it with the machine's memory, at about 6% of it ([sizing](#sizing-and-memory)) |
| `kyber.max_result_rows` and `kyber.max_result_bytes` | 10,000 rows, 8 MB | The size of one live query's result. A result past either ends its live query with an error naming the setting | Raise them for larger results. Each run holds its rows' text while it runs, and a whole result goes to each new subscriber |
| `kyber.delivery_memory` | 64 MB | Shared memory for results waiting to be read, across the server. A client that falls more than a quarter of it behind is told, and subscribes again | Raise it when `evictions` in `kyber.server()` grows |
| `kyber.rerun_max_share` | 10% | How much of the worker's time one live query may take. At 10, a run of 100 ms runs again no sooner than 900 ms later, however many commits reach it | Lower it to keep one busy query from crowding out the rest; raise it to let a query stay closer to its commits |
| `kyber.delta_path` | on | Whether a query whose rows each come from one table's row is answered by running it for the changed rows alone ([below](#delivered-states)) | Turn it off to have every change run the whole query |

Only a superuser may change them. Set one for the server with `ALTER SYSTEM` and a reload, which reaches a running worker:

```sh
sudo -u postgres psql -c "ALTER SYSTEM SET kyber.rerun_timeout = '5s'" -c "SELECT pg_reload_conf()"
```

```
ALTER SYSTEM
 pg_reload_conf 
----------------
 t
(1 row)
```

A session knows Kyber's settings only once it has loaded the library, so `SHOW kyber.rerun_timeout` fails with `unrecognized configuration parameter` until the session has called one of Kyber's functions, such as `SELECT kyber.version()`. Before Postgres 17, `ALTER SYSTEM SET kyber.…` needs `LOAD 'kyber'` first in that session.

For a single database, `ALTER DATABASE … SET` sets one, which takes effect when that database's worker next starts. The remaining settings, warnings about slow or delayed queries, the lock timeout, the delta path's checks and the pass gap, are in [the extension's README](../extension/README.md).

Postgres's own settings matter too:

| Setting | Why |
| --- | --- |
| `wal_level = logical` | Needed before Postgres 19. Postgres 19 switches logical WAL on at the first live query |
| `max_worker_processes`, `max_replication_slots` | Each database with live queries takes one worker and one slot, beside what the server uses them for otherwise. A live query past either limit gets an error naming it |
| `max_slot_wal_keep_size` | Bounds the WAL the worker's slot may hold back. Without it, a worker that falls far behind holds WAL until the disk is full. Past it, the worker ends, and every live query in its database subscribes again |

## Access to live queries

<!-- SLOT(lockdown): the tested section from the access lock-down work goes here. -->

> [!IMPORTANT]
> By default, any role that can log in may start a live query, as itself or as a role it may `SET ROLE` to. This section, with how to restrict that, is being written against the tested mechanism.

## Delivered states

Each state a live query delivers comes from Postgres in one of two ways:

- **A run.** The worker ran the whole statement, as the subscriber's role and settings, and the state is the result Postgres returned.
- **A probe, on the delta path.** For a statement whose rows each come from one row of one table, the worker runs the statement for the keys of the rows a commit changed, and merges the rows Postgres returned for those keys into the last state. Rows no commit changed are carried over.

Probed states are checked against runs. A statement new to the delta path runs as well as probes for its first 64 changes (`kyber.delta_probation`), and the run's result is the one delivered. After that, a query that took changes is run and compared once `kyber.delta_check_seconds` (60) have passed, and sooner while the worker has nothing else to do (`kyber.delta_scrub_share`). Any difference is logged as a `WARNING` naming the statement, counted in `kyber.server()`, repaired by a run, and takes that statement off the delta path until the server restarts.

## On a standby

From Postgres 16, live queries can run on a physical standby instead of the primary. The worker, its slot and its memory then live on the standby, and a crash of the worker restarts the standby rather than the primary.

1. Install the extension's files on both servers, and run `CREATE EXTENSION kyber` on the primary. Its catalogs replicate.
2. On the primary, set `wal_level = logical`, and `kyber.worker = off` to keep live queries off it.
3. On the standby, set `wal_level = logical` and `hot_standby_feedback = on`, and stream from a physical slot on the primary. These are the standby's own settings: `ALTER SYSTEM` on the primary does not reach it.
4. Point the driver's live queries at the standby. Every other statement stays on the primary:

```ts
const db = new Postgres(primaryUrl, { live: standbyUrl });
```

The driver's `sync()` and `awaitTxId()` take their position from the primary, then wait for the standby to reach it. With `hot_standby_feedback`, a slow run on the standby holds vacuum back on the primary while it runs, and the worker's slot keeps WAL it has not decoded on the standby's disk, which `max_slot_wal_keep_size` on the standby bounds. A restart, a promotion or a lost slot on the standby makes each live query subscribe again. [The design](design.md#on-a-standby) has the details.

## Sizing and memory

Each database with live queries has one worker, which runs on one core. A live query's memory in the worker grows with its result's rows. Measured on Postgres 18.6, for a query over rows of about 100 bytes:

| Rows in each result | Per live query, delta path off | On it | Live queries in 64 MB, off, on |
| --- | --- | --- | --- |
| 1 | 6.6 KB | 7.8 KB | 10,100, 8,600 |
| 20 | 12.9 KB | 15.2 KB | 5,200, 4,400 |
| 100 | 31.1 KB | 40.4 KB | 2,200, 1,700 |
| 10,000 | 505 KB | 1,005 KB | 130, 67 |

Subscriptions to the same statement, parameters, role and settings share one query, so a thousand clients watching one result cost one query. A worker's resident memory is about 1.5 times what `kyber.max_worker_memory` counts, before the shared buffers it has touched. One run in progress is outside the limit: it holds its rows' text, up to `kyber.max_result_bytes`, and the bodies it writes, at most about four times that.

The limit is per database, so three databases with live queries can hold three times it. Set it at about 6% of the machine's memory: 256 MB on a machine with 4 GB, for example. [The design](design.md#what-the-worker-holds) has the measurements, and what Postgres keeps in a worker for good, which the worker gives back by ending and starting again.

A live query whose scan cannot use an index reads its table whole, and every write to that table runs it again. The `coarse` field of `kyber.server()` counts those queries, and `coarse_queries` names the commonest.

## `kyber.server()`

The function reports the worker of the database it runs in, as JSON. Any role may call it. Statement text is shown only to roles that `pg_stat_activity` would show it to. From the quickstart's database, with its one live query and one update to its row:

```sh
sudo -u postgres psql -Atc "SELECT jsonb_pretty(kyber.server()::jsonb)"
```

```json
{
    "epoch": 847583398177892,
    "plans": 1,
    "checks": 1,
    "coarse": 0,
    "deltas": 0,
    "memory": 2723672,
    "probes": 1,
    "reruns": 2,
    "scrubs": 0,
    "worker": 170,
    "batches": 2,
    "enabled": true,
    "queries": 1,
    "standby": false,
    "decoding": 49024,
    "families": 0,
    "off_path": 0,
    "recycles": 0,
    "conflicts": 0,
    "evictions": 0,
    "preloaded": false,
    "processed": "0/1C7EA40",
    "max_memory": 67108864,
    "delta_breaks": 0,
    "delta_checks": 0,
    "last_recycle": null,
    "delta_queries": 1,
    "request_bytes": 0,
    "subscriptions": 1,
    "coarse_queries": [
    ],
    "family_queries": 0,
    "delta_mismatches": 0,
    "probation_passes": 1,
    "undelivered_bytes": 0,
    "probation_failures": 0,
    "delta_revalidations": 0
}
```

The fields to watch:

| Field | What it says |
| --- | --- |
| `worker`, `waiting` | The worker's process id, 0 when none runs, and what it waits for while it makes its slot, such as open transactions |
| `queries`, `subscriptions` | Live queries the worker runs, and the subscriptions sharing them |
| `memory`, `max_memory` | What the worker holds, against `kyber.max_worker_memory`, in bytes |
| `coarse`, `coarse_queries` | Queries whose last run read a table whole, so that every write to it runs them, and the commonest of their statements. Without its index on `owner`, the quickstart's query counts here |
| `undelivered_bytes`, `evictions` | Results waiting to be read, and clients dropped for falling behind |
| `delta_mismatches`, `probation_failures`, `off_path` | Probed states that differed from a run, and the statements taken off the delta path for it. Each should stay at 0 |
| `recycles`, `last_recycle` | Times the worker ended to give back memory Postgres keeps for good |

[The extension's README](../extension/README.md) lists every field. The view `pg_stat_activity` shows the statement the worker is running, under `backend_type = 'kyber worker'`, and `pg_cancel_backend` on the worker ends that run and its live query.

## Upgrading and uninstalling

The worker's slot is temporary: nothing of it outlives the worker, so a stopped server holds none.

- **A new build of Kyber.** Install its files, then restart Postgres, so that the worker and every session load the same build.
- **A new Postgres major version, with `pg_upgrade`.** Build and install Kyber for the new version, then run `pg_upgrade` as usual. No slot is in its way.
- **Uninstalling.** Run `DROP EXTENSION kyber` in each database that has it, and remove `kyber` from `shared_preload_libraries` if you added it. Lower `wal_level` too if nothing else needs it.

Dropping a database is refused while its worker runs, even `WITH (FORCE)`, since the worker's slot is active. Running `ALTER DATABASE … ALLOW_CONNECTIONS false` ends the worker, and the drop works once it has ended:

```sh
sudo -u postgres psql -c "ALTER DATABASE waitdemo ALLOW_CONNECTIONS false"
sudo -u postgres psql -c "DROP DATABASE waitdemo"
```

```
ALTER DATABASE
DROP DATABASE
```

With `shared_preload_libraries = 'kyber'` and a restart, `DROP DATABASE` works at once; [the extension's README](../extension/README.md#preloading) lists what else the preload changes.

## Worker crashes

The worker is a process inside Postgres. If it dies abnormally, from a bug or the out-of-memory killer, Postgres treats that as possible shared-memory corruption, as it does for any extension's process: it ends every session on the server and recovers. In a run on Postgres 18, after the worker was killed with `SIGKILL`, the server's log read:

```
LOG:  background worker "kyber worker" (PID 69) was terminated by signal 9: Killed
LOG:  all server processes terminated; reinitializing
LOG:  database system was not properly shut down; automatic recovery in progress
```

An unrelated session got `the database system is in recovery mode`. The live query in that run connected again by itself, subscribed again, and caught up 1.2 s after the kill, with its result delivered whole as a resync.

To keep this risk off your primary, run the worker [on a standby](#on-a-standby). The `kyber.max_worker_memory` limit keeps the worker's own memory from growing until the out-of-memory killer takes it. A query that ignores its timeout is a different case: the worker ends cleanly, without a crash, every client subscribes again, and the next worker refuses that query.
