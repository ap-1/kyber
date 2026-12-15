# Running Kyber in production

Kyber is a preview, and runs inside your Postgres. This page covers what to set, who may start live queries, post-quantum TLS, where the worker runs, what it holds, how to watch it, and what happens when it fails.

## The settings to know

Most of Kyber's settings can stay at their defaults. These seven are the ones to look at before live queries see real traffic:

| Setting | Default | What it bounds | When to change it |
| --- | --- | --- | --- |
| `kyber.rerun_timeout` | 10 s | How long one run of a live query may take. One past it ends that live query with an error naming the setting | Lower it to what the slowest live query needs. Each database's worker runs one query at a time, so one slow query holds back every other live query in its database for as long as it runs. At 0 there is no limit. It can also be set per role ([per-role limits](#per-role-limits)) |
| `kyber.max_worker_memory` | A sixteenth of the server's memory | What one database's worker may hold: read sets, a hash per row of each result, plans and caches. Past it, a new live query is refused and one that grows ends, each with an error naming the setting | Lower it when several databases run live queries, since each database's worker takes a sixteenth ([sizing](#sizing-and-memory)) |
| `kyber.max_result_rows` and `kyber.max_result_bytes` | 100,000 rows, 8 MB | The size of one live query's result. A result past either ends its live query with an error naming the setting | [Page with `LIMIT`](../kybersql/README.md#paging), or raise them for larger results. Each run holds its rows' text while it runs, and a whole result goes to each new subscriber |
| `kyber.delivery_memory` | 64 MB | Shared memory for results waiting to be read, across the server. A client that falls more than a quarter of it behind is told, and subscribes again | Raise it when `evictions` in `kyber.server()` grows |
| `kyber.rerun_max_share` | 10% | How much of the worker's time one live query may take. At 10, a run of 100 ms runs again no sooner than 900 ms later, however many commits reach it. A query whose runs take under 1 ms waits only while another live query waits for the worker. | Lower it to keep one busy query from crowding out the rest; raise it to let a query stay closer to its commits |
| `kyber.delta_path` | on | Whether a query whose rows each come from one table's row is answered by running it for the changed rows alone ([below](#delivered-states)) | Turn it off to have every change run the whole query |
| `kyber.delta_aggregates` | maintain | How a change reaches an aggregate query: `maintain` keeps each group's aggregates, `probe` reads the changed groups through the statement, and `off` runs the query | Set `probe` or `off` to rule the kept aggregates out while looking into a result |
| `kyber.delta_members` | 100,000 rows | For an aggregate query on a table whose replica identity is neither `FULL` nor holds the grouping columns, how many rows the worker remembers the group of, so that an update or a delete changes its group alone. For a query whose sublink equates a column outside its table's replica identity, or an aggregate query whose joins read one, how many of that table's rows it remembers the values of. A map that is quick to read is made right after the query's first run; a larger one after the first update or delete that needs it, which runs | Raise it for larger tables, or set `REPLICA IDENTITY FULL` on the table, which needs no memory and lets an update move the kept aggregates without reading the group |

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
| `max_worker_processes`, `max_replication_slots` | Each database with live queries takes one worker and one slot, beside what the server uses them for otherwise. A live query past either limit gets an error naming it. [Loss windows](#loss-windows) take one more worker for the server, and [expiry](#expiry-and-connections) and [coalesced writes](#coalesced-writes) one for the server and one for each database with something to expire or write |
| `max_slot_wal_keep_size` | Bounds the WAL the worker's slot may hold back. Without it, a worker that falls far behind holds WAL until the disk is full. Past it, the worker ends, and every live query in its database subscribes again |

## Access to live queries

By default, any role that can log in may start a live query. A lock-down limits that to the roles you grant, and per-role settings bound what one role's live queries can cost the others.

### The default

Every role that can log in may start a live query: the install grants kyber's functions to `PUBLIC`, as Postgres does for any function. Each of those functions shows no ACL until one is set:

```text
=# select p.oid::regprocedure as function, p.proacl from pg_proc p where p.pronamespace = 'kyber'::regnamespace order by 1;
                        function                        | proacl
--------------------------------------------------------+--------
 kyber.version()                                        |
 kyber.subscribe(bigint,text,text[],text[],regrole)     |
 kyber.unsubscribe(bigint)                              |
 kyber.next(bigint,bigint,integer,bigint,pg_lsn,bigint) |
 kyber."position"()                                     |
 kyber.log_standby_snapshot()                           |
 kyber.server()                                         |
(7 rows)
```

### Live queries for some roles only

Revoke the functions from `PUBLIC` and grant them to the roles that may, in each database that has the extension:

```sql
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber TO app;
```

```text
REVOKE
GRANT
                        function                        |                proacl
--------------------------------------------------------+--------------------------------------
 kyber.version()                                        | {postgres=X/postgres,app=X/postgres}
 kyber.subscribe(bigint,text,text[],text[],regrole)     | {postgres=X/postgres,app=X/postgres}
 kyber.unsubscribe(bigint)                              | {postgres=X/postgres,app=X/postgres}
 kyber.next(bigint,bigint,integer,bigint,pg_lsn,bigint) | {postgres=X/postgres,app=X/postgres}
 kyber."position"()                                     | {postgres=X/postgres,app=X/postgres}
 kyber.log_standby_snapshot()                           | {postgres=X/postgres,app=X/postgres}
 kyber.server()                                         | {postgres=X/postgres,app=X/postgres}
(7 rows)
```

A role left out gets Postgres's own error from SQL:

```text
shop=> select * from kyber.subscribe(1, 'select id, total from orders order by id');
ERROR:  permission denied for function subscribe
shop=> select kyber.server();
ERROR:  permission denied for function server
```

In kybersql, its `watch()` rejects with what to grant, and its ordinary queries go on:

```text
LiveError: This client's role may not use live queries: permission denied for kyber.subscribe(), which this database's administrator has revoked. GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber TO reporting allows it.
```

What the grant covers:

- **The role that calls `kyber.subscribe` needs it**, directly or through a role it inherits from. With `sql.as({ role })`, that is the client's own login role. The role a query runs as needs no grant of its own, and a role that may only `SET ROLE` to a granted role, without inheriting from it, is refused.
- **A role that loses it loses its live queries.** A `REVOKE`, or a membership revoked that the grant came through, ends each live query that role started at the worker's next pass, with the reason; other roles' live queries go on:

  ```text
  LiveError: permission denied for function subscribe: role "app" may no longer start live queries, so the ones it started end. GRANT EXECUTE ON FUNCTION kyber.subscribe TO app allows it again
  ```

- **The driver calls the other functions too**, so grant them all. Without `kyber.next` no result arrives, and without `kyber.position` the driver's `sync()` fails. Without `kyber.unsubscribe`, `kyber.server` or `kyber.log_standby_snapshot` a live query goes on: the worker drops a subscription its client stops reading, and the last two only help a standby's first worker start on a quiet primary.

### Dumps, updates and reinstalls

| What happens | The lock-down |
| --- | --- |
| `pg_dump`, then `pg_restore` into another database | Kept: the dump carries the `REVOKE` and `GRANT` |
| `ALTER EXTENSION kyber UPDATE` | Kept, as long as the update script replaces these functions in place, which keeps their grants |
| `DROP EXTENSION kyber`, then `CREATE EXTENSION kyber` | Lost: the functions are granted to `PUBLIC` again, so apply the lock-down again in the same migration |

### Per-role limits

All of a database's live queries rerun in one worker, one at a time, so one slow query holds every other's while it runs. A superuser can bound a role's reruns with settings set for it:

```sql
ALTER ROLE app SET kyber.rerun_timeout = '5s';     -- a rerun past it ends that live query, saying so
ALTER ROLE app SET kyber.rerun_max_share = 5;      -- each of its queries takes at most 5 % of the worker's time
```

```text
ALTER ROLE
ALTER ROLE
 setrole | setdatabase |                    setconfig
---------+-------------+--------------------------------------------------
 app     |           0 | {kyber.rerun_timeout=5s,kyber.rerun_max_share=5}
(1 row)
```

- **Whose settings count:** the role that calls `kyber.subscribe`, taken as it subscribes, and the role a query runs as, through `sql.as({ role })`. Settings made with `ALTER ROLE … IN DATABASE` work as for any setting.
- **They only tighten.** A query is held to the tightest of the server's, the database's and both roles' values, so a looser one set for a role changes nothing.
- **A role cannot lift them.** Only a superuser sets either, in a session or through `as.settings`:

  ```text
  shop=> set kyber.rerun_timeout = 0;
  ERROR:  permission denied to set parameter "kyber.rerun_timeout"
  ```

  Where kyber is not preloaded, the same `SET` succeeds in a new session as a placeholder, and loading kyber in that session refuses it with `WARNING:  permission denied to set parameter "kyber.rerun_timeout"`, keeping the role's value.

- **A statement timeout is no bound.** A `statement_timeout` set for a role also limits that role's reruns, but a subscriber can set it back to 0, as in any session.
- **The share is per query.** It bounds each of a role's queries, not the role's queries together.

A rerun past the timeout ends its live query:

```text
LiveError: The live query ran past kyber.rerun_timeout (300 ms)
```

Measured on Postgres 18.6: one role's live query counting 200 million rows, beside another role's live query on a one-row table. The time from the other role's write to its live query's result, while the count ran, over three runs of each setup and four with no timeout:

| Setup | While the count ran |
| --- | --- |
| `kyber.rerun_timeout = 0` | 26,416 to 37,481 ms |
| Lock-down, counting role not granted | 2 to 12 ms; the count is refused |
| `kyber.rerun_timeout = '200ms'` for the counting role | 3 to 17 ms; the count ended at 200 ms, before the write |

With the timeout, the stall a role can cause is at most its timeout, since the worker runs nothing else meanwhile and a rerun past it ends.

## Post-quantum TLS

Traffic recorded today can be read once a quantum computer breaks the key exchange that protected it. All of Kyber's traffic runs on the client's own connections, so TLS that agrees keys with ML-KEM covers it.

### The server

Postgres 18 and later offer ML-KEM once `ssl_groups` lists it, when built with OpenSSL 3.5 or later:

```sh
sudo -u postgres psql -c "ALTER SYSTEM SET ssl_groups = 'X25519MLKEM768:X25519:prime256v1'" -c "SELECT pg_reload_conf()"
```

The hybrid `X25519MLKEM768` pairs ML-KEM with X25519, so a session is never weaker than with X25519 alone. A client without it agrees keys with X25519, as before. Postgres's default lists only `X25519:prime256v1`, and Postgres 14 to 17 take a single curve in `ssl_ecdh_curve`, so they cannot offer ML-KEM. The `kyber-postgres` image sets it from 18.

To see what a server agrees, with OpenSSL 3.5 or later:

```sh
openssl s_client -starttls postgres -connect db.example.com:5432 -brief < /dev/null 2>&1 | grep group
```

```
Negotiated TLS1.3 group: X25519MLKEM768
```

### The client

On Node 22.20, 24.5 or later, whose OpenSSL is 3.5, kybersql offers ML-KEM over TLS. To refuse a server that does not agree keys with it:

```ts
const sql = postgres(url, { ssl: { ecdhCurve: "X25519MLKEM768" } });
```

An `ssl` object also verifies the server's certificate, against Node's CAs or its own `ca`. A live query's connections take the same options. Against a server without ML-KEM, connecting fails with TLS's `handshake failure` alert.

### The certificate

A certificate signed with ML-DSA keeps a quantum computer from posing as the server, and kybersql verifies one like any other. SCRAM's channel binding hashes the certificate with its signature's hash function, and ML-DSA names none. So kybersql logs in without the binding under the default `channel_binding=prefer`, and refuses under `require`. Through Postgres 19, psql and other libpq clients fail that login with `could not find digest for NID UNDEF` unless given `channel_binding=disable`.

## Delivered states

Each state a live query delivers comes from Postgres in one of two ways:

- **A run.** The worker ran the whole statement, as the subscriber's role and settings, and the state is the result Postgres returned.
- **A probe, on the delta path.** For a statement whose rows each come from one row of one table, the worker runs the statement for the keys of the rows a commit changed, and merges the rows Postgres returned for those keys into the last state. Rows no commit changed are carried over.
- **A group, for an aggregate.** For a statement that groups one table's rows by its columns, a commit names the groups its rows left and joined, and only those groups' rows are replaced. The worker keeps each group's `count`, `sum`, `avg`, `min`, and `max` as Postgres's own aggregate states, moved by Postgres's own functions, and reads a group's rows again where those cannot say what is left. Other aggregates are read through the statement, one group at a time ([the design](design.md#the-delta-path)).

Probed and kept states are checked against runs. A query that took changes is run and compared once `kyber.delta_check_seconds` (60) have passed. One whose run takes under 50 ms is checked sooner, while the worker has nothing else to do (`kyber.delta_scrub_share`): within milliseconds on a quiet server. Until its check, a client holds the state as the path built it. Any difference is logged as a `WARNING` naming the statement, counted in `kyber.server()`, repaired by a run, and takes that statement off the delta path until the server restarts.

## Loss windows

A table can trade durability for commit speed, by a bound its owner names ([the rules](../extension/README.md#loss-windows)). A transaction that writes only such tables commits without waiting for the disk.

```sql
SELECT kyber.loss_window('cursors', '50 ms');
```

- **What a crash takes back:** at most the last window of commits, and only of transactions that wrote nothing else. The WAL writer flushes on its own too, within three times `wal_writer_delay` (600 ms by default), so a longer window changes nothing.
- **What live queries see:** a commit once it is flushed, so within its window. Every state they show is flushed before they show it.
- **What it takes:** the preload, and one of `max_worker_processes` for the flusher from the first such commit on.
- **Failover:** a synchronous standby is not waited for either, so a failover can lose up to a window of commits.

## Coalesced writes

A table written many times a second by key, such as cursors or presence, can hold its writes for its loss window and write only the newest row for each key ([the rules](../extension/README.md#coalesced-writes)).

```sql
SELECT kyber.loss_window('cursors', '50 ms', coalesced => true);
```

- **What it saves:** one row version for each key a window, in one commit, which live queries see as one change.
- **What a crash takes back:** the writes still held, at most a window of them while the sweeper keeps up. A clean shutdown writes them first.
- **What it takes:** the preload; the database's sweeper, one of `max_worker_processes`; and shared memory for what is held, up to `kyber.coalesce_memory` (64 MB) across the server.
- **What the writer sees:** `INSERT 0 1` at once, and its row once the sweeper has written it. A write the table refuses then, by a policy or a constraint, is dropped, counted and logged.

## Expiry and connections

A table's rows can be deleted at the time in one of their columns, and rows that belong to one of the app's clients can end with it ([the rules](../extension/README.md#expiry-and-connections)).

```sql
SELECT kyber.expiry('sessions', 'expires_at');
```

- **How soon:** within `kyber.sweep_interval` (100 ms) of a row's time, while the sweeper keeps up. A connection's rows go within its proxy's lapse and a sweep of the process dying.
- **What it takes:** the preload; a launcher, one of `max_worker_processes` for the server; and a sweeper, one more, in each database with something to expire. With none free, the server's log says so once a minute, and rows stay until one is.
- **What it costs:** one delete a sweep for each table, each in its own transaction, through the index on the column. Live queries see each delete as a commit.
- **Locks and refusals:** a table locked for more than a second is passed over until the next sweep. In a deadlock with a client's statement, the sweeper gives way. A row a foreign key or a trigger holds stays while the others go. Either is in the server's log, once a minute per table. DDL that needs the database to itself, such as `DROP DATABASE`, stops its sweeper first.
- **A standby:** its rows go as the primary deletes them. Expiry is set on the primary.

## Unlogged tables

A table whose rows need not outlive a crash, such as presence, can be unlogged and still read live ([the rules](../extension/README.md#unlogged-tables)). It writes no WAL for its rows. Where kyber is preloaded, a transaction that writes only such tables commits without waiting for the disk.

```sql
CREATE UNLOGGED TABLE presence (user_id int PRIMARY KEY, room int NOT NULL);
SELECT kyber.track('presence');
```

- **What a crash takes back:** every row, as Postgres empties the table at recovery. Clients subscribe again and read it empty.
- **What it writes to the WAL:** 136 bytes for a transaction that upserts one row, its commit and a message naming the table, against 190 bytes for the same row in a logged table, on Postgres 18.
- **What the worker spends:** the matching of a logged table, and a flush of each commit's WAL, as the writer did not wait for it. At 1,000 one-row commits a second on Postgres 18, that came to 86 to 104 µs a row, against 71 to 76 µs for a logged table. Ticks of 1,000 rows cost 3.7 to 4.0 µs a row either way.
- **What it takes:** the preload, so that a write reaches only the queries whose rows it changes, and shared memory for the rows waiting for the worker, up to `kyber.tracked_memory` (64 MB) across the server. Without the preload, or past the limit, each write runs every live query on the table. Without the preload, each commit also waits for its flush, as a commit to a logged table does.
- **A file in the data directory:** `kyber_track.key`, the key that signs each transaction's message, made by the first write to a tracked table.
- **A standby:** Postgres reads no unlogged table there, so a live query that reads one can run only on the primary.

## On a standby

From Postgres 16, live queries can run on a physical standby instead of the primary. The worker, its slot and its memory then live on the standby, and a crash of the worker restarts the standby rather than the primary.

1. Install the extension's files on both servers, and run `CREATE EXTENSION kyber` on the primary. Its catalogs replicate.
2. On the primary, set `wal_level = logical`, and `kyber.worker = off` to keep live queries off it.
3. On the standby, set `wal_level = logical` and `hot_standby_feedback = on`, and stream from a physical slot on the primary. These are the standby's own settings: `ALTER SYSTEM` on the primary does not reach it.
4. Point the driver's live queries at the standby. Every other statement stays on the primary:

```ts
const sql = postgres(primaryUrl, { watchUrl: standbyUrl });
```

A live query's first result waits for the standby to replay every commit the primary had when the query was asked for, so a write or a `CREATE TABLE` that came just before it is in it. The driver's `sync()` takes its position from the primary, then waits for the standby to reach it. So does `awaitTxId()`, unless the standby has already shown that commit in a delivery or a [proof](design.md#catching-up). Families and the delta path run on the standby as on a primary. What else to know:

- **Conflicts:** one past `max_standby_streaming_delay` cancels the worker's transaction, never the worker, and its queries run again.
- **Vacuum:** with `hot_standby_feedback`, a slow run holds it back on the primary. The primary's `pg_replication_slots` shows the standby's `xmin` and `catalog_xmin`, which the worker holds until it exits, a minute after the last subscription.
- **Disk:** on the standby, `max_slot_wal_keep_size` bounds the WAL the worker's slot keeps.
- **Restarts:** a restart, a promotion or a lost slot on the standby makes each live query subscribe again.
- **Replay stalled:** a new live query that the standby can't catch up to within 10 seconds is refused, with how far replay got. So is every new live query on a standby kept behind by a `recovery_min_apply_delay` above 10 seconds.
- **Latency:** with the standby on the primary's machine, the median delivery came under 1 ms after the commit in every shape measured, against under 0.3 ms on the primary ([measured](design.md#on-a-standby)). Across machines, add the replication lag.

[The design](design.md#on-a-standby) has the details.

## Sizing and memory

Each database with live queries has one worker, which runs on one core. A live query's memory in the worker grows with its result's rows. Measured on Postgres 18.7, for a query over rows of about 100 bytes:

| Rows in each result | Per live query, delta path off | On it, after a change | Live queries in 64 MB, off, on |
| --- | --- | --- | --- |
| 1 | 6.6 KB | 9.2 KB | 10,000, 7,200 |
| 20 | 9.7 KB | 15.3 KB | 6,800, 4,300 |
| 100 | 12.7 KB | 23.3 KB | 5,100, 2,800 |
| 10,000 | 201 KB | 630 KB | 325, 104 |

Subscriptions to the same statement, parameters, role and settings share one query, so a thousand clients watching one result cost one query. Queries that read the same rows, such as one per user under row-level security, share the worker's index of those rows' keys: 24 queries of the same 10,000 rows hold 223 KB each. A worker's resident memory is about 1.5 times what `kyber.max_worker_memory` counts, before the shared buffers it has touched. One run in progress is outside the limit: it holds its rows' text, up to `kyber.max_result_bytes`, and the bodies it writes, at most about four times that.

By default the limit is a sixteenth of the server's memory, and at least 16 MB: 256 MB on a machine with 4 GB. The server's memory is the machine's, or a container's or systemd unit's limit below it, read when the worker starts and at each reload. `max_memory` in `kyber.server()` shows the limit in force. The limit is per database, so three databases with live queries can hold three times it. [The design](design.md#what-the-worker-holds) has the measurements, and what Postgres keeps in a worker for good, which the worker gives back by ending and starting again.

A live query whose scan cannot use an index reads its table whole, and every write to that table runs it again. The `coarse` field of `kyber.server()` counts those queries, and `coarse_queries` names the commonest.

## `kyber.server()`

The function reports the worker of the database it runs in, as JSON. Any role with `EXECUTE` on it may call it, every role until a [lock-down](#live-queries-for-some-roles-only). Statement text is shown only to roles that `pg_stat_activity` would show it to. From the quickstart's database, with its one live query and one update to its row:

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

The probe and run timings (`probe_ms`, `run_ms` and their waits), `off_path_statements`, `pass_gap_ms`, `gap_waits`, `delta_rests`, `delta_rest_holds`, `delta_returns`, `maintained`, `folds`, `member_seeds`, `whole_folds`, `turns`, `parallel_runs`, `replay_waits`, and `replay_misses` came after this capture.

The fields to watch:

| Field | What it says |
| --- | --- |
| `worker`, `waiting` | The worker's process id, 0 when none runs, and what it waits for while it makes its slot, such as open transactions |
| `queries`, `subscriptions` | Live queries the worker runs, and the subscriptions sharing them |
| `memory`, `max_memory` | What the worker holds, against `kyber.max_worker_memory`, in bytes |
| `coarse`, `coarse_queries` | Queries whose last run read a table whole, so that every write to it runs them, and the commonest of their statements. Without its index on `owner`, the quickstart's query counts here |
| `undelivered_bytes`, `evictions` | Results waiting to be read, and clients dropped for falling behind |
| `delta_mismatches`, `off_path` | Probed states that differed from a run, and the statements taken off the delta path for it. Each should stay at 0. `probation_passes` and `probation_failures` are deprecated, always 0, and gone in 0.2.0 |
| `recycles`, `last_recycle` | Times the worker ended to give back memory Postgres keeps for good |
| `parallel_runs` | Runs that launched a parallel worker: a run alone plans as a client's would once a run of it read every table whole ([runs in parallel](design.md#runs-in-parallel)). Each takes its workers from `max_parallel_workers` and `max_worker_processes`, which the database's clients share, and with none free runs serial |
| `batches`, `turns` | Batches the worker ran, and the transactions they ran in: one a batch on a primary, and on a standby one more after each run that calls a function of the database's own |
| `conflicts`, `replay_waits`, `replay_misses` | On a standby: transactions a recovery conflict cancelled, whose queries ran again; turns that waited for replay to finish a record their snapshot may show; and of those, the ones it did not finish in time, where a probe's query runs instead |
| `loss_windows` | When preloaded: `commits` that did not wait for their flush, the flusher's `flushes`, and its pid, `flusher`, null while none runs |
| `expiry` | When preloaded: this database's sweeper, `sweeper`, null while none runs, and the rows it has deleted since it started, `swept` |
| `coalesced` | When preloaded: the bytes of coalesced writes `waiting` across the server, and the writes `written` and `dropped` since it started |
| `tracked` | When preloaded: the bytes of tracked tables' rows `waiting` across the server, and the transactions since it started whose rows waited in shared memory, `queued`, or reached every live query on their tables, `whole` |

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
