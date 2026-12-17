# Reviewing a change to the extension

Each rule below is a Postgres contract that a past bug in `extension/src` broke. Each names the bug that taught it, the commit that fixed it, and how to check new code against it.

- **Which rules to read:** those for the parts of Postgres a change touches.
- **When a review finds a new bug of this kind:** add its rule here, with the commit that fixes it.
- **What a review cannot see:** sanitizers and assertions find what reading misses. Run the crash hunt (`test/hunt/README.md`) on any change that could crash a server.

## Memory

A Postgres function allocates in whatever memory context is current when it is called. These rules are about which context that is, and how long it lives.

### Allocations made inside Postgres calls

Make the context current at a call live as long as whatever keeps the result. A reader or decoder keeps some of what it allocates between calls.

- **Taught by:** the probe's catch-up read WAL with the batch's context current. On Postgres 14 the WAL reader kept record buffers there, so the batch's end left the next record written into freed memory: a use after free, and a segfault on x86-64 Linux (826fdcf).
- **Check:**
  - Every `XLogReadRecord` and `LogicalDecodingProcessRecord` call runs in `dctx->context`, through `decode_to`.
  - For any other call on a Postgres object that lives across batches, name the context current at the call and when it is reset.

### Allocations in loops and long-lived contexts

Put anything allocated per pass, per row or per commit in a context that is reset at that boundary, or free it explicitly.

- **Taught by:**
  - The main loop allocated 32 KB a second in `TopMemoryContext`, and each query's list of commits grew for its whole life (bc85d80).
  - A capture kept a row key's text for every row its scans returned (ee85ccd).
  - TOAST values flattened for a change stayed in the changes' memory, 8 MB a second (3b3a164).
- **Check:**
  - For each `palloc`, `lappend` or Postgres call that returns memory inside a loop, name the context and when it is reset.
  - Run the leak soak (`test/hunt/leak.ts`) on any change that keeps something.

### Memory Postgres frees without telling Kyber

Keep no pointer into memory Postgres owns past that memory's lifetime. Copy what you keep, and clear any process-wide pointer from a reset callback.

- **Taught by:**
  - A decoding error freed the plugin's state without its shutdown callback, and the relcache callback read that freed state at the next invalidation (be62cda).
  - A `DeltaPlan` kept pointers to the constants, targets and limit of a plan that was freed after its run (a799a9a).
  - The coalesced writes' apply allocated its list of writes after `SPI_connect`, in SPI's procedure context, and read it after `SPI_finish` had deleted that context. The crash hunt's AddressSanitizer caught it in the sweeper before coalesced writes shipped.
- **Check:**
  - For each pointer stored in a static or in a structure that outlives the call, name who frees what it points to.
  - A static that a callback reaches is cleared through `MemoryContextRegisterResetCallback`.
  - Anything kept from a plan or a tuple is copied into Kyber's own context.
  - Between `SPI_connect` and `SPI_finish` the current context is SPI's: anything read after `SPI_finish` comes from `SPI_palloc` or from a context named at the call.

### Values kept past the statement that read them

A value the worker keeps past the statement that read it is whole, in Kyber's own memory. A varlena read from a table may be a pointer into its TOAST table, which is good for that snapshot only, and a state whose type is `internal` is whatever its functions allocated, which only its memory context frees.

- **Taught by:**
  - A kept `min` or `max` state copied its first input as the scan handed it over, a TOAST pointer, and read it under later snapshots. A review caught it before aggregates on the delta path shipped.
  - A group's `numeric` sum state was let go at each read of the group again, and nothing freed it: 1 MB for 11 groups after 1,500 changes. The same review caught it.
- **Check:**
  - A varlena copied into anything that outlives the statement goes through `detoast_external_attr` first (`keep_datum` in `maintain.c`).
  - For each `internal` state let go, name the context reset that frees it, and what bounds how many are let go before it (`KyberGroups.garbage`).

### Caches that never shrink

Postgres keeps some things for a process's whole life: the time zones it loaded, custom setting names, and the compiled bodies of functions since dropped. In the worker, every such thing a subscriber can name needs a bound.

- **Taught by:**
  - A subscriber naming a new time zone spelling each time filled the worker's budget for good (95d3a7e).
  - A worker full of such memory refused every new live query until it restarted (adac44e).
- **Taught by** (the same in Kyber's own lists):
  - A read set learned the key of every row a commit brought into its range, and for a statement on the path by group nothing took a key away again: 57 bytes an insert, for as long as the query lived. A review caught it before it shipped.
  - On the commit ring, the index of each query's row keys takes several times what its seeds take, and no budget counted it. A worker past its budget shed nothing for it (7693624d).
- **Check:**
  - For each value from a subscriber that Postgres looks up or loads (a zone, a setting, a function), name what bounds how many distinct values there can be.
  - For each list of Kyber's that a commit adds to, name what removes from it, or what bounds it (`DRel.nlearned`).
  - Whatever the worker keeps for one query is charged to that query (`budget_charge`, `ring_key_bytes`), and a run that would pass the budget leaves the path before it builds any of it.

### Shared memory an area keeps after a free

When the last piece of a size class's superblock is freed, Postgres keeps that superblock mapped for the next piece of that size (`dsa_free`). It holds nothing that Kyber's byte counts see, so no eviction frees it, yet it pins its segment.

- **Taught by:** four channels filled most of an 8 MB `kyber.delivery_memory` with 4 kB results, then read them all. The empty superblocks left behind pinned their segments, so no run of pages was long enough for a 7 MB result. With nothing queued anywhere, the worker evicted that result's channel, then refused the result made again as larger than shared memory. An audit found it, and the fix added this rule.
- **Check:** every allocation from one of Kyber's areas goes through `kyber_area_allocate`, which gives those superblocks back (`dsa_trim`) and tries once more before saying no.

## Errors and interrupts

Almost any Postgres call can raise an ERROR, and `ereport` at any level can check for interrupts. These rules are about what Kyber's own state looks like when that happens.

### State set before a call that can raise

Mark a structure ready only after every call that fills it has returned. Some of Postgres's callers swallow an ERROR and carry on, and that leaves a half-made structure in use.

- **Taught by:**
  - A term was marked ready before its catalog reads. A rolled-back streamed transaction failed one of those reads, the reorder buffer took the failure for the rollback and carried on, and the next change called a null function pointer (ac6f175).
  - A read set's intervals went into its table's tree before the rest of its indexing, and dropping its query took them out only once that indexing had finished. An error partway through `kyber_decoder_extend`, which the probe's catch carries on from, would have left intervals pointing at a freed read set, and the relations not reached yet with no read set at all. A review caught it before the range index shipped.
  - The same function's other links had the same gap. A watcher, an index entry and a group's count each went where others walk them, then into a `List` by which a drop finds them, and growing a `List` allocates. An error in between left the index pointing at memory the drop freed.
  - A probe recorded its outcome before it registered what it had read, and its catch leaves a query with an outcome alone. An error in the registration still delivered the result, and the next change to a row the probe had joined was missed. A performance audit found both, and the fix added these rules.
- **Check:**
  - Each flag or count that says ready, registered or held is set after the last call that can raise.
  - Before calling through a function pointer, show that it cannot still be NULL.
  - Nothing that can raise comes between linking something where others walk it and recording it where its owner's drop looks. A link inside the thing itself (`Watcher.next`, `Entry.next`) allocates nothing, where a `List` can.
  - A result is its query's to deliver only once what it read is watched.
  - A drop finds what a half-finished registration linked by what it holds (`w->spans`, `w->counted`), not by a flag set at the end. Until the registration finishes, its query is reached by every change (`st->all`), never by none.

### What a catch block reads

A catch block runs after work that stopped partway, on a path tests seldom reach. Read what it walks through the same checks the work used: a list gathered before the work can hold members that the work, or an earlier turn, took apart.

- **Taught by:**
  - A probe's catch read `m->delta->outcome` for each query of its batch. One of them had run earlier in the batch and left the delta path, which frees its delta state, and the worker crashed with SIGSEGV (b006bde).
  - The sweeper's catch copied a table's error with `pstrdup` after `AbortCurrentTransaction`, which leaves `TopMemoryContext` current. Each sweep that passed a locked table over kept 72 bytes there for good, about one a second for as long as the lock lasted. A soak that held rows locked found it.
  - The same probe's catch takes a lock's timeout for no failure and has the query probe again. A timeout while the probe's reads joined the read set left them there unwatched, and the next probe took them for watched. A review of the fix for the registration's other errors found it.
- **Check:**
  - For each list a `PG_CATCH` walks, name what can have freed or detached its members since the list was made, and read each member through the check the `PG_TRY` uses (`delta_usable`, not a bare `m->delta`).
  - After `RollbackAndReleaseCurrentSubTransaction`, the transaction's memory is current, not what was current before the subtransaction began. Switch back before keeping anything.
  - After `AbortCurrentTransaction`, `TopMemoryContext` is current. Whatever the catch allocates afterward goes in a named context (`MemoryContextStrdup(sweep_cxt, …)`), never with a bare `palloc` or `pstrdup`.
  - Where a catch tells one error from another, what the work left half done is undone on every branch, the retry's too.
  - A new error path that a test cannot reach without help gets a fault-build setting that plants the error (`kyber.probe_faults`, `kyber.delta_faults`), and a test. `kyber.extend_faults` fails every allocating call of a read set's extension in turn, calls added to `decoder.c` later among them, for want of memory at 1 and by a lock's timeout at 2.

### Errors raised in the output plugin

An ERROR that leaves a decoding callback ends the worker, and the worker that replaces it decodes the same change. Nothing a subscriber registers may raise out of the plugin: stop the error where it is raised, and count what raised as a match.

- **Taught by:** a read set's term raised as a commit was decoded. A composite's value no longer read after `ALTER TYPE … ADD ATTRIBUTE` (`wrong number of columns`), an enum's after its label was renamed in the writing transaction, and a `LIKE` whose pattern ends in an escape raised on the first row it met. Each ended the worker for every live query of the database, again at every restart (6cf5f63).
- **Check:**
  - For each call the plugin makes with a subscriber's value or function (a receive function, an operator, a send function), name what it can raise and where that error stops.
  - A catch that swallows an error passes on `ERRCODE_TRANSACTION_ROLLBACK`, which is how the reorder buffer learns that a streamed transaction rolled back, and with it a cancel that is not its own limit's, a shutdown, a resource or I/O error and a damaged page (`term_fault`).
  - It puts back `InterruptHoldoffCount` and `QueryCancelHoldoffCount`, which the error zeroed, and the memory context.
  - It has no subtransaction to roll back, so name what the failed call can leave behind and what releases it. A function in C that is immutable, not `SECURITY DEFINER` and has no `SET` leaves a catalog read's pins and locks, which the replayed transaction's abort releases.
  - What it falls back to is a match, never a non-match.

### Time spent in the output plugin

Decoding is every live query's, and `kyber.rerun_timeout` does not apply to it. Bound what one subscriber's value can cost there, and count what passes the bound as a match.

- **Taught by:**
  - A read set's term was called with no limit as a commit was decoded. One `jsonb` array of 40,000 numbers held against another took 10 s in a call that takes no cancel, and a `jsonpath` of ten `.**` steps over a row of 100 nested arrays, 201 bytes, was asked for about 10^13 items. Every live query of the database waited behind it.
  - Counted as a match, the nested row went to the delta path's probe, which called the same function on it in the executor for the whole of `kyber.rerun_timeout`.
  - The first test of the size limit measured a run. With 2,001 keys to look up, the planner read the table by its primary key, no term was recorded, and the test failed on both builds for that reason.
  - On the commit ring no plugin presumes the match, and a probe called the same `jsonpath` term for the whole of `kyber.rerun_timeout` on every change. A probe there now has a bound of its own (7693624d). Its first floor, 100 ms, sent a probe that reads a 100 MB value to a run on every change.
- **Check:**
  - For each call the plugin makes with a subscriber's value or function, name what bounds its time: the size it is given (`TERM_WORK`), or a limit whose cancel the function takes (`TERM_MS`).
  - A limit that lets cancels through holds them off again on every way out, and takes back a cancel that no call took (`term_stop`).
  - A cancel that is not the limit's marks no term. In the worker it is dropped, as any cancel outside a rerun is, and the row counts as a match. In any other session it is passed on.
  - A match the plugin presumes goes to a run and never to a probe (`term_presumed`). A probe asks about the one row by its key, where a run's index decides which rows the function sees.
  - A test of a term's limit first asserts that its query has the term: its statement is not among `coarse_queries` in `kyber.server()`.
  - The commit ring's worker weighs a frame's rows against its queries' filter terms with no time limit either. A term there costs a row a bounded amount by its type alone: a scalar's comparison, or an array's against a literal of at most `HYBRID_ARRAY_ITEMS` elements, on a row's array stored uncompressed, which a page bounds. A compressed one is not unpacked, and the term refuses nothing.
  - A probe on the commit ring runs within `probe_cap_ms`: ten times its statement's last run, and at least a second. One that passes it gives way to a run, and the query's changes run until its runs take longer than that (`probe_overran_ms`).

### Spinlocks and shared references

Under a spinlock, run nothing that can allocate, raise or check for interrupts. Hold interrupts off while a process holds a reference to shared memory that only it can release.

- **Taught by:**
  - `kyber.server()` formatted its JSON under the spinlock, where an out-of-memory error would have left the spinlock held.
  - An `ereport(LOG)` checked interrupts while a body's text was referenced, so a SIGTERM there kept the text counted until a restart (5c31744).
- **Check:**
  - Between `SpinLockAcquire` and `SpinLockRelease` there are only plain loads and stores.
  - Code that holds a shared body's reference runs under `HOLD_INTERRUPTS`.

### Cancels and terminations

Decide where the worker accepts a cancel, and hold cancels off everywhere else, except across a wait that only a cancel can end. An exit outside a transaction must clean up what a transaction's abort would have.

- **Taught by:**
  - A cancel outside a rerun ended the worker for every subscriber (cd82fcb).
  - With cancels held while a standby's worker made its slot, recovery could not cancel it, and replay stopped for good (1e77c59).
  - A SIGTERM while waiting on a lock outside any transaction left the worker's PGPROC in the lock's queue (4305dec).
  - The catch around an allocation from a shared memory area swallowed a full device's error without restoring the cancel holdoff that the error had zeroed. A worker whose area could not grow would then have taken a cancel outside a rerun, and ended. A review found it beside the rule above on an area's superblocks.
  - The same in `sql_body_folds`, which reads a SQL function's body to learn whether the planner folds it, again after the run (`keep_types`). A body naming a table since dropped raised there, so a `pg_cancel_backend` on the idle worker ended it, for every live query of the database. The check below found it.
- **Check:**
  - For each new wait (a latch, a lock, a condition variable, WAL), name what ends it and whether cancels are held there.
  - For each new exit path, note whether it runs outside a transaction.
  - A catch that swallows an error leaves `InterruptHoldoffCount` and `QueryCancelHoldoffCount` as they were before its `PG_TRY`: it puts them back, or, in the worker, holds cancels off again (`hold_cancel`).

## Catalog, invalidations and snapshots

The worker decodes as of each commit and reruns as of now, in one process. These rules come from the places where those two views met.

### One cache for decoding and reruns

Decoding's historic catalog view and a rerun's present view share one set of caches. From a catalog change's commit until decoding has passed it, empty the caches between decoding and a rerun.

- **Taught by:** a rerun cached a relation with a column's new type, and decoding then read a row from before the `ALTER TYPE` with it. That crashed the server (ff8aacc).
- **Check:**
  - New code that reads the catalog while decoding, or between decoding and a rerun, follows the `empty_caches` rule.
  - No relation descriptor is carried from one view to the other.

### Invalidations the process takes in

A relcache or syscache callback fires for every message the process takes in, other sessions' messages included, not only those of the transaction being replayed. Count a transaction's DDL from the messages that transaction logged.

- **Taught by:**
  - The relcache callback counted messages taken in during a replay, which caused an extra rerun and an empty delivery at whatever transaction happened to be replaying (9aaf6e3).
  - On the commit ring, a frame of DDL reached the queries of every relation the callback saw named since the last pass. A VACUUM's message ran queries. A domain's new check names no relation, so it reached none (a131169b).
  - The syscache callback told the queue's messages from decoding's replays of them by whether the count of messages taken in had moved since the last one it handled. Messages no callback hears move it too: another database's, a snapshot's, a cache nothing watches. A replay after one of them counted as new, and where the queue's own message had already been swept, a function's message ran its queries twice.
- **Check:**
  - A new callback states which messages it is meant to see, and how it excludes the rest.
  - A callback that tells the queue's messages from replays by the count has it marked seen wherever decoding may replay next with nothing in between that takes in messages (`kyber_invalidations_seen`): before each record, after `begin` and `stream_start`, and after `commit`, `stream_stop` and `stream_abort`.
  - On the ring, a frame of DDL reaches queries by the relations its own messages named (`KyberRingTxnHeader.ninval`).

### Invalidation counts and the snapshot they guard

A guard that compares invalidation counts must record its count when the snapshot it protects is taken. It compares after the last `AcceptInvalidationMessages` before the read. It gives way only to a message that can change what it guards: one naming a relation the read reaches, or one it cannot tie to a relation. A bare count also gives way to every other session's `ANALYZE` and to autovacuum.

- **Taught by:**
  - A TRUNCATE or table rewrite that committed after a batch's snapshot and before its probe read the catalog. Its invalidation was taken in by `AcceptInvalidationMessages` before the guard recorded its count, so the probe read the new, empty storage under the old snapshot (0e8bb78).
  - That guard then compared bare counts, as the probe's other checks did. Under an `ANALYZE` of an unrelated table every millisecond, half of a statement's probes gave way to runs, and a message taken in while the probe took its locks marked the statement as needing a run per query for good (d5f45fb, on `probe-narrow`).
  - Runs, families and a kept plan's check of its parse went on comparing bare counts, so autovacuum of an unrelated table split families and sent kept plans to a fresh parse (ee9a9e9). That change's first version asked the kept plan's check only about the relations the plan cache's parse read. The worker's emptied caches make the plan cache parse again with the parameter types it kept, so after a composite type's attribute changed from `bigint` to `int`, a parameter cast to it stayed a `bigint` and the live query matched nothing, where a fresh run fails. A review caught it before it merged.
  - Another database's row in `pg_database` counted as a message that names no relation. Every `CREATE`, `DROP` and `ALTER DATABASE` on the server writes one, and so does a `VACUUM` that moves a database's frozen xid. Each sent every check and probe under way, in every database's worker, to a run, split families and emptied the caches.
- **Check:**
  - The count is read where the snapshot is taken, with nothing in between that can take in messages: `StartTransactionCommand`, a lock or a catalog read.
  - The comparison comes after the last accept before the read.
  - The guard asks what the messages since its count named, not whether the count moved: `probe_invalidated` for a probe, `run_invalidated` for a run, `kept_verified` for a kept plan's parse. The relations it checks are every one the read reaches: those in the plan's range table and `relationOids`, their indexes and TOAST, a partition's ancestors, and the relations of the composite types in its values (`kyber_plan_type_relations`). A message that names no relation (a relcache reset, an overflowed queue, a syscache row other than a name no run watched, a setting) gives way. So does any relation's message once something outside the plan read under it, such as a function's own executor.
  - A guard on a parse adds the composite types of its values and parameters (`kyber_query_type_relations`), which the plan cache does not track.
  - A new kind of message whose effect is in doubt gives way.
  - A message about a shared catalog's row says whose row it is. Another database's row in `pg_database` changes nothing here, since no live query reads a system catalog, and this database's own row changes who is a member of `pg_database_owner`.

### Catalog changes that are not MVCC-safe

A TRUNCATE, an `ALTER TABLE` that rewrites the table, and a change to a column's type all look to an older snapshot as if they had always been so. A rewrite logs no change for decoding to see.

- **Taught by:**
  - The TRUNCATE above.
  - A column retyped under a registered term, after which the decoder applied `texteq` to an int4 datum and crashed the server (b9e5f9c).
- **Check:** code that reads a table under a snapshot older than now, or that caches anything about a column (its type, its output function), states what happens after a rewrite or a TRUNCATE that the snapshot does not show.

### What a plan depends on

A plan lists the relations, functions and domains it depends on, and nothing else a result is made from. For every other catalog object that a value's text or a statement's parse reads, record what speaks for its change.

- **Taught by:**
  - `ALTER TYPE … ADD ATTRIBUTE` writes a composite type's attributes in the type's own relation, which no plan lists. A live query that returned a value of the type kept the old shape until another write reran it, and a keyed probe put a row in the new shape beside rows held in the old one (1565c55).
  - A function's body holds types no plan shows at all: a PL/pgSQL variable of a composite type or a domain, or an expression that builds one. No read set named the type, so its `ALTER TYPE`, `ALTER DOMAIN` or `DROP` left the query's result as it was.
- **Check:**
  - For a new kind of value a result can hold, name the catalog rows its text or its parse reads, and what reaches the query when each changes: a relation in the read set's dependencies (`note_depends`), a watched row (`note_watch`), or a cache the worker sweeps on.
  - A probe gives way to the same messages (`probe_relations`).
  - For what only a function's body can hold, the plugin reads the catalog rows the transaction wrote (`changes_a_type`) and reaches every query. A new catalog whose rows shape a value gets a case there.
  - On the commit ring, the frame carries those rows, and `kyber_ring_changes_a_type` asks the same of them. A new catalog there is staged whole in the core patch (`stage_catalog`). Whether an object was there before is asked of the frame: an insert of its `pg_class` or `pg_type` row says the transaction made it.
  - A block of a streamed transaction starts with a snapshot that shows what the transaction's earlier commands made. Whether an object was there before the transaction is asked of the first snapshot, or of what earlier blocks found missing (`OpenTxn.made_types`): asked of a later block's catalog, a type the transaction made and then changed reran every query.
  - Nothing locks a type against its DDL. A run that answers for a type's change starts from emptied caches, once its snapshot shows the commit (`kyber_types_changed`).
  - A table's row type is held the same way, by a variable declared as the table, and a table's DDL is too common to reach every query. A run says in its read set that it called a function with a body of its own (`any_procedural_function`, and `statement_folds` for one the planner ran and left out of the plan), and a table's shape changing reaches those runs alone (`reach_bodies`). A new way for a query to run code whose body no plan shows sets that flag.

### Catalog reads outside a transaction

Read the catalog or a syscache only inside a transaction. That includes the hash lookup that opens a cache the first time it is used.

- **Taught by:**
  - The worker computed its database's hash in the `pg_database` cache at start, outside any transaction, and assertion builds ended every worker (9c26e2d).
  - On the commit ring, the worker weighs a row against its query's filter terms outside any transaction. The term for a `LIMIT`'s last row took the sort column's comparison whatever its type, and an enum's, a record's or a range's reads the type cache the first time it runs (9f6498ad).
- **Check:**
  - Run an assertion build (`hunt.sh`) on any change to the worker's start or main loop.
  - A filter term on the commit ring takes only a type `hybrid_safe_type` accepts and a built-in collation. Where its function's first call looks something up, as an array's operators and a collation do, the run calls it once inside its transaction (`hybrid_term_warm`).

### A portal's snapshot

A statement's portal holds the backend's xmin for as long as the statement runs. A wait inside a SQL function holds vacuum back unless it gives the xmin up.

- **Taught by:** a waiting `kyber.next` held its xmin for its whole wait, and on a standby with feedback it held the primary's too (526482f).
- **Check:** a wait inside a SQL function states which snapshot it holds while it waits.

### A new slot's first snapshots

A new slot's snapshot builder reads no catalog change while it is building its snapshot. Until it decodes another catalog commit, it hands out snapshots that miss catalog changes.

- **Taught by:** a DELETE was dropped, and a column was missing from `select *`, after a new slot's builder missed a catalog commit (edbbad0).
- **Check:** decoding code does not assume a new slot's historic snapshot is complete. The comment on `kyber_decoder_settle` says what it mends.

### Commits decoded before a snapshot shows them

A commit's record is flushed, and decoded, before the commit shows in any snapshot. A read set's registration reports each such commit to its query, so whatever a run sets up for the query after registering must take in what that registration reported.

- **Taught by:** a query's first run registered its read set before the query had a place on the delta path. The commits reported there had nothing to mark for a run, and the query's next turn applied a later commit's change alone. The row the earlier commit wrote stayed as the first run saw it, in the state delivered (8053541).
- **Check:**
  - Whatever `finish_run` creates or resets after `kyber_decoder_set` reads `q->txids`, which holds the commits that call reported.
  - A new mark for what only a run can answer is kept where a query not yet on the delta path still sees it, or is set again when the query joins the path (`delta_register`).

### Commits on their way to the commit ring

On the commit ring, a commit shows in snapshots once it leaves the proc array, and publishes its frame after that. A batch's snapshot can show a commit whose frame the worker has not read.

- **Taught by:**
  - A batch read the ring before its runs only when it probed. A run in any other batch showed commits whose frames came after it, and named none of them (7693624d).
  - A rebase kept the read of `batch_open` and lost its setters, so no frame read during a batch counted as read in it. The settle step waited for such a frame as if it were still to come. Its change never reached a query whose run had not shown it (7693624d).
  - Every commit in flight held back every database's position. A commit that one database's synchronous standby held back stalled `sync()` in all of them (7693624d).
  - Every transaction that sends invalidation messages, in any database, publishes a frame every worker reads. The settle step counted another database's as one that wrote every table, so each CREATE DATABASE and DROP DATABASE on the server that committed while a run settled sent its query to another run (1eed7a88).
  - The settle step weighed a frame it read after a run as a WatchLock's hit is weighed, by whether the query's filters refuse its rows. A frame with no change to a table the run read reached the query, so a commit to another table that was running when the run took its snapshot sent the query to another run. A frame that could lack rows of a table the run had only begun to watch reached nothing when the rows it did carry were refused, and a join kept a partner's value from before the commit (b275e190).
- **Check:**
  - Code that acts on the frames read so far says how it covers commits the snapshot shows whose frames are still on their way (`KyberRingInflightXid`, `probe_catch_up`).
  - A frame read while a batch is open is recorded with the tables it wrote (`ring_seen_note`), and the settle step asks whether it wrote what the run read. Another database's frame wrote none of them: what it changed of the shared catalogs reaches the queries by its invalidation messages.
  - Both halves of the settle step ask the same question. A frame that can lack rows of a table the run depended on (`ring_complete_xid`) reaches the query whatever it carries, as `settle_hit` has it. One that carries them all reaches it only with a change to a table the run read that its filters do not refuse (`core_ring_frame_matches`, not the hit's `core_ring_hit_matches`).
  - A commit's slot names its database, or no database where its frame can reach another database's queries: a catalog change, or a prepared transaction.

### A commit's position and its flush

`RecordTransactionCommit` resets `XactLastRecEnd`, and an asynchronous commit shows in snapshots before its record is flushed. A live query shows a commit only once it is flushed, as logical decoding reads only what is.

- **Taught by:** every frame on the commit ring carried position 0, because the patch read `XactLastRecEnd` after the commit had reset it. The worker also read an asynchronous commit's frame before its flush, so a batch flushed a commit before its table's loss window ended (7693624d).
- **Check:**
  - A position taken for a commit after `RecordTransactionCommit` is `XactLastCommitEnd`.
  - A frame whose commit is not flushed waits in the worker, and nothing after it is read (`ring_held`).

### What a frame says a transaction wrote

A frame on the commit ring holds the rows the core patch's heapam hooks staged. It says what a transaction wrote only if every function that writes or takes back a row stages it.

- **Taught by:** Postgres's `heap_abort_speculative` takes back an upsert's insert when another session inserted the same key first. It staged nothing, so the frame carried an insert that never committed, and a kept aggregate counted the row. In the ephemeral chaos bench, the count of a room whose rows are written in pairs went odd under concurrent upserts (6661c5f4). Redo already staged that take-back, since it replays a delete record.
- **Check:**
  - Both builds of the patched Postgres run `scripts/check-core-hooks.py`. It fails unless each function of `heapam.c` that logs an insert, a delete or a multi-insert, or calls `log_heap_update`, calls a `KyberRingRecord*` hook.
  - A function that changes a row in a way those records don't name stages it by hand, and goes into the script.

### What a probe reads

A later change to anything a probe read must reach its query, as a change to what its last run read does. On logical decoding, the probe's capture extends the query's read set. On the commit ring, the probe's WatchLocks go in beside its last run's.

- **Taught by:**
  - On the commit ring, three changes went unheard and left a stale result: a join partner inserted after a probe found it missing, a sublink's row under a value only a probe had read, and the table a policy's sublink reads (26b6b3e).
  - On the commit ring, a probe registers what it read only after reading it. A commit after the batch's snapshot renamed a join partner, and the batch's catch-up read its frame before the probe ran. The probe then read that partner for the first time, at the snapshot, and no WatchLock covered the row, so the query kept the old name (be19efc8).
  - On the commit ring, a probe took no WatchLocks and marked each table it read beside the driving table instead, so every change to that table reached the query until its next run. With a message moving in every room, each room's query probed and marked the authors table, and every rename reached all 500 queries where logical decoding reached one (db3d9e19).
- **Check:**
  - Each new probe, or new read inside one, does one of three things. It extends the read set (`kyber_decoder_extend`). On the ring, it reads between `KyberWatchBeginRecord` and `ring_probe_watches`, which installs its WatchLocks beside the run's, or where they find no room marks what it read until the query's next run (`ring_delta_note_probed`). Or it sends the turn to a run.
  - A scan the probe's executor began before the recording did locks nothing more on a rescan, and a TID scan locks only the rows it found: those tables are taken whole (`kyber_capture_whole_rels`, `probe_lock_rowless`).
  - The driving rows a probe reads by key reach the query by the ring's index of its keys (`ring_delta_note_key`), and its WatchLocks leave the driving tables out: a probe of a partitioned table reads every partition (`probes_partitions`), so they would reach the query with every write to a partition its statement prunes. A secondary probe reads driving rows by a partner's values, and keeps them.
  - On the ring, a commit the probe's snapshot does not show, which wrote before the probe's WatchLocks were installed, reaches the query too: by its frame where the batch read it (`ring_seen_after_probe`), and by the settle step where it is still to come (`ring_probe_settle`).

### What a map says of a row it does not hold

Where the log does not say what a row was, the worker's map of its table does (`DeltaQuery.members`, `corr`), and a row the map does not hold is taken as one the query never read: its change reaches no row of the result. So every row the statement's own plan reads goes to its table's map, in a run and in a probe alike, whichever table's change the probe answers.

- **Taught by:**
  - A probe noted a table's rows only where another table had changed, on the argument that a row comes into what a query reads by its own change or by another table's. A sub-select that stops at its first row (an `EXISTS` or `IN` under a nested loop, a `max` or `min` through an index, a `LIMIT 1`) reads on to the next row when the first is deleted: a row of the changed table itself, which no run had returned. Its own deletion then named a row the map did not hold, nothing was probed, and the result stayed as it was until a check repaired it (the fix that added this rule).
- **Check:**
  - `notes_turn` asks for every map the query holds, less those that hold their tables whole. A new condition there needs a proof that covers every plan that stops a scan early, not an argument from which table changed.
  - Each executor a probe's turn starts whose rows can come into the result reads under `kyber_capture_note`: `kyber_capture_push` starts a capture that notes nothing until asked.
  - A map is said to hold its table whole (`NotedMaps.whole`, `maps_whole`) only by a statement whose reads joined the read set: one abandoned part-way clears it.
  - A test of a statement with a sub-select keeps several rows behind each value the sub-select looks up, and removes them one at a time from the end the scan starts at.

### A row's place past its snapshot

A `ctid` names a row only while a snapshot that shows the row is held. After that, `VACUUM` can give its place to another row, and `TRUNCATE` numbers every place afresh.

- **Taught by:** the sweeper remembers the rows that refused from one sweep to the next. Kept by their place alone, a row written later in a held row's place would have been left out of the delete, and its expiry held back for up to a minute. Designing it found this before it shipped.
- **Check:** anything that keeps a `ctid` past the transaction that read it keeps the row's `xmin` too, and each statement that uses it matches both and repeats the condition the row was chosen by (`retry_held`). A rewrite (`CLUSTER`, `VACUUM FULL`) moves rows and keeps their `xmin`, so that repeated condition is what keeps such a statement right.

### What a run's WatchLocks cover

On the commit ring, a change reaches a query through the WatchLocks its last run took. Postgres takes them only where a scan locks, and some scans read more than they lock.

- **Taught by:**
  - Three changes went unheard and a family's result came out wrong (cfc0de3a):
    - A row the filter refused was updated without touching an index. The lock on its old version is not on its new one.
    - A family's later queries rescan, and a rescan takes no table lock. A TID scan locks only the rows it found.
    - An index scan that found nothing locks the index alone, so its table looked unread.
    - A family's runs were captured as on logical decoding, with no filter and no whole tables, and a hash join came out wrong.
  - The shared table of WatchLocks filled, and a run kept only the locks that fit. Its query heard part of what it read (c01e9e58).
  - A WatchLock is on the row version its run read. A commit to that row sent the query to a run, and the next commit to the row wrote a version no lock was on. The run that showed that commit never named it (7693624d).
- **Check:**
  - A new kind of scan, or a scan run again, says what it locks: rows, pages, the table or nothing (`kyber_capture_whole_rels`).
  - A caller of `KyberWatchCommitRecord` or `KyberWatchAppendRecord` handles -1, which means some locks found no room: the worker hears the run's tables whole (`ring_coarse_hits`), or the probe's (`ring_delta_note_probed`), and `kyber.watch_exec` refuses.
  - A table is compared with a run's tables (`watched_rels`) as the table, never its index.
  - A row the filter refuses keeps its key until the next run wherever the scan could have read it (`hybrid_filter_read`).
  - A filter term that no condition of the scan gives, the statement's own LIMIT watermark (`hybrid_watermark`), holds only while nothing but a run moves the window's last row past it: a row that leaves a full window sends its query to a run.
  - Until a query's next run takes WatchLocks, every change to a table its last run read names its commit to it (`ring_pending_watch`).

## Values and arguments

A `Datum` carries no type, and an argument or field can be NULL or never set. These rules are about checking before reading.

### Arguments and fields that may be unset

Check a value before reading it whenever it may be unset. A SQL argument or a node's argument may be NULL, a runtime scan key may never have been computed, an array pointer may be NULL with a count of zero, and an OID may be invalid.

- **Taught by:**
  - `kyber.subscribe(…, NULL)` dereferenced a NULL text (bc85d80).
  - `CREATE DATABASE … TEMPLATE = DEFAULT` gave the utility hook a NULL argument (435dcda).
  - A BitmapAnd stopped before its later children computed their keys (b9e5f9c).
  - An empty or NULL array left a hash index's scan key unset (76a85a7).
  - A `memcpy` read from a snapshot's NULL `xip` (fdefdf1), and twice more in code since removed: UBSan in the crash hunt's corpus (794924fb).
  - An `as_role` of 0 reached an assertion (1b78820).
  - Dropping a read set took the address of its relation's keys before the guard that a watcher never posted has no relation: UBSan at the end of fuzz seeds on Postgres 19.
- **Check:**
  - Every SQL function argument has `PG_ARGISNULL` or a `STRICT` declaration.
  - A field read through a pointer the guard below it says may be unset (`w->rel`, `w->br`) is read after that guard, not in a declaration above it.
  - Each `DefElem`'s `arg` is tested before `defGetString`.
  - `biss_RuntimeKeysReady` is checked before reading a bitmap index scan's keys.
  - A count is tested before each `memcpy`.
  - Each OID from SQL is tested for validity and existence.

### The type of a Datum

Read a `Datum` only as the type it was made with. Check the descriptor where the value is used, and resolve a pseudo-type to the column's real type.

- **Taught by:**
  - SPI ran two statements through one receiver made for the first, applying its output functions to the second statement's datums. That crashed the server and disclosed a heap pointer (5d3fd82).
  - An operator's `sk_subtype` of `anyenum` or `anyarray` was taken for the type of the value (b9e5f9c).
- **Check:**
  - A receiver or cache built from a `TupleDesc` refuses any other descriptor.
  - A type taken from an operator or an opclass is checked with `get_typtype` for `TYPTYPE_PSEUDO`.

### The version of a row a tuple was formed under

A tuple that `heap_form_tuple` made says which version of its row type it was formed under. From 16.16 and 18.7, Postgres raises an error where a tuple of one version is read by the columns of another. So a tuple kept past the statement that formed it says no version (`flat_copy` in `delta.c`), and what reads it compares the columns themselves.

- **Taught by:** a change's row was formed as it was decoded, and read by the columns its query's plan was made with. `ALTER TABLE … ALTER COLUMN … TYPE` to the same type left those columns the same and the version another, and the worker exited at the next change that carried a long value. Fixed with `test/retyped.test.ts`.
- **Check:**
  - A tuple formed from decoded values and kept for a later batch has its `t_ctid` set invalid.
  - A kept tuple is read only after the columns it was formed by are found to match the reader's (`same_shape`).

### What a classification proved from the catalog

A statement is put on the delta path by facts read from the catalog once: a unique index, a column with no NULL, an operator's class. Each must be a fact about every row, and each is read again when the plan cache analyzes the statement anew.

- **Taught by:** An aggregate with an `ORDER BY` inside went by probe where the ordering's columns held a unique index and were `NOT NULL`. From Postgres 18 a `NOT NULL` added `NOT VALID` sets `attnotnull` over rows nobody checked, and a unique index holds any number of NULLs: two of them tie, and a probe returned an `array_agg` in another order than a run. The index could also be dropped, or the column made nullable, under a statement already classified, and `ORDER BY … USING` an operator of another class tied values the index tells apart. An audit found the first on the commit that added the rule, and the fix took the rest (the observer's `LIMIT` watermark and a window's peers read `attnotnull` the same way).
- **Check:**
  - Nothing reads `attnotnull` for a proof: `kyber_att_never_null` says whether a column holds no NULL.
  - A unique index proves two rows differ under its own equality. Code that sorts or compares by an operator names that operator's class, or takes only the type's default.
  - Every catalog fact a classification read has its line in `driving_unchanged`, with a test that takes the fact away under a watched statement and sees it run.

### Equal values and their bytes

Two values a type's equality calls equal are the same bytes only for the types Kyber lists. A key made from a value's bytes, and an aggregate handed one of several equal values (`min`, `max`, anything read `DISTINCT`), are right only for those. An operator class's claim that a B-tree may deduplicate by its values (`BTEQUALIMAGE_PROC`) is necessary and not enough.

- **Taught by:** Postgres made that claim for `character` until its October 2026 minors, where `'a'` equals `'a  '`, and still makes it for `oidvector`, whose equality ignores the lower bound its output carries. An `oidvector` grouping column delivered one group as two rows. A review caught it before aggregates on the delta path shipped.
- **Check:**
  - Code that takes a value's bytes for its identity, or lets Postgres pick among equal values, asks `kyber_equal_is_identical`, and a type new to its list has an argument for why equal values are identical.
  - An expression with no collation (two that conflict) is refused before its equality is asked.

### Text forms and settings

A value's text form depends on the session's settings and on its encoding. Anything compared or stored as text is made under fixed settings, or kept in binary.

- **Taught by:**
  - With `client_encoding` set in a query's settings, the plugin could not read a term, and a non-ASCII value ended the worker (4911c9c).
  - A date term written under `DateStyle = 'SQL, DMY'` was read back as another date (b9e5f9c).
- **Check:**
  - No text form of a value crosses from one session's settings to another's.
  - A query's settings never change the worker's `client_encoding`.

### Messages any role can log

Any role can log a logical decoding message under any prefix, as `pg_logical_emit_message` is open to `PUBLIC`. Read only a message signed with the server's key, and hold what it names to the transaction that decoding replays.

- **Taught by:** tracked tables' message named its transaction and its tables, unsigned. A role with no rights forged one that reran every live query on a table, and one naming another transaction's id could take that transaction's rows. A review caught it before tracked tables shipped.
- **Check:**
  - The plugin checks a message's MAC (`kyber_track_signed`) before it reads anything else in it, and a forged one changes nothing.
  - A transaction id in a message is held to the one decoding replays (`txn->xid`).

## The worker's session

The worker is one Postgres session shared by every subscriber, and it holds a replication slot. A subscriber's statement therefore runs in a process with powers and state that its own backend lacks.

### Functions called for a query outside its run

The plugin and the worker's own code run as the worker, under the server's settings. A function called there on a query's values gives the query's answer only if no setting changes it, so call only immutable functions there.

- **Taught by:** the plugin called a range's operator in the worker's session. A `timestamptz` compared with a `date` is a stable operator that reads `TimeZone`: under the server's zone it left out rows the query's zone let in, and those inserts never reached the query (6cf5f63).
- **Check:**
  - Every function the plugin calls is `PROVOLATILE_IMMUTABLE` (`callable_term`), and the capture leaves a term on any other out of its range (`record_range`).
  - A new evaluation outside a rerun (a comparison, a sort, a cast) uses immutable functions only, or runs under the query's role and settings.

### Code a value's type runs

Postgres's own functions run a user's code for a value's type with no node of the plan to name it: a domain's check as a value is made, a type's cast to json, a range's canonical and difference functions, a base type's input and comparison. One answer says whether a plan can run code of the database's own, and every rule that turns on it reads that answer: whether a setting is the run's own (`session_fixed`), whether another identity's turn can follow with no rollback (`kyber_plan_shares_a_run`), and whether a table's shape reaches a body the run called (`calls_bodies`).

- **Taught by:** each rule kept its own list of what could run such code, and the lists drifted. A type's code counted where a setting is read between two rows and not where identities share a run, so a composite's domain check under `jsonb_populate_record`, a composite column of XMLTABLE and an enum's cast under `to_json` each ran in a family, and what one identity's turn set reached the next's rows. A domain was looked for one level into a type, and a parameter's type by a third rule in the worker.
- **Check:**
  - A new way for a run to call code goes into the plan's walk (`PlanCalls`) or into `type_code`, never into one flag's own condition.
  - Whatever is asked of what a type holds is asked through `walk_type`.
  - A function of Postgres's own that finds code for a type by itself, as `to_json` finds a cast, adds that code to `type_code`.
  - A function a type runs counts unless it is in C or internal. Who can attach one says less: PL/Tcl compiles a range's canonical function for any role, and a function's owner can replace a C body in PL/pgSQL. Of a type's operator classes only its defaults are asked. A class an index or `ORDER BY … USING` names is not counted, and a default class made only of functions its family already holds changes no verdict until the plan is made again, since `pg_opclass` has no callback here. Both take a superuser, which is the limit of the rule and not a reason the code is safe.
  - A value is made by every node but those that only hand one on (`hands_on`). A function of Postgres's own that makes a value of a type its result does not name, as `jsonb_populate_record_valid` and `record_in` do, goes into `note_makers`.
  - The parser makes a literal's value, and the planner can fold its node away: `statement_folds` gives each identity a plan of its own for one.
  - A verdict read from the catalog holds only as of the invalidations taken in (`verdict_epoch`). The plan cache keeps a plan through a new cast, a send function given to a type and the new language of a function no node names, so the plan's lifetime is not the verdict's. Every message the worker hears moves it. Sorting a temporary table's messages from the rest was built and measured, and bought nothing.

### Role changes

Undo a role change in the reverse order of making it: restore the user and security context set for a rerun before setting the session user back.

- **Taught by:** the worker set the session user back while `SECURITY_LOCAL_USERID_CHANGE` was still in force, and assertion builds ended the worker after every rerun (f15867f).
- **Check:**
  - Each `SetUserIdAndSecContext` is restored before any `SetSessionAuthorization`.
  - Run an assertion build.

### The worker's replication slot

Some Postgres functions assert that the process holds no replication slot, or take one. User SQL must not reach them in the worker by any path: a plan's expressions, a PL/pgSQL expression, or an aggregate's support functions.

- **Taught by:**
  - `pg_replication_slot_advance` and the `pg_logical_slot_*` functions failed an assertion, and a role with REPLICATION could take the worker's slot (752ec01).
  - An aggregate's final function could still reach them (180ec70).
- **Check:** each new way for SQL to call a function in the worker goes through `kyber_plan_refused_call`'s walk, aggregates' support functions included.

### WAL reads

Read only WAL that is known to be flushed, or flush it first. The page reader `read_local_xlog_page` sleeps until someone else flushes the rest of a record.

- **Taught by:**
  - Decoding entered a record whose open transaction belonged to the very client waiting on the worker, and slept for up to 15 s (7be9d0b).
  - A page read from the WAL buffers (`WALReadFromBuffers`) in a new segment moved the reader's segment number but left the last segment's file open, so the next page read from a file came from the wrong segment, and decoding failed with "unexpected pageaddr" at every segment switch. A test that switches segments caught it before it shipped.
- **Check:**
  - Each new read up to a position says who flushed the WAL up to it.
  - A page handed to the reader from anywhere but `WALRead` leaves its open file matching the segment that page is in.

### Executor rewinds

A rescan through `ExecReScan` works out again only what depends on a changed parameter. An InitPlan with no parameter of its own, a function in `FROM` and a `WITH` query all keep their last values. So does state an expression holds outside any plan node: a hashed sub-select's table belongs to its expression, and expressions that are copies of one sub-select share the plan whose changed parameter says to build it again. The worker's mark is a parameter in no plan's `allParam`, so a node's rescan cannot put it back on a plan a first copy has cleared, as it would a parameter that really changed.

- **Taught by:**
  - A family's runs returned the previous query's rows (9f9ff59).
  - Under a policy's `team in (select …)` on a partitioned table, each partition's scan held a copy of the sub-select. The first copy asked rebuilt its table and cleared the shared plan's mark, and the other partitions filtered the next identity's rows by the last one's teams. Postgres's own fix for copies (5b730e81fb, in the minor releases of November 2026) gives each copy a flag, set as its node is rescanned while the plan under it is still marked: a node rescanned after the first copy rebuilt finds no mark, so the flag does not help a rescan the worker forces.
- **Check:**
  - Code that runs one executor state again for another query marks every InitPlan as stale, and leaves out plans with a function in `FROM`, a `WITH` query or a Gather, which hands its workers the parameters once, as they start (`kyber_plan_probes_alone`).
  - A plan in which two expressions hash one sub-select runs for one query alone (`kyber_plan_shares_a_run`), and a verdict is asked of the plan the executor runs, never of another plan of the same statement (the batch probe's). New executor state kept by an expression, not by a plan node, needs the same question: what tells each copy to start over.

### SQL signatures and the library

A C function may read only the arguments its SQL declaration passes. So the install script of a released version, one published as a GitHub Release or on PGXN, is never edited in place: a changed signature is a new version with an upgrade script. A version nobody has installed has no declaration to keep, and its script changes in place.

- **Taught by:** the 0.1.0 script was changed in place, so the new library read `fcinfo` arguments past those an existing install passed. A review caught it before any release.
- **Check:**
  - A diff to `sql/kyber--*.sql` that changes a signature of a released version adds a version.
  - `PG_NARGS()` guards any optional trailing argument.
  - A function that returns a row builds it from the declared row type (`get_call_result_type`), so a library newer than a database's declaration returns the columns that declaration names.
