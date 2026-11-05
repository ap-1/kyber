/*
 * The worker: live queries rerun inside Postgres, so that only the rows that change leave it.
 *
 * With `shared_preload_libraries = 'kyber'`, the first kyber.subscribe() in a database starts a
 * background worker for it. The worker holds the database's one logical slot and decodes the WAL
 * itself, through the same output plugin (decoder.c) the driver's streams use, so a commit reaches
 * exactly the subscriptions whose read sets it touches. It then reruns those subscriptions inside
 * the server: one REPEATABLE READ transaction for the whole batch, a subtransaction per
 * subscription with the subscriber's role and settings (row-level security applies per
 * subscriber), the observer capturing what each run read. Each result is compared with the last,
 * and only the edits go to the client, through an unlogged outbox that kyber.next() reads.
 *
 * Clients need no replication connection, no replication role and no slot of their own.
 *
 * Subscriptions to the same statement with the same parameters, role and settings share one query:
 * one rerun, one result's hashes kept, its edits written to each subscription.
 *
 *   kyber.subscribe(channel, query, params, settings, as_role) -> (id, epoch)
 *   kyber.unsubscribe(id)
 *   kyber.next(channel, after, wait_ms, epoch, until_lsn) -> setof (seq, sub, body)
 *   kyber.server() -> text            whether the worker can run here, and its state: what it holds against kyber.max_worker_memory among it
 *
 * A body is JSON: the first result of a subscription and any result after its columns changed are
 * `{"cols": [[name, type oid], …], "rows": [[text, …], …], "txids": […]}`; a later one is
 * `{"edits": [["r", i], ["a", i, row], ["m", from, i], …], "txids": […]}`, each index into the
 * rows as the earlier edits left them, and empty when commits reached the query and changed
 * nothing; a failure is `{"error": message, "code": sqlstate}`, after which the subscription is
 * gone. Every body of a subscription carries `"n"`, its delivery number, 1 for its first whole
 * result and one more for each body after it, and every result body `"digest"`, the result as the
 * worker holds it after this run: `<rows>:<xor>:<first>:<last>`, the row count, then in 16
 * hexadecimal digits the XOR of every row's hash, the first row's and the last's (0 for none). A
 * row's hash is FNV-1a 64 over its values in order, each as its length in four bytes,
 * little-endian, and its text's UTF-8 bytes, a NULL as the length 0xFFFFFFFF alone. A client that
 * sees a gap in `n`, or rebuilds a result whose digest is not this one, subscribes again. Given `until_lsn`, kyber.next also returns when the worker gets that far, and ends with a
 * row for sub -1, `{"processed": lsn}`: every result of every commit before that position is in
 * the rows before it. A client that misses the epoch (the worker restarted) subscribes again: every
 * subscription lives in the worker's memory.
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogreader.h"
#include "access/xlogutils.h"
#include "access/transam.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "executor/spi.h"
#include "executor/tuptable.h"
#include "nodes/params.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/ilist.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "parser/parse_param.h"
#include "pgstat.h"
#include "port/atomics.h"
#include "portability/instr_time.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "replication/decode.h"
#include "replication/logical.h"
#include "replication/slot.h"
#include "storage/condition_variable.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/pg_lsn.h"
#include "utils/plancache.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

#include "kyber.h"

#define KYBER_MAX_DBS 32
#define KYBER_MAX_CHANNELS 4096
#define LEASE_SECONDS 60
/* How long the worker waits for a commit to wake it before it looks at the WAL anyway. */
#define IDLE_WAIT_MS 100
/*
 * The most queries one batch reruns, and the longest it runs for, whichever comes first. A batch
 * holds every result it made and one REPEATABLE READ snapshot until it commits: the snapshot holds
 * back vacuum, and its results reach clients only at the commit. A query the cap leaves stays dirty,
 * first in line for the next batch, after the WAL that came meanwhile is decoded.
 */
#ifndef KYBER_BATCH_MAX_QUERIES
#define KYBER_BATCH_MAX_QUERIES 1000
#endif
#ifndef KYBER_BATCH_MAX_MS
#define KYBER_BATCH_MAX_MS 50
#endif
#define IDLE_EXIT_MS 60000

/* Shared memory: a worker per database, and the condition variable its clients wait on. */
typedef struct KyberDb
{
	Oid			dboid;
	pid_t		pid;
	bool		starting;
	uint64		epoch;
	Latch	   *latch;
	bool		requests;		/* a client committed a request since the worker last read them */
	ConditionVariable cv;		/* the outbox was written, or the worker got further */
	XLogRecPtr	processed;		/* every commit before it is decoded, and its reruns' results written */
	XLogRecPtr	sync_wanted;	/* the furthest position a client waits in kyber.next for */
	int32		nqueries;
	int32		nsubs;
	uint64		reruns;
	uint64		memory;			/* what its budget counts, in bytes */
	uint64		max_memory;		/* the budget, in bytes; 0 for none */
	uint64		decoding;		/* what the decoding of transactions holds beside it, in bytes */
} KyberDb;

/* A client's channel, and when it last called: its lease, kept without a lock on any row. */
typedef struct KyberChannel
{
	Oid			dboid;
	int64		channel;
	Oid			owner;			/* the role whose channel it is */
	TimestampTz seen;
	int64		acked;			/* the client has every result up to this seq */
	int64		cleared;		/* the worker deleted every result up to this seq */
} KyberChannel;

typedef struct KyberShared
{
	slock_t		mutex;
	pg_atomic_uint64 next_id;
	KyberDb		dbs[KYBER_MAX_DBS];
	KyberChannel channels[KYBER_MAX_CHANNELS];
} KyberShared;

static KyberShared *shared = NULL;

#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request = NULL;
#endif
static shmem_startup_hook_type prev_shmem_startup = NULL;

#if PG_VERSION_NUM >= 150000
static void
kyber_shmem_request(void)
{
	if (prev_shmem_request)
		prev_shmem_request();
	RequestAddinShmemSpace(MAXALIGN(sizeof(KyberShared)));
}
#endif

static void
kyber_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup)
		prev_shmem_startup();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	shared = ShmemInitStruct("kyber", sizeof(KyberShared), &found);
	if (!found)
	{
		int			i;

		memset(shared, 0, sizeof(KyberShared));
		SpinLockInit(&shared->mutex);
		pg_atomic_init_u64(&shared->next_id, 1);
		for (i = 0; i < KYBER_MAX_DBS; i++)
			ConditionVariableInit(&shared->dbs[i].cv);
	}
	LWLockRelease(AddinShmemInitLock);
}

static void wake_callback(XactEvent event, void *arg);

void
kyber_worker_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		return;
	RegisterXactCallback(wake_callback, NULL);
#if PG_VERSION_NUM >= 150000
	prev_shmem_request = shmem_request_hook;
	shmem_request_hook = kyber_shmem_request;
#else
	RequestAddinShmemSpace(MAXALIGN(sizeof(KyberShared)));
#endif
	prev_shmem_startup = shmem_startup_hook;
	shmem_startup_hook = kyber_shmem_startup;
}

static void
require_shared(void)
{
	if (shared == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("live queries inside the server need kyber preloaded"),
				 errhint("Set shared_preload_libraries = 'kyber' and restart the server.")));
}

/* Gives a slot to a database, with nothing of the one that had it before. Under the mutex. */
static KyberDb *
claim_slot(KyberDb *db, Oid dboid)
{
	db->dboid = dboid;
	db->latch = NULL;
	db->requests = false;
	db->processed = InvalidXLogRecPtr;
	db->sync_wanted = InvalidXLogRecPtr;
	db->nqueries = 0;
	db->nsubs = 0;
	db->reruns = 0;
	db->memory = 0;
	db->max_memory = 0;
	db->decoding = 0;
	return db;
}

/*
 * A database's slot. Given `launch`, a slot it has not yet is claimed: a free one, or, when every
 * slot is taken, one whose database runs no worker (it ended when idle, or its database was
 * dropped), so a server that has seen more databases than slots keeps working; and *launch says
 * whether the caller starts the worker, the slot marked as starting in the same critical section,
 * so no other database can take it over in between. A client still waiting on a slot taken over
 * finds another database's name on it and subscribes again.
 */
static KyberDb *
find_db(Oid dboid, bool *launch)
{
	KyberDb    *db = NULL;
	int			i;

	SpinLockAcquire(&shared->mutex);
	for (i = 0; i < KYBER_MAX_DBS && db == NULL; i++)
		if (shared->dbs[i].dboid == dboid)
			db = &shared->dbs[i];
	for (i = 0; i < KYBER_MAX_DBS && db == NULL && launch; i++)
		if (shared->dbs[i].dboid == InvalidOid)
			db = claim_slot(&shared->dbs[i], dboid);
	for (i = 0; i < KYBER_MAX_DBS && db == NULL && launch; i++)
		if (shared->dbs[i].pid == 0 && !shared->dbs[i].starting)
			db = claim_slot(&shared->dbs[i], dboid);
	if (db != NULL && launch && db->pid == 0 && !db->starting)
	{
		db->starting = true;
		*launch = true;
	}
	SpinLockRelease(&shared->mutex);
	return db;
}

/*
 * SPI runs as the superuser that owns kyber's tables, then as the caller again; an error in
 * between ends the transaction, which restores the caller.
 */
typedef struct Caller
{
	Oid			user;
	int			sec;
} Caller;

static Caller
as_owner(void)
{
	Caller		c;

	GetUserIdAndSecContext(&c.user, &c.sec);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID, c.sec | SECURITY_LOCAL_USERID_CHANGE);
	return c;
}

static void
as_caller(Caller c)
{
	SetUserIdAndSecContext(c.user, c.sec);
}

/* ---------------------------------------------------------------------------------------------
 * The client's side
 */

/* Starts the worker for this database when none runs, and waits until it is ready. */
static KyberDb *
ensure_worker(void)
{
	bool		launch = false;
	KyberDb    *db = find_db(MyDatabaseId, &launch);
	int			waited = 0;

	if (db == NULL)
		ereport(ERROR, (errmsg("kyber runs workers for at most %d databases at once", KYBER_MAX_DBS)));
	if (launch)
	{
		BackgroundWorker w;
		BackgroundWorkerHandle *handle;
		pid_t		pid;

		memset(&w, 0, sizeof(w));
		snprintf(w.bgw_name, BGW_MAXLEN, "kyber worker for database %u", MyDatabaseId);
		snprintf(w.bgw_type, BGW_MAXLEN, "kyber worker");
		w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
		w.bgw_start_time = BgWorkerStart_RecoveryFinished;
		w.bgw_restart_time = BGW_NEVER_RESTART;
		snprintf(w.bgw_library_name, BGW_MAXLEN, "kyber");
		snprintf(w.bgw_function_name, BGW_MAXLEN, "kyber_worker_main");
		w.bgw_main_arg = ObjectIdGetDatum(MyDatabaseId);
		w.bgw_notify_pid = MyProcPid;
		if (!RegisterDynamicBackgroundWorker(&w, &handle) || WaitForBackgroundWorkerStartup(handle, &pid) != BGWH_STARTED)
		{
			SpinLockAcquire(&shared->mutex);
			db->starting = false;
			SpinLockRelease(&shared->mutex);
			ereport(ERROR,
					(errmsg("could not start kyber's worker"),
					 errhint("Raise max_worker_processes: each database with live queries runs one worker.")));
		}
	}
	/* Ready once it has its slot: it says so by its pid. */
	for (;;)
	{
		pid_t		pid;
		bool		starting;

		SpinLockAcquire(&shared->mutex);
		pid = db->pid;
		starting = db->starting;
		SpinLockRelease(&shared->mutex);
		if (pid != 0)
			break;
		if (!starting || waited > 30000)
			ereport(ERROR, (errmsg("kyber's worker did not start; the server log says why")));
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		waited += 10;
		CHECK_FOR_INTERRUPTS();
	}
	return db;
}

/*
 * Renews a channel's lease, and records what its client has acknowledged; a full table takes the
 * slot of the longest silent one. A channel is its first role's: another role that names it
 * neither keeps it alive nor acknowledges its results. Returns false when the channel held no
 * lease, so that it starts one: its client was silent too long (or lost its slot to a full table),
 * and the worker dropped, or is about to drop, every subscription on it.
 */
static bool
touch_channel(int64 channel, int64 acked, Oid owner)
{
	TimestampTz now = GetCurrentTimestamp();
	KyberChannel *slot = NULL;
	bool		held = false;
	int			i;

	SpinLockAcquire(&shared->mutex);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &shared->channels[i];

		if (c->dboid == MyDatabaseId && c->channel == channel)
		{
			if (c->owner != owner)
			{
				SpinLockRelease(&shared->mutex);
				return true;
			}
			slot = c;
			held = true;
			break;
		}
		if (slot == NULL || (slot->dboid != InvalidOid && (c->dboid == InvalidOid || c->seen < slot->seen)))
			slot = c;
	}
	if (!held)
		slot->acked = slot->cleared = 0;
	slot->dboid = MyDatabaseId;
	slot->channel = channel;
	slot->owner = owner;
	slot->seen = now;
	if (acked > slot->acked)
		slot->acked = acked;
	SpinLockRelease(&shared->mutex);
	return held;
}

/* Wakes the worker when the transaction that wrote a request commits. */
static KyberDb *signal_at_commit = NULL;

static void
signal_callback(XactEvent event, void *arg)
{
	KyberDb    *db = signal_at_commit;

	if (db == NULL)
		return;
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT)
	{
		Latch	   *latch;

		SpinLockAcquire(&shared->mutex);
		db->requests = true;
		latch = db->latch;
		SpinLockRelease(&shared->mutex);
		if (latch)
			SetLatch(latch);
	}
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT || event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT)
		signal_at_commit = NULL;
}

static bool callback_registered = false;

static void
request(KyberDb *db, const char *sql, int nargs, Oid *types, Datum *values, const char *nulls)
{
	int			ret;
	Caller		caller = as_owner();

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "kyber: SPI_connect failed");
	ret = SPI_execute_with_args(sql, nargs, types, values, nulls, false, 0);
	SPI_finish();
	as_caller(caller);
	if (ret < 0)
		elog(ERROR, "kyber: a request failed (%d)", ret);
	if (!callback_registered)
	{
		RegisterXactCallback(signal_callback, NULL);
		callback_registered = true;
	}
	signal_at_commit = db;
}

PG_FUNCTION_INFO_V1(kyber_subscribe);
Datum
kyber_subscribe(PG_FUNCTION_ARGS)
{
	int64		channel;
	text	   *query;
	Datum		params = PG_ARGISNULL(2) ? (Datum) 0 : PG_GETARG_DATUM(2);
	Datum		settings = PG_ARGISNULL(3) ? (Datum) 0 : PG_GETARG_DATUM(3);
	Oid			role = PG_ARGISNULL(4) ? GetUserId() : PG_GETARG_OID(4);
	KyberDb    *db;
	int64		id;
	uint64		epoch;
	TupleDesc	tupdesc;
	Datum		out[2];
	bool		outnulls[2] = {false, false};

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("kyber.subscribe takes a channel and a query")));
	channel = PG_GETARG_INT64(0);
	query = PG_GETARG_TEXT_PP(1);
	require_shared();
	/* A subscription runs as a role the caller could SET ROLE to: its policies are that role's. */
	if (!is_member_of_role(GetUserId(), role))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission to subscribe as role \"%s\" denied", GetUserNameFromId(role, false))));
	db = ensure_worker();
	id = (int64) pg_atomic_fetch_add_u64(&shared->next_id, 1);
	{
		Oid			types[10] = {INT8OID, INT8OID, OIDOID, TEXTOID, TEXTARRAYOID, TEXTARRAYOID, TEXTOID, OIDOID, INT4OID, INT4OID};
		Datum		values[10];
		char		nulls[11] = "          ";

		values[0] = Int64GetDatum(id);
		values[1] = Int64GetDatum(channel);
		values[2] = ObjectIdGetDatum(role);
		values[3] = PointerGetDatum(query);
		values[4] = params;
		values[5] = settings;
		values[6] = CStringGetTextDatum("set");
		values[7] = ObjectIdGetDatum(GetUserId());
		values[8] = Int32GetDatum(kyber_max_result_rows);
		values[9] = Int32GetDatum(kyber_max_result_bytes);
		if (PG_ARGISNULL(2))
			nulls[4] = 'n';
		if (PG_ARGISNULL(3))
			nulls[5] = 'n';
		request(db, "insert into kyber.requests (id, channel, role, query, params, settings, op, owner, max_rows, max_bytes) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)", 10, types, values, nulls);
	}
	(void) touch_channel(channel, 0, GetUserId());
	SpinLockAcquire(&shared->mutex);
	epoch = db->epoch;
	SpinLockRelease(&shared->mutex);
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "kyber: kyber.subscribe must return a record");
	tupdesc = BlessTupleDesc(tupdesc);
	out[0] = Int64GetDatum(id);
	out[1] = Int64GetDatum((int64) epoch);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, out, outnulls)));
}

PG_FUNCTION_INFO_V1(kyber_unsubscribe);
Datum
kyber_unsubscribe(PG_FUNCTION_ARGS)
{
	KyberDb    *db;
	Oid			types[3] = {INT8OID, OIDOID, TEXTOID};
	Datum		values[3];

	require_shared();
	db = find_db(MyDatabaseId, NULL);
	if (db == NULL)
		PG_RETURN_VOID();
	values[0] = PG_GETARG_DATUM(0);
	values[1] = ObjectIdGetDatum(GetUserId());
	values[2] = CStringGetTextDatum("drop");
	request(db, "insert into kyber.requests (id, channel, role, op, owner) values ($1, 0, $2, $3, $2)", 3, types, values, NULL);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_next);
Datum
kyber_next(PG_FUNCTION_ARGS)
{
	int64		channel;
	int64		after;
	int32		wait_ms;
	int64		epoch;
	XLogRecPtr	until = PG_ARGISNULL(4) ? InvalidXLogRecPtr : PG_GETARG_LSN(4);
	XLogRecPtr	processed = InvalidXLogRecPtr;
	int64		last;
	uint64		count = 0;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *store;
	MemoryContext old;
	KyberDb    *db;
	uint64		current;
	TimestampTz deadline;
	Oid			role = GetUserId();

	require_shared();
	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_ARGISNULL(2) || PG_ARGISNULL(3))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("kyber.next takes a channel, a seq, a wait and an epoch")));
	channel = PG_GETARG_INT64(0);
	after = PG_GETARG_INT64(1);
	wait_ms = PG_GETARG_INT32(2);
	epoch = PG_GETARG_INT64(3);
	last = after;
	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) || !(rsinfo->allowedModes & SFRM_Materialize))
		elog(ERROR, "kyber: kyber.next must be called in FROM");
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "kyber: kyber.next must return records");
	old = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTupleDescCopy(tupdesc);
	store = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;
	MemoryContextSwitchTo(old);

	db = find_db(MyDatabaseId, NULL);
	deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), Max(wait_ms, 0));
	for (;;)
	{
		Latch	   *worker = NULL;
		bool		ours;

		if (db != NULL)
			ConditionVariablePrepareToSleep(&db->cv);
		/* How far the worker got, read before the outbox: every result before it is there. */
		SpinLockAcquire(&shared->mutex);
		/* A slot another database took over (find_db) runs no worker of this one's. */
		ours = db != NULL && db->dboid == MyDatabaseId;
		current = ours && db->pid != 0 ? db->epoch : 0;
		processed = ours ? db->processed : InvalidXLogRecPtr;
		if (current != 0 && !XLogRecPtrIsInvalid(until) && processed < until)
		{
			if (db->sync_wanted < until)
				db->sync_wanted = until;
			worker = db->latch;
		}
		SpinLockRelease(&shared->mutex);
		/*
		 * The worker restarted, or never ran, before this call or while it waited: every
		 * subscription must be made again.
		 */
		if (current == 0 || (int64) current != epoch)
		{
			Datum		values[3];
			bool		nulls[3] = {false, false, false};
			char		body[64];

			if (db != NULL)
				ConditionVariableCancelSleep();
			snprintf(body, sizeof(body), "{\"epoch\":" UINT64_FORMAT "}", current);
			values[0] = Int64GetDatum(0);
			values[1] = Int64GetDatum(0);
			values[2] = CStringGetTextDatum(body);
			tuplestore_putvalues(store, tupdesc, values, nulls);
			return (Datum) 0;
		}
		/*
		 * The channel held no lease: its client was silent for longer than a lease lasts (or lost
		 * its slot to a full table), and the worker drops every subscription on it. The client is
		 * told, and makes them again, rather than waiting on results that will never come. The
		 * lease is renewed here, so a second call finds it and is not told twice.
		 */
		if (!touch_channel(channel, after, role))
		{
			Datum		values[3];
			bool		nulls[3] = {false, false, false};
			char		body[80];

			if (db != NULL)
				ConditionVariableCancelSleep();
			snprintf(body, sizeof(body), "{\"expired\":true,\"epoch\":" UINT64_FORMAT "}", current);
			values[0] = Int64GetDatum(0);
			values[1] = Int64GetDatum(0);
			values[2] = CStringGetTextDatum(body);
			tuplestore_putvalues(store, tupdesc, values, nulls);
			return (Datum) 0;
		}
		/* A client waits for a position: the worker looks at the WAL now rather than at its next tick. */
		if (worker != NULL)
			SetLatch(worker);
		{
			Oid			types[3] = {INT8OID, INT8OID, OIDOID};
			Datum		values[3];
			Caller		caller = as_owner();
			uint64		i;

			values[0] = Int64GetDatum(channel);
			values[1] = Int64GetDatum(after);
			values[2] = ObjectIdGetDatum(role);
			if (SPI_connect() != SPI_OK_CONNECT)
				elog(ERROR, "kyber: SPI_connect failed");
			/*
			 * Only reads: the worker deletes what the client acknowledged, so a waiting listener
			 * holds no transaction id and no row lock (either would hold up slot creation, vacuum,
			 * or a new listener for the same channel).
			 */
			/* Not read-only in SPI's sense: each look takes a new snapshot, and sees what the worker committed since. */
			SPI_execute_with_args("select seq, sub, body from kyber.outbox where channel = $1 and seq > $2 and owner = $3 order by seq limit 1000", 3, types, values, NULL, false, 0);
			count = SPI_processed;
			for (i = 0; i < count; i++)
			{
				Datum		row[3];
				bool		rownulls[3];
				int			c;

				for (c = 0; c < 3; c++)
					row[c] = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, c + 1, &rownulls[c]);
				last = DatumGetInt64(row[0]);
				tuplestore_putvalues(store, tupdesc, row, rownulls);
			}
			SPI_finish();
			as_caller(caller);
		}
		if (count > 0 || GetCurrentTimestamp() >= deadline || (!XLogRecPtrIsInvalid(until) && processed >= until))
			break;
		{
			long		left = (long) ((deadline - GetCurrentTimestamp()) / 1000);

			if (left > 0)
				(void) ConditionVariableTimedSleep(&db->cv, Min(left, 1000), PG_WAIT_EXTENSION);
		}
		CHECK_FOR_INTERRUPTS();
	}
	ConditionVariableCancelSleep();
	/*
	 * Asked for a position, the last row says how far the worker had gotten when these rows were
	 * read: every result before it is among them, unless the limit cut them short.
	 */
	if (!XLogRecPtrIsInvalid(until) && count < 1000)
	{
		Datum		values[3];
		bool		nulls[3] = {false, false, false};
		char		body[64];

		snprintf(body, sizeof(body), "{\"processed\":\"%X/%X\"}", LSN_FORMAT_ARGS(processed));
		values[0] = Int64GetDatum(last);
		values[1] = Int64GetDatum(-1);
		values[2] = CStringGetTextDatum(body);
		tuplestore_putvalues(store, tupdesc, values, nulls);
	}
	return (Datum) 0;
}

/*
 * A position in the WAL past the commit of every transaction visible now, flushed so that
 * decoding reaches it: a commit made with synchronous_commit off is visible before its record is
 * flushed, so the flush position alone could fall short of it. It is the end of the last record
 * inserted, which decoding reaches exactly; the insert position, past the header of a page no
 * record has reached yet, is one no flush reaches.
 */
PG_FUNCTION_INFO_V1(kyber_position);
Datum
kyber_position(PG_FUNCTION_ARGS)
{
	XLogRecPtr	position = GetXLogInsertEndRecPtr();

	if (!RecoveryInProgress())
		XLogFlush(position);
	PG_RETURN_LSN(position);
}

PG_FUNCTION_INFO_V1(kyber_server);
Datum
kyber_server(PG_FUNCTION_ARGS)
{
	KyberDb    *db;
	StringInfoData s;

	if (shared == NULL)
		PG_RETURN_NULL();
	initStringInfo(&s);
	db = find_db(MyDatabaseId, NULL);
	SpinLockAcquire(&shared->mutex);
	appendStringInfo(&s, "{\"preloaded\":true,\"worker\":%d,\"epoch\":" UINT64_FORMAT ",\"queries\":%d,\"subscriptions\":%d,\"reruns\":" UINT64_FORMAT ",\"memory\":" UINT64_FORMAT ",\"max_memory\":" UINT64_FORMAT ",\"decoding\":" UINT64_FORMAT ",\"processed\":\"%X/%X\"}",
					 db ? (int) db->pid : 0, db ? db->epoch : 0, db ? db->nqueries : 0, db ? db->nsubs : 0, db ? db->reruns : 0,
					 db ? db->memory : 0, db ? db->max_memory : 0, db ? db->decoding : 0,
					 LSN_FORMAT_ARGS(db ? db->processed : InvalidXLogRecPtr));
	SpinLockRelease(&shared->mutex);
	PG_RETURN_TEXT_P(cstring_to_text(s.data));
}

/* ---------------------------------------------------------------------------------------------
 * The worker
 */

/*
 * What the diff knows a row by: SipHash-2-4 with 128 bits of output, of its JSON text, under a key this worker drew at random and never shows. A changed row must not read as unchanged, so a hash anyone can compute, whose collisions a row's author could craft, would hide a change from every viewer; with the key unknown, a chosen row meets another's hash with a chance of 2^-128.
 */
typedef struct RowHash
{
	uint64		a;
	uint64		b;
} RowHash;

/* A run's result: its columns, and each row as JSON text, `["1","x",null]`, with what identifies it, and the digest of its rows. It lives until the run's edits are written. */
typedef struct LiveResult
{
	int			ncols;
	char	  **colnames;
	Oid		   *coltypes;
	int			nrows;
	char	  **rows;
	RowHash    *hashes;			/* each row's keyed hash, which the diff matches rows by */
	uint64		xor;			/* the XOR of every row's digest hash */
	uint64		first;			/* the first row's digest hash, 0 for none */
	uint64		last;			/* the last row's digest hash, 0 for none */
} LiveResult;

/*
 * The last result delivered, as the next run's diff needs it: its columns and a hash per row, never the rows' text. The clients hold the rows, an edit needs only positions and the new run's rows, and a subscription with no result yet gets the whole of a new run.
 */
typedef struct KeptResult
{
	int			ncols;
	char	  **colnames;
	Oid		   *coltypes;
	int			nrows;
	RowHash    *hashes;
} KeptResult;

/*
 * A query the worker reruns: one statement with its parameters, role and settings, shared by every
 * subscription that asked for exactly that, so that a hundred clients on one query cost one rerun.
 */
typedef struct LiveQuery
{
	int64		id;				/* its read set's name in the decoder */
	char	   *key;			/* what identifies it: role, statement, parameters, settings */
	int			keylen;
	Oid			role;			/* the role it runs as */
	char	   *query;
	int			nparams;
	char	  **params;			/* NULL for a NULL */
	int			nsettings;
	char	  **settings;		/* name, value, name, value */
	int			max_rows;		/* kyber.max_result_rows when it was subscribed; 0 for no limit */
	int			max_bytes;		/* kyber.max_result_bytes when it was subscribed; 0 for no limit */
	MemoryContext cxt;
	KeptResult *result;			/* the last delivered; NULL before the first */
	Size		bytes;			/* what it holds, itself and its read set, as last counted */
	int			readset_len;	/* the text of the read set it last grew to, or shrank to */
	bool		dirty;			/* on the dirty queue: a commit reached it, or a subscription waits for its first result */
	dlist_node	dirty_node;		/* its place on the dirty queue */
	bool		dead;
	XLogRecPtr	pending;		/* the earliest commit that reached it and that no run has shown */
	/* the snapshot of the last run */
	TransactionId xmin;
	TransactionId xmax;
	int			nxip;
	TransactionId *xip;
	List	   *txids;			/* the xids of commits that reached it since the last delivery */
	List	   *members;		/* its subscriptions */
	/* the parameters' types its last fresh parse inferred, and the kept plan it runs while they hold */
	int			nptypes;
	Oid		   *ptypes;
	struct KeptPlan *kept;
} LiveQuery;

/*
 * A plan kept across reruns (SPI_keepplan), shared by every query with the same statement, role,
 * settings and parameter types: the queries a thousand subscribers watch with a thousand parameters
 * hold one plan, which the plan cache keeps valid as tables change.
 */
typedef struct KeptPlan
{
	char	   *key;
	int			keylen;
	uint64		hash;
	SPIPlanPtr	plan;			/* NULL until a run makes it */
	uint64		verified;		/* the invalidations counted when a fresh parse last inferred its types; 0 for never */
	int			refs;
} KeptPlan;

/* The kept plans whose keys share a hash. */
typedef struct PlanBucket
{
	uint64		hash;
	List	   *plans;
} PlanBucket;

/* A subscription: one client's channel on a query. */
typedef struct Sub
{
	int64		id;
	int64		channel;
	Oid			owner;			/* the role that subscribed, which reads its results */
	LiveQuery	   *query;
	bool		fresh;			/* has no result yet: the next run sends it the whole one */
	int64		delivered;		/* the bodies written to it: the next is number delivered + 1 */
} Sub;

typedef struct SubEntry
{
	int64		id;
	Sub		   *sub;
} SubEntry;

typedef struct QueryEntry
{
	int64		id;
	LiveQuery	   *query;
} QueryEntry;

/* The queries whose keys share a hash. */
typedef struct KeyEntry
{
	uint64		hash;
	List	   *queries;
} KeyEntry;

static KyberDb *my_db = NULL;
static MemoryContext worker_cxt = NULL;
static HTAB *subs = NULL;
static HTAB *queries = NULL;
static HTAB *keys = NULL;
/*
 * The dirty queries, oldest first: a pass reads this rather than every query, so its cost follows
 * the queries a pass has to run, not the number held.
 */
static dlist_head dirty_queue = DLIST_STATIC_INIT(dirty_queue);
static LogicalDecodingContext *dctx = NULL;
static XLogRecPtr confirmed = InvalidXLogRecPtr;
static uint64 reruns = 0;
static HTAB *kept_plans = NULL;
static MemoryContext row_cxt = NULL;

/*
 * Counts the cache invalidations this process has taken in: every kind that can make the plan cache
 * parse a kept statement again. A run of a kept plan during which it moved may have been parsed
 * again with the parameter types inferred before, so it is run again from a fresh parse.
 */
static uint64 invalidations = 1;

static void
count_relcache_invalidation(Datum arg, Oid relid)
{
	invalidations++;
}

static void
count_syscache_invalidation(Datum arg, int cacheid, uint32 hashvalue)
{
	invalidations++;
}

static void
count_invalidations(void)
{
	static const int caches[] = {PROCOID, TYPEOID, NAMESPACEOID, OPEROID, AMOPOPID, FOREIGNSERVEROID, FOREIGNDATAWRAPPEROID};
	int			i;

	CacheRegisterRelcacheCallback(count_relcache_invalidation, (Datum) 0);
	for (i = 0; i < lengthof(caches); i++)
		CacheRegisterSyscacheCallback(caches[i], count_syscache_invalidation, (Datum) 0);
}

/*
 * Wakes this database's worker when a transaction that wrote commits, so that it reads the WAL as
 * soon as there is something in it, rather than on a timer. It runs in every backend at every
 * commit, so it reads the table without the lock: a stale latch only wakes a process for nothing,
 * which a latch's waiter allows for.
 */
static void
wake_callback(XactEvent event, void *arg)
{
	int			i;

	if (event != XACT_EVENT_COMMIT || shared == NULL || my_db != NULL)
		return;
	if (!TransactionIdIsValid(GetTopTransactionIdIfAny()))
		return;
	for (i = 0; i < KYBER_MAX_DBS; i++)
		if (shared->dbs[i].dboid == MyDatabaseId)
		{
			Latch	   *latch = shared->dbs[i].latch;

			if (latch)
				SetLatch(latch);
			return;
		}
}

static Sub *
get_sub(int64 id)
{
	SubEntry   *e = hash_search(subs, &id, HASH_FIND, NULL);

	return e ? e->sub : NULL;
}

static LiveQuery *
get_query(int64 id)
{
	QueryEntry *e = hash_search(queries, &id, HASH_FIND, NULL);

	return e ? e->query : NULL;
}

/*
 * The budget, kyber.max_worker_memory: what the worker's memory contexts hold, the allocator's blocks with their free space, as the operator's limit on one database's worker. Each query's own memory is counted as it changes, at the cost of two contexts' sizes per run; everything else (the catalog caches, the subscriptions, the indexes of read sets, generic plans) is counted by a walk of every context, about 1 ms at 20,000 queries, once a second and each time the queries have grown by a thirty-second of the limit, which keeps a burst of subscriptions from passing it by more than a few percent; and between walks a kept plan is added as it is made. The decoding of transactions is left out and shown beside it: logical_decoding_work_mem bounds it, and a large transaction no live query read must not end one that grows.
 */
static Size held = 0;			/* every query's bytes */
static Size rest = 0;			/* every other byte, as of the last walk */
static Size grown = 0;			/* how much queries grew since the last walk */
static Size decoding = 0;

static Size
budget_used(void)
{
	return held + rest;
}

static Size
budget_limit(void)
{
	return (Size) kyber_max_worker_memory * 1024;
}

/* The walk, with no run or batch in memory: a query refused by it is refused for what lasts. */
static void
budget_walk(void)
{
	Size		all = MemoryContextMemAllocated(TopMemoryContext, true);

	decoding = dctx ? MemoryContextMemAllocated(dctx->reorder->context, true) : 0;
	all = all > decoding ? all - decoding : 0;
	rest = all > held ? all - held : 0;
	grown = 0;
}

/* Counts a query's own memory again. */
static void
budget_charge(LiveQuery *q)
{
	Size		now = MemoryContextMemAllocated(q->cxt, true) + kyber_decoder_bytes(dctx, q->id);

	if (now > q->bytes)
		grown += now - q->bytes;
	held = held - q->bytes + now;
	q->bytes = now;
}

/*
 * Whether a run means the query grows: more rows to hash, or a read set longer by more than what the snapshot in it can add. Its bytes would not say: they move by a block from run to run with nothing changed, and a query that did not grow is not the one to end.
 */
#define READSET_SLACK 4096

static bool
budget_grew(LiveQuery *q, int nrows, int readset_len)
{
	bool		grew = q->result == NULL ? nrows > 0 : nrows > q->result->nrows;

	if (readset_len > q->readset_len + READSET_SLACK)
		grew = true;
	if (readset_len > q->readset_len + READSET_SLACK || readset_len < q->readset_len)
		q->readset_len = readset_len;
	return grew;
}

/* The walk, if the queries grew enough for one, at a moment no result is in memory, which would count as lasting until the next. */
static void
budget_walk_if_due(void)
{
	if (budget_limit() > 0 && grown > budget_limit() / 32)
		budget_walk();
}

/* Puts a query on the dirty queue, behind those already there; one already on it keeps its place. */
static void
mark_dirty(LiveQuery *q)
{
	if (q->dirty)
		return;
	q->dirty = true;
	dlist_push_tail(&dirty_queue, &q->dirty_node);
}

static void
clear_dirty(LiveQuery *q)
{
	if (!q->dirty)
		return;
	q->dirty = false;
	dlist_delete(&q->dirty_node);
}

static uint64
key_hash(const char *key, int len)
{
	return hash_bytes_extended((const unsigned char *) key, len, 0);
}

static void key_part(StringInfo k, const char *v);

/* A query lets go of its kept plan; the last to hold one frees it. */
static void
release_kept(LiveQuery *q)
{
	KeptPlan   *k = q->kept;
	PlanBucket *b;

	if (k == NULL)
		return;
	q->kept = NULL;
	if (--k->refs > 0)
		return;
	if (k->plan)
		SPI_freeplan(k->plan);
	b = hash_search(kept_plans, &k->hash, HASH_FIND, NULL);
	if (b)
	{
		b->plans = list_delete_ptr(b->plans, k);
		if (b->plans == NIL)
			hash_search(kept_plans, &k->hash, HASH_REMOVE, NULL);
	}
	pfree(k->key);
	pfree(k);
}

/*
 * A fresh parse inferred these parameter types: the query keeps them, and holds the kept plan of
 * its statement, role and settings with these types, made at its next run.
 */
static void
keep_types(LiveQuery *q, int n, Oid *types)
{
	StringInfoData key;
	uint64		hash;
	PlanBucket *b;
	bool		found;
	ListCell   *lc;
	KeptPlan   *k = NULL;
	MemoryContext old;
	int			i;

	initStringInfo(&key);
	appendStringInfo(&key, "%u;", q->role);
	key_part(&key, q->query);
	appendStringInfo(&key, "%d;", q->nsettings);
	for (i = 0; i < q->nsettings; i++)
		key_part(&key, q->settings[i]);
	appendStringInfo(&key, "%d;", n);
	for (i = 0; i < n; i++)
		appendStringInfo(&key, "%u;", types[i]);
	if (q->kept && q->kept->keylen == key.len && memcmp(q->kept->key, key.data, key.len) == 0)
	{
		pfree(key.data);
		return;
	}
	release_kept(q);
	old = MemoryContextSwitchTo(q->cxt);
	if (q->ptypes)
		pfree(q->ptypes);
	q->nptypes = n;
	q->ptypes = palloc(sizeof(Oid) * Max(n, 1));
	memcpy(q->ptypes, types, sizeof(Oid) * n);
	MemoryContextSwitchTo(old);

	hash = hash_bytes_extended((const unsigned char *) key.data, key.len, 0);
	b = hash_search(kept_plans, &hash, HASH_ENTER, &found);
	if (!found)
		b->plans = NIL;
	foreach(lc, b->plans)
	{
		KeptPlan   *c = lfirst(lc);

		if (c->keylen == key.len && memcmp(c->key, key.data, key.len) == 0)
			k = c;
	}
	if (k == NULL)
	{
		k = MemoryContextAllocZero(worker_cxt, sizeof(KeptPlan));
		k->key = MemoryContextAlloc(worker_cxt, key.len);
		memcpy(k->key, key.data, key.len);
		k->keylen = key.len;
		k->hash = hash;
		old = MemoryContextSwitchTo(worker_cxt);
		b->plans = lappend(b->plans, k);
		MemoryContextSwitchTo(old);
	}
	k->refs++;
	q->kept = k;
	pfree(key.data);
}

/* A query and every subscription on it. */
static void
drop_query(LiveQuery *q)
{
	uint64		hash = key_hash(q->key, q->keylen);
	KeyEntry   *k = hash_search(keys, &hash, HASH_FIND, NULL);
	ListCell   *lc;

	foreach(lc, q->members)
	{
		Sub		   *s = lfirst(lc);

		hash_search(subs, &s->id, HASH_REMOVE, NULL);
		pfree(s);
	}
	if (k)
	{
		k->queries = list_delete_ptr(k->queries, q);
		if (k->queries == NIL)
			hash_search(keys, &hash, HASH_REMOVE, NULL);
	}
	clear_dirty(q);
	release_kept(q);
	kyber_decoder_drop(dctx, q->id);
	held -= q->bytes;
	hash_search(queries, &q->id, HASH_REMOVE, NULL);
	MemoryContextDelete(q->cxt);
}

/* A subscription; its query goes with its last one. */
static void
drop_sub(Sub *s)
{
	LiveQuery	   *q = s->query;

	hash_search(subs, &s->id, HASH_REMOVE, NULL);
	q->members = list_delete_ptr(q->members, s);
	pfree(s);
	if (q->members == NIL)
		drop_query(q);
}

static bool
snapshot_shows(LiveQuery *q, TransactionId xid)
{
	int			i;

	if (TransactionIdPrecedes(xid, q->xmin))
		return true;
	if (!TransactionIdPrecedes(xid, q->xmax))
		return false;
	for (i = 0; i < q->nxip; i++)
		if (q->xip[i] == xid)
			return false;
	return true;
}

/* A 32-bit xid as pg_current_xact_id() prints it. */
static void
append_full_xid(StringInfo s, TransactionId xid)
{
	FullTransactionId next = ReadNextFullTransactionId();
	uint64		epoch = EpochFromFullTransactionId(next);

	if (xid > XidFromFullTransactionId(next) && epoch > 0)
		epoch--;
	appendStringInfo(s, "\"" UINT64_FORMAT "\"", (epoch << 32) | xid);
}

/*
 * A commit reached a query: dirty, unless its last run already showed it. A commit is reported
 * again while a run's snapshot does not show it yet, so each is kept once.
 */
static void
on_hit(int64 id, TransactionId xid, XLogRecPtr lsn)
{
	LiveQuery	   *q = get_query(id);
	MemoryContext old;

	if (q == NULL || q->dead)
		return;
	if (q->result != NULL && snapshot_shows(q, xid))
		return;
	mark_dirty(q);
	if (XLogRecPtrIsInvalid(q->pending) || lsn < q->pending)
		q->pending = lsn;
	if (list_member_int(q->txids, (int) xid))
		return;
	old = MemoryContextSwitchTo(q->cxt);
	q->txids = lappend_int(q->txids, (int) xid);
	MemoryContextSwitchTo(old);
}

static void
worker_prepare_write(LogicalDecodingContext *ctx, XLogRecPtr lsn, TransactionId xid, bool last_write)
{
	resetStringInfo(ctx->out);
}

/* The plugin's lines, read in the same process: `H <xid> <lsn> <query>,<query>`. */
static void
worker_write(LogicalDecodingContext *ctx, XLogRecPtr lsn, TransactionId xid, bool last_write)
{
	char	   *line = ctx->out->data;
	char	   *p;
	TransactionId hit;
	uint64		hi,
				lo;
	XLogRecPtr	end;

	if (line[0] != 'H')
		return;
	hit = (TransactionId) strtoul(line + 2, &p, 10);
	hi = strtoul(p + 1, &p, 16);
	lo = strtoul(p + 1, &p, 16);
	end = (XLogRecPtr) ((hi << 32) | lo);
	while (p && *p)
	{
		int64		id;

		while (*p == ' ' || *p == ',')
			p++;
		if (!*p)
			break;
		id = strtoll(p, &p, 10);
		on_hit(id, hit, end);
	}
}

static XLogRecPtr
flush_ptr(void)
{
#if PG_VERSION_NUM >= 150000
	return GetFlushRecPtr(NULL);
#else
	return GetFlushRecPtr();
#endif
}

static void clear_decoding_flag(void);

static void
start_decoding(void)
{
	char		name[NAMEDATALEN];
	LogicalDecodingContext *init;
	MemoryContext old;

	CheckLogicalDecodingRequirements();
	snprintf(name, sizeof(name), "kyber_worker_%u", MyDatabaseId);
#if PG_VERSION_NUM >= 170000
	ReplicationSlotCreate(name, true, RS_TEMPORARY, false, false, false);
#else
	ReplicationSlotCreate(name, true, RS_TEMPORARY, false);
#endif
	init = CreateInitDecodingContext("kyber", NIL, false, InvalidXLogRecPtr,
									 XL_ROUTINE(.page_read = read_local_xlog_page,
												.segment_open = wal_segment_open,
												.segment_close = wal_segment_close),
									 NULL, NULL, NULL);
	DecodingContextFindStartpoint(init);
	FreeDecodingContext(init);

	old = MemoryContextSwitchTo(worker_cxt);
	dctx = CreateDecodingContext(InvalidXLogRecPtr, NIL, false,
								 XL_ROUTINE(.page_read = read_local_xlog_page,
											.segment_open = wal_segment_open,
											.segment_close = wal_segment_close),
								 worker_prepare_write, worker_write, NULL);
	MemoryContextSwitchTo(old);
	XLogBeginRead(dctx->reader, MyReplicationSlot->data.restart_lsn);
	clear_decoding_flag();
}

/*
 * Takes back the flag that creating a decoding context sets (PROC_IN_LOGICAL_DECODING). A process
 * with it is left out of every other backend's snapshot, its own transactions included: a backend
 * that met a row this worker was writing would take it for a row of an aborted transaction, mark it
 * so, and the row would be lost, to the worker too. Decoding needs no flag (the SQL functions that
 * decode never set it): the worker holds no xid and no xmin while it decodes.
 */
static void
clear_decoding_flag(void)
{
	LWLockAcquire(ProcArrayLock, LW_EXCLUSIVE);
	MyProc->statusFlags &= ~PROC_IN_LOGICAL_DECODING;
	ProcGlobal->statusFlags[MyProc->pgxactoff] = MyProc->statusFlags;
	LWLockRelease(ProcArrayLock);
}

/* Decodes the WAL flushed so far: each commit reaches the queries it touches. */
static void
decode_available(void)
{
	XLogRecPtr	end = flush_ptr();

	while (dctx->reader->EndRecPtr < end)
	{
		char	   *errm = NULL;
		XLogRecord *record = XLogReadRecord(dctx->reader, &errm);

		if (errm)
			elog(ERROR, "kyber: could not read the WAL: %s", errm);
		if (record != NULL)
			LogicalDecodingProcessRecord(dctx, dctx->reader);
		CHECK_FOR_INTERRUPTS();
	}
	if (dctx->reader->EndRecPtr > confirmed)
	{
		LogicalConfirmReceivedLocation(dctx->reader->EndRecPtr);
		confirmed = dctx->reader->EndRecPtr;
	}
}

static char **
text_array(Datum d, bool isnull, int *n, MemoryContext cxt)
{
	Datum	   *elems;
	bool	   *nulls;
	char	  **out;
	int			i;

	*n = 0;
	if (isnull)
		return NULL;
	deconstruct_array(DatumGetArrayTypeP(d), TEXTOID, -1, false, TYPALIGN_INT, &elems, &nulls, n);
	out = MemoryContextAllocZero(cxt, sizeof(char *) * Max(*n, 1));
	for (i = 0; i < *n; i++)
		out[i] = nulls[i] ? NULL : MemoryContextStrdup(cxt, TextDatumGetCString(elems[i]));
	return out;
}

static char **
copy_texts(MemoryContext cxt, int n, char **from)
{
	char	  **out = MemoryContextAllocZero(cxt, sizeof(char *) * Max(n, 1));
	int			i;

	for (i = 0; i < n; i++)
		out[i] = from[i] ? MemoryContextStrdup(cxt, from[i]) : NULL;
	return out;
}

static void
key_part(StringInfo k, const char *v)
{
	if (v == NULL)
		appendStringInfoString(k, "N;");
	else
		appendStringInfo(k, "%d:%s;", (int) strlen(v), v);
}

/* What makes two subscriptions one query: the role, the limits on its result, the statement, its parameters and settings. */
static void
query_key(StringInfo k, Oid role, int max_rows, int max_bytes, const char *query, int nparams, char **params, int nsettings, char **settings)
{
	int			i;

	appendStringInfo(k, "%u;%d;%d;", role, max_rows, max_bytes);
	key_part(k, query);
	appendStringInfo(k, "%d;", nparams);
	for (i = 0; i < nparams; i++)
		key_part(k, params[i]);
	appendStringInfo(k, "%d;", nsettings);
	for (i = 0; i < nsettings; i++)
		key_part(k, settings[i]);
}

/* The query with this key, made when no subscription has it yet. */
static LiveQuery *
find_query(Oid role, int max_rows, int max_bytes, const char *text, int nparams, char **params, int nsettings, char **settings)
{
	StringInfoData key;
	uint64		hash;
	KeyEntry   *k;
	bool		found;
	ListCell   *lc;
	LiveQuery	   *q;
	MemoryContext cxt,
				old;

	initStringInfo(&key);
	query_key(&key, role, max_rows, max_bytes, text, nparams, params, nsettings, settings);
	hash = key_hash(key.data, key.len);
	k = hash_search(keys, &hash, HASH_ENTER, &found);
	if (!found)
		k->queries = NIL;
	foreach(lc, k->queries)
	{
		q = lfirst(lc);
		if (!q->dead && q->keylen == key.len && memcmp(q->key, key.data, key.len) == 0)
			return q;
	}
	cxt = AllocSetContextCreate(worker_cxt, "kyber query", ALLOCSET_SMALL_SIZES);
	q = MemoryContextAllocZero(cxt, sizeof(LiveQuery));
	q->id = (int64) pg_atomic_fetch_add_u64(&shared->next_id, 1);
	q->cxt = cxt;
	q->key = MemoryContextAlloc(cxt, key.len);
	memcpy(q->key, key.data, key.len);
	q->keylen = key.len;
	q->role = role;
	q->max_rows = max_rows;
	q->max_bytes = max_bytes;
	q->query = MemoryContextStrdup(cxt, text);
	q->nparams = nparams;
	q->params = copy_texts(cxt, nparams, params);
	q->nsettings = nsettings;
	q->settings = copy_texts(cxt, nsettings, settings);
	((QueryEntry *) hash_search(queries, &q->id, HASH_ENTER, NULL))->query = q;
	old = MemoryContextSwitchTo(worker_cxt);
	k->queries = lappend(k->queries, q);
	MemoryContextSwitchTo(old);
	return q;
}

static void deliver(Sub *s, const char *body, struct LiveResult *result);

/*
 * The requests clients committed: a new subscription joins the query it shares with others, or
 * starts one, and the query runs again so that its first result is as new as the subscription;
 * a dropped one leaves. A deletion returns rows in the heap's order, not the order they were
 * made in, so every subscription is read before any drop: a live query opened and closed at once
 * has both rows here, and its drop must find it.
 */
static void
read_requests(void)
{
	uint64		i;
	SPITupleTable *taken;
	uint64		ntaken;
	List	   *refused = NIL;
	ListCell   *lc;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_execute("with taken as (delete from kyber.requests returning id, channel, role, query, params, settings, op, owner, max_rows, max_bytes) "
				"select * from taken order by op = 'drop'", false, 0);
	taken = SPI_tuptable;
	ntaken = SPI_processed;
	for (i = 0; i < ntaken; i++)
	{
		HeapTuple	tup = taken->vals[i];
		TupleDesc	desc = taken->tupdesc;
		bool		isnull;
		int64		id = DatumGetInt64(SPI_getbinval(tup, desc, 1, &isnull));
		char	   *op = SPI_getvalue(tup, desc, 7);
		Oid			role = DatumGetObjectId(SPI_getbinval(tup, desc, 3, &isnull));
		Oid			owner = DatumGetObjectId(SPI_getbinval(tup, desc, 8, &isnull));

		if (strcmp(op, "drop") == 0)
		{
			Sub		   *s = get_sub(id);

			if (s && s->owner == owner)
				drop_sub(s);
			continue;
		}
		/* Past the budget, a new subscription is refused with the reason: what it would cost cannot be known until it has run. */
		if (budget_limit() > 0 && budget_used() >= budget_limit())
		{
			Sub		   *s = palloc0(sizeof(Sub));

			s->id = id;
			s->channel = DatumGetInt64(SPI_getbinval(tup, desc, 2, &isnull));
			s->owner = owner;
			refused = lappend(refused, s);
			continue;
		}
		{
			int			nparams,
						nsettings;
			char	  **params = text_array(SPI_getbinval(tup, desc, 5, &isnull), isnull, &nparams, CurrentMemoryContext);
			char	  **settings;
			LiveQuery	   *q;
			Sub		   *s;
			MemoryContext old;

			int			max_rows = DatumGetInt32(SPI_getbinval(tup, desc, 9, &isnull));
			int			max_bytes;

			if (isnull)
				max_rows = 0;
			max_bytes = DatumGetInt32(SPI_getbinval(tup, desc, 10, &isnull));
			if (isnull)
				max_bytes = 0;
			settings = text_array(SPI_getbinval(tup, desc, 6, &isnull), isnull, &nsettings, CurrentMemoryContext);
			q = find_query(role, max_rows, max_bytes, SPI_getvalue(tup, desc, 4), nparams, params, nsettings, settings);
			s = MemoryContextAllocZero(worker_cxt, sizeof(Sub));
			s->id = id;
			s->channel = DatumGetInt64(SPI_getbinval(tup, desc, 2, &isnull));
			s->owner = owner;
			s->query = q;
			s->fresh = true;
			old = MemoryContextSwitchTo(q->cxt);
			q->members = lappend(q->members, s);
			MemoryContextSwitchTo(old);
			mark_dirty(q);
			((SubEntry *) hash_search(subs, &id, HASH_ENTER, NULL))->sub = s;
			budget_charge(q);
		}
	}
	foreach(lc, refused)
	{
		StringInfoData body;
		const char *why = psprintf("kyber's worker holds %zu kB of the %d kB kyber.max_worker_memory allows, so it takes no new live query: close some, or raise the setting", budget_used() / 1024, kyber_max_worker_memory);

		initStringInfo(&body);
		appendStringInfoString(&body, "{\"error\":");
		escape_json(&body, why);
		appendStringInfo(&body, ",\"code\":\"%s\"", unpack_sql_state(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED));
		deliver(lfirst(lc), body.data, NULL);
	}
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	budget_walk_if_due();
	if (refused != NIL)
		ConditionVariableBroadcast(&my_db->cv);
}

static int
compare_int64(const void *a, const void *b)
{
	int64		x = *(const int64 *) a;
	int64		y = *(const int64 *) b;

	return x < y ? -1 : x > y;
}

/*
 * Drops the subscriptions of clients that stopped calling kyber.next(), and their results, and
 * deletes the results clients acknowledged. It runs every second for the worker's life, so what it
 * allocates outside the transaction is freed before it returns.
 */
static void
expire_channels(void)
{
	static int64 *leased = NULL;
	TimestampTz cutoff = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), -LEASE_SECONDS * 1000);
	int			nleased = 0;
	List	   *acks = NIL;
	List	   *dead = NIL;
	List	   *channels = NIL;
	HASH_SEQ_STATUS seq;
	SubEntry   *e;
	ListCell   *lc;
	int			i;

	if (leased == NULL)
		leased = MemoryContextAlloc(worker_cxt, sizeof(int64) * KYBER_MAX_CHANNELS);

	/*
	 * One pass over the leases: the silent ones expire, and their results go whether or not a
	 * subscription is left on them; the rest are kept, with their acknowledgements.
	 */
	SpinLockAcquire(&shared->mutex);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &shared->channels[i];

		if (c->dboid != MyDatabaseId)
			continue;
		if (c->seen < cutoff)
		{
			c->dboid = InvalidOid;
			channels = lappend(channels, (void *) (intptr_t) c->channel);
			continue;
		}
		leased[nleased++] = c->channel;
		if (c->acked > c->cleared)
		{
			int64	   *pair = palloc(sizeof(int64) * 2);

			pair[0] = c->channel;
			pair[1] = c->acked;
			acks = lappend(acks, pair);
			c->cleared = c->acked;
		}
	}
	SpinLockRelease(&shared->mutex);
	qsort(leased, nleased, sizeof(int64), compare_int64);

	/* A subscription whose channel holds no lease (expired, or lost to a full table) goes. */
	hash_seq_init(&seq, subs);
	while ((e = hash_seq_search(&seq)) != NULL)
		if (bsearch(&e->sub->channel, leased, nleased, sizeof(int64), compare_int64) == NULL)
		{
			dead = lappend(dead, e->sub);
			if (!list_member_ptr(channels, (void *) (intptr_t) e->sub->channel))
				channels = lappend(channels, (void *) (intptr_t) e->sub->channel);
		}
	if (acks == NIL && dead == NIL && channels == NIL)
		return;
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	foreach(lc, acks)
	{
		int64	   *pair = lfirst(lc);
		Oid			types[2] = {INT8OID, INT8OID};
		Datum		values[2] = {Int64GetDatum(pair[0]), Int64GetDatum(pair[1])};

		SPI_execute_with_args("delete from kyber.outbox where channel = $1 and seq <= $2", 2, types, values, NULL, false, 0);
	}
	foreach(lc, channels)
	{
		Oid			types[1] = {INT8OID};
		Datum		values[1] = {Int64GetDatum((int64) (intptr_t) lfirst(lc))};

		SPI_execute_with_args("delete from kyber.outbox where ctid in (select ctid from kyber.outbox where channel = $1 for update skip locked)", 1, types, values, NULL, false, 0);
	}
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	foreach(lc, dead)
		drop_sub(lfirst(lc));
	list_free_deep(acks);
	list_free(dead);
	list_free(channels);
}

/*
 * The parameters' types a parse infers. The parser enlarges the array where it was allocated, so
 * one allocated in the batch's memory outlives SPI's own, which a prepare resets as it returns.
 */
typedef struct VarParams
{
	Oid		   *types;
	int			n;
} VarParams;

static void
varparams_setup(ParseState *pstate, void *arg)
{
	VarParams  *v = arg;

#if PG_VERSION_NUM >= 150000
	setup_parse_variable_parameters(pstate, &v->types, &v->n);
#else
	parse_variable_parameters(pstate, &v->types, &v->n);
#endif
}

#define FNV_OFFSET UINT64CONST(0xcbf29ce484222325)
#define FNV_PRIME UINT64CONST(0x100000001b3)

static inline uint64
fnv_bytes(uint64 h, const unsigned char *b, size_t n)
{
	size_t		i;

	for (i = 0; i < n; i++)
	{
		h ^= b[i];
		h *= FNV_PRIME;
	}
	return h;
}

/* A value's part of its row's hash: its length in four bytes, little-endian, then its bytes; NULL the length 0xFFFFFFFF. */
static inline uint64
fnv_value(uint64 h, const char *v)
{
	uint32		len = v ? (uint32) strlen(v) : UINT32_MAX;
	unsigned char prefix[4] = {len & 0xff, (len >> 8) & 0xff, (len >> 16) & 0xff, (len >> 24) & 0xff};

	h = fnv_bytes(h, prefix, 4);
	return v ? fnv_bytes(h, (const unsigned char *) v, len) : h;
}

/* The key of this worker's row hashes, drawn when it starts: they live and die in its memory. */
static uint64 row_key[2];

#define SIP_ROTL(x, b) (((x) << (b)) | ((x) >> (64 - (b))))
#define SIP_ROUND() \
	do { \
		v0 += v1; v1 = SIP_ROTL(v1, 13); v1 ^= v0; v0 = SIP_ROTL(v0, 32); \
		v2 += v3; v3 = SIP_ROTL(v3, 16); v3 ^= v2; \
		v0 += v3; v3 = SIP_ROTL(v3, 21); v3 ^= v0; \
		v2 += v1; v1 = SIP_ROTL(v1, 17); v1 ^= v2; v2 = SIP_ROTL(v2, 32); \
	} while (0)

/* SipHash-2-4 with 128 bits of output, as its authors' reference does it, little-endian on every machine. */
static RowHash
row_hash(const char *text, size_t len)
{
	const unsigned char *p = (const unsigned char *) text;
	const unsigned char *end = p + (len & ~(size_t) 7);
	uint64		v0 = row_key[0] ^ UINT64CONST(0x736f6d6570736575);
	uint64		v1 = row_key[1] ^ UINT64CONST(0x646f72616e646f6d) ^ 0xee;
	uint64		v2 = row_key[0] ^ UINT64CONST(0x6c7967656e657261);
	uint64		v3 = row_key[1] ^ UINT64CONST(0x7465646279746573);
	uint64		m = (uint64) len << 56;
	RowHash		h;
	int			i;

	for (; p != end; p += 8)
	{
		uint64		w = 0;

		for (i = 0; i < 8; i++)
			w |= (uint64) p[i] << (i * 8);
		v3 ^= w;
		SIP_ROUND();
		SIP_ROUND();
		v0 ^= w;
	}
	for (i = 0; i < (int) (len & 7); i++)
		m |= (uint64) p[i] << (i * 8);
	v3 ^= m;
	SIP_ROUND();
	SIP_ROUND();
	v0 ^= m;
	v2 ^= 0xee;
	SIP_ROUND();
	SIP_ROUND();
	SIP_ROUND();
	SIP_ROUND();
	h.a = v0 ^ v1 ^ v2 ^ v3;
	v1 ^= 0xdd;
	SIP_ROUND();
	SIP_ROUND();
	SIP_ROUND();
	SIP_ROUND();
	h.b = v0 ^ v1 ^ v2 ^ v3;
	return h;
}

/*
 * A value whose stored form is this many times kyber.max_result_bytes cannot print into the limit: no type's text is that much shorter than its binary form. It is refused before it is read back from TOAST, which would hold it whole.
 */
#define MAX_STORED_OVER_TEXT 8

/*
 * The receiver of a run's rows: each becomes its JSON text and its hashes as it arrives, and the executor's tuple goes, so a run holds one copy of its rows, and stops at kyber.max_result_bytes rather than holding them first and counting after.
 */
typedef struct RowsDest
{
	DestReceiver pub;
	LiveResult *result;
	MemoryContext keep;			/* what the result lives in */
	MemoryContext row;			/* what one row's values take, reset for each */
	FmgrInfo   *out;
	int			room;
	Size		bytes;			/* the JSON text of its rows */
	Size		max_bytes;		/* 0 for no limit */
	bool		over;			/* it passed max_bytes, and stopped */
} RowsDest;

static void
rows_startup(DestReceiver *self, int operation, TupleDesc desc)
{
	RowsDest   *d = (RowsDest *) self;
	MemoryContext old = MemoryContextSwitchTo(d->keep);
	LiveResult *r = palloc0(sizeof(LiveResult));
	int			i;

	r->ncols = desc->natts;
	r->colnames = palloc(sizeof(char *) * Max(r->ncols, 1));
	r->coltypes = palloc(sizeof(Oid) * Max(r->ncols, 1));
	d->out = palloc(sizeof(FmgrInfo) * Max(r->ncols, 1));
	for (i = 0; i < r->ncols; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);
		Oid			out;
		bool		varlena;

		r->colnames[i] = pstrdup(NameStr(att->attname));
		r->coltypes[i] = att->atttypid;
		getTypeOutputInfo(att->atttypid, &out, &varlena);
		fmgr_info_cxt(out, &d->out[i], d->keep);
	}
	d->result = r;
	d->room = 0;
	d->bytes = 0;
	MemoryContextSwitchTo(old);
}

static bool
rows_receive(TupleTableSlot *slot, DestReceiver *self)
{
	RowsDest   *d = (RowsDest *) self;
	LiveResult *r = d->result;
	MemoryContext old = MemoryContextSwitchTo(d->row);
	TupleDesc	desc = slot->tts_tupleDescriptor;
	StringInfoData row;
	uint64		h = FNV_OFFSET;
	int			c;

	MemoryContextReset(d->row);
	slot_getallattrs(slot);
	initStringInfo(&row);
	appendStringInfoChar(&row, '[');
	for (c = 0; c < r->ncols; c++)
	{
		char	   *v = NULL;

		if (!slot->tts_isnull[c])
		{
			if (d->max_bytes > 0 && TupleDescAttr(desc, c)->attlen == -1 &&
				toast_raw_datum_size(slot->tts_values[c]) / MAX_STORED_OVER_TEXT > d->max_bytes)
			{
				d->over = true;
				MemoryContextSwitchTo(old);
				return false;
			}
			v = OutputFunctionCall(&d->out[c], slot->tts_values[c]);
		}
		if (c > 0)
			appendStringInfoChar(&row, ',');
		if (v == NULL)
			appendStringInfoString(&row, "null");
		else
			escape_json(&row, v);
		h = fnv_value(h, v);
	}
	appendStringInfoChar(&row, ']');
	d->bytes += row.len;
	if (d->max_bytes > 0 && d->bytes > d->max_bytes)
	{
		d->over = true;
		MemoryContextSwitchTo(old);
		return false;
	}
	MemoryContextSwitchTo(d->keep);
	if (r->nrows == d->room)
	{
		d->room = Max(d->room * 2, 16);
		r->rows = r->nrows ? repalloc(r->rows, sizeof(char *) * d->room) : palloc(sizeof(char *) * d->room);
		r->hashes = r->nrows ? repalloc(r->hashes, sizeof(RowHash) * d->room) : palloc(sizeof(RowHash) * d->room);
	}
	r->rows[r->nrows] = pnstrdup(row.data, row.len);
	r->hashes[r->nrows] = row_hash(row.data, row.len);
	r->xor ^= h;
	if (r->nrows == 0)
		r->first = h;
	r->last = h;
	r->nrows++;
	MemoryContextSwitchTo(old);
	return true;
}

/* The last row's values go with the run: one large value would otherwise stay in memory until the next. */
static void
rows_shutdown(DestReceiver *self)
{
	MemoryContextReset(((RowsDest *) self)->row);
}

static void
rows_noop(DestReceiver *self)
{
}

/*
 * Refuses a statement that writes (a data-modifying statement or WITH, or SELECT FOR UPDATE) with the
 * error a read-only transaction gives, before SPI's read-only execution refuses it in terms of
 * non-volatile functions. A write inside a function is refused by the executor, the run being
 * read-only (run_one).
 */
static void
refuse_writes(SPIPlanPtr plan)
{
	ListCell   *lc;

	foreach(lc, SPI_plan_get_plan_sources(plan))
	{
		CachedPlanSource *ps = lfirst(lc);
		ListCell   *qc;

		foreach(qc, ps->query_list)
		{
			Query	   *query = lfirst_node(Query, qc);

			if (query->commandType != CMD_SELECT || query->hasModifyingCTE || query->rowMarks != NIL)
				PreventCommandIfReadOnly(GetCommandTagName(CreateCommandTag((Node *) query)));
		}
	}
}

/* What a kept plan's statement holds, parsed and planned. */
static Size
plan_bytes(SPIPlanPtr plan)
{
	Size		bytes = 0;
	ListCell   *lc;

	foreach(lc, SPI_plan_get_plan_sources(plan))
		bytes += MemoryContextMemAllocated(((CachedPlanSource *) lfirst(lc))->context, true);
	return bytes;
}

/*
 * One attempt at a run, inside the batch's transaction, as the query's role, with its settings; the
 * observer captures what it read. Fresh, it parses the statement and infers its parameters' types,
 * as the extended protocol does, and keeps the types. Kept, it runs the plan kept for those types,
 * once a fresh parse since the last invalidation inferred the same; when it infers others, the run
 * fails, or an invalidation arrived during it (the plan cache may then have parsed the statement
 * again with the old types), *redo is set: the caller runs it fresh.
 */
static LiveResult *
run_attempt(LiveQuery *q, MemoryContext batch, StringInfo readset, ErrorData **error, bool kept, bool *redo)
{
	MemoryContext old = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	LiveResult	   *result = NULL;

	*redo = false;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(old);
	PG_TRY();
	{
		Oid			save_user;
		int			save_sec;
		VarParams	vp = {NULL, 0};
		SPIPlanPtr	plan;
		Oid		   *types;
		int			ntypes;
		uint64		seen = 0;
		int			i;
		StringInfoData json;
		RowsDest	dest;

		GetUserIdAndSecContext(&save_user, &save_sec);
		SetUserIdAndSecContext(q->role, save_sec | SECURITY_LOCAL_USERID_CHANGE);
		for (i = 0; i + 1 < q->nsettings; i += 2)
			if (q->settings[i] && q->settings[i + 1])
				(void) set_config_option(q->settings[i], q->settings[i + 1], PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, ERROR, false);

		kyber_capture_begin();
		if (kept)
		{
			KeptPlan   *k = q->kept;

			*redo = true;		/* until it has run on a plan known to be current */
			AcceptInvalidationMessages();
			seen = invalidations;
			/*
			 * Since an invalidation, the parameters' types are inferred again before the kept plan
			 * runs: when a fresh parse still infers these, the plan cache's own parse with them
			 * (if the plan is stale) is the fresh parse. Once per invalidation for every query that
			 * shares the plan.
			 */
			if (k->verified != seen)
			{
				SPIPrepareOptions opts;
				SPIPlanPtr	fresh;

				memset(&opts, 0, sizeof(opts));
				opts.parserSetup = varparams_setup;
				opts.parserSetupArg = &vp;
				vp.types = MemoryContextAllocZero(batch, sizeof(Oid));
				vp.n = 0;
				opts.parseMode = RAW_PARSE_DEFAULT;
				fresh = SPI_prepare_extended(q->query, &opts);
				if (fresh == NULL)
					elog(ERROR, "kyber: could not prepare the query: %s", SPI_result_code_string(SPI_result));
				if (vp.n != q->nptypes || (vp.n > 0 && memcmp(vp.types, q->ptypes, sizeof(Oid) * vp.n) != 0))
					elog(ERROR, "kyber: the parameters' types changed");
				SPI_freeplan(fresh);
				k->verified = seen;
			}
			if (k->plan == NULL)
			{
				plan = SPI_prepare(q->query, q->nptypes, q->ptypes);
				if (plan == NULL)
					elog(ERROR, "kyber: could not prepare the query: %s", SPI_result_code_string(SPI_result));
				SPI_keepplan(plan);
				k->plan = plan;
				/* It lasts: counted now, not at the next walk, since a batch can make hundreds. */
				rest += plan_bytes(plan);
			}
			plan = k->plan;
			types = q->ptypes;
			ntypes = q->nptypes;
		}
		else
		{
			SPIPrepareOptions opts;

			memset(&opts, 0, sizeof(opts));
			opts.parserSetup = varparams_setup;
			opts.parserSetupArg = &vp;
			opts.parseMode = RAW_PARSE_DEFAULT;
			vp.types = MemoryContextAllocZero(batch, sizeof(Oid));
			vp.n = 0;
			plan = SPI_prepare_extended(q->query, &opts);
			if (plan == NULL)
				elog(ERROR, "kyber: could not prepare the query: %s", SPI_result_code_string(SPI_result));
			/* The parameters' types are the ones the parse inferred, as the extended protocol infers them. */
			if (vp.n != q->nparams)
				ereport(ERROR, (errmsg("the query takes %d parameters, and %d were given", vp.n, q->nparams)));
			types = vp.types;
			ntypes = vp.n;
		}
		{
			ParamListInfo params = makeParamList(Max(ntypes, 1));
			SPIExecuteOptions eo;

			params->numParams = ntypes;
			for (i = 0; i < ntypes; i++)
			{
				Oid			type = types[i];
				Oid			input,
							ioparam;

				if (type == UNKNOWNOID || !OidIsValid(type))
					ereport(ERROR, (errmsg("could not determine the type of parameter $%d", i + 1)));
				params->params[i].ptype = type;
				params->params[i].pflags = PARAM_FLAG_CONST;
				params->params[i].isnull = q->params[i] == NULL;
				params->params[i].value = (Datum) 0;
				if (q->params[i])
				{
					getTypeInputInfo(type, &input, &ioparam);
					params->params[i].value = OidInputFunctionCall(input, q->params[i], ioparam, -1);
				}
			}
			refuse_writes(plan);
			memset(&dest, 0, sizeof(dest));
			dest.pub.receiveSlot = rows_receive;
			dest.pub.rStartup = rows_startup;
			dest.pub.rShutdown = rows_shutdown;
			dest.pub.rDestroy = rows_noop;
			/* Any but DestNone, which SPI takes for a discarded result, and DestSPI, which it reads a table of tuples from. */
			dest.pub.mydest = DestTuplestore;
			dest.keep = batch;
			dest.row = row_cxt;
			dest.max_bytes = (Size) q->max_bytes;
			memset(&eo, 0, sizeof(eo));
			eo.params = params;
			eo.read_only = true;
			eo.dest = (DestReceiver *) &dest;
			/* One row past the limit is enough to know it was passed. */
			eo.tcount = q->max_rows > 0 ? (uint64) q->max_rows + 1 : 0;
			if (SPI_execute_plan_extended(plan, &eo) != SPI_OK_SELECT)
				ereport(ERROR, (errmsg("a live query is one SELECT")));
			if (kept && invalidations != seen)
				elog(ERROR, "kyber: an invalidation arrived during the run");
			*redo = false;
			if (q->max_rows > 0 && SPI_processed > (uint64) q->max_rows)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("the live query's result has more than %d rows, the most kyber.max_result_rows allows", q->max_rows)));
			if (dest.over)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("the live query's result has more than %d bytes of rows, the most kyber.max_result_bytes allows", q->max_bytes)));
		}
		/* SPI left its own memory current, which lasts until the batch ends. */
		MemoryContextSwitchTo(batch);
		{
			bool		refused = kyber_capture_refused();
			char	   *why = refused ? kyber_capture_refusal() : NULL;
			StringInfoData capture;

			initStringInfo(&capture);
			initStringInfo(&json);
			kyber_capture_end(&capture, &json);
			kyber_capture_reset();
			if (refused)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("%s", why)));
			appendBinaryStringInfo(readset, capture.data, capture.len);
		}
		result = dest.result;
		MemoryContextSwitchTo(old);
		/* A fresh parse's types are kept, for the kept plan to run with from the next run. */
		if (!kept)
		{
			keep_types(q, ntypes, types);
			/* Unsaved, it would last until the batch ends: a batch of first runs holds no plan of each. */
			SPI_freeplan(plan);
		}
		SetUserIdAndSecContext(save_user, save_sec);
		/* Nothing is kept of the subtransaction: its role and settings go with it. */
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(old);
		CurrentResourceOwner = owner;
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(batch);
		*error = CopyErrorData();
		FlushErrorState();
		kyber_capture_reset();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(old);
		CurrentResourceOwner = owner;
		result = NULL;
	}
	PG_END_TRY();
	return result;
}

/*
 * Runs one query: on its kept plan when it has one, else, or when the kept plan cannot say for
 * certain, from a fresh parse, so that every result and every error is the one a fresh parse gives.
 * Returns the result, or NULL with *error set.
 */
static LiveResult *
run_kept_or_fresh(LiveQuery *q, MemoryContext batch, StringInfo readset, ErrorData **error)
{
	bool		redo = false;
	LiveResult *result;

	if (q->kept)
	{
		result = run_attempt(q, batch, readset, error, true, &redo);
		if (result != NULL || !redo)
			return result;
		/*
		 * Failed, or perhaps parsed again with the old types: this run is a fresh one, and the next
		 * kept run infers the types again first. A fresh parse that infers other types moves the
		 * query to the plan for those.
		 */
		q->kept->verified = 0;
		resetStringInfo(readset);
		*error = NULL;
	}
	return run_attempt(q, batch, readset, error, false, &redo);
}

/*
 * Runs one query read-only: Postgres itself refuses any write it makes, in a function's body
 * (which the observer sees only once the write has started) and through nextval() too. The batch's
 * transaction writes the outbox after the run, so the flag is restored on every path.
 */
static LiveResult *
run_one(LiveQuery *q, MemoryContext batch, StringInfo readset, ErrorData **error)
{
	bool		was_read_only = XactReadOnly;
	LiveResult *volatile result = NULL;

	XactReadOnly = true;
	PG_TRY();
	{
		result = run_kept_or_fresh(q, batch, readset, error);
	}
	PG_FINALLY();
	{
		XactReadOnly = was_read_only;
	}
	PG_END_TRY();
	return result;
}

/*
 * The rows of a diff, grouped by content: an open-addressed table from a row's keyed hash to its group, and each group's counts and queue. The hash is the row's identity: the kept result has no text to confirm it by.
 */
typedef struct DiffGroup
{
	RowHash		hash;
	int			unclaimed;		/* rows of this content in the new list that no old row kept yet */
	int			front;			/* the first kept row of this content not placed yet, -1 for none */
} DiffGroup;

typedef struct DiffTable
{
	int		   *slots;			/* a group's number, -1 for an empty slot */
	uint64		mask;
	DiffGroup  *groups;
	int			ngroups;
} DiffTable;

/* The group of a row's content: a new one when `add`, else -1 when there is none. */
static int
diff_group(DiffTable *t, RowHash hash, bool add)
{
	uint64		i;

	/* Keyed, every bit of it is as good as random: its low bits pick the slot. */
	for (i = hash.a & t->mask;; i = (i + 1) & t->mask)
	{
		int			g = t->slots[i];

		if (g < 0)
		{
			if (!add)
				return -1;
			g = t->ngroups++;
			t->groups[g].hash = hash;
			t->groups[g].unclaimed = 0;
			t->groups[g].front = -1;
			t->slots[i] = g;
			return g;
		}
		if (t->groups[g].hash.a == hash.a && t->groups[g].hash.b == hash.b)
			return g;
	}
}

/* How many of the first `n` kept rows are not moved yet: a Fenwick tree over them, 1-based. */
static int
fenwick_prefix(const int *tree, int n)
{
	int			sum = 0;

	for (; n > 0; n -= n & -n)
		sum += tree[n];
	return sum;
}

static void
fenwick_remove(int *tree, int size, int k)
{
	for (k++; k <= size; k += k & -k)
		tree[k]--;
}

/*
 * The edits that turn the kept result's rows into a run's, rows matched by their keyed hashes, a
 * repeated row by its occurrence: removals from the end, so each index is still the old one; then each new
 * position in order, the old row of that content that comes first moved there, or the row added.
 *
 * Rows are matched through a hash table of their contents, and the rows kept wait in one queue
 * per content, so each new position finds its row at once: linear in the rows, but for a moved
 * row's index, the rows not placed yet before it, which a Fenwick tree counts in log n.
 */
static void
edits_json(StringInfo s, KeptResult *before, LiveResult *after)
{
	int			nb = before->nrows;
	int			na = after->nrows;
	DiffTable	t;
	uint64		size = 16;
	int		   *after_group = palloc(sizeof(int) * Max(na, 1));
	int		   *kept_group = palloc(sizeof(int) * Max(nb, 1));	/* the kept rows' groups, in the old order */
	int		   *next_kept;		/* the next kept row of the same content */
	int		   *tree;
	int			nkept = 0;
	int			head = 0;		/* the first kept row not placed yet, but for those moved */
	bool		first = true;
	int			i;

	while (size < 2 * (uint64) (nb + na))
		size <<= 1;
	t.slots = palloc(sizeof(int) * size);
	memset(t.slots, -1, sizeof(int) * size);
	t.mask = size - 1;
	t.groups = palloc(sizeof(DiffGroup) * Max(nb + na, 1));
	t.ngroups = 0;
	for (i = 0; i < na; i++)
	{
		after_group[i] = diff_group(&t, after->hashes[i], true);
		t.groups[after_group[i]].unclaimed++;
	}

	appendStringInfoChar(s, '[');
	/* From the end, each old row claims a new row of its content while one is left, else goes. */
	for (i = nb - 1; i >= 0; i--)
	{
		int			g = diff_group(&t, before->hashes[i], false);

		if (g >= 0 && t.groups[g].unclaimed > 0)
		{
			t.groups[g].unclaimed--;
			kept_group[i] = g;
		}
		else
		{
			kept_group[i] = -1;
			appendStringInfo(s, "%s[\"r\",%d]", first ? "" : ",", i);
			first = false;
		}
	}
	for (i = 0; i < nb; i++)
		if (kept_group[i] >= 0)
			kept_group[nkept++] = kept_group[i];

	/* Each content's kept rows, first to last; and every kept row counted as not moved. */
	next_kept = palloc(sizeof(int) * Max(nkept, 1));
	for (i = nkept - 1; i >= 0; i--)
	{
		next_kept[i] = t.groups[kept_group[i]].front;
		t.groups[kept_group[i]].front = i;
	}
	tree = palloc(sizeof(int) * (nkept + 1));
	for (i = 1; i <= nkept; i++)
		tree[i] = i & -i;

	/*
	 * Position i of the new list: every position before it holds its row already, and the kept rows
	 * not placed yet follow from i in their old order, starting at `head`. The one at i stays when
	 * it is this content; else the first kept row of this content moves here from its place, or the
	 * row is added.
	 */
	for (i = 0; i < na; i++)
	{
		int			g = after_group[i];
		int			k;

		while (head < nkept && kept_group[head] < 0)
			head++;
		if (head < nkept && kept_group[head] == g)
		{
			t.groups[g].front = next_kept[head];
			head++;
			continue;
		}
		k = t.groups[g].front;
		if (k >= 0)
		{
			int			from = i + fenwick_prefix(tree, k) - fenwick_prefix(tree, head);

			appendStringInfo(s, "%s[\"m\",%d,%d]", first ? "" : ",", from, i);
			t.groups[g].front = next_kept[k];
			kept_group[k] = -1;	/* moved */
			fenwick_remove(tree, nkept, k);
		}
		else
			appendStringInfo(s, "%s[\"a\",%d,%s]", first ? "" : ",", i, after->rows[i]);
		first = false;
	}
	appendStringInfoChar(s, ']');
	pfree(after_group);
	pfree(kept_group);
	pfree(next_kept);
	pfree(tree);
	pfree(t.slots);
	pfree(t.groups);
}

static bool
same_columns(KeptResult *a, LiveResult *b)
{
	int			i;

	if (a->ncols != b->ncols)
		return false;
	for (i = 0; i < a->ncols; i++)
		if (a->coltypes[i] != b->coltypes[i] || strcmp(a->colnames[i], b->colnames[i]) != 0)
			return false;
	return true;
}

static void
txids_json(StringInfo s, List *txids)
{
	ListCell   *lc;
	bool		first = true;

	appendStringInfoString(s, "\"txids\":[");
	foreach(lc, txids)
	{
		if (!first)
			appendStringInfoChar(s, ',');
		append_full_xid(s, (TransactionId) lfirst_int(lc));
		first = false;
	}
	appendStringInfoChar(s, ']');
}

/* The outbox's insert, prepared once for the worker's life. */
static SPIPlanPtr outbox_insert = NULL;

static void
outbox(Sub *s, const char *body)
{
	Datum		values[5];

	if (outbox_insert == NULL)
	{
		Oid			types[5] = {INT8OID, INT8OID, INT8OID, OIDOID, TEXTOID};
		SPIPlanPtr	plan = SPI_prepare("insert into kyber.outbox (channel, seq, sub, owner, body) values ($1, $2, $3, $4, $5)", 5, types);

		if (plan == NULL)
			elog(ERROR, "kyber: could not prepare the outbox's insert: %s", SPI_result_code_string(SPI_result));
		SPI_keepplan(plan);
		outbox_insert = plan;
	}
	values[0] = Int64GetDatum(s->channel);
	values[1] = Int64GetDatum((int64) pg_atomic_fetch_add_u64(&shared->next_id, 1));
	values[2] = Int64GetDatum(s->id);
	values[3] = ObjectIdGetDatum(s->owner);
	values[4] = CStringGetTextDatum(body);
	if (SPI_execute_plan(outbox_insert, values, NULL, false, 0) != SPI_OK_INSERT)
		elog(ERROR, "kyber: could not write to the outbox");
	pfree(DatumGetPointer(values[4]));
}

/* A whole result: its columns and rows. */
static void
result_json(StringInfo body, LiveResult *result, List *txids)
{
	int			i;

	appendStringInfoString(body, "{\"cols\":[");
	for (i = 0; i < result->ncols; i++)
	{
		appendStringInfoString(body, i ? ",[" : "[");
		escape_json(body, result->colnames[i]);
		appendStringInfo(body, ",%u]", result->coltypes[i]);
	}
	appendStringInfoString(body, "],\"rows\":[");
	for (i = 0; i < result->nrows; i++)
		appendStringInfo(body, "%s%s", i ? "," : "", result->rows[i]);
	appendStringInfoString(body, "],");
	txids_json(body, txids);
}

/*
 * Writes a body to a subscription's outbox, its delivery number and, for a result, the result's
 * digest added: `body` is the JSON object without its closing brace.
 */
static void
deliver(Sub *s, const char *body, LiveResult *result)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfoString(&b, body);
	appendStringInfo(&b, ",\"n\":" INT64_FORMAT, ++s->delivered);
	if (result)
		appendStringInfo(&b, ",\"digest\":\"%d:%016llx:%016llx:%016llx\"", result->nrows,
						 (unsigned long long) result->xor, (unsigned long long) result->first, (unsigned long long) result->last);
	appendStringInfoChar(&b, '}');
	outbox(s, b.data);
	pfree(b.data);
}

/* Keeps what the next diff needs of a result, in the query's own memory, in place of the last. */
static void
keep_result(LiveQuery *q, LiveResult *result)
{
	MemoryContext old = MemoryContextSwitchTo(q->cxt);
	KeptResult *kept = q->result;
	int			i;

	if (kept == NULL)
		kept = q->result = palloc0(sizeof(KeptResult));
	if (kept->nrows != result->nrows || kept->hashes == NULL)
	{
		if (kept->hashes)
			pfree(kept->hashes);
		kept->hashes = palloc(sizeof(RowHash) * Max(result->nrows, 1));
		kept->nrows = result->nrows;
	}
	memcpy(kept->hashes, result->hashes, sizeof(RowHash) * result->nrows);
	if (!same_columns(kept, result))
	{
		for (i = 0; i < kept->ncols; i++)
			pfree(kept->colnames[i]);
		if (kept->colnames)
		{
			pfree(kept->colnames);
			pfree(kept->coltypes);
		}
		kept->ncols = result->ncols;
		kept->colnames = palloc(sizeof(char *) * Max(result->ncols, 1));
		kept->coltypes = palloc(sizeof(Oid) * Max(result->ncols, 1));
		for (i = 0; i < result->ncols; i++)
		{
			kept->colnames[i] = pstrdup(result->colnames[i]);
			kept->coltypes[i] = result->coltypes[i];
		}
	}
	MemoryContextSwitchTo(old);
}

/* Whether `snap` shows any of these committed xids. */
static bool
shows_any(Snapshot snap, List *xids)
{
	ListCell   *lc;

	foreach(lc, xids)
		if (!XidInMVCCSnapshot((TransactionId) lfirst_int(lc), snap))
			return true;
	return false;
}

/* Whether a subscription to the query has no result yet. */
static bool
has_fresh(LiveQuery *q)
{
	ListCell   *lc;

	foreach(lc, q->members)
		if (((Sub *) lfirst(lc))->fresh)
			return true;
	return false;
}

/* Ends a query: each of its subscriptions gets the reason, and the batch drops it once it commits. */
static void
fail_query(LiveQuery *q, const char *message, int code)
{
	StringInfoData body;
	ListCell   *mc;

	initStringInfo(&body);
	appendStringInfoString(&body, "{\"error\":");
	escape_json(&body, message);
	appendStringInfoString(&body, ",\"code\":");
	escape_json(&body, unpack_sql_state(code));
	foreach(mc, q->members)
		deliver(lfirst(mc), body.data, NULL);
	q->dead = true;
}

/*
 * Reruns the dirty queries, oldest first and up to the cap, in one REPEATABLE READ transaction,
 * registers what each read, and writes to each of its subscriptions: the whole result to one that
 * has none yet, else the edits, or only the commits it saw when nothing changed.
 */
static bool
run_batch(void)
{
	List	   *dirty = NIL;
	ListCell   *lc;
	dlist_iter	iter;
	MemoryContext batch;
	MemoryContext run;
	MemoryContext spi_cxt;
	Snapshot	snap;
	bool		wrote = false;
	bool		ran = false;
	int			runs = 0;
	instr_time	started;

	/* The queries dirty now: one a run below makes dirty again waits for the next pass. */
	dlist_foreach(iter, &dirty_queue)
	{
		LiveQuery  *q = dlist_container(LiveQuery, dirty_node, iter.cur);

		if (!q->dead)
			dirty = lappend(dirty, q);
	}
	if (dirty == NIL)
		return false;

	batch = AllocSetContextCreate(worker_cxt, "kyber batch", ALLOCSET_DEFAULT_SIZES);
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	spi_cxt = CurrentMemoryContext;
	snap = GetTransactionSnapshot();
	PushActiveSnapshot(snap);
	INSTR_TIME_SET_CURRENT(started);
	/* What each run makes goes when the next begins: a batch holds one result at a time, not all it made. */
	run = AllocSetContextCreate(batch, "kyber run", ALLOCSET_DEFAULT_SIZES);
	foreach(lc, dirty)
	{
		LiveQuery	   *q = lfirst(lc);
		StringInfoData readset;
		ErrorData  *error = NULL;
		LiveResult *result;
		StringInfoData whole;
		StringInfoData edits;
		bool		columns;
		bool		changed = false;
		MemoryContext old;
		List	   *txids;
		List	   *shown = NIL;
		ListCell   *mc;

		/*
		 * A commit is decoded once its record is flushed, which can be before it is visible (while
		 * a synchronous standby has not answered): a run now could not show it. The query waits,
		 * still dirty, until a commit it waits for is visible, whose callback wakes this worker;
		 * unless a subscription that has no result yet needs its first.
		 */
		if (q->txids != NIL && !shows_any(snap, q->txids) && !has_fresh(q))
			continue;
		/* The cap: the rest stay dirty, in their places at the front of the queue. */
		if (runs >= KYBER_BATCH_MAX_QUERIES)
			break;
		if (runs > 0)
		{
			instr_time	now;

			INSTR_TIME_SET_CURRENT(now);
			INSTR_TIME_SUBTRACT(now, started);
			if (INSTR_TIME_GET_MILLISEC(now) >= KYBER_BATCH_MAX_MS)
				break;
		}
		runs++;
		ran = true;
		MemoryContextReset(run);
		MemoryContextSwitchTo(run);
		budget_walk_if_due();
		initStringInfo(&readset);
		clear_dirty(q);
		q->pending = InvalidXLogRecPtr;
		txids = q->txids;
		q->txids = NIL;
		result = run_one(q, run, &readset, &error);
		reruns++;
		if (result == NULL)
		{
			/* The run was read-only: a write it tried is the query's, refused as the observer refuses one. */
			if (error && error->sqlerrcode == ERRCODE_READ_ONLY_SQL_TRANSACTION)
				fail_query(q, psprintf("A live query cannot write: %s", error->message ? error->message : "it tried to"), error->sqlerrcode);
			else
				fail_query(q, error && error->message ? error->message : "the query failed", error ? error->sqlerrcode : ERRCODE_INTERNAL_ERROR);
			wrote = true;
			list_free(txids);
			continue;
		}
		/* The snapshot it ran in, then what it read: commits that snapshot does not show reach it. */
		q->xmin = snap->xmin;
		q->xmax = snap->xmax;
		q->nxip = snap->xcnt;
		old = MemoryContextSwitchTo(q->cxt);
		if (q->xip)
			pfree(q->xip);
		q->xip = palloc(sizeof(TransactionId) * Max(snap->xcnt, 1));
		memcpy(q->xip, snap->xip, sizeof(TransactionId) * snap->xcnt);
		MemoryContextSwitchTo(old);
		/*
		 * The commits it names are the ones this run shows; one it does not show yet is reported
		 * again by kyber_decoder_set, and named by the run that shows it.
		 */
		foreach(mc, txids)
			if (snapshot_shows(q, (TransactionId) lfirst_int(mc)))
				shown = lappend_int(shown, lfirst_int(mc));
		list_free(txids);
		txids = shown;
		kyber_decoder_set(dctx, q->id, readset.data, readset.len);

		/*
		 * Its read set is counted now, its hashes before they are kept: a query that grew past the budget is the one told, the others untouched, and what it held goes with it. One whose result and read set did not grow runs on, even if the setting was lowered under it.
		 */
		budget_charge(q);
		if (budget_grew(q, result->nrows, readset.len) && budget_limit() > 0)
		{
			Size		hashes = sizeof(RowHash) * result->nrows;
			Size		had = q->result ? sizeof(RowHash) * q->result->nrows : 0;

			if (budget_used() + (hashes > had ? hashes - had : 0) > budget_limit())
			{
				fail_query(q, psprintf("the live query would take kyber's worker past kyber.max_worker_memory (%d kB, %zu kB in use): raise the setting, close other live queries, or read fewer rows", kyber_max_worker_memory, budget_used() / 1024), ERRCODE_CONFIGURATION_LIMIT_EXCEEDED);
				wrote = true;
				list_free(txids);
				continue;
			}
		}

		columns = q->result == NULL || !same_columns(q->result, result);
		initStringInfo(&whole);
		initStringInfo(&edits);
		if (!columns)
		{
			StringInfoData list;

			initStringInfo(&list);
			edits_json(&list, q->result, result);
			changed = strcmp(list.data, "[]") != 0;
			appendStringInfo(&edits, "{\"edits\":%s,", list.data);
			txids_json(&edits, txids);
		}
		foreach(mc, q->members)
		{
			Sub		   *s = lfirst(mc);

			if (columns || s->fresh)
			{
				if (whole.len == 0)
				{
					/* Writing to the outbox left SPI's memory current. */
					MemoryContextSwitchTo(run);
					result_json(&whole, result, txids);
				}
				deliver(s, whole.data, result);
				s->fresh = false;
				wrote = true;
			}
			/* Unchanged, it names the commits it saw all the same, so that a client waiting on one knows. */
			else if (changed || txids != NIL)
			{
				deliver(s, edits.data, result);
				wrote = true;
			}
		}
		if (columns || changed)
		{
			keep_result(q, result);
			budget_charge(q);
		}
		list_free(txids);
	}
	MemoryContextSwitchTo(spi_cxt);
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	MemoryContextDelete(batch);
	if (wrote)
		ConditionVariableBroadcast(&my_db->cv);

	/* The ones that failed are gone, with their subscriptions; only a run in this batch fails one. */
	foreach(lc, dirty)
		if (((LiveQuery *) lfirst(lc))->dead)
			drop_query(lfirst(lc));
	list_free(dirty);
	budget_walk_if_due();
	return ran;
}

/*
 * How far this worker has gotten: every commit up to `decoded` was decoded, and every query it
 * reached ran again and wrote its results, but for the queries still waiting on one. Clients
 * waiting in kyber.next for a position wake when it passes theirs.
 */
static void
publish_progress(XLogRecPtr decoded)
{
	XLogRecPtr	processed = decoded;
	dlist_iter	iter;
	bool		advanced = false;
	bool		wanted;

	dlist_foreach(iter, &dirty_queue)
	{
		LiveQuery  *q = dlist_container(LiveQuery, dirty_node, iter.cur);

		/*
		 * A query dirty with no commit pending has a subscription that has no result yet: until it
		 * runs, the worker has gotten no further for anyone.
		 */
		if (XLogRecPtrIsInvalid(q->pending))
			processed = InvalidXLogRecPtr;
		else if (q->pending <= processed)
			processed = q->pending - 1;
	}
	SpinLockAcquire(&shared->mutex);
	if (processed > my_db->processed)
	{
		my_db->processed = processed;
		advanced = true;
	}
	wanted = my_db->sync_wanted != InvalidXLogRecPtr;
	if (advanced && my_db->processed >= my_db->sync_wanted)
		my_db->sync_wanted = InvalidXLogRecPtr;
	my_db->nqueries = (int32) hash_get_num_entries(queries);
	my_db->nsubs = (int32) hash_get_num_entries(subs);
	my_db->reruns = reruns;
	my_db->memory = budget_used();
	my_db->max_memory = budget_limit();
	my_db->decoding = decoding;
	SpinLockRelease(&shared->mutex);
	if (advanced && wanted)
		ConditionVariableBroadcast(&my_db->cv);
}

/* Whether this worker said it is running: from then on a launch flag in shared memory is another's. */
static bool announced = false;

/*
 * Leaves the database's slot to the next worker: only what is still this one's is cleared, since
 * an idle exit gives the slot up first, and a subscriber may launch another before this runs.
 */
static void
worker_exit(int code, Datum arg)
{
	KyberDb    *db = (KyberDb *) DatumGetPointer(arg);

	SpinLockAcquire(&shared->mutex);
	if (db->pid == MyProcPid)
	{
		db->pid = 0;
		db->memory = 0;
		db->decoding = 0;
	}
	if (db->latch == MyLatch)
		db->latch = NULL;
	if (!announced)
		db->starting = false;
	SpinLockRelease(&shared->mutex);
	ConditionVariableBroadcast(&db->cv);
}

PGDLLEXPORT void kyber_worker_main(Datum arg);

void
kyber_worker_main(Datum arg)
{
	Oid			dboid = DatumGetObjectId(arg);
	HASHCTL		ctl;
	TimestampTz last_expire = 0;
	TimestampTz idle_since = 0;

	pqsignal(SIGTERM, die);
	/* A reload reaches kyber.max_worker_memory, which only this process reads. */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	BackgroundWorkerUnblockSignals();
	BackgroundWorkerInitializeConnectionByOid(dboid, InvalidOid, 0);
	my_db = find_db(dboid, NULL);
	if (my_db == NULL)
		elog(ERROR, "kyber: no slot for this database's worker");
	before_shmem_exit(worker_exit, PointerGetDatum(my_db));

	/* Every rerun reads as the client would: ISO dates, the one interval style. */
	SetConfigOption("DateStyle", "ISO", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("IntervalStyle", "postgres", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("default_transaction_isolation", "repeatable read", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("application_name", "kyber worker", PGC_USERSET, PGC_S_SESSION);

	if (!pg_strong_random(row_key, sizeof(row_key)))
		elog(ERROR, "kyber: could not draw the key of the worker's row hashes");
	worker_cxt = AllocSetContextCreate(TopMemoryContext, "kyber worker", ALLOCSET_DEFAULT_SIZES);
	row_cxt = AllocSetContextCreate(worker_cxt, "kyber row", ALLOCSET_DEFAULT_SIZES);
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(SubEntry);
	ctl.hcxt = worker_cxt;
	subs = hash_create("kyber worker subscriptions", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.entrysize = sizeof(QueryEntry);
	queries = hash_create("kyber worker queries", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(KeyEntry);
	keys = hash_create("kyber worker query keys", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.entrysize = sizeof(PlanBucket);
	kept_plans = hash_create("kyber worker kept plans", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	count_invalidations();

	start_decoding();
	budget_walk();

	/*
	 * A new worker knows no subscription: the requests, channels and results a previous one left
	 * (unlogged tables outlive a clean restart) are cleared before any client can reach this one.
	 */
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_execute("delete from kyber.requests", false, 0);
	SPI_execute("delete from kyber.outbox", false, 0);
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();

	SpinLockAcquire(&shared->mutex);
	my_db->pid = MyProcPid;
	my_db->latch = MyLatch;
	my_db->starting = false;
	/*
	 * An epoch no earlier worker of this database had, across server restarts too (shared memory
	 * starts over with each): a client that saw another reads its results from the beginning.
	 */
	my_db->epoch = Max(my_db->epoch + 1, (uint64) GetCurrentTimestamp());
	announced = true;
	my_db->requests = true;
	my_db->processed = InvalidXLogRecPtr;
	my_db->sync_wanted = InvalidXLogRecPtr;
	SpinLockRelease(&shared->mutex);

	for (;;)
	{
		bool		requests;
		bool		busy;
		XLogRecPtr	before = dctx->reader->EndRecPtr;
		XLogRecPtr	decoded;

		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		decode_available();
		decoded = dctx->reader->EndRecPtr;
		busy = decoded != before;
		SpinLockAcquire(&shared->mutex);
		requests = my_db->requests;
		my_db->requests = false;
		SpinLockRelease(&shared->mutex);
		if (requests)
			read_requests();
		busy = run_batch() || requests || busy;
		if (TimestampDifferenceExceeds(last_expire, GetCurrentTimestamp(), 1000))
		{
			expire_channels();
			budget_walk();
			last_expire = GetCurrentTimestamp();
		}
		publish_progress(decoded);
		pgstat_report_stat(false);

		/*
		 * With no subscription for a while, the worker ends, and its slot with it: it holds no WAL
		 * and does not keep the database from being dropped. A client still waiting sees the epoch
		 * change and subscribes again, which starts another.
		 */
		if (hash_get_num_entries(subs) > 0)
			idle_since = 0;
		else if (idle_since == 0)
			idle_since = GetCurrentTimestamp();
		else if (TimestampDifferenceExceeds(idle_since, GetCurrentTimestamp(), IDLE_EXIT_MS))
		{
			bool		quiet;

			SpinLockAcquire(&shared->mutex);
			quiet = !my_db->requests;
			if (quiet)
				my_db->pid = 0;
			SpinLockRelease(&shared->mutex);
			if (quiet)
				proc_exit(0);
		}
		/*
		 * A pass that did something looks again at once: its own commit is in the WAL now, and a
		 * client waiting for a position past it learns so without waiting for a wakeup.
		 */
		if (busy)
			continue;
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, IDLE_WAIT_MS, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}
