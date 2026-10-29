/*
 * The worker: live queries rerun inside Postgres, so that only the rows that change leave it.
 *
 * With `shared_preload_libraries = 'pgkyber'`, the first kyber.subscribe() in a database starts a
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
 *   kyber.subscribe(channel, query, params, settings) -> (id, epoch)
 *   kyber.unsubscribe(id)
 *   kyber.next(channel, after, wait_ms, epoch) -> setof (seq, sub, body)
 *   kyber.server() -> text            whether the worker can run here, and its state
 *
 * A body is JSON: the first result of a subscription and any result after its columns changed are
 * `{"cols": [[name, type oid], …], "rows": [[text, …], …], "txids": […]}`; a later one is
 * `{"edits": [["r", i], ["a", i, row], ["m", from, i], …], "txids": […]}`, each index into the
 * rows as the earlier edits left them; a failure is `{"error": message, "code": sqlstate}`, after
 * which the subscription is gone. A client that misses the epoch (the worker restarted) subscribes
 * again: every subscription lives in the worker's memory.
 */
#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogreader.h"
#include "access/xlogutils.h"
#include "access/transam.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "nodes/params.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "parser/parse_param.h"
#include "pgstat.h"
#include "port/atomics.h"
#include "postmaster/bgworker.h"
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
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

#include "pgkyber.h"

#define KYBER_MAX_DBS 32
#define KYBER_MAX_CHANNELS 4096
#define LEASE_SECONDS 60
#define IDLE_WAIT_MS 10

/* Shared memory: a worker per database, and the condition variable its clients wait on. */
typedef struct KyberDb
{
	Oid			dboid;
	pid_t		pid;
	bool		starting;
	uint64		epoch;
	Latch	   *latch;
	bool		requests;		/* a client committed a request since the worker last read them */
	ConditionVariable cv;		/* the outbox was written */
} KyberDb;

/* A client's channel, and when it last called: its lease, kept without a lock on any row. */
typedef struct KyberChannel
{
	Oid			dboid;
	int64		channel;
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
	shared = ShmemInitStruct("pgkyber", sizeof(KyberShared), &found);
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

void
kyber_worker_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		return;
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
				 errmsg("live queries inside the server need pgkyber preloaded"),
				 errhint("Set shared_preload_libraries = 'pgkyber' and restart the server.")));
}

static KyberDb *
find_db(Oid dboid, bool claim)
{
	KyberDb    *db = NULL;
	int			i;

	SpinLockAcquire(&shared->mutex);
	for (i = 0; i < KYBER_MAX_DBS && db == NULL; i++)
		if (shared->dbs[i].dboid == dboid)
			db = &shared->dbs[i];
	for (i = 0; i < KYBER_MAX_DBS && db == NULL && claim; i++)
		if (shared->dbs[i].dboid == InvalidOid)
		{
			db = &shared->dbs[i];
			db->dboid = dboid;
		}
	SpinLockRelease(&shared->mutex);
	return db;
}

/*
 * SPI runs as the superuser that owns pgkyber's tables, then as the caller again; an error in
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
	KyberDb    *db = find_db(MyDatabaseId, true);
	bool		launch = false;
	int			waited = 0;

	if (db == NULL)
		ereport(ERROR, (errmsg("pgkyber runs workers for at most %d databases", KYBER_MAX_DBS)));
	SpinLockAcquire(&shared->mutex);
	if (db->pid == 0 && !db->starting)
	{
		db->starting = true;
		launch = true;
	}
	SpinLockRelease(&shared->mutex);
	if (launch)
	{
		BackgroundWorker w;
		BackgroundWorkerHandle *handle;
		pid_t		pid;

		memset(&w, 0, sizeof(w));
		snprintf(w.bgw_name, BGW_MAXLEN, "pgkyber worker for database %u", MyDatabaseId);
		snprintf(w.bgw_type, BGW_MAXLEN, "pgkyber worker");
		w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
		w.bgw_start_time = BgWorkerStart_RecoveryFinished;
		w.bgw_restart_time = BGW_NEVER_RESTART;
		snprintf(w.bgw_library_name, BGW_MAXLEN, "pgkyber");
		snprintf(w.bgw_function_name, BGW_MAXLEN, "kyber_worker_main");
		w.bgw_main_arg = ObjectIdGetDatum(MyDatabaseId);
		w.bgw_notify_pid = MyProcPid;
		if (!RegisterDynamicBackgroundWorker(&w, &handle) || WaitForBackgroundWorkerStartup(handle, &pid) != BGWH_STARTED)
		{
			SpinLockAcquire(&shared->mutex);
			db->starting = false;
			SpinLockRelease(&shared->mutex);
			ereport(ERROR,
					(errmsg("could not start pgkyber's worker"),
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
			ereport(ERROR, (errmsg("pgkyber's worker did not start; the server log says why")));
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		waited += 10;
		CHECK_FOR_INTERRUPTS();
	}
	return db;
}

/*
 * Renews a channel's lease, and records what its client has acknowledged; a full table takes the
 * slot of the longest silent one.
 */
static void
touch_channel(int64 channel, int64 acked)
{
	TimestampTz now = GetCurrentTimestamp();
	KyberChannel *slot = NULL;
	int			i;

	SpinLockAcquire(&shared->mutex);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &shared->channels[i];

		if (c->dboid == MyDatabaseId && c->channel == channel)
		{
			slot = c;
			break;
		}
		if (slot == NULL || (slot->dboid != InvalidOid && (c->dboid == InvalidOid || c->seen < slot->seen)))
			slot = c;
	}
	if (slot->dboid != MyDatabaseId || slot->channel != channel)
		slot->acked = slot->cleared = 0;
	slot->dboid = MyDatabaseId;
	slot->channel = channel;
	slot->seen = now;
	if (acked > slot->acked)
		slot->acked = acked;
	SpinLockRelease(&shared->mutex);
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
		elog(ERROR, "pgkyber: SPI_connect failed");
	ret = SPI_execute_with_args(sql, nargs, types, values, nulls, false, 0);
	SPI_finish();
	as_caller(caller);
	if (ret < 0)
		elog(ERROR, "pgkyber: a request failed (%d)", ret);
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
	int64		channel = PG_GETARG_INT64(0);
	text	   *query = PG_GETARG_TEXT_PP(1);
	Datum		params = PG_ARGISNULL(2) ? (Datum) 0 : PG_GETARG_DATUM(2);
	Datum		settings = PG_ARGISNULL(3) ? (Datum) 0 : PG_GETARG_DATUM(3);
	Oid			role = PG_ARGISNULL(4) ? GetUserId() : PG_GETARG_OID(4);
	KyberDb    *db;
	int64		id;
	uint64		epoch;
	TupleDesc	tupdesc;
	Datum		out[2];
	bool		outnulls[2] = {false, false};

	require_shared();
	/* A subscription runs as a role the caller could SET ROLE to: its policies are that role's. */
	if (!is_member_of_role(GetUserId(), role))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission to subscribe as role \"%s\" denied", GetUserNameFromId(role, false))));
	db = ensure_worker();
	id = (int64) pg_atomic_fetch_add_u64(&shared->next_id, 1);
	{
		Oid			types[8] = {INT8OID, INT8OID, OIDOID, TEXTOID, TEXTARRAYOID, TEXTARRAYOID, TEXTOID, OIDOID};
		Datum		values[8];
		char		nulls[9] = "        ";

		values[0] = Int64GetDatum(id);
		values[1] = Int64GetDatum(channel);
		values[2] = ObjectIdGetDatum(role);
		values[3] = PointerGetDatum(query);
		values[4] = params;
		values[5] = settings;
		values[6] = CStringGetTextDatum("set");
		values[7] = ObjectIdGetDatum(GetUserId());
		if (PG_ARGISNULL(2))
			nulls[4] = 'n';
		if (PG_ARGISNULL(3))
			nulls[5] = 'n';
		request(db, "insert into kyber.requests (id, channel, role, query, params, settings, op, owner) values ($1, $2, $3, $4, $5, $6, $7, $8)", 8, types, values, nulls);
	}
	touch_channel(channel, 0);
	SpinLockAcquire(&shared->mutex);
	epoch = db->epoch;
	SpinLockRelease(&shared->mutex);
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "pgkyber: kyber.subscribe must return a record");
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
	db = find_db(MyDatabaseId, false);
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
	int64		channel = PG_GETARG_INT64(0);
	int64		after = PG_GETARG_INT64(1);
	int32		wait_ms = PG_GETARG_INT32(2);
	int64		epoch = PG_GETARG_INT64(3);
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *store;
	MemoryContext old;
	KyberDb    *db;
	uint64		current;
	TimestampTz deadline;
	Oid			role = GetUserId();

	require_shared();
	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) || !(rsinfo->allowedModes & SFRM_Materialize))
		elog(ERROR, "pgkyber: kyber.next must be called in FROM");
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "pgkyber: kyber.next must return records");
	old = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTupleDescCopy(tupdesc);
	store = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;
	MemoryContextSwitchTo(old);

	db = find_db(MyDatabaseId, false);
	SpinLockAcquire(&shared->mutex);
	current = db && db->pid != 0 ? db->epoch : 0;
	SpinLockRelease(&shared->mutex);
	if (current == 0 || (int64) current != epoch)
	{
		/* The worker restarted, or never ran: every subscription must be made again. */
		Datum		values[3];
		bool		nulls[3] = {false, false, false};
		char		body[64];

		snprintf(body, sizeof(body), "{\"epoch\":" UINT64_FORMAT "}", current);
		values[0] = Int64GetDatum(0);
		values[1] = Int64GetDatum(0);
		values[2] = CStringGetTextDatum(body);
		tuplestore_putvalues(store, tupdesc, values, nulls);
		return (Datum) 0;
	}

	deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), Max(wait_ms, 0));
	for (;;)
	{
		uint64		count;

		ConditionVariablePrepareToSleep(&db->cv);
		{
			Oid			types[3] = {INT8OID, INT8OID, OIDOID};
			Datum		values[3];
			Caller		caller = as_owner();
			uint64		i;

			values[0] = Int64GetDatum(channel);
			values[1] = Int64GetDatum(after);
			values[2] = ObjectIdGetDatum(role);
			if (SPI_connect() != SPI_OK_CONNECT)
				elog(ERROR, "pgkyber: SPI_connect failed");
			/*
			 * Only reads: the worker deletes what the client acknowledged, so a waiting listener
			 * holds no transaction id and no row lock (either would hold up slot creation, vacuum,
			 * or a new listener for the same channel).
			 */
			touch_channel(channel, after);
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
				tuplestore_putvalues(store, tupdesc, row, rownulls);
			}
			SPI_finish();
			as_caller(caller);
		}
		if (count > 0 || GetCurrentTimestamp() >= deadline)
			break;
		{
			long		left = (long) ((deadline - GetCurrentTimestamp()) / 1000);

			if (left > 0)
				(void) ConditionVariableTimedSleep(&db->cv, Min(left, 1000), PG_WAIT_EXTENSION);
		}
		CHECK_FOR_INTERRUPTS();
	}
	ConditionVariableCancelSleep();
	return (Datum) 0;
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
	db = find_db(MyDatabaseId, false);
	SpinLockAcquire(&shared->mutex);
	appendStringInfo(&s, "{\"preloaded\":true,\"worker\":%d,\"epoch\":" UINT64_FORMAT "}", db ? (int) db->pid : 0, db ? db->epoch : 0);
	SpinLockRelease(&shared->mutex);
	PG_RETURN_TEXT_P(cstring_to_text(s.data));
}

/* ---------------------------------------------------------------------------------------------
 * The worker
 */

/* A result: its columns, and each row as JSON text, `["1","x",null]`. */
typedef struct LiveResult
{
	int			ncols;
	char	  **colnames;
	Oid		   *coltypes;
	int			nrows;
	char	  **rows;
} LiveResult;

typedef struct Sub
{
	int64		id;				/* the hash key */
	int64		channel;
	Oid			role;			/* the role it runs as */
	Oid			owner;			/* the role that subscribed, which reads its results */
	char	   *query;
	int			nparams;
	char	  **params;			/* NULL for a NULL */
	int			nsettings;
	char	  **settings;		/* name, value, name, value */
	MemoryContext cxt;
	MemoryContext result_cxt;
	LiveResult	   *result;			/* the last delivered; NULL before the first */
	bool		dirty;
	bool		dead;
	/* the snapshot of the last run */
	TransactionId xmin;
	TransactionId xmax;
	int			nxip;
	TransactionId *xip;
	List	   *txids;			/* commits that reached it since the last delivery (uint64 as text) */
} Sub;

typedef struct SubEntry
{
	int64		id;
	Sub		   *sub;
} SubEntry;

static KyberDb *my_db = NULL;
static MemoryContext worker_cxt = NULL;
static HTAB *subs = NULL;
static LogicalDecodingContext *dctx = NULL;
static XLogRecPtr confirmed = InvalidXLogRecPtr;

static Sub *
get_sub(int64 id)
{
	SubEntry   *e = hash_search(subs, &id, HASH_FIND, NULL);

	return e ? e->sub : NULL;
}

static void
drop_sub(int64 id)
{
	SubEntry   *e = hash_search(subs, &id, HASH_FIND, NULL);

	if (e == NULL)
		return;
	kyber_decoder_drop(dctx, id);
	MemoryContextDelete(e->sub->cxt);
	hash_search(subs, &id, HASH_REMOVE, NULL);
}

static bool
snapshot_shows(Sub *s, TransactionId xid)
{
	int			i;

	if (TransactionIdPrecedes(xid, s->xmin))
		return true;
	if (!TransactionIdPrecedes(xid, s->xmax))
		return false;
	for (i = 0; i < s->nxip; i++)
		if (s->xip[i] == xid)
			return false;
	return true;
}

/* A 32-bit xid as pg_current_xact_id() prints it. */
static char *
full_xid(TransactionId xid)
{
	FullTransactionId next = ReadNextFullTransactionId();
	uint64		epoch = EpochFromFullTransactionId(next);
	char		buf[32];

	if (xid > XidFromFullTransactionId(next) && epoch > 0)
		epoch--;
	snprintf(buf, sizeof(buf), UINT64_FORMAT, (epoch << 32) | xid);
	return pstrdup(buf);
}

/* A commit reached a subscription: dirty, unless its last run already showed it. */
static void
on_hit(int64 id, TransactionId xid)
{
	Sub		   *s = get_sub(id);
	MemoryContext old;

	if (s == NULL || s->dead)
		return;
	if (s->result != NULL && snapshot_shows(s, xid))
		return;
	s->dirty = true;
	old = MemoryContextSwitchTo(s->cxt);
	s->txids = lappend(s->txids, full_xid(xid));
	MemoryContextSwitchTo(old);
}

static void
worker_prepare_write(LogicalDecodingContext *ctx, XLogRecPtr lsn, TransactionId xid, bool last_write)
{
	resetStringInfo(ctx->out);
}

/* The plugin's lines, read in the same process: `H <xid> <lsn> <sub>,<sub>`. */
static void
worker_write(LogicalDecodingContext *ctx, XLogRecPtr lsn, TransactionId xid, bool last_write)
{
	char	   *line = ctx->out->data;
	char	   *p;
	TransactionId hit;

	if (line[0] != 'H')
		return;
	hit = (TransactionId) strtoul(line + 2, &p, 10);
	p = strchr(p + 1, ' ');		/* past the lsn */
	while (p && *p)
	{
		int64		id;

		while (*p == ' ' || *p == ',')
			p++;
		if (!*p)
			break;
		id = strtoll(p, &p, 10);
		on_hit(id, hit);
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
	init = CreateInitDecodingContext("pgkyber", NIL, false, InvalidXLogRecPtr,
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
}

/* Decodes the WAL flushed so far: each commit reaches the subscriptions it touches. */
static void
decode_available(void)
{
	XLogRecPtr	end = flush_ptr();

	while (dctx->reader->EndRecPtr < end)
	{
		char	   *errm = NULL;
		XLogRecord *record = XLogReadRecord(dctx->reader, &errm);

		if (errm)
			elog(ERROR, "pgkyber: could not read the WAL: %s", errm);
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

/* The requests clients committed: new subscriptions run at once, dropped ones go. */
static void
read_requests(void)
{
	uint64		i;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	SPI_execute("delete from kyber.requests returning id, channel, role, query, params, settings, op, owner", false, 0);
	for (i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;
		bool		isnull;
		int64		id = DatumGetInt64(SPI_getbinval(tup, desc, 1, &isnull));
		char	   *op = SPI_getvalue(tup, desc, 7);
		Oid			role = DatumGetObjectId(SPI_getbinval(tup, desc, 3, &isnull));
		Oid			owner = DatumGetObjectId(SPI_getbinval(tup, desc, 8, &isnull));

		if (strcmp(op, "drop") == 0)
		{
			Sub		   *s = get_sub(id);

			if (s && s->owner == owner)
				drop_sub(id);
			continue;
		}
		{
			MemoryContext cxt = AllocSetContextCreate(worker_cxt, "pgkyber subscription", ALLOCSET_SMALL_SIZES);
			Sub		   *s = MemoryContextAllocZero(cxt, sizeof(Sub));
			SubEntry   *e;
			Datum		d;

			s->id = id;
			s->cxt = cxt;
			s->result_cxt = AllocSetContextCreate(cxt, "pgkyber result", ALLOCSET_DEFAULT_SIZES);
			s->channel = DatumGetInt64(SPI_getbinval(tup, desc, 2, &isnull));
			s->role = role;
			s->owner = owner;
			s->query = MemoryContextStrdup(cxt, SPI_getvalue(tup, desc, 4));
			d = SPI_getbinval(tup, desc, 5, &isnull);
			s->params = text_array(d, isnull, &s->nparams, cxt);
			d = SPI_getbinval(tup, desc, 6, &isnull);
			s->settings = text_array(d, isnull, &s->nsettings, cxt);
			s->dirty = true;
			e = hash_search(subs, &id, HASH_ENTER, NULL);
			e->sub = s;
		}
	}
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
}

/* Drops the subscriptions of clients that stopped calling kyber.next(), and their outbox. */
static void
expire_channels(void)
{
	TimestampTz cutoff = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), -LEASE_SECONDS * 1000);
	List	   *gone = NIL;
	HASH_SEQ_STATUS seq;
	SubEntry   *e;
	List	   *dead = NIL;
	ListCell   *lc;
	int			i;

	SpinLockAcquire(&shared->mutex);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &shared->channels[i];

		if (c->dboid == MyDatabaseId && c->seen < cutoff)
		{
			gone = lappend(gone, (void *) (intptr_t) c->channel);
			c->dboid = InvalidOid;
		}
	}
	SpinLockRelease(&shared->mutex);
	/* A subscription whose channel holds no lease at all (lost to a full table) goes too. */
	hash_seq_init(&seq, subs);
	while ((e = hash_seq_search(&seq)) != NULL)
	{
		bool		leased = false;

		SpinLockAcquire(&shared->mutex);
		for (i = 0; i < KYBER_MAX_CHANNELS && !leased; i++)
			leased = shared->channels[i].dboid == MyDatabaseId && shared->channels[i].channel == e->sub->channel;
		SpinLockRelease(&shared->mutex);
		if (!leased)
			dead = lappend(dead, e->sub);
	}
	/* What clients acknowledged since the last pass. */
	{
		List	   *acks = NIL;

		SpinLockAcquire(&shared->mutex);
		for (i = 0; i < KYBER_MAX_CHANNELS; i++)
		{
			KyberChannel *c = &shared->channels[i];

			if (c->dboid == MyDatabaseId && c->acked > c->cleared)
			{
				int64	   *pair = palloc(sizeof(int64) * 2);

				pair[0] = c->channel;
				pair[1] = c->acked;
				acks = lappend(acks, pair);
				c->cleared = c->acked;
			}
		}
		SpinLockRelease(&shared->mutex);
		if (acks == NIL && dead == NIL)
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
	}
	foreach(lc, dead)
	{
		Sub		   *s = lfirst(lc);
		Oid			types[1] = {INT8OID};
		Datum		values[1] = {Int64GetDatum(s->channel)};

		SPI_execute_with_args("delete from kyber.outbox where ctid in (select ctid from kyber.outbox where channel = $1 for update skip locked)", 1, types, values, NULL, false, 0);
	}
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	foreach(lc, dead)
		drop_sub(((Sub *) lfirst(lc))->id);
	(void) gone;
}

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

static void
row_json(StringInfo s, HeapTuple tup, TupleDesc desc)
{
	int			c;

	appendStringInfoChar(s, '[');
	for (c = 1; c <= desc->natts; c++)
	{
		char	   *v = SPI_getvalue(tup, desc, c);

		if (c > 1)
			appendStringInfoChar(s, ',');
		if (v == NULL)
			appendStringInfoString(s, "null");
		else
			escape_json(s, v);
	}
	appendStringInfoChar(s, ']');
}

/*
 * Runs one subscription inside the batch's transaction, as its role, with its settings; the
 * observer captures what it read. Returns the result, or NULL with *error set.
 */
static LiveResult *
run_one(Sub *s, MemoryContext batch, StringInfo readset, ErrorData **error)
{
	MemoryContext old = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	LiveResult	   *result = NULL;

	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(old);
	PG_TRY();
	{
		Oid			save_user;
		int			save_sec;
		VarParams	vp = {NULL, 0};
		SPIPrepareOptions opts;
		SPIPlanPtr	plan;
		int			i;
		StringInfoData json;

		GetUserIdAndSecContext(&save_user, &save_sec);
		SetUserIdAndSecContext(s->role, save_sec | SECURITY_LOCAL_USERID_CHANGE);
		for (i = 0; i + 1 < s->nsettings; i += 2)
			if (s->settings[i] && s->settings[i + 1])
				(void) set_config_option(s->settings[i], s->settings[i + 1], PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, ERROR, false);

		memset(&opts, 0, sizeof(opts));
		opts.parserSetup = varparams_setup;
		opts.parserSetupArg = &vp;
		opts.parseMode = RAW_PARSE_DEFAULT;
		kyber_capture_begin();
		plan = SPI_prepare_extended(s->query, &opts);
		if (plan == NULL)
			elog(ERROR, "pgkyber: could not prepare the query: %s", SPI_result_code_string(SPI_result));
		/* The parameters' types are the ones the parse inferred, as the extended protocol infers them. */
		if (vp.n != s->nparams)
			ereport(ERROR, (errmsg("the query takes %d parameters, and %d were given", vp.n, s->nparams)));
		{
			ParamListInfo params = makeParamList(Max(vp.n, 1));
			SPIExecuteOptions eo;

			params->numParams = vp.n;
			for (i = 0; i < vp.n; i++)
			{
				Oid			type = vp.types[i];
				Oid			input,
							ioparam;

				if (type == UNKNOWNOID || !OidIsValid(type))
					ereport(ERROR, (errmsg("could not determine the type of parameter $%d", i + 1)));
				params->params[i].ptype = type;
				params->params[i].pflags = PARAM_FLAG_CONST;
				params->params[i].isnull = s->params[i] == NULL;
				params->params[i].value = (Datum) 0;
				if (s->params[i])
				{
					getTypeInputInfo(type, &input, &ioparam);
					params->params[i].value = OidInputFunctionCall(input, s->params[i], ioparam, -1);
				}
			}
			memset(&eo, 0, sizeof(eo));
			eo.params = params;
			eo.read_only = true;
			if (SPI_execute_plan_extended(plan, &eo) != SPI_OK_SELECT)
				ereport(ERROR, (errmsg("a live query is one SELECT")));
		}
		{
			bool		refused = kyber_capture_refused();
			StringInfoData capture;

			initStringInfo(&capture);
			initStringInfo(&json);
			kyber_capture_end(&capture, &json);
			kyber_capture_reset();
			if (refused)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("%s", json.data)));
			appendBinaryStringInfo(readset, capture.data, capture.len);
		}
		MemoryContextSwitchTo(batch);
		result = palloc0(sizeof(LiveResult));
		result->ncols = SPI_tuptable->tupdesc->natts;
		result->colnames = palloc(sizeof(char *) * Max(result->ncols, 1));
		result->coltypes = palloc(sizeof(Oid) * Max(result->ncols, 1));
		for (i = 0; i < result->ncols; i++)
		{
			result->colnames[i] = pstrdup(SPI_fname(SPI_tuptable->tupdesc, i + 1));
			result->coltypes[i] = SPI_gettypeid(SPI_tuptable->tupdesc, i + 1);
		}
		result->nrows = (int) SPI_processed;
		result->rows = palloc(sizeof(char *) * Max(result->nrows, 1));
		for (i = 0; i < result->nrows; i++)
		{
			StringInfoData row;

			initStringInfo(&row);
			row_json(&row, SPI_tuptable->vals[i], SPI_tuptable->tupdesc);
			result->rows[i] = row.data;
		}
		MemoryContextSwitchTo(old);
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
 * The edits that turn one list of rows into another, rows matched by their content: removals from
 * the end, so each index is still the old one; then each new position in order, a row moved there
 * or added. A quadratic pass, plain and enough for the results a live query keeps.
 */
static void
edits_json(StringInfo s, LiveResult *before, LiveResult *after)
{
	bool	   *used = palloc0(sizeof(bool) * Max(after->nrows, 1));
	char	  **cur = palloc(sizeof(char *) * (before->nrows + after->nrows + 1));
	int			ncur = 0;
	bool		first = true;
	int			i;

	appendStringInfoChar(s, '[');
	for (i = before->nrows - 1; i >= 0; i--)
	{
		bool		kept = false;
		int			j;

		for (j = 0; j < after->nrows && !kept; j++)
			if (!used[j] && strcmp(before->rows[i], after->rows[j]) == 0)
				used[j] = kept = true;
		if (kept)
			cur[ncur++] = before->rows[i];
		else
		{
			appendStringInfo(s, "%s[\"r\",%d]", first ? "" : ",", i);
			first = false;
		}
	}
	for (i = 0; i < ncur / 2; i++)
	{
		char	   *t = cur[i];

		cur[i] = cur[ncur - 1 - i];
		cur[ncur - 1 - i] = t;
	}
	for (i = 0; i < after->nrows; i++)
	{
		int			k;
		int			j = -1;

		if (i < ncur && strcmp(cur[i], after->rows[i]) == 0)
			continue;
		for (k = i + 1; k < ncur && j < 0; k++)
			if (strcmp(cur[k], after->rows[i]) == 0)
				j = k;
		if (j >= 0)
		{
			char	   *moved = cur[j];

			memmove(&cur[i + 1], &cur[i], sizeof(char *) * (j - i));
			cur[i] = moved;
			appendStringInfo(s, "%s[\"m\",%d,%d]", first ? "" : ",", j, i);
		}
		else
		{
			memmove(&cur[i + 1], &cur[i], sizeof(char *) * (ncur - i));
			cur[i] = after->rows[i];
			ncur++;
			appendStringInfo(s, "%s[\"a\",%d,%s]", first ? "" : ",", i, after->rows[i]);
		}
		first = false;
	}
	appendStringInfoChar(s, ']');
}

static bool
same_columns(LiveResult *a, LiveResult *b)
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
		appendStringInfo(s, "%s\"%s\"", first ? "" : ",", (char *) lfirst(lc));
		first = false;
	}
	appendStringInfoChar(s, ']');
}

static void
outbox(Sub *s, const char *body)
{
	Oid			types[5] = {INT8OID, INT8OID, INT8OID, OIDOID, TEXTOID};
	Datum		values[5];

	values[0] = Int64GetDatum(s->channel);
	values[1] = Int64GetDatum((int64) pg_atomic_fetch_add_u64(&shared->next_id, 1));
	values[2] = Int64GetDatum(s->id);
	values[3] = ObjectIdGetDatum(s->owner);
	values[4] = CStringGetTextDatum(body);
	if (SPI_execute_with_args("insert into kyber.outbox (channel, seq, sub, owner, body) values ($1, $2, $3, $4, $5)", 5, types, values, NULL, false, 0) != SPI_OK_INSERT)
		elog(ERROR, "pgkyber: could not write to the outbox");
}

/*
 * Reruns every dirty subscription in one REPEATABLE READ transaction, registers what each read,
 * and writes each changed result's edits to the outbox.
 */
static void
run_batch(void)
{
	HASH_SEQ_STATUS seq;
	SubEntry   *e;
	List	   *dirty = NIL;
	ListCell   *lc;
	MemoryContext batch;
	Snapshot	snap;
	bool		wrote = false;

	hash_seq_init(&seq, subs);
	while ((e = hash_seq_search(&seq)) != NULL)
		if (e->sub->dirty && !e->sub->dead)
			dirty = lappend(dirty, e->sub);
	if (dirty == NIL)
		return;

	batch = AllocSetContextCreate(worker_cxt, "pgkyber batch", ALLOCSET_DEFAULT_SIZES);
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	SPI_connect();
	snap = GetTransactionSnapshot();
	PushActiveSnapshot(snap);
	foreach(lc, dirty)
	{
		Sub		   *s = lfirst(lc);
		StringInfoData readset;
		ErrorData  *error = NULL;
		LiveResult	   *result;
		StringInfoData body;
		MemoryContext old;
		List	   *txids;

		initStringInfo(&readset);
		s->dirty = false;
		txids = s->txids;
		s->txids = NIL;
		result = run_one(s, batch, &readset, &error);
		initStringInfo(&body);
		if (result == NULL)
		{
			appendStringInfoString(&body, "{\"error\":");
			escape_json(&body, error && error->message ? error->message : "the query failed");
			appendStringInfoString(&body, ",\"code\":");
			escape_json(&body, error ? unpack_sql_state(error->sqlerrcode) : "XX000");
			appendStringInfoChar(&body, '}');
			outbox(s, body.data);
			wrote = true;
			s->dead = true;
			continue;
		}
		/* The snapshot it ran in, then what it read: commits that snapshot does not show reach it. */
		s->xmin = snap->xmin;
		s->xmax = snap->xmax;
		s->nxip = snap->xcnt;
		old = MemoryContextSwitchTo(s->cxt);
		if (s->xip)
			pfree(s->xip);
		s->xip = palloc(sizeof(TransactionId) * Max(snap->xcnt, 1));
		memcpy(s->xip, snap->xip, sizeof(TransactionId) * snap->xcnt);
		MemoryContextSwitchTo(old);
		kyber_decoder_set(dctx, s->id, readset.data, readset.len);

		if (s->result == NULL || !same_columns(s->result, result))
		{
			int			i;

			appendStringInfoString(&body, "{\"cols\":[");
			for (i = 0; i < result->ncols; i++)
			{
				appendStringInfoString(&body, i ? ",[" : "[");
				escape_json(&body, result->colnames[i]);
				appendStringInfo(&body, ",%u]", result->coltypes[i]);
			}
			appendStringInfoString(&body, "],\"rows\":[");
			for (i = 0; i < result->nrows; i++)
				appendStringInfo(&body, "%s%s", i ? "," : "", result->rows[i]);
			appendStringInfoString(&body, "],");
		}
		else
		{
			StringInfoData edits;

			initStringInfo(&edits);
			edits_json(&edits, s->result, result);
			if (strcmp(edits.data, "[]") == 0)
			{
				/* Nothing changed: the commits stay to be named with the next change. */
				s->txids = list_concat(txids, s->txids);
				continue;
			}
			appendStringInfo(&body, "{\"edits\":%s,", edits.data);
		}
		txids_json(&body, txids);
		appendStringInfoChar(&body, '}');
		outbox(s, body.data);
		wrote = true;

		/* Keep the new result in the subscription's own memory. */
		{
			MemoryContext keep = AllocSetContextCreate(s->cxt, "pgkyber result", ALLOCSET_DEFAULT_SIZES);
			LiveResult	   *copy;
			int			i;

			old = MemoryContextSwitchTo(keep);
			copy = palloc0(sizeof(LiveResult));
			copy->ncols = result->ncols;
			copy->colnames = palloc(sizeof(char *) * Max(result->ncols, 1));
			copy->coltypes = palloc(sizeof(Oid) * Max(result->ncols, 1));
			for (i = 0; i < result->ncols; i++)
			{
				copy->colnames[i] = pstrdup(result->colnames[i]);
				copy->coltypes[i] = result->coltypes[i];
			}
			copy->nrows = result->nrows;
			copy->rows = palloc(sizeof(char *) * Max(result->nrows, 1));
			for (i = 0; i < result->nrows; i++)
				copy->rows[i] = pstrdup(result->rows[i]);
			MemoryContextSwitchTo(old);
			MemoryContextDelete(s->result_cxt);
			s->result_cxt = keep;
			s->result = copy;
		}
	}
	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();
	MemoryContextDelete(batch);
	if (wrote)
		ConditionVariableBroadcast(&my_db->cv);

	/* The ones that failed are gone. */
	{
		List	   *dead = NIL;

		hash_seq_init(&seq, subs);
		while ((e = hash_seq_search(&seq)) != NULL)
			if (e->sub->dead)
				dead = lappend(dead, e->sub);
		foreach(lc, dead)
			drop_sub(((Sub *) lfirst(lc))->id);
	}
}

static void
worker_exit(int code, Datum arg)
{
	KyberDb    *db = (KyberDb *) DatumGetPointer(arg);

	SpinLockAcquire(&shared->mutex);
	db->pid = 0;
	db->latch = NULL;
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

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();
	BackgroundWorkerInitializeConnectionByOid(dboid, InvalidOid, 0);
	my_db = find_db(dboid, false);
	if (my_db == NULL)
		elog(ERROR, "pgkyber: no slot for this database's worker");
	before_shmem_exit(worker_exit, PointerGetDatum(my_db));

	/* Every rerun reads as the client would: ISO dates, the one interval style. */
	SetConfigOption("DateStyle", "ISO", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("IntervalStyle", "postgres", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("default_transaction_isolation", "repeatable read", PGC_USERSET, PGC_S_SESSION);
	SetConfigOption("application_name", "pgkyber worker", PGC_USERSET, PGC_S_SESSION);

	worker_cxt = AllocSetContextCreate(TopMemoryContext, "pgkyber worker", ALLOCSET_DEFAULT_SIZES);
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(SubEntry);
	ctl.hcxt = worker_cxt;
	subs = hash_create("pgkyber worker subscriptions", 256, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	start_decoding();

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
	my_db->epoch++;
	my_db->requests = true;
	SpinLockRelease(&shared->mutex);

	for (;;)
	{
		bool		requests;

		CHECK_FOR_INTERRUPTS();
		decode_available();
		SpinLockAcquire(&shared->mutex);
		requests = my_db->requests;
		my_db->requests = false;
		SpinLockRelease(&shared->mutex);
		if (requests)
			read_requests();
		run_batch();
		if (TimestampDifferenceExceeds(last_expire, GetCurrentTimestamp(), 1000))
		{
			expire_channels();
			last_expire = GetCurrentTimestamp();
		}
		pgstat_report_stat(false);
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, IDLE_WAIT_MS, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}
