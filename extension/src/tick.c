/*
 * Loss windows: a table that declares one commits without waiting for its WAL flush, and kyber's
 * flusher flushes once per window, so a crash takes back at most one window of its commits.
 *
 *   kyber.loss_window(regclass, interval) -> interval    declares a table's window; null or 0 ends it
 *   kyber.loss_window(regclass) -> interval              the window declared, 0 for none (SQL)
 *
 * The executor and utility hooks here learn what each transaction writes. One that wrote only
 * tables with a window, and no catalog, commits with synchronous_commit off, set at its
 * pre-commit; one that wrote anything else waits for its flush as before. Its commit then names a
 * deadline, its commit time plus the shortest window it wrote, and the flusher, a background
 * worker started by the first such commit, flushes the WAL when the earliest deadline comes. Live
 * queries read only flushed WAL, and the worker flushes after each batch's snapshot (worker.c), so
 * a state they show is one a crash keeps.
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/table.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/catalog.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_index.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_largeobject.h"
#include "catalog/pg_largeobject_metadata.h"
#include "catalog/pg_type.h"
#include "commands/event_trigger.h"
#include "commands/extension.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "parser/parsetree.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/sinval.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#if PG_VERSION_NUM >= 150000
#include "utils/pgstat_internal.h"
#endif
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "kyber.h"

/* The longest window a table may declare. The WAL writer flushes on its own within three times wal_writer_delay, so a longer one would never be reached. */
#define MAX_WINDOW_US (USECS_PER_SEC * 60)

#define NO_DEADLINE PG_UINT64_MAX

/* How long a flusher the postmaster was asked for may take to start before another is asked for. */
#define FLUSHER_START_US (USECS_PER_SEC * 10)

typedef enum FlusherState
{
	FLUSHER_IDLE,
	FLUSHER_STARTING,
	FLUSHER_RUNNING,
} FlusherState;

typedef struct KyberTicks
{
	pg_atomic_uint64 deadline;	/* the earliest time a commit is to be flushed by, a TimestampTz; NO_DEADLINE for none */
	pg_atomic_uint64 commits;	/* commits that did not wait for their flush, for a window */
	pg_atomic_uint64 flushes;	/* the flusher's flushes */
	pg_atomic_uint32 state;		/* a FlusherState */
	pg_atomic_uint64 starting_since;	/* when a flusher was last asked for */
	Latch	   *latch;			/* the flusher's, while it runs */
	pid_t		pid;			/* the flusher's, for kyber.server() */
} KyberTicks;

static KyberTicks *ticks = NULL;

/*
 * This transaction's writes: the shortest window among the tables it wrote, in microseconds, 0 for
 * none; whether it wrote anything that waits for its flush; whether it set synchronous_commit itself.
 */
static int64 xact_window = 0;
static bool xact_ordinary = false;
static bool xact_sets_sync = false;

/*
 * Each table's window as this backend last read it, by relid: above 0 a window, 0 a table that
 * waits for its flush, and NEEDS_NO_FLUSH one whose writes reach no WAL (temporary or unlogged). A
 * relation cache invalidation of the table drops its entry, and one of every relation, or of
 * kyber.loss_windows, all of them. Bounded by the tables of the database.
 */
typedef struct WindowEntry
{
	Oid			relid;
	int64		window;
	bool		coalesced;		/* its writes are held and written once per window (coalesce.c) */
} WindowEntry;

#define NEEDS_NO_FLUSH (-1)

static HTAB *window_cache = NULL;
static bool window_cache_stale = false;
static uint64 window_cache_generation = 0;
static Oid	loss_windows_relid = InvalidOid;

static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static ProcessUtility_hook_type prev_process_utility = NULL;
#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request = NULL;
#endif
static shmem_startup_hook_type prev_shmem_startup = NULL;

PGDLLEXPORT void kyber_flusher_main(Datum arg);

/* Sees every relation message this process takes in, any session's: each can change what a table's entry says, by its window, its persistence or its OID's reuse. */
static void
window_relcache_callback(Datum arg, Oid relid)
{
	window_cache_generation++;
	if (window_cache == NULL)
		return;
	if (!OidIsValid(relid) || relid == loss_windows_relid)
		window_cache_stale = true;
	else
		(void) hash_search(window_cache, &relid, HASH_REMOVE, NULL);
}

/* The window kyber.loss_windows holds for a table, as a WindowEntry's value, and whether the table is coalesced. */
static int64
read_window(Oid relid, bool *coalesced)
{
	char		persistence = get_rel_persistence(relid);
	Oid			ns;
	Relation	rel;
	ScanKeyData key;
	SysScanDesc scan;
	HeapTuple	tuple;
	int64		window = 0;
	TupleDesc	desc;

	*coalesced = false;
	if (persistence == RELPERSISTENCE_TEMP || persistence == RELPERSISTENCE_UNLOGGED)
		return NEEDS_NO_FLUSH;
	ns = get_namespace_oid("kyber", true);
	if (!OidIsValid(ns))
		return 0;
	loss_windows_relid = get_relname_relid("loss_windows", ns);
	if (!OidIsValid(loss_windows_relid))
		return 0;
	rel = table_open(loss_windows_relid, AccessShareLock);
	desc = RelationGetDescr(rel);
	/* Read only as the install script made it: a table, its window, and whether it is coalesced. */
	if (desc->natts != 3 || TupleDescAttr(desc, 0)->atttypid != REGCLASSOID || TupleDescAttr(desc, 1)->atttypid != INTERVALOID ||
		TupleDescAttr(desc, 2)->atttypid != BOOLOID)
	{
		table_close(rel, AccessShareLock);
		return 0;
	}
	/* By its primary key, which reading the index list sets. */
	list_free(RelationGetIndexList(rel));
	ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
	scan = systable_beginscan(rel, rel->rd_pkindex, OidIsValid(rel->rd_pkindex), NULL, 1, &key);
	tuple = systable_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		value = heap_getattr(tuple, 2, desc, &isnull);

		if (!isnull)
			window = DatumGetIntervalP(value)->time;
		value = heap_getattr(tuple, 3, desc, &isnull);
		*coalesced = !isnull && DatumGetBool(value);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	if (window <= 0)
	{
		window = 0;
		*coalesced = false;
	}
	return window;
}

static int64
table_window(Oid relid, bool *coalesced)
{
	WindowEntry *e;
	int64		window;
	uint64		generation;

	if (window_cache_stale && window_cache != NULL)
	{
		hash_destroy(window_cache);
		window_cache = NULL;
	}
	window_cache_stale = false;
	if (window_cache == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(WindowEntry);
		ctl.hcxt = TopMemoryContext;
		window_cache = hash_create("kyber loss windows", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	e = hash_search(window_cache, &relid, HASH_FIND, NULL);
	if (e)
	{
		*coalesced = e->coalesced;
		return e->window;
	}
	/* Entered only once read, so that an error leaves no entry, and only if no message came in while it was read. */
	generation = window_cache_generation;
	window = read_window(relid, coalesced);
	if (generation == window_cache_generation && !window_cache_stale)
	{
		e = hash_search(window_cache, &relid, HASH_ENTER, NULL);
		e->window = window;
		e->coalesced = *coalesced;
	}
	return window;
}

/* A coalesced table's window, or 0 for a table that is not coalesced. Preloaded backends only. */
int64
kyber_table_coalesced(Oid relid)
{
	bool		coalesced;
	int64		window = table_window(relid, &coalesced);

	return coalesced ? window : 0;
}

/* This transaction waits for its flush whatever it wrote: the sweeper's apply of coalesced writes, whose window has already passed. */
void
kyber_tick_wait_for_flush(void)
{
	xact_ordinary = true;
}

/* Whether any table of this database is coalesced, read in a transaction: its sweeper stays for them. */
bool
kyber_any_coalesced(void)
{
	Oid			ns = get_namespace_oid("kyber", true);
	Oid			relid = OidIsValid(ns) ? get_relname_relid("loss_windows", ns) : InvalidOid;
	Relation	rel;
	SysScanDesc scan;
	HeapTuple	tuple;
	bool		any = false;

	if (!OidIsValid(relid))
		return false;
	rel = table_open(relid, AccessShareLock);
	if (RelationGetDescr(rel)->natts == 3 && TupleDescAttr(RelationGetDescr(rel), 2)->atttypid == BOOLOID)
	{
		scan = systable_beginscan(rel, InvalidOid, false, GetActiveSnapshot(), 0, NULL);
		while (!any && HeapTupleIsValid(tuple = systable_getnext(scan)))
		{
			bool		isnull;
			Datum		value = heap_getattr(tuple, 3, RelationGetDescr(rel), &isnull);

			any = !isnull && DatumGetBool(value);
		}
		systable_endscan(scan);
	}
	table_close(rel, AccessShareLock);
	return any;
}

static void
note_relation(Oid relid)
{
	bool		coalesced;
	int64		window = OidIsValid(relid) ? table_window(relid, &coalesced) : 0;

	if (window == NEEDS_NO_FLUSH)
		return;
	if (window == 0)
		xact_ordinary = true;
	else if (xact_window == 0 || window < xact_window)
		xact_window = window;
}

/* Every table a plan writes is among its result relations, those of a data-modifying WITH included. Its locks are held by now, so each table's window is as its last change committed. */
static void
window_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	PlannedStmt *stmt = queryDesc->plannedstmt;
#if PG_VERSION_NUM < 190000
	ListCell   *lc;
#endif

	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
	if ((eflags & EXEC_FLAG_EXPLAIN_ONLY) || IsParallelWorker() || xact_ordinary)
		return;
	/* A SELECT that writes nothing locks rows at most, which a crash takes back with its transaction. */
	if (stmt->commandType == CMD_SELECT && !stmt->hasModifyingCTE)
		return;
#if PG_VERSION_NUM >= 190000
	{
		int			rti = -1;

		if (bms_is_empty(stmt->resultRelationRelids))
			xact_ordinary = true;
		while ((rti = bms_next_member(stmt->resultRelationRelids, rti)) >= 0)
			note_relation(rt_fetch(rti, stmt->rtable)->relid);
	}
#else
	if (stmt->resultRelations == NIL)
		xact_ordinary = true;
	foreach(lc, stmt->resultRelations)
		note_relation(rt_fetch(lfirst_int(lc), stmt->rtable)->relid);
#endif
}

/*
 * What a utility statement wrote, once it has run: those listed write nothing, or write through
 * the executor; COPY FROM writes its table, locked by now; anything else, a catalog or a table's
 * storage, waits for its flush.
 */
static void
note_utility(Node *parsetree)
{
	switch (nodeTag(parsetree))
	{
		case T_VariableSetStmt:
			{
				VariableSetStmt *set = (VariableSetStmt *) parsetree;

				if (set->kind == VAR_RESET_ALL || (set->name && pg_strcasecmp(set->name, "synchronous_commit") == 0))
					xact_sets_sync = true;
			}
			return;
		case T_TransactionStmt:
		case T_VariableShowStmt:
		case T_PrepareStmt:
		case T_ExecuteStmt:
		case T_DeallocateStmt:
		case T_DeclareCursorStmt:
		case T_FetchStmt:
		case T_ClosePortalStmt:
		case T_ExplainStmt:
		case T_NotifyStmt:
		case T_ListenStmt:
		case T_UnlistenStmt:
		case T_LockStmt:
		case T_CallStmt:
		case T_DoStmt:
			return;
		case T_CopyStmt:
			{
				CopyStmt   *copy = (CopyStmt *) parsetree;

				if (!copy->is_from)
					return;
				if (copy->relation)
				{
					note_relation(RangeVarGetRelid(copy->relation, NoLock, true));
					return;
				}
			}
			break;
		default:
			break;
	}
	xact_ordinary = true;
}

static void
window_process_utility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *parsetree = pstmt->utilityStmt;

	if (prev_process_utility)
		prev_process_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	if (!IsParallelWorker())
		note_utility(parsetree);
}

/*
 * Whether this transaction wrote a row of a table of this database, by the statistics' counts for
 * its own levels, kept in the entry not yet reported, which a relation cache entry may outlive.
 * Without track_counts there are no counts, and a write is taken.
 */
static bool
xact_wrote(Oid relid)
{
	PgStat_TableStatus *status;
	PgStat_TableXactStatus *trans;

	if (!pgstat_track_counts)
		return true;
#if PG_VERSION_NUM >= 150000
	{
		PgStat_EntryRef *ref = pgstat_fetch_pending_entry(PGSTAT_KIND_RELATION, MyDatabaseId, relid);

		status = ref ? (PgStat_TableStatus *) ref->pending : NULL;
	}
#else
	status = find_tabstat_entry(relid);
#endif
	for (trans = status ? status->trans : NULL; trans != NULL; trans = trans->upper)
		if (trans->tuples_inserted > 0 || trans->tuples_updated > 0 || trans->tuples_deleted > 0)
			return true;
	return false;
}

/*
 * Whether this transaction changed a catalog the hooks did not see, through a function that writes
 * it directly: every catalog with a cache queues an invalidation, and the two of large objects,
 * which have none, are counted by the statistics.
 */
static bool
wrote_catalog(void)
{
	SharedInvalidationMessage *msgs;
	bool		init_file;

	return xactGetCommittedInvalidationMessages(&msgs, &init_file) > 0 ||
		xact_wrote(LargeObjectRelationId) || xact_wrote(LargeObjectMetadataRelationId);
}

/*
 * Whether a flusher runs. If none runs or is on its way, asks the postmaster for one, which starts
 * within milliseconds; until then, commits wait for their flush. Called where an error is allowed.
 */
static bool
flusher_running(void)
{
	static TimestampTz refused_logged = 0;
	uint32		state = pg_atomic_read_u32(&ticks->state);
	BackgroundWorker w;

	if (state == FLUSHER_RUNNING)
		return true;
	if (state == FLUSHER_STARTING)
	{
		/* One the postmaster could not fork is asked for again. */
		if (GetCurrentTimestamp() - (TimestampTz) pg_atomic_read_u64(&ticks->starting_since) < FLUSHER_START_US)
			return false;
		if (!pg_atomic_compare_exchange_u32(&ticks->state, &state, FLUSHER_IDLE))
			return state == FLUSHER_RUNNING;
		state = FLUSHER_IDLE;
	}
	pg_atomic_write_u64(&ticks->starting_since, (uint64) GetCurrentTimestamp());
	if (!pg_atomic_compare_exchange_u32(&ticks->state, &state, FLUSHER_STARTING))
		return state == FLUSHER_RUNNING;
	memset(&w, 0, sizeof(w));
	snprintf(w.bgw_name, BGW_MAXLEN, "kyber flusher");
	snprintf(w.bgw_type, BGW_MAXLEN, "kyber flusher");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS;
	/* A standby commits nothing, and once promoted, it does. */
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	/* An error ends it, and the postmaster starts it again, which then flushes by any deadline still set. */
	w.bgw_restart_time = 1;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "kyber");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "kyber_flusher_main");
	if (!RegisterDynamicBackgroundWorker(&w, NULL))
	{
		pg_atomic_write_u32(&ticks->state, FLUSHER_IDLE);
		/* Once a minute per backend at most: every commit to such a table comes here while there is no room. */
		if (TimestampDifferenceExceeds(refused_logged, GetCurrentTimestamp(), 60 * 1000))
		{
			refused_logged = GetCurrentTimestamp();
			ereport(LOG,
					(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
					 errmsg("could not start kyber's flusher: every worker max_worker_processes (%d) allows is in use", max_worker_processes),
					 errdetail("Commits to tables with a loss window wait for their flush until it starts."),
					 errhint("Raise max_worker_processes and restart: loss windows take one worker for the server.")));
		}
	}
	return false;
}

/*
 * Names the time this commit is to be flushed by, and wakes the flusher if that is the earliest
 * yet. The commit's record is in the WAL before this runs. The count's full barrier puts that
 * insertion before the read of the deadline, as the flusher's exchange puts its take before its
 * read of where the WAL ends, so a flush that follows a take this read saw covers the commit.
 */
static void
post_deadline(int64 window)
{
	uint64		deadline = (uint64) (GetCurrentTimestamp() + window);
	uint64		current;

	pg_atomic_fetch_add_u64(&ticks->commits, 1);
	current = pg_atomic_read_u64(&ticks->deadline);
	while (deadline < current)
		if (pg_atomic_compare_exchange_u64(&ticks->deadline, &current, deadline))
		{
			Latch	   *latch = ticks->latch;

			if (latch)
				SetLatch(latch);
			break;
		}
}

static void
reset_xact(void)
{
	xact_window = 0;
	xact_ordinary = false;
	xact_sets_sync = false;
}

/* Whether this transaction wrote a table with a loss window: if it commits without its flush, the flusher flushes it by the window's deadline. */
bool
kyber_tick_windowed(void)
{
	return xact_window > 0;
}

/*
 * Registered after the worker's commit callback, so that it runs first: the worker counts a commit
 * that did not wait for its flush by the setting this one leaves. The setting is local to the
 * transaction, so it holds through the commit and is undone with the transaction's others after it.
 */
static void
window_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
			if (xact_window <= 0)
				break;
			if (synchronous_commit == SYNCHRONOUS_COMMIT_OFF)
				(void) flusher_running();
			else if (!xact_ordinary && !xact_sets_sync && !wrote_catalog() && flusher_running())
				(void) set_config_option("synchronous_commit", "off", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
			break;
		case XACT_EVENT_COMMIT:
			if (xact_window > 0 && synchronous_commit == SYNCHRONOUS_COMMIT_OFF && TransactionIdIsValid(GetTopTransactionIdIfAny()))
				post_deadline(xact_window);
			reset_xact();
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
			reset_xact();
			break;
		default:
			break;
	}
}

#if PG_VERSION_NUM >= 150000
static void
window_shmem_request(void)
{
	if (prev_shmem_request)
		prev_shmem_request();
	RequestAddinShmemSpace(MAXALIGN(sizeof(KyberTicks)));
}
#endif

static void
window_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup)
		prev_shmem_startup();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	ticks = ShmemInitStruct("kyber loss windows", sizeof(KyberTicks), &found);
	if (!found)
	{
		pg_atomic_init_u64(&ticks->deadline, NO_DEADLINE);
		pg_atomic_init_u64(&ticks->commits, 0);
		pg_atomic_init_u64(&ticks->flushes, 0);
		pg_atomic_init_u32(&ticks->state, FLUSHER_IDLE);
		pg_atomic_init_u64(&ticks->starting_since, 0);
		ticks->latch = NULL;
		ticks->pid = 0;
	}
	LWLockRelease(AddinShmemInitLock);
}

/* Preloaded only: the hooks and the commit callback must be in every backend, and the flusher needs shared memory. */
void
kyber_tick_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
		return;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = window_ExecutorStart;
	prev_process_utility = ProcessUtility_hook;
	ProcessUtility_hook = window_process_utility;
	RegisterXactCallback(window_xact_callback, NULL);
	CacheRegisterRelcacheCallback(window_relcache_callback, (Datum) 0);
#if PG_VERSION_NUM >= 150000
	prev_shmem_request = shmem_request_hook;
	shmem_request_hook = window_shmem_request;
#else
	RequestAddinShmemSpace(MAXALIGN(sizeof(KyberTicks)));
#endif
	prev_shmem_startup = shmem_startup_hook;
	shmem_startup_hook = window_shmem_startup;
}

static void
flusher_exit(int code, Datum arg)
{
	ticks->latch = NULL;
	ticks->pid = 0;
	pg_atomic_write_u32(&ticks->state, FLUSHER_IDLE);
}

/*
 * Flushes the WAL by each deadline a commit names: waits for the earliest, takes it, and flushes
 * everything inserted so far. A commit that names one after the take is flushed by its own. It
 * holds no lock and no transaction between flushes, and a SIGTERM ends it at its next turn.
 */
void
kyber_flusher_main(Datum arg)
{
	uint32		expected = FLUSHER_STARTING;

	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();
	/* Asked for twice, or started again by the postmaster while another was asked for: one runs. */
	if (!pg_atomic_compare_exchange_u32(&ticks->state, &expected, FLUSHER_RUNNING))
	{
		expected = FLUSHER_IDLE;
		if (!pg_atomic_compare_exchange_u32(&ticks->state, &expected, FLUSHER_RUNNING))
			proc_exit(0);
	}
	before_shmem_exit(flusher_exit, (Datum) 0);
	ticks->pid = MyProcPid;
	ticks->latch = MyLatch;
	/* A commit that read no latch posted its deadline first, and the read below sees it. */
	pg_memory_barrier();
	for (;;)
	{
		uint64		deadline = pg_atomic_read_u64(&ticks->deadline);

		/* With no deadline, a wake each second all the same, for a commit that read the latch before it was set. */
		long		timeout = 1000;

		CHECK_FOR_INTERRUPTS();
		if (deadline != NO_DEADLINE)
		{
			TimestampTz now = GetCurrentTimestamp();

			if ((uint64) now >= deadline)
			{
				if (pg_atomic_compare_exchange_u64(&ticks->deadline, &deadline, NO_DEADLINE) && !RecoveryInProgress())
				{
					XLogFlush(kyber_insert_end());
					pg_atomic_fetch_add_u64(&ticks->flushes, 1);
					/* Live queries read only flushed WAL, so what was just flushed is theirs to read now. */
					kyber_worker_wake_all();
				}
				continue;
			}
			timeout = Min(timeout, (long) ((deadline - (uint64) now + 999) / 1000));
		}
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, timeout, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}

/* kyber.server()'s "loss_windows": what the flusher has done since the server started, and its pid while it runs. */
void
kyber_tick_json(StringInfo s)
{
	pid_t		pid;

	if (ticks == NULL)
		return;
	pid = ticks->pid;
	appendStringInfo(s, ",\"loss_windows\":{\"commits\":" UINT64_FORMAT ",\"flushes\":" UINT64_FORMAT ",\"flusher\":",
					 pg_atomic_read_u64(&ticks->commits), pg_atomic_read_u64(&ticks->flushes));
	if (pid != 0)
		appendStringInfo(s, "%d}", (int) pid);
	else
		appendStringInfoString(s, "null}");
}

/* Refuses a table that cannot take a window, or a role that may not set it. */
static void
check_table(Oid relid)
{
	HeapTuple	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	Form_pg_class form;
	const char *name;
	Oid			extension = get_extension_oid("kyber", true);

	if (!HeapTupleIsValid(tuple))
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("relation with OID %u does not exist", relid)));
	form = (Form_pg_class) GETSTRUCT(tuple);
	name = NameStr(form->relname);
	if (!has_privs_of_role(GetUserId(), form->relowner))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, name);
	if (IsCatalogRelationOid(relid))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is a system catalog, which takes no loss window", name)));
	if (OidIsValid(extension) && getExtensionOfObject(RelationRelationId, relid) == extension)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is kyber's own, which takes no loss window", name)));
	if (form->relkind == RELKIND_PARTITIONED_TABLE || form->relispartition)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" is partitioned or a partition, which takes no loss window", name)));
	if (form->relkind != RELKIND_RELATION)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE), errmsg("\"%s\" is not a table", name)));
	if (form->relpersistence == RELPERSISTENCE_UNLOGGED)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" is unlogged, so a crash takes back all of it", name),
				 errhint("A loss window is for a logged table: ALTER TABLE %s SET LOGGED first.", quote_identifier(name))));
	if (form->relpersistence == RELPERSISTENCE_TEMP)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is temporary, which takes no loss window", name)));
	ReleaseSysCache(tuple);
}

/*
 * Refuses a table that cannot be coalesced: its rows are kept by its primary key, which ON CONFLICT
 * takes as its arbiter, and a statement on it writes it alone.
 */
static void
check_coalescing(Oid relid)
{
	Relation	rel = table_open(relid, AccessShareLock);
	const char *name = RelationGetRelationName(rel);
	List	   *indexes = RelationGetIndexList(rel);
	ListCell   *lc;
	bool		deferrable = false;

	/* From the indexes themselves: before Postgres 18, rd_pkindex leaves a deferrable primary key out. */
	foreach(lc, indexes)
	{
		HeapTuple	index = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(lfirst_oid(lc)));
		Form_pg_index form;

		if (!HeapTupleIsValid(index))
			elog(ERROR, "cache lookup failed for index %u", lfirst_oid(lc));
		form = (Form_pg_index) GETSTRUCT(index);
		deferrable |= form->indisprimary && !form->indimmediate;
		ReleaseSysCache(index);
	}
	list_free(indexes);
	if (deferrable)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\"'s primary key is deferrable, which ON CONFLICT cannot take as its arbiter", name),
				 errdetail("Kyber writes a coalesced table's rows with INSERT … ON CONFLICT on its primary key.")));
	if (!OidIsValid(rel->rd_pkindex))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" has no primary key, which a coalesced table keeps its rows by", name),
				 errhint("Add one first: ALTER TABLE %s ADD PRIMARY KEY (…).", quote_identifier(name))));
	if (has_subclass(relid) || has_superclass(relid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" inherits or is inherited from, which a coalesced table may not", name),
				 errdetail("A statement on a table in an inheritance tree can write its other tables too.")));
	if (rel->rd_rules != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" has rules, which a coalesced table may not", name),
				 errdetail("Kyber writes a coalesced table's rows with INSERT … ON CONFLICT, which a table with rules does not take.")));
	table_close(rel, AccessShareLock);
}

/*
 * Runs one statement on one of kyber's tables as that table's owner, the only role that may write it,
 * under a fixed search_path (sweep.c's tables too). Returns false where the table is gone.
 */
bool
kyber_write_as_owner(const char *table, const char *sql, int nargs, Oid *types, Datum *values)
{
	Oid			ns = get_namespace_oid("kyber", true);
	Oid			relid = OidIsValid(ns) ? get_relname_relid(table, ns) : InvalidOid;
	Relation	rel;
	Oid			save_userid;
	int			save_sec_context;
	int			save_nestlevel;
	int			ret;

	if (!OidIsValid(relid))
		return false;
	rel = table_open(relid, RowExclusiveLock);
	GetUserIdAndSecContext(&save_userid, &save_sec_context);
	SetUserIdAndSecContext(rel->rd_rel->relowner, save_sec_context | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
	save_nestlevel = NewGUCNestLevel();
	(void) set_config_option("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "kyber: SPI_connect failed");
	ret = SPI_execute_with_args(sql, nargs, types, values, NULL, false, 0);
	if (ret < 0)
		elog(ERROR, "kyber: writing kyber.%s failed: %s", table, SPI_result_code_string(ret));
	SPI_finish();
	AtEOXact_GUC(true, save_nestlevel);
	SetUserIdAndSecContext(save_userid, save_sec_context);
	table_close(rel, NoLock);
	return true;
}

PG_FUNCTION_INFO_V1(kyber_set_loss_window);

/* Declares a table's window, and whether it is coalesced, or ends both. The table's owner may, and any member of the owning role. */
Datum
kyber_set_loss_window(PG_FUNCTION_ARGS)
{
	Oid			relid;
	int64		window = 0;
	bool		coalesced = PG_NARGS() > 2 && !PG_ARGISNULL(2) && PG_GETARG_BOOL(2);
	Interval   *result;

	kyber_refuse_in_worker();
	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("kyber.loss_window needs a table")));
	relid = PG_GETARG_OID(0);
	if (ticks == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("a loss window needs kyber in shared_preload_libraries"),
				 errhint("Add kyber to shared_preload_libraries and restart the server.")));
	if (RecoveryInProgress())
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("a standby takes no loss window"),
				 errhint("Declare it on the primary.")));
	if (!PG_ARGISNULL(1))
	{
		Interval   *iv = PG_GETARG_INTERVAL_P(1);

		window = iv->time;
		if (iv->month != 0 || iv->day != 0 || window < 0 || window > MAX_WINDOW_US || (window > 0 && window < 1000))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("a loss window is from 1 ms to 1 minute, or 0 for none"),
					 errdetail("The WAL writer flushes on its own within three times wal_writer_delay, so a longer window would never be reached.")));
	}
	if (coalesced && window == 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("a coalesced table needs a loss window"),
				 errdetail("Its writes are held and written once per window.")));
	/* Checked before the lock, so that no other role can queue one on the table, and again once it is held, against a change in between. */
	check_table(relid);
	/* Conflicts with every writer: once this commits, every commit to the table is under the new window. */
	LockRelationOid(relid, ShareRowExclusiveLock);
	check_table(relid);
	if (coalesced)
		check_coalescing(relid);
	if (window > 0)
	{
		Oid			types[] = {OIDOID, INTERVALOID, BOOLOID};
		Datum		values[] = {ObjectIdGetDatum(relid), PG_GETARG_DATUM(1), BoolGetDatum(coalesced)};

		(void) kyber_write_as_owner("loss_windows", "insert into kyber.loss_windows (relid, loss_window, coalesced) values ($1::regclass, $2, $3) on conflict (relid) do update set loss_window = excluded.loss_window, coalesced = excluded.coalesced", 3, types, values);
	}
	else
	{
		Oid			types[] = {OIDOID};
		Datum		values[] = {ObjectIdGetDatum(relid)};

		(void) kyber_write_as_owner("loss_windows", "delete from kyber.loss_windows where relid = $1::regclass", 1, types, values);
	}
	/* Every backend reads the table's window again once this commits. */
	CacheInvalidateRelcacheByRelid(relid);
	if (window > 0)
		(void) flusher_running();
	result = palloc0(sizeof(Interval));
	result->time = window;
	PG_RETURN_INTERVAL_P(result);
}

PG_FUNCTION_INFO_V1(kyber_forget_dropped);

/*
 * An event trigger on sql_drop: a dropped table's loss window and expiry go with it, so that a table
 * that takes its OID later takes neither, and a dropped column's expiry.
 */
Datum
kyber_forget_dropped(PG_FUNCTION_ARGS)
{
	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		ereport(ERROR, (errcode(ERRCODE_E_R_I_E_TRIGGER_PROTOCOL_VIOLATED), errmsg("kyber.forget_dropped is called as an event trigger only")));
	/* Gone where the drop was of kyber itself, or of its schema. */
	(void) kyber_write_as_owner("loss_windows", "delete from kyber.loss_windows w using pg_event_trigger_dropped_objects() d where d.classid = 'pg_class'::regclass and d.objsubid = 0 and w.relid = d.objid", 0, NULL, NULL);
	(void) kyber_write_as_owner("expirations", "delete from kyber.expirations e using pg_event_trigger_dropped_objects() d where d.classid = 'pg_class'::regclass and (d.objsubid = 0 or e.attname = d.address_names[3]) and e.relid = d.objid", 0, NULL, NULL);
	PG_RETURN_NULL();
}
