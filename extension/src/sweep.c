/*
 * Expiry by time, and the processes that keep it: a table's owner names a timestamptz column, and
 * kyber's sweeper for that database deletes each row once its time has passed. Connections as rows
 * ride on it: a proxy's row ends at its expires_at, which its renewals move on, and the deletes
 * cascade through its connections to the rows that reference them.
 *
 *   kyber.expiry(regclass, name) -> name    names the column; null ends it
 *   kyber.connection_id() -> uuid           the connection kyber.connection's token names
 *
 * A launcher, one background worker for the server connected to no database, starts a sweeper for
 * each database with work: at its own start it asks every database that takes connections, and a
 * commit that adds a row to kyber.expirations or kyber.proxies asks for its own. A sweeper deletes
 * as each table's owner, every kyber.sweep_interval, each table in a transaction of its own, and
 * ends once its database has no work. Its deletes are ordinary commits, which live queries see as
 * they see any other.
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/catalog.h"
#include "catalog/dependency.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_index.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_type.h"
#include "commands/dbcommands.h"
#include "commands/defrem.h"
#include "commands/event_trigger.h"
#include "commands/extension.h"
#include "commands/trigger.h"
#include "common/cryptohash.h"
#include "common/sha2.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "tcop/tcopprot.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"

#include "kyber.h"

/* How long a sweeper the postmaster was asked for may take to connect before it is taken as failed. */
#define SWEEPER_START_MS 10000
/* How many rows in a row whose deletes meet another session's lock end a sweep's pass over a table. */
#define LOCKED_IN_A_ROW 10
/* How long a database waits for a slot before the launcher logs it. */
#define WAITING_LOG_MS 10000
/* How long a statement that needs its database empty holds sweepers off, at most, and waits for one to end. */
#define HOLD_MARK_MS 60000
#define HOLD_WAIT_MS 10000
/*
 * How many expired rows of a table a sweep reads at once, the newest first, once a row has held the
 * whole delete back; and how many deletes it spends on finding the rows that refuse, and on trying
 * again those due. The next sweep goes on from where it stopped.
 */
#define SWEEP_ROWS 1000
/* How long a row that refused waits before it is tried again, at most, in seconds: it doubles from one at each refusal. */
#define HELD_WAIT_MAX 60
/* How many rows that refused a table remembers, and the sweeper across its tables; one past either is found again at each sweep. */
#define HELD_TABLE_MAX 10000
#define HELD_MAX 100000

typedef struct SweepSlot
{
	Oid			dboid;			/* InvalidOid: free */
	pid_t		pid;			/* the sweeper's, once it has its database */
	bool		wanted;			/* a sweeper is to run, or run again */
	bool		starting;		/* asked of the postmaster, not yet running */
	TimestampTz started_at;
	TimestampTz held_until;		/* a statement that needs the database empty holds sweepers off */
	uint64		swept;			/* rows its sweeper has deleted since it started */
} SweepSlot;

typedef struct KyberSweep
{
	slock_t		mutex;
	Latch	   *launcher;		/* the launcher's, while it runs */
	bool		rescan;			/* a database that wanted a sweeper found no slot: ask every one again */
	SweepSlot	slots[FLEXIBLE_ARRAY_MEMBER];	/* kyber.max_databases of them */
} KyberSweep;

#define KYBER_SWEEP_SIZE() add_size(offsetof(KyberSweep, slots), mul_size(kyber_max_databases, sizeof(SweepSlot)))

static KyberSweep *sweep = NULL;

static int	kyber_sweep_interval = 100;
static char *connection_token = NULL;

/* This transaction added a row of kyber.expirations or kyber.proxies: at its commit, its database wants a sweeper. */
static bool sweep_poke = false;
/* Databases this transaction made, or opened to connections, which can hold work no commit of theirs asked about: asked at its commit. */
static List *probe_dbs = NIL;

/* A sweeper this transaction's statements held off: let go at its end, when what the statement did is committed or undone. */
typedef struct HeldSweeper
{
	SweepSlot  *slot;
	Oid			dboid;
	bool		again;			/* to run again: one ran, and the statement left its database there */
} HeldSweeper;
static List *held_sweepers = NIL;

static ProcessUtility_hook_type prev_process_utility = NULL;
#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request = NULL;
#endif
static shmem_startup_hook_type prev_shmem_startup = NULL;

PGDLLEXPORT void kyber_launcher_main(Datum arg);
PGDLLEXPORT void kyber_sweeper_main(Datum arg);

#if PG_VERSION_NUM >= 150000
static void
sweep_shmem_request(void)
{
	if (prev_shmem_request)
		prev_shmem_request();
	RequestAddinShmemSpace(MAXALIGN(KYBER_SWEEP_SIZE()));
}
#endif

static void
sweep_shmem_startup(void)
{
	bool		found;

	if (prev_shmem_startup)
		prev_shmem_startup();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	sweep = ShmemInitStruct("kyber sweepers", KYBER_SWEEP_SIZE(), &found);
	if (!found)
	{
		memset(sweep, 0, KYBER_SWEEP_SIZE());
		SpinLockInit(&sweep->mutex);
	}
	LWLockRelease(AddinShmemInitLock);
}

/*
 * Marks a database as wanting a sweeper, and wakes the launcher. Called at commit, where nothing may
 * fail: with no slot free, the launcher asks every database again once one is.
 */
static void
want_sweeper(Oid dboid)
{
	SweepSlot  *slot = NULL;
	Latch	   *latch;
	int			i;

	SpinLockAcquire(&sweep->mutex);
	for (i = 0; i < kyber_max_databases && slot == NULL; i++)
		if (sweep->slots[i].dboid == dboid)
			slot = &sweep->slots[i];
	for (i = 0; i < kyber_max_databases && slot == NULL; i++)
		if (sweep->slots[i].dboid == InvalidOid)
		{
			slot = &sweep->slots[i];
			memset(slot, 0, sizeof(SweepSlot));
			slot->dboid = dboid;
		}
	/* One running reads the tables again at its next sweep, and asks the launcher for another if it ends first. */
	latch = slot != NULL && (slot->pid != 0 || slot->starting) ? NULL : sweep->launcher;
	if (slot != NULL)
		slot->wanted = true;
	else
		sweep->rescan = true;
	SpinLockRelease(&sweep->mutex);
	if (latch)
		SetLatch(latch);
}

/* For a commit that queued coalesced writes (coalesce.c), with no sweeper reading its queue. */
void
kyber_want_sweeper(Oid dboid)
{
	if (sweep != NULL)
		want_sweeper(dboid);
}

static void let_held_go(void);
static void check_index_drop(DropStmt *stmt);

static void
sweep_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_COMMIT:
			{
				ListCell   *lc;

				if (sweep_poke)
					want_sweeper(MyDatabaseId);
				foreach(lc, probe_dbs)
					want_sweeper(lfirst_oid(lc));
			}
			let_held_go();
			sweep_poke = false;
			probe_dbs = NIL;
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
			let_held_go();
			sweep_poke = false;
			probe_dbs = NIL;
			break;
		default:
			break;
	}
}

PG_FUNCTION_INFO_V1(kyber_sweep_wanted);

/*
 * A statement trigger on kyber.expirations and kyber.proxies: their rows are a sweeper's work, a
 * restored dump's among them. Without the preload, which runs the sweepers, the rows wait for one: a
 * dump restores into any server, and kyber.expiry and kyber.open_proxy are what refuse.
 */
Datum
kyber_sweep_wanted(PG_FUNCTION_ARGS)
{
	if (!CALLED_AS_TRIGGER(fcinfo))
		ereport(ERROR, (errcode(ERRCODE_E_R_I_E_TRIGGER_PROTOCOL_VIOLATED), errmsg("kyber.sweep_wanted is called as a trigger only")));
	if (sweep != NULL)
		sweep_poke = true;
	return PointerGetDatum(NULL);
}

PG_FUNCTION_INFO_V1(kyber_need_sweeper);

/* Refuses unless kyber is preloaded: a proxy lapses only when a sweeper deletes it. */
Datum
kyber_need_sweeper(PG_FUNCTION_ARGS)
{
	if (sweep == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("expiry and connections need kyber in shared_preload_libraries"),
				 errdetail("A background worker deletes what has expired, and it runs only when kyber is preloaded."),
				 errhint("Add kyber to shared_preload_libraries and restart the server.")));
	PG_RETURN_VOID();
}

/*
 * Holds a database's sweeper off for a statement that needs the database to itself: DROP DATABASE,
 * CREATE DATABASE … TEMPLATE, ALTER DATABASE … RENAME and … SET TABLESPACE each refuse a database
 * another session is in, and a sweeper is one. Returns the slot held, NULL for none. The hold lapses
 * by itself after HOLD_MARK_MS, so that one whose statement never lets it go (its backend crashed)
 * holds nothing for good; a sweeper that starts after that waits on the statement's lock.
 */
static SweepSlot *
hold_sweeper(const char *name, Oid *held_db, bool *ran)
{
	Oid			dboid = get_database_oid(name, true);
	TimestampTz now = GetCurrentTimestamp();
	SweepSlot  *slot = NULL;
	int			i;

	*ran = false;
	if (!OidIsValid(dboid))
		return NULL;
	/* Only a role the statement could succeed for: no other may stop a database's sweeper. */
#if PG_VERSION_NUM >= 160000
	if (!object_ownercheck(DatabaseRelationId, dboid, GetUserId()))
		return NULL;
#else
	if (!pg_database_ownercheck(dboid, GetUserId()))
		return NULL;
#endif
	SpinLockAcquire(&sweep->mutex);
	for (i = 0; i < kyber_max_databases && slot == NULL; i++)
		if (sweep->slots[i].dboid == dboid)
			slot = &sweep->slots[i];
	for (i = 0; i < kyber_max_databases && slot == NULL; i++)
		if (sweep->slots[i].dboid == InvalidOid)
		{
			slot = &sweep->slots[i];
			memset(slot, 0, sizeof(SweepSlot));
			slot->dboid = dboid;
		}
	if (slot != NULL)
	{
		*ran = slot->pid != 0 || slot->starting || slot->wanted;
		slot->held_until = TimestampTzPlusMilliseconds(now, HOLD_MARK_MS);
	}
	SpinLockRelease(&sweep->mutex);
	*held_db = dboid;
	return slot;
}

/* Ends a held database's sweeper, and waits up to HOLD_WAIT_MS for it to go. */
static void
wait_sweeper(SweepSlot *slot, Oid dboid)
{
	int			waited = 0;

	while (waited < HOLD_WAIT_MS)
	{
		pid_t		pid = 0;
		bool		starting = false;

		SpinLockAcquire(&sweep->mutex);
		if (slot->dboid == dboid)
		{
			pid = slot->pid;
			starting = slot->starting;
		}
		SpinLockRelease(&sweep->mutex);
		if (pid == 0 && !starting)
			break;
		if (pid != 0)
			kill(pid, SIGTERM);
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		waited += 10;
		CHECK_FOR_INTERRUPTS();
	}
}

/* Lets a held database's sweeper go: again, if one ran and its database is still there. */
static void
release_sweeper(SweepSlot *slot, Oid dboid, bool again)
{
	Latch	   *latch = NULL;

	SpinLockAcquire(&sweep->mutex);
	/* A hold that lapsed may have let its slot go to another database. */
	if (slot->dboid == dboid)
	{
		slot->held_until = 0;
		if (again)
			slot->wanted = true;
		if (slot->wanted)
			latch = sweep->launcher;
		else if (slot->pid == 0 && !slot->starting)
			slot->dboid = InvalidOid;
	}
	SpinLockRelease(&sweep->mutex);
	if (latch)
		SetLatch(latch);
}

/* At the end of the transaction that held them: a commit is visible here and the statement's lock still held, so a sweeper started now waits for the lock and finds its database as the commit left it. */
static void
let_held_go(void)
{
	ListCell   *lc;

	foreach(lc, held_sweepers)
	{
		HeldSweeper *h = lfirst(lc);

		release_sweeper(h->slot, h->dboid, h->again);
	}
	held_sweepers = NIL;
}

/* The database a statement needs to itself, or NULL. */
static const char *
needs_database_alone(Node *stmt)
{
	ListCell   *lc;

	if (IsA(stmt, DropdbStmt))
		return ((DropdbStmt *) stmt)->dbname;
	if (IsA(stmt, RenameStmt) && ((RenameStmt *) stmt)->renameType == OBJECT_DATABASE)
		return ((RenameStmt *) stmt)->subname;
	if (IsA(stmt, CreatedbStmt))
		foreach(lc, ((CreatedbStmt *) stmt)->options)
		{
			DefElem    *option = lfirst(lc);

			/* TEMPLATE = DEFAULT has no argument: template1, which takes no sweeper. */
			if (strcmp(option->defname, "template") == 0 && option->arg != NULL)
				return defGetString(option);
		}
	if (IsA(stmt, AlterDatabaseStmt))
		foreach(lc, ((AlterDatabaseStmt *) stmt)->options)
		{
			DefElem    *option = lfirst(lc);

			if (strcmp(option->defname, "tablespace") == 0)
				return ((AlterDatabaseStmt *) stmt)->dbname;
		}
	return NULL;
}

/* A database the statement made, or opened to connections: a copy of another's work, or a template's that no sweeper could serve. */
static const char *
opens_database(Node *stmt)
{
	ListCell   *lc;

	if (IsA(stmt, CreatedbStmt))
		return ((CreatedbStmt *) stmt)->dbname;
	if (IsA(stmt, AlterDatabaseStmt))
		foreach(lc, ((AlterDatabaseStmt *) stmt)->options)
		{
			DefElem    *option = lfirst(lc);

			if (strcmp(option->defname, "allow_connections") == 0 || strcmp(option->defname, "is_template") == 0)
				return ((AlterDatabaseStmt *) stmt)->dbname;
		}
	return NULL;
}

static void
sweep_process_utility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	Node	   *stmt = pstmt->utilityStmt;
	const char *name = sweep != NULL ? needs_database_alone(stmt) : NULL;
	const char *opened = sweep != NULL ? opens_database(stmt) : NULL;
	SweepSlot  *volatile held = NULL;
	HeldSweeper *volatile hold = NULL;
	Oid			held_db = InvalidOid;
	Oid			dropped = InvalidOid;
	bool		ran = false;

	if (sweep != NULL && IsA(stmt, DropStmt) && ((DropStmt *) stmt)->removeType == OBJECT_INDEX)
		check_index_drop((DropStmt *) stmt);
	if (name != NULL)
		held = hold_sweeper(name, &held_db, &ran);
	if (sweep != NULL && IsA(stmt, DropdbStmt))
		dropped = get_database_oid(((DropdbStmt *) stmt)->dbname, true);
	PG_TRY();
	{
		/*
		 * The hold is let go when the transaction ends, not the statement: a sweeper started before
		 * the commit reads the database as it was, and Postgres 14, which looks the database up
		 * again by that name once it has the lock, ends one that read a name the rename replaced.
		 * Listed before the statement runs, so that nothing after it can fail to.
		 */
		if (held != NULL)
		{
			MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

			hold = palloc(sizeof(HeldSweeper));
			hold->slot = held;
			hold->dboid = held_db;
			hold->again = ran;
			held_sweepers = lappend(held_sweepers, hold);
			MemoryContextSwitchTo(old);
			wait_sweeper(held, held_db);
		}
		if (prev_process_utility)
			prev_process_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_CATCH();
	{
		/* The statement did nothing: its database is as it was, and its sweeper can come back now. */
		if (held != NULL)
		{
			held_sweepers = list_delete_ptr(held_sweepers, hold);
			release_sweeper(held, held_db, ran);
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	/* A database dropped has no sweeper to come back to, its coalesced writes nowhere to go, and its tracked tables' rows no worker to read them. */
	if (held != NULL && IsA(stmt, DropdbStmt))
		hold->again = false;
	if (OidIsValid(dropped) && !OidIsValid(get_database_oid(((DropdbStmt *) stmt)->dbname, true)))
	{
		kyber_coalesce_discard(dropped);
		kyber_track_discard(dropped);
	}
	if (opened != NULL)
	{
		Oid			dboid = get_database_oid(opened, true);

		if (OidIsValid(dboid))
		{
			MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

			probe_dbs = lappend_oid(probe_dbs, dboid);
			MemoryContextSwitchTo(old);
		}
	}
}

void
kyber_sweep_init(void)
{
	BackgroundWorker w;

	DefineCustomIntVariable("kyber.sweep_interval",
							"How often each database's sweeper deletes the rows whose time has passed.",
							"A row outlives its time by about this much, and a proxy its lapse, while the sweeper keeps up.",
							&kyber_sweep_interval, 100, 10, 60000, PGC_SIGHUP, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomStringVariable("kyber.connection",
							   "The token of the connection this session writes for, from kyber.open_connection().",
							   "kyber.connection_id() reads it.",
							   &connection_token, "", PGC_USERSET, GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE, NULL, NULL, NULL);
	/* Preloaded only: the launcher, the commit callback and the hook must be in every process. pg_upgrade's server runs none of it, as it runs no logical replication launcher. */
	if (!process_shared_preload_libraries_in_progress || IsBinaryUpgrade)
		return;
	RegisterXactCallback(sweep_xact_callback, NULL);
	prev_process_utility = ProcessUtility_hook;
	ProcessUtility_hook = sweep_process_utility;
#if PG_VERSION_NUM >= 150000
	prev_shmem_request = shmem_request_hook;
	shmem_request_hook = sweep_shmem_request;
#else
	RequestAddinShmemSpace(MAXALIGN(KYBER_SWEEP_SIZE()));
#endif
	prev_shmem_startup = shmem_startup_hook;
	shmem_startup_hook = sweep_shmem_startup;

	memset(&w, 0, sizeof(w));
	snprintf(w.bgw_name, BGW_MAXLEN, "kyber launcher");
	snprintf(w.bgw_type, BGW_MAXLEN, "kyber launcher");
	w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	/* A standby deletes nothing; once promoted, it starts. */
	w.bgw_start_time = BgWorkerStart_RecoveryFinished;
	w.bgw_restart_time = 5;
	snprintf(w.bgw_library_name, BGW_MAXLEN, "kyber");
	snprintf(w.bgw_function_name, BGW_MAXLEN, "kyber_launcher_main");
	RegisterBackgroundWorker(&w);
}

/* ---------- the launcher */

static MemoryContext launcher_cxt = NULL;

static void
launcher_exit(int code, Datum arg)
{
	SpinLockAcquire(&sweep->mutex);
	sweep->launcher = NULL;
	SpinLockRelease(&sweep->mutex);
}

/* Whether a database takes a sweeper: there, taking connections, and no template, which CREATE DATABASE copies only with no session in it. */
static bool
takes_sweeper(Form_pg_database d)
{
#ifdef DATCONNLIMIT_INVALID_DB
	if (d->datconnlimit == DATCONNLIMIT_INVALID_DB)
		return false;
#endif
	return d->datallowconn && !d->datistemplate;
}

/* Every database that takes a sweeper, to ask each whether it has work. */
static List *
every_database(void)
{
	List	   *oids = NIL;
	Relation	rel;
	TableScanDesc scan;
	HeapTuple	tuple;
	MemoryContext old;

	StartTransactionCommand();
	(void) GetTransactionSnapshot();
	rel = table_open(DatabaseRelationId, AccessShareLock);
	scan = table_beginscan_catalog(rel, 0, NULL);
	while ((tuple = heap_getnext(scan, ForwardScanDirection)) != NULL)
	{
		Form_pg_database d = (Form_pg_database) GETSTRUCT(tuple);

		if (!takes_sweeper(d))
			continue;
		old = MemoryContextSwitchTo(launcher_cxt);
		oids = lappend_oid(oids, d->oid);
		MemoryContextSwitchTo(old);
	}
	table_endscan(scan);
	table_close(rel, AccessShareLock);
	CommitTransactionCommand();
	return oids;
}

/* Whether a database still takes a sweeper, read as the launcher starts one. */
static bool
database_takes_sweeper(Oid dboid)
{
	HeapTuple	tuple;
	bool		takes = false;

	StartTransactionCommand();
	tuple = SearchSysCache1(DATABASEOID, ObjectIdGetDatum(dboid));
	if (HeapTupleIsValid(tuple))
	{
		takes = takes_sweeper((Form_pg_database) GETSTRUCT(tuple));
		ReleaseSysCache(tuple);
	}
	CommitTransactionCommand();
	return takes;
}

/*
 * Logs the databases that have waited WAITING_LOG_MS for a slot, once each begins to, and then once a
 * minute while any still waits: each database with expiry or proxies keeps its sweeper, so with every
 * slot held one may wait for good. Which of them have any is for a sweeper to find, so the log names
 * them all. A database that got a slot is forgotten.
 */
static void
log_waiting(List *left, TimestampTz now)
{
	typedef struct Waiting
	{
		Oid			dboid;
		TimestampTz since;
		bool		named;
	}			Waiting;
	static Waiting *waiting = NULL;
	static int	nwaiting = 0;
	static int	waiting_cap = 0;
	static TimestampTz logged = 0;
	MemoryContext cxt = CurrentMemoryContext;
	StringInfoData names;
	bool		due = false;
	int			kept = 0;
	int			long_waiting = 0;
	int			i;
	ListCell   *lc;

	for (i = 0; i < nwaiting; i++)
		if (list_member_oid(left, waiting[i].dboid))
			waiting[kept++] = waiting[i];
	nwaiting = kept;
	foreach(lc, left)
	{
		Oid			dboid = lfirst_oid(lc);

		for (i = 0; i < nwaiting && waiting[i].dboid != dboid; i++)
			;
		if (i < nwaiting)
			continue;
		if (nwaiting == waiting_cap)
		{
			waiting_cap = Max(8, waiting_cap * 2);
			waiting = waiting ? repalloc(waiting, sizeof(Waiting) * waiting_cap) : MemoryContextAlloc(launcher_cxt, sizeof(Waiting) * waiting_cap);
		}
		waiting[nwaiting].dboid = dboid;
		waiting[nwaiting].since = now;
		waiting[nwaiting].named = false;
		nwaiting++;
	}
	for (i = 0; i < nwaiting; i++)
		if (TimestampDifferenceExceeds(waiting[i].since, now, WAITING_LOG_MS) &&
			(!waiting[i].named || TimestampDifferenceExceeds(logged, now, 60 * 1000)))
			due = true;
	if (!due)
		return;
	logged = now;
	StartTransactionCommand();
	initStringInfo(&names);
	for (i = 0; i < nwaiting; i++)
	{
		char	   *name;

		if (!TimestampDifferenceExceeds(waiting[i].since, now, WAITING_LOG_MS))
			continue;
		waiting[i].named = true;
		if (++long_waiting > 20)
			continue;
		name = get_database_name(waiting[i].dboid);
		appendStringInfo(&names, "%s\"%s\"", long_waiting > 1 ? ", " : "", name ? name : "?");
	}
	if (long_waiting > 20)
		appendStringInfo(&names, " and %d more", long_waiting - 20);
	ereport(LOG,
			(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
			 errmsg_plural("database %s has no kyber sweeper: kyber.max_databases (%d) databases with expiry or proxies hold every slot",
						   "databases %s have no kyber sweeper: kyber.max_databases (%d) databases with expiry or proxies hold every slot",
						   long_waiting, names.data, kyber_max_databases),
			 errdetail("Any rows whose time has passed there, and any proxies that lapsed, stay until a slot comes free."),
			 errhint("Raise kyber.max_databases and restart.")));
	CommitTransactionCommand();
	MemoryContextSwitchTo(cxt);
}

/*
 * Gives each database asked about a slot while there are slots, and starts a sweeper for each slot
 * that wants one. A database left over waits for a slot that comes free.
 */
static void
start_sweepers(List **asking)
{
	static TimestampTz refused_logged = 0;
	TimestampTz now = GetCurrentTimestamp();
	MemoryContext old = MemoryContextSwitchTo(launcher_cxt);
	Oid		   *start = palloc(sizeof(Oid) * kyber_max_databases);
	bool	   *placed = palloc0(sizeof(bool) * Max(list_length(*asking), 1));
	int			nstart = 0;
	int			i;
	List	   *left = NIL;
	ListCell   *lc;

	SpinLockAcquire(&sweep->mutex);
	for (i = 0; i < kyber_max_databases; i++)
	{
		SweepSlot  *slot = &sweep->slots[i];

		/* One that never came up: its database went, or refused it. */
		if (slot->starting && slot->pid == 0 && now - slot->started_at > SWEEPER_START_MS * (TimestampTz) 1000)
		{
			slot->starting = false;
			if (!slot->wanted && slot->held_until <= now)
				slot->dboid = InvalidOid;
		}
	}
	foreach(lc, *asking)
	{
		Oid			dboid = lfirst_oid(lc);
		SweepSlot  *slot = NULL;

		for (i = 0; i < kyber_max_databases && slot == NULL; i++)
			if (sweep->slots[i].dboid == dboid)
				slot = &sweep->slots[i];
		for (i = 0; i < kyber_max_databases && slot == NULL; i++)
			if (sweep->slots[i].dboid == InvalidOid)
			{
				slot = &sweep->slots[i];
				memset(slot, 0, sizeof(SweepSlot));
				slot->dboid = dboid;
			}
		if (slot != NULL)
			slot->wanted = true;
		placed[foreach_current_index(lc)] = slot != NULL;
	}
	for (i = 0; i < kyber_max_databases; i++)
	{
		SweepSlot  *slot = &sweep->slots[i];

		if (slot->dboid != InvalidOid && slot->wanted && slot->pid == 0 && !slot->starting && slot->held_until <= now)
		{
			slot->wanted = false;
			slot->starting = true;
			slot->started_at = now;
			start[nstart++] = slot->dboid;
		}
	}
	SpinLockRelease(&sweep->mutex);
	foreach(lc, *asking)
		if (!placed[foreach_current_index(lc)])
			left = lappend_oid(left, lfirst_oid(lc));
	list_free(*asking);
	*asking = left;
	pfree(placed);
	log_waiting(left, now);

	for (i = 0; i < nstart; i++)
	{
		BackgroundWorker w;
		bool		takes = database_takes_sweeper(start[i]);
		bool		started = false;
		int			j;

		if (takes)
		{
			memset(&w, 0, sizeof(w));
			snprintf(w.bgw_name, BGW_MAXLEN, "kyber sweeper for database %u", start[i]);
			snprintf(w.bgw_type, BGW_MAXLEN, "kyber sweeper");
			w.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
			w.bgw_start_time = BgWorkerStart_RecoveryFinished;
			/* The launcher starts it again when its database wants it. */
			w.bgw_restart_time = BGW_NEVER_RESTART;
			snprintf(w.bgw_library_name, BGW_MAXLEN, "kyber");
			snprintf(w.bgw_function_name, BGW_MAXLEN, "kyber_sweeper_main");
			w.bgw_main_arg = ObjectIdGetDatum(start[i]);
			started = RegisterDynamicBackgroundWorker(&w, NULL);
			if (!started && TimestampDifferenceExceeds(refused_logged, now, 60 * 1000))
			{
				refused_logged = now;
				ereport(LOG,
						(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
						 errmsg("could not start kyber's sweeper: every worker max_worker_processes (%d) allows is in use", max_worker_processes),
						 errdetail("Rows whose time has passed, and proxies that lapsed, stay until it starts."),
						 errhint("Raise max_worker_processes and restart: each database with expiry or proxies runs one sweeper.")));
			}
		}
		if (started)
			continue;
		SpinLockAcquire(&sweep->mutex);
		for (j = 0; j < kyber_max_databases; j++)
		{
			SweepSlot  *slot = &sweep->slots[j];

			if (slot->dboid != start[i] || !slot->starting || slot->pid != 0)
				continue;
			slot->starting = false;
			/* With no room for it, tried again; a database gone, or refusing connections, is forgotten until a commit there asks. */
			if (takes)
				slot->wanted = true;
			else if (!slot->wanted && slot->held_until <= now)
				slot->dboid = InvalidOid;
		}
		SpinLockRelease(&sweep->mutex);
	}
	pfree(start);
	MemoryContextSwitchTo(old);
}

void
kyber_launcher_main(Datum arg)
{
	List	   *asking;

	pqsignal(SIGTERM, die);
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	BackgroundWorkerUnblockSignals();
	/* No database: it reads pg_database, which is shared, and nothing else. */
	BackgroundWorkerInitializeConnection(NULL, NULL, 0);
	launcher_cxt = AllocSetContextCreate(TopMemoryContext, "kyber launcher", ALLOCSET_DEFAULT_SIZES);
	SpinLockAcquire(&sweep->mutex);
	sweep->launcher = MyLatch;
	sweep->rescan = false;
	SpinLockRelease(&sweep->mutex);
	before_shmem_exit(launcher_exit, (Datum) 0);
	/* A cancel has nothing of the launcher's to stop. */
	HOLD_CANCEL_INTERRUPTS();
	/* Every database is asked at the start: work committed before the server's restart, or a promotion, is in its tables, and no commit will ask for it. */
	asking = every_database();
	for (;;)
	{
		bool		rescan;

		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		SpinLockAcquire(&sweep->mutex);
		rescan = sweep->rescan;
		sweep->rescan = false;
		SpinLockRelease(&sweep->mutex);
		/* Those already waiting keep their place. */
		if (rescan)
		{
			List	   *all = every_database();
			ListCell   *lc;
			MemoryContext old = MemoryContextSwitchTo(launcher_cxt);

			foreach(lc, all)
				if (!list_member_oid(asking, lfirst_oid(lc)))
					asking = lappend_oid(asking, lfirst_oid(lc));
			list_free(all);
			MemoryContextSwitchTo(old);
		}
		start_sweepers(&asking);
		/* Each second as well: a sweeper that never came up is let go, and one with no room is tried again. */
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}

/* ---------- a database's sweeper */

typedef struct Expiring
{
	Oid			relid;
	NameData	attname;
} Expiring;

/*
 * Where a table's one-at-a-time deletes go on from at its next sweep: the last row a sweep tried, by
 * its time, its partition and its place, the order the rows are tried in. A sweep that tries fewer
 * rows than it may has reached the oldest, and the next starts again from the newest. Kept for the
 * tables part way through, and only while they expire.
 */
typedef struct SweepCursor
{
	Oid			relid;
	TimestampTz at;
	Oid			tableoid;
	ItemPointerData tid;
	bool		locked;			/* a pass past locked rows, which a delete of them all starts again */
	int			block;			/* how many rows a pass by halves tries together first */
} SweepCursor;

static SweepCursor *cursors = NULL;
static int	ncursors = 0;
static int	cursors_cap = 0;

/*
 * A row of a table that refused its delete, by its partition, its place and the transaction that
 * wrote it, so that a row written in its place later is not taken for it. The table's deletes leave
 * it out until it is due, when it is tried alone, and each refusal doubles its wait. That try repeats
 * the table's condition too: a rewrite moves rows and keeps who wrote them.
 */
typedef struct HeldRow
{
	TimestampTz due;
	Oid			tableoid;
	TransactionId xmin;
	ItemPointerData tid;
	uint16		wait;			/* seconds */
} HeldRow;

typedef struct HeldRows
{
	Oid			relid;
	int			n;
	int			cap;
	HeldRow    *rows;
} HeldRows;

/* Each table's, kept while it expires, in held_cxt. */
static HeldRows **helds = NULL;
static int	nhelds = 0;
static int	helds_cap = 0;
static int	held_total = 0;
static MemoryContext held_cxt = NULL;

static SweepSlot *my_slot = NULL;
static MemoryContext sweep_cxt = NULL;

/*
 * A SIGTERM, from a shutdown or a statement that needs the database alone: the sweeper writes the
 * coalesced writes it holds and ends. It cancels a delete under way, which a cancel can, and the
 * sweep, which the next sweeper does again.
 */
static volatile sig_atomic_t got_sigterm = false;
/* While it writes coalesced writes, which a SIGTERM lets finish. */
static volatile sig_atomic_t applying = false;
/* Ending to start afresh, its memory grown: the launcher starts the next whatever is left. */
static bool recycling = false;

static void
sweeper_sigterm(SIGNAL_ARGS)
{
	int			save_errno = errno;

	got_sigterm = true;
	if (!applying)
	{
		InterruptPending = true;
		QueryCancelPending = true;
	}
	SetLatch(MyLatch);
	errno = save_errno;
}

/*
 * Writes the coalesced writes that are due, or all of them, and says whether any waits for a later
 * try. Cancels are taken, so that lock_timeout ends a wait on a lock and that write is kept for the
 * next try; a SIGTERM's cancel is not.
 */
static bool
apply_coalesced(bool all)
{
	bool		waits;

	applying = true;
	QueryCancelPending = false;
	RESUME_CANCEL_INTERRUPTS();
	waits = kyber_coalesce_apply(all);
	HOLD_CANCEL_INTERRUPTS();
	applying = false;
	return waits;
}

static void
sweeper_exit(int code, Datum arg)
{
	Latch	   *latch = NULL;
	TimestampTz now = GetCurrentTimestamp();
	/* Coalesced writes that came after its last apply are the next sweeper's. */
	bool		waiting = kyber_coalesce_ticker(my_slot->dboid, false);

	SpinLockAcquire(&sweep->mutex);
	my_slot->pid = 0;
	my_slot->starting = false;
	if (waiting || recycling)
		my_slot->wanted = true;
	/* Kept while a commit wants another, which the launcher starts, or a statement holds it, whose end looks at it again. */
	if (my_slot->wanted)
		latch = sweep->launcher;
	else if (my_slot->held_until <= now)
		my_slot->dboid = InvalidOid;
	SpinLockRelease(&sweep->mutex);
	if (latch)
		SetLatch(latch);
}

static bool
has_rows(Oid relid)
{
	Relation	rel = table_open(relid, AccessShareLock);
	SysScanDesc scan = systable_beginscan(rel, InvalidOid, false, GetActiveSnapshot(), 0, NULL);
	bool		found = HeapTupleIsValid(systable_getnext(scan));

	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * What kyber.expirations names, in cxt, and kyber.proxies's OID. False where there is no such table
 * as the install script made: no kyber, or not yet updated to it.
 */
static bool
scan_expirations(MemoryContext cxt, Expiring **tables, int *n, Oid *proxies)
{
	Oid			ns = get_namespace_oid("kyber", true);
	Oid			expirations = OidIsValid(ns) ? get_relname_relid("expirations", ns) : InvalidOid;
	Relation	rel;
	TupleDesc	desc;
	SysScanDesc scan;
	HeapTuple	tuple;
	int			cap = 8;

	*n = 0;
	*proxies = OidIsValid(ns) ? get_relname_relid("proxies", ns) : InvalidOid;
	if (!OidIsValid(expirations))
		return false;
	rel = table_open(expirations, AccessShareLock);
	desc = RelationGetDescr(rel);
	/* Read only as the install script made it: a table and a column's name. */
	if (desc->natts != 2 || TupleDescAttr(desc, 0)->atttypid != REGCLASSOID || TupleDescAttr(desc, 1)->atttypid != NAMEOID)
	{
		table_close(rel, AccessShareLock);
		return false;
	}
	*tables = MemoryContextAlloc(cxt, sizeof(Expiring) * cap);
	scan = systable_beginscan(rel, InvalidOid, false, GetActiveSnapshot(), 0, NULL);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		bool		relnull;
		bool		attnull;
		Datum		relid = heap_getattr(tuple, 1, desc, &relnull);
		Datum		attname = heap_getattr(tuple, 2, desc, &attnull);

		if (relnull || attnull)
			continue;
		if (*n == cap)
		{
			cap *= 2;
			*tables = repalloc(*tables, sizeof(Expiring) * cap);
		}
		(*tables)[*n].relid = DatumGetObjectId(relid);
		namestrcpy(&(*tables)[*n].attname, NameStr(*DatumGetName(attname)));
		(*n)++;
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	return true;
}

/*
 * The tables to sweep, kept in sweep_cxt. False when the database has no work: no kyber, or no
 * table but kyber.proxies, no proxy open, and no coalesced table.
 */
static bool
read_expirations(Expiring **tables, int *n)
{
	Oid			proxies;
	bool		others = false;
	int			i;

	if (!OidIsValid(get_extension_oid("kyber", true)) || !scan_expirations(sweep_cxt, tables, n, &proxies))
		return false;
	for (i = 0; i < *n; i++)
		if ((*tables)[i].relid != proxies)
			others = true;
	return others || (OidIsValid(proxies) && has_rows(proxies)) || kyber_any_coalesced();
}

/* When the sweeper last logged a table's failure: each is logged at most once a minute. */
typedef struct Logged
{
	Oid			relid;
	TimestampTz at;
} Logged;

static Logged *logged = NULL;
static int	nlogged = 0;
static int	logged_cap = 0;

/* Whether a table's failure is due to be logged, noting that it is; entries older than a minute are let go. */
static bool
log_due(Oid relid)
{
	TimestampTz now = GetCurrentTimestamp();
	bool		due = true;
	int			kept = 0;
	int			i;

	for (i = 0; i < nlogged; i++)
		if (!TimestampDifferenceExceeds(logged[i].at, now, 60 * 1000))
		{
			if (logged[i].relid == relid)
				due = false;
			logged[kept++] = logged[i];
		}
	nlogged = kept;
	if (!due)
		return false;
	if (nlogged == logged_cap)
	{
		logged_cap = Max(8, logged_cap * 2);
		logged = logged ? repalloc(logged, sizeof(Logged) * logged_cap) : MemoryContextAlloc(TopMemoryContext, sizeof(Logged) * logged_cap);
	}
	logged[nlogged].relid = relid;
	logged[nlogged].at = now;
	nlogged++;
	return true;
}

/*
 * An error that may pass, which no row or write of the sweeper's brought about: the table is tried
 * again, or the write kept, for the next sweep. Any other is that row's or that write's refusal,
 * which holds it alone: a foreign key that does not cascade, a constraint, a trigger that fails,
 * whatever its SQLSTATE.
 */
bool
kyber_error_passes(ErrorData *e)
{
	int			category = ERRCODE_TO_CATEGORY(e->sqlerrcode);

	return category == ERRCODE_TRANSACTION_ROLLBACK || category == ERRCODE_OPERATOR_INTERVENTION ||
		category == ERRCODE_INSUFFICIENT_RESOURCES || category == ERRCODE_SYSTEM_ERROR ||
		e->sqlerrcode == ERRCODE_LOCK_NOT_AVAILABLE || e->sqlerrcode == ERRCODE_QUERY_CANCELED;
}

/*
 * Runs one statement of a sweep in a subtransaction, and returns the rows it reached. A row's own
 * refusal is returned in *refusal, the subtransaction rolled back; an error that may pass is raised,
 * as it holds back every row alike (a cancel, a lock timeout, a deadlock), except a lock timeout where
 * locks_refuse is set, which is returned as a refusal too.
 */
static uint64
sweep_in_subtransaction(const char *sql, int nargs, Oid *types, Datum *values, int expect, bool locks_refuse, ErrorData **refusal)
{
	MemoryContext cxt = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	int			interrupts = InterruptHoldoffCount;
	int			cancels = QueryCancelHoldoffCount;
	volatile uint64 deleted = 0;
	ErrorData  *edata = NULL;

	*refusal = NULL;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(cxt);
	PG_TRY();
	{
		if (SPI_execute_with_args(sql, nargs, types, values, NULL, false, 0) != expect)
			elog(ERROR, "kyber: a statement of the sweep failed: %s", sql);
		deleted = SPI_processed;
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(cxt);
		CurrentResourceOwner = owner;
	}
	PG_CATCH();
	{
		/* The error zeroed both. */
		InterruptHoldoffCount = interrupts;
		QueryCancelHoldoffCount = cancels;
		MemoryContextSwitchTo(cxt);
		edata = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(cxt);
		CurrentResourceOwner = owner;
	}
	PG_END_TRY();
	if (edata != NULL && kyber_error_passes(edata) && !(locks_refuse && edata->sqlerrcode == ERRCODE_LOCK_NOT_AVAILABLE))
		ReThrowError(edata);
	*refusal = edata;
	return deleted;
}

/* A table's rows that refused, or NULL; made where create is set. */
static HeldRows *
find_held(Oid relid, bool create)
{
	HeldRows   *h;
	int			i;

	for (i = 0; i < nhelds; i++)
		if (helds[i]->relid == relid)
			return helds[i];
	if (!create)
		return NULL;
	if (held_cxt == NULL)
		held_cxt = AllocSetContextCreate(TopMemoryContext, "kyber sweeper held rows", ALLOCSET_SMALL_SIZES);
	if (nhelds == helds_cap)
	{
		helds_cap = Max(8, helds_cap * 2);
		helds = helds ? repalloc(helds, sizeof(HeldRows *) * helds_cap) : MemoryContextAlloc(held_cxt, sizeof(HeldRows *) * helds_cap);
	}
	h = MemoryContextAllocZero(held_cxt, sizeof(HeldRows));
	h->relid = relid;
	helds[nhelds++] = h;
	return h;
}

/* Whether a table has room for another row that refused. */
static bool
held_room(Oid relid)
{
	HeldRows   *h = find_held(relid, false);

	return held_total < HELD_MAX && (h == NULL || h->n < HELD_TABLE_MAX);
}

/* Remembers a row of a table that refused, to be tried again in a second, where there is room. */
static void
hold_row(Oid relid, Oid tableoid, ItemPointer tid, TransactionId xmin)
{
	HeldRows   *h;
	HeldRow    *r;

	if (!held_room(relid))
		return;
	h = find_held(relid, true);
	if (h->n == h->cap)
	{
		int			cap = Min(Max(64, h->cap * 2), HELD_TABLE_MAX);

		h->rows = h->rows ? repalloc(h->rows, sizeof(HeldRow) * cap) : MemoryContextAlloc(held_cxt, sizeof(HeldRow) * cap);
		h->cap = cap;
	}
	r = &h->rows[h->n++];
	r->tableoid = tableoid;
	ItemPointerCopy(tid, &r->tid);
	r->xmin = xmin;
	r->wait = 1;
	r->due = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), 1000);
	held_total++;
}

/* Forgets a table's row i, whose place the last takes. */
static void
forget_row(HeldRows *h, int i)
{
	h->rows[i] = h->rows[--h->n];
	held_total--;
}

/* Forgets the rows of tables that no longer expire, and the tables that have none. */
static void
prune_held(const Expiring *tables, int n)
{
	int			kept = 0;
	int			i;
	int			j;

	for (i = 0; i < nhelds; i++)
	{
		for (j = 0; j < n && helds[i]->n > 0; j++)
			if (tables[j].relid == helds[i]->relid)
				break;
		if (helds[i]->n > 0 && j < n)
			helds[kept++] = helds[i];
		else
		{
			held_total -= helds[i]->n;
			if (helds[i]->rows != NULL)
				pfree(helds[i]->rows);
			pfree(helds[i]);
		}
	}
	nhelds = kept;
}

/*
 * A table's rows that refused, as the three arrays the deletes leave them out by: false where it has
 * none, the arrays empty.
 */
static bool
held_arrays(HeldRows *h, Datum *values)
{
	int			n = h != NULL ? h->n : 0;
	Datum	   *oids = palloc(sizeof(Datum) * Max(n, 1));
	Datum	   *tids = palloc(sizeof(Datum) * Max(n, 1));
	Datum	   *xmins = palloc(sizeof(Datum) * Max(n, 1));
	int			i;

	for (i = 0; i < n; i++)
	{
		oids[i] = ObjectIdGetDatum(h->rows[i].tableoid);
		tids[i] = PointerGetDatum(&h->rows[i].tid);
		xmins[i] = TransactionIdGetDatum(h->rows[i].xmin);
	}
	values[0] = PointerGetDatum(construct_array(oids, n, OIDOID, sizeof(Oid), true, TYPALIGN_INT));
	values[1] = PointerGetDatum(construct_array(tids, n, TIDOID, sizeof(ItemPointerData), false, TYPALIGN_SHORT));
	values[2] = PointerGetDatum(construct_array(xmins, n, XIDOID, sizeof(TransactionId), true, TYPALIGN_INT));
	return n > 0;
}

/* What leaves out a table's rows that refused, given as $1, $2 and $3, from a statement on it as t. */
#define LEAVE_OUT_HELD " AND NOT EXISTS (SELECT FROM unnest($1, $2, $3) AS h (o, c, x) WHERE h.o = t.tableoid AND h.c = t.ctid AND h.x = t.xmin)"

/* Expired rows a sweep read, to try: each by its partition, its place and the transaction that wrote it, and its time. */
typedef struct ReadRows
{
	int			n;
	Oid		   *relids;
	ItemPointerData *tids;
	TransactionId *xmins;
	TimestampTz *ats;
} ReadRows;

/*
 * Reads up to SWEEP_ROWS of a table's expired rows, the newest first, past *at where it is set,
 * leaving out those that refused (held, the arrays of held_arrays). With locked, it locks the rows it
 * reads and passes by those another session holds.
 */
static void
read_rows(const char *name, const char *column, Datum *held, bool any_held, const SweepCursor *at, bool locked, ReadRows *rows)
{
	Oid			types[] = {OIDARRAYOID, TIDARRAYOID, XIDARRAYOID, TIMESTAMPTZOID, OIDOID, TIDOID};
	ItemPointerData none;
	Datum		values[6];
	uint64		n;
	uint64		i;

	ItemPointerSetInvalid(&none);
	values[0] = held[0];
	values[1] = held[1];
	values[2] = held[2];
	values[3] = TimestampTzGetDatum(at != NULL ? at->at : 0);
	values[4] = ObjectIdGetDatum(at != NULL ? at->tableoid : InvalidOid);
	values[5] = PointerGetDatum(at != NULL ? &at->tid : &none);
	/* A table's rows are told apart by their partition and their place, which partitions number alike. */
	if (SPI_execute_with_args(psprintf("SELECT t.tableoid, t.ctid, t.xmin, t.%s FROM %s AS t WHERE t.%s <= pg_catalog.now()%s%s ORDER BY t.%s DESC, t.tableoid DESC, t.ctid DESC LIMIT %d%s",
									   column, name, column, any_held ? LEAVE_OUT_HELD : "",
									   at != NULL ? psprintf(" AND (t.%s, t.tableoid, t.ctid) < ($4, $5, $6)", column) : "",
									   column, SWEEP_ROWS, locked ? " FOR UPDATE OF t SKIP LOCKED" : ""),
							  6, types, values, NULL, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "kyber: reading expired rows failed");
	n = SPI_processed;
	rows->n = (int) n;
	rows->relids = palloc(sizeof(Oid) * Max(n, 1));
	rows->tids = palloc(sizeof(ItemPointerData) * Max(n, 1));
	rows->xmins = palloc(sizeof(TransactionId) * Max(n, 1));
	rows->ats = palloc(sizeof(TimestampTz) * Max(n, 1));
	for (i = 0; i < n; i++)
	{
		bool		isnull;

		rows->relids[i] = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull));
		ItemPointerCopy((ItemPointer) DatumGetPointer(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2, &isnull)), &rows->tids[i]);
		rows->xmins[i] = DatumGetTransactionId(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3, &isnull));
		rows->ats[i] = DatumGetTimestampTz(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 4, &isnull));
	}
	SPI_freetuptable(SPI_tuptable);
}

static void
free_rows(ReadRows *rows)
{
	pfree(rows->relids);
	pfree(rows->tids);
	pfree(rows->xmins);
	pfree(rows->ats);
}

/* Where the next sweep goes on from: past row i. */
static void
cursor_at(const ReadRows *rows, int i, bool locked, SweepCursor *next)
{
	next->at = rows->ats[i];
	next->tableoid = rows->relids[i];
	ItemPointerCopy(&rows->tids[i], &next->tid);
	next->locked = locked;
	next->block = SWEEP_ROWS;
}

/*
 * Deletes rows lo to hi of those read together, and where they refuse, each half of them, down to
 * the rows that refuse alone, which are held and counted in *refused: a few among many are found in a
 * few deletes each. A row alone goes by its own statement, one, which plans in a fraction of the time
 * a join to the rows' arrays takes. With no room to remember another, rows that refuse together are
 * tried one at a time, as before: those found by halves would be found again at each pass. Each
 * delete spends one of *tries; false once they are spent, with *done the rows settled.
 */
static bool
halve(const char *sql, const char *one, Oid relid, const ReadRows *rows, int lo, int hi, int *tries, int *done, int *refused, uint64 *deleted, char *volatile *failure)
{
	ErrorData  *refusal;
	int			i;

	if (*tries == 0)
		return false;
	(*tries)--;
	if (hi - lo == 1)
	{
		Oid			types[] = {OIDOID, TIDOID};
		Datum		values[2];

		values[0] = ObjectIdGetDatum(rows->relids[lo]);
		values[1] = PointerGetDatum(&rows->tids[lo]);
		*deleted += sweep_in_subtransaction(one, 2, types, values, SPI_OK_DELETE, false, &refusal);
	}
	else
	{
		Oid			types[] = {OIDARRAYOID, TIDARRAYOID};
		Datum	   *oids = palloc(sizeof(Datum) * (hi - lo));
		Datum	   *tids = palloc(sizeof(Datum) * (hi - lo));
		Datum		values[2];

		for (i = lo; i < hi; i++)
		{
			oids[i - lo] = ObjectIdGetDatum(rows->relids[i]);
			tids[i - lo] = PointerGetDatum(&rows->tids[i]);
		}
		values[0] = PointerGetDatum(construct_array(oids, hi - lo, OIDOID, sizeof(Oid), true, TYPALIGN_INT));
		values[1] = PointerGetDatum(construct_array(tids, hi - lo, TIDOID, sizeof(ItemPointerData), false, TYPALIGN_SHORT));
		*deleted += sweep_in_subtransaction(sql, 2, types, values, SPI_OK_DELETE, false, &refusal);
		pfree(DatumGetPointer(values[0]));
		pfree(DatumGetPointer(values[1]));
		pfree(oids);
		pfree(tids);
	}
	if (refusal != NULL)
	{
		if (*failure == NULL)
			*failure = MemoryContextStrdup(sweep_cxt, refusal->message);
		FreeErrorData(refusal);
		if (hi - lo > 1 && !held_room(relid))
		{
			for (i = lo; i < hi; i++)
				if (!halve(sql, one, relid, rows, i, i + 1, tries, done, refused, deleted, failure))
					return false;
			return true;
		}
		if (hi - lo > 1)
			return halve(sql, one, relid, rows, lo, lo + (hi - lo) / 2, tries, done, refused, deleted, failure) &&
				halve(sql, one, relid, rows, lo + (hi - lo) / 2, hi, tries, done, refused, deleted, failure);
		hold_row(relid, rows->relids[lo], &rows->tids[lo], rows->xmins[lo]);
		(*refused)++;
	}
	*done = hi;
	return true;
}

/*
 * Goes through a table's expired rows past those that refused, the newest first, from past *from
 * where it is set, SWEEP_ROWS read at a time, finding by halves the rows that refuse, until it has
 * spent SWEEP_ROWS deletes. Where it stops before the oldest, *next is where the next sweep goes on.
 *
 * The rows are halved from blocks as many as have gone for each that refused so far, so that where
 * most refuse they are tried one at a time, as halving them would take twice the deletes; and from
 * twice as many after a block where none did.
 */
static uint64
walk_refused(const char *name, const char *column, Oid relid, Datum *held, bool any_held, const SweepCursor *from, SweepCursor *next, bool *more, char *volatile *failure)
{
	char	   *sql = psprintf("DELETE FROM %s AS t USING unnest($1, $2) AS h (o, c) WHERE t.ctid = ANY ($2) AND t.tableoid = h.o AND t.ctid = h.c AND t.%s <= pg_catalog.now()", name, column);
	char	   *one = psprintf("DELETE FROM %s AS t WHERE t.tableoid = $1 AND t.ctid = $2 AND t.%s <= pg_catalog.now()", name, column);
	SweepCursor at;
	bool		started = from != NULL;
	uint64		deleted = 0;
	int			tries = SWEEP_ROWS;
	int			block = from != NULL ? from->block : SWEEP_ROWS;

	if (from != NULL)
		at = *from;
	for (;;)
	{
		ReadRows	rows;
		int			done = 0;
		bool		all = true;

		read_rows(name, column, held, any_held, started ? &at : NULL, false, &rows);
		/* The oldest reached: the next sweep deletes them all again. */
		if (rows.n == 0)
		{
			free_rows(&rows);
			return deleted;
		}
		while (all && done < rows.n)
		{
			int			lo = done;
			int			refused = 0;

			all = halve(sql, one, relid, &rows, lo, Min(lo + block, rows.n), &tries, &done, &refused, &deleted, failure);
			if (refused > 0)
				block = Max(1, (done - lo) / refused);
			else if (all)
				block = Min(block * 2, SWEEP_ROWS);
		}
		if (done > 0)
		{
			cursor_at(&rows, done - 1, false, &at);
			started = true;
		}
		free_rows(&rows);
		if (all && done < SWEEP_ROWS)
			return deleted;
		if (!all || tries == 0)
			break;
	}
	if (started)
	{
		*next = at;
		next->block = block;
		*more = true;
	}
	return deleted;
}

/*
 * Tries again, each alone, a table's rows that refused and are due, up to SWEEP_ROWS of them. One
 * that goes, or is no longer there, is forgotten; one that refuses again, a lock's refusal among
 * them, which comes at once, waits twice as long, up to HELD_WAIT_MAX seconds.
 */
static uint64
retry_held(const char *name, const char *column, HeldRows *h, char *volatile *failure)
{
	TimestampTz now = GetCurrentTimestamp();
	Oid			types[] = {OIDOID, TIDOID, XIDOID};
	char	   *sql = NULL;
	uint64		deleted = 0;
	int			tries = 0;
	int			nest = 0;
	int			i = 0;

	while (h != NULL && i < h->n && tries < SWEEP_ROWS)
	{
		HeldRow    *r = &h->rows[i];
		Datum		values[3];
		ErrorData  *refusal;

		if (r->due > now)
		{
			i++;
			continue;
		}
		if (sql == NULL)
		{
			sql = psprintf("DELETE FROM %s WHERE tableoid = $1 AND ctid = $2 AND xmin = $3 AND %s <= pg_catalog.now()", name, column);
			nest = NewGUCNestLevel();
			(void) set_config_option("lock_timeout", "1", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
		}
		tries++;
		values[0] = ObjectIdGetDatum(r->tableoid);
		values[1] = PointerGetDatum(&r->tid);
		values[2] = TransactionIdGetDatum(r->xmin);
		deleted += sweep_in_subtransaction(sql, 3, types, values, SPI_OK_DELETE, true, &refusal);
		if (refusal == NULL)
		{
			forget_row(h, i);
			continue;
		}
		if (*failure == NULL)
			*failure = MemoryContextStrdup(sweep_cxt, refusal->message);
		FreeErrorData(refusal);
		r->wait = Min(r->wait * 2, HELD_WAIT_MAX);
		r->due = TimestampTzPlusMilliseconds(now, r->wait * 1000);
		i++;
	}
	if (sql != NULL)
		AtEOXact_GUC(true, nest);
	return deleted;
}

/*
 * Deletes a table's expired rows: all at once, past the rows that refused before, and where another
 * refuses and holds the whole delete back, the rest by halves until those that refuse alone are
 * found, which are remembered (walk_refused). Each that refused is left out of the deletes until it
 * is due, when it is tried alone (retry_held). The first refusal is kept in *failure for the log.
 *
 * A delete that waited out the lock timeout on a row another session holds, the table's own or one
 * its delete cascades to, goes one row at a time instead, up to SWEEP_ROWS: the rows locked are passed
 * by, a row whose delete meets a lock gives up at once and stays until the next sweep, and after
 * LOCKED_IN_A_ROW of those in a row, as when a table the deletes cascade to is locked, the rest wait
 * for the next sweep. A lock on the table itself passes it over, as before.
 *
 * Either goes on at the next sweep from *next, where *more is set: a walk by halves with no delete of
 * all the rows first, and one past locked rows after one.
 */
static uint64
delete_expired(const char *name, const char *column, Oid relid, const SweepCursor *from, SweepCursor *next, bool *more, char *volatile *failure)
{
	HeldRows   *h = find_held(relid, false);
	Oid			types[] = {OIDARRAYOID, TIDARRAYOID, XIDARRAYOID};
	Datum		held[3];
	bool		any_held;
	ErrorData  *refusal;
	ReadRows	rows;
	char	   *sql;
	uint64		deleted;
	int			nest;
	int			waits = 0;
	int			n;
	int			i;

	*more = false;
	any_held = held_arrays(h, held);
	if (from != NULL && !from->locked)
		deleted = walk_refused(name, column, relid, held, any_held, from, next, more, failure);
	else
	{
		deleted = sweep_in_subtransaction(psprintf("DELETE FROM %s AS t WHERE t.%s <= pg_catalog.now()%s", name, column, any_held ? LEAVE_OUT_HELD : ""),
										  any_held ? 3 : 0, types, held, SPI_OK_DELETE, true, &refusal);
		if (refusal != NULL && refusal->sqlerrcode != ERRCODE_LOCK_NOT_AVAILABLE)
		{
			if (*failure == NULL)
				*failure = MemoryContextStrdup(sweep_cxt, refusal->message);
			FreeErrorData(refusal);
			deleted += walk_refused(name, column, relid, held, any_held, NULL, next, more, failure);
		}
		else if (refusal != NULL)
		{
			ErrorData  *table_locked;

			(void) sweep_in_subtransaction(psprintf("LOCK TABLE %s IN ROW EXCLUSIVE MODE NOWAIT", name), 0, NULL, NULL, SPI_OK_UTILITY, true, &table_locked);
			if (table_locked != NULL)
			{
				FreeErrorData(table_locked);
				ReThrowError(refusal);
			}
			if (*failure == NULL)
				*failure = MemoryContextStrdup(sweep_cxt, refusal->message);
			FreeErrorData(refusal);
			read_rows(name, column, held, any_held, from, true, &rows);

			/*
			 * A session's value, which ranks above the sweeper's own and is undone with its nest level; one
			 * set as an override would be taken for the default, and outlast the pass.
			 */
			nest = NewGUCNestLevel();
			(void) set_config_option("lock_timeout", "1", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
			sql = psprintf("DELETE FROM %s WHERE tableoid = $1 AND ctid = $2", name);
			n = rows.n;
			for (i = 0; i < n; i++)
			{
				Oid			tid_types[] = {OIDOID, TIDOID};
				Datum		tid_values[] = {ObjectIdGetDatum(rows.relids[i]), PointerGetDatum(&rows.tids[i])};

				deleted += sweep_in_subtransaction(sql, 2, tid_types, tid_values, SPI_OK_DELETE, true, &refusal);
				if (refusal == NULL || refusal->sqlerrcode != ERRCODE_LOCK_NOT_AVAILABLE)
					waits = 0;
				else if (++waits == LOCKED_IN_A_ROW)
					n = i + 1;
				if (refusal != NULL && refusal->sqlerrcode != ERRCODE_LOCK_NOT_AVAILABLE)
					hold_row(relid, rows.relids[i], &rows.tids[i], rows.xmins[i]);
				if (refusal != NULL)
					FreeErrorData(refusal);
			}
			AtEOXact_GUC(true, nest);
			if (n == SWEEP_ROWS || waits == LOCKED_IN_A_ROW)
			{
				cursor_at(&rows, n - 1, true, next);
				*more = true;
			}
			free_rows(&rows);
		}
	}
	return deleted + retry_held(name, column, h, failure);
}

/* A table's cursor, or NULL. */
static SweepCursor *
find_cursor(Oid relid)
{
	int			i;

	for (i = 0; i < ncursors; i++)
		if (cursors[i].relid == relid)
			return &cursors[i];
	return NULL;
}

/* Keeps a table's cursor, or drops it when next is NULL. */
static void
set_cursor(Oid relid, const SweepCursor *next)
{
	SweepCursor *c = find_cursor(relid);

	if (next == NULL)
	{
		if (c != NULL)
			*c = cursors[--ncursors];
		return;
	}
	if (c == NULL)
	{
		if (ncursors == cursors_cap)
		{
			cursors_cap = Max(8, cursors_cap * 2);
			cursors = cursors ? repalloc(cursors, sizeof(SweepCursor) * cursors_cap) : MemoryContextAlloc(TopMemoryContext, sizeof(SweepCursor) * cursors_cap);
		}
		c = &cursors[ncursors++];
	}
	*c = *next;
	c->relid = relid;
}

/* Drops the cursors of tables that no longer expire. */
static void
prune_cursors(const Expiring *tables, int n)
{
	int			kept = 0;
	int			i;
	int			j;

	for (i = 0; i < ncursors; i++)
		for (j = 0; j < n; j++)
			if (tables[j].relid == cursors[i].relid)
			{
				cursors[kept++] = cursors[i];
				break;
			}
	ncursors = kept;
}

/*
 * Deletes a table's rows whose time has passed, in a transaction of its own, as the table's owner
 * under a fixed search_path, as a security-restricted operation. A table whose column is gone, or no
 * longer a timestamptz, is passed over, which ALTER TABLE refuses to bring about; that, or an error,
 * is logged at most once a minute, and the table is tried again at the next sweep. Cancels are taken
 * only during the delete.
 */
static void
sweep_table(Expiring e)
{
	MemoryContext old = CurrentMemoryContext;
	int			interrupts = InterruptHoldoffCount;
	int			cancels = QueryCancelHoldoffCount;
	char	   *volatile name = NULL;
	char	   *volatile failure = NULL;
	uint64		deleted = 0;
	SweepCursor *kept = find_cursor(e.relid);
	SweepCursor from;
	SweepCursor next;
	bool		more = false;
	bool		ran = false;
	volatile bool committed = false;

	if (got_sigterm)
		return;
	/* A copy: the cursors move as they are kept and dropped. */
	if (kept != NULL)
		from = *kept;
	/* now(), which a background worker's transactions take from here: no client message sets it. */
	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();
	PG_TRY();
	{
		HeapTuple	reltup = SearchSysCache1(RELOID, ObjectIdGetDatum(e.relid));
		HeapTuple	atttup = HeapTupleIsValid(reltup) ? SearchSysCacheAttName(e.relid, NameStr(e.attname)) : NULL;

		/* A table gone: its row goes with it at the drop's commit. */
		if (HeapTupleIsValid(reltup))
		{
			Form_pg_class rel = (Form_pg_class) GETSTRUCT(reltup);

			name = MemoryContextStrdup(sweep_cxt, quote_qualified_identifier(get_namespace_name(rel->relnamespace), NameStr(rel->relname)));
			if (!HeapTupleIsValid(atttup) || ((Form_pg_attribute) GETSTRUCT(atttup))->attnum <= 0 ||
				getBaseType(((Form_pg_attribute) GETSTRUCT(atttup))->atttypid) != TIMESTAMPTZOID)
				failure = MemoryContextStrdup(sweep_cxt, psprintf("it has no timestamptz column \"%s\"", NameStr(e.attname)));
			else if (rel->relkind == RELKIND_RELATION || rel->relkind == RELKIND_PARTITIONED_TABLE)
			{
				Oid			save_userid;
				int			save_sec_context;
				int			save_nestlevel;

				GetUserIdAndSecContext(&save_userid, &save_sec_context);
				SetUserIdAndSecContext(rel->relowner, save_sec_context | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
				save_nestlevel = NewGUCNestLevel();
				(void) set_config_option("search_path", "pg_catalog, pg_temp", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, 0, false);
				if (SPI_connect() != SPI_OK_CONNECT)
					elog(ERROR, "kyber: SPI_connect failed");
				PushActiveSnapshot(GetTransactionSnapshot());

				/*
				 * Deferred constraints are checked at each delete: Postgres refuses to queue a deferred
				 * trigger in a security-restricted operation, which would hold back every row of a table a
				 * deferred foreign key references, and a row it holds then refuses as any other.
				 */
				if (SPI_execute("SET CONSTRAINTS ALL IMMEDIATE", false, 0) != SPI_OK_UTILITY)
					elog(ERROR, "kyber: SET CONSTRAINTS failed");
				/* A cancel that came while the sweeper slept was for nothing it is doing now; a SIGTERM's still stands. */
				if (!got_sigterm)
					QueryCancelPending = false;
				RESUME_CANCEL_INTERRUPTS();
				deleted = delete_expired(name, quote_identifier(NameStr(e.attname)), e.relid, kept != NULL ? &from : NULL, &next, &more, &failure);
				ran = true;
				HOLD_CANCEL_INTERRUPTS();
				PopActiveSnapshot();
				SPI_finish();
				AtEOXact_GUC(true, save_nestlevel);
				SetUserIdAndSecContext(save_userid, save_sec_context);
			}
		}
		if (HeapTupleIsValid(atttup))
			ReleaseSysCache(atttup);
		if (HeapTupleIsValid(reltup))
			ReleaseSysCache(reltup);
		CommitTransactionCommand();
		committed = ran;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/* The error zeroed both. */
		InterruptHoldoffCount = interrupts;
		QueryCancelHoldoffCount = cancels;
		MemoryContextSwitchTo(sweep_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
		deleted = 0;
		/* In the sweep's context: the abort left TopMemoryContext current, where it would stay for good. */
		failure = MemoryContextStrdup(sweep_cxt, edata->message);
		FreeErrorData(edata);
	}
	PG_END_TRY();
	MemoryContextSwitchTo(old);
	/*
	 * Moved on only by a delete that committed: rows an error left untried are tried again, past locked
	 * rows from where it stopped, and by halves from a delete of them all, which meets a lock as it
	 * should.
	 */
	if (committed)
		set_cursor(e.relid, more ? &next : NULL);
	else if (kept != NULL && !from.locked)
		set_cursor(e.relid, NULL);
	if (failure != NULL && !got_sigterm && log_due(e.relid))
		ereport(LOG,
				(errmsg("kyber's sweeper could not delete the expired rows of %s: %s", name ? name : "a table", failure),
				 errdetail("It tries again at its next sweep.")));
	if (deleted > 0)
	{
		SpinLockAcquire(&sweep->mutex);
		my_slot->swept += deleted;
		SpinLockRelease(&sweep->mutex);
	}
}

/* One sweep: false when the database has no work, and the sweeper ends. A failed read is tried again at the next. */
static bool
sweep_once(void)
{
	static TimestampTz failed_logged = 0;
	int			interrupts = InterruptHoldoffCount;
	int			cancels = QueryCancelHoldoffCount;
	Expiring   *tables = NULL;
	int			n = 0;
	bool		work = true;
	int			i;

	StartTransactionCommand();
	PG_TRY();
	{
		PushActiveSnapshot(GetTransactionSnapshot());
		work = read_expirations(&tables, &n);
		PopActiveSnapshot();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/* The error zeroed both. */
		InterruptHoldoffCount = interrupts;
		QueryCancelHoldoffCount = cancels;
		MemoryContextSwitchTo(sweep_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
		if (TimestampDifferenceExceeds(failed_logged, GetCurrentTimestamp(), 60 * 1000))
		{
			failed_logged = GetCurrentTimestamp();
			ereport(LOG, (errmsg("kyber's sweeper could not read kyber.expirations: %s", edata->message), errdetail("It tries again at its next sweep.")));
		}
		FreeErrorData(edata);
		return true;
	}
	PG_END_TRY();
	prune_cursors(tables, work ? n : 0);
	prune_held(tables, work ? n : 0);
	for (i = 0; work && i < n; i++)
		sweep_table(tables[i]);
	return work;
}

void
kyber_sweeper_main(Datum arg)
{
	Oid			dboid = DatumGetObjectId(arg);
	TimestampTz now = GetCurrentTimestamp();
	TimestampTz next_sweep = 0;
	bool		work = true;
	bool		mine = false;
	int			i;

	pqsignal(SIGTERM, sweeper_sigterm);
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	BackgroundWorkerUnblockSignals();
	SpinLockAcquire(&sweep->mutex);
	for (i = 0; i < kyber_max_databases && my_slot == NULL; i++)
		if (sweep->slots[i].dboid == dboid)
			my_slot = &sweep->slots[i];
	if (my_slot != NULL && my_slot->pid == 0)
	{
		my_slot->starting = false;
		if (my_slot->held_until <= now)
		{
			my_slot->pid = MyProcPid;
			my_slot->swept = 0;
			mine = true;
		}
	}
	SpinLockRelease(&sweep->mutex);
	/* Started twice, or held off since it was asked for: one runs, when it may. */
	if (!mine)
		proc_exit(0);
	/* Before the connection, which can refuse this sweeper: its slot must not stay taken. */
	before_shmem_exit(sweeper_exit, (Datum) 0);
	/* Its upserts and expiry's deletes are written at once, where a coalesced table's would be held. */
	kyber_in_sweeper = true;
	(void) kyber_coalesce_ticker(dboid, true);
	BackgroundWorkerInitializeConnectionByOid(dboid, InvalidOid, 0);
	SetConfigOption("application_name", "kyber sweeper", PGC_USERSET, PGC_S_SESSION);
	/* A database's settings do not make an error end it, or cut short a delete that has a backlog to clear. */
	SetConfigOption("exit_on_error", "off", PGC_SUSET, PGC_S_OVERRIDE);
	SetConfigOption("statement_timeout", "0", PGC_SUSET, PGC_S_OVERRIDE);
#if PG_VERSION_NUM >= 170000
	SetConfigOption("transaction_timeout", "0", PGC_SUSET, PGC_S_OVERRIDE);
#endif
	/* A table locked for long is passed over until the next sweep, not waited on, so that the others are swept. */
	SetConfigOption("lock_timeout", "1000", PGC_SUSET, PGC_S_OVERRIDE);

	/*
	 * A deadlock with a client's statement is broken here, not there: the sweeper checks for one 1 ms
	 * into a wait, against a client's second, and the delete or write that gives way is tried again at
	 * the next sweep. One the sweeper waited on first is broken by its lock_timeout, before the
	 * client's check. A DROP TABLE of a table whose foreign key holds a lapsed proxy's connection met
	 * the sweeper's check of that key, and the DROP was the one ended.
	 */
	SetConfigOption("deadlock_timeout", "1", PGC_SUSET, PGC_S_OVERRIDE);
	sweep_cxt = AllocSetContextCreate(TopMemoryContext, "kyber sweeper", ALLOCSET_DEFAULT_SIZES);
	/* A cancel ends the delete it meets and nothing else: outside one, it waits. */
	HOLD_CANCEL_INTERRUPTS();
	for (;;)
	{
		bool		held;
		TimestampTz due;
		TimestampTz wake;

		CHECK_FOR_INTERRUPTS();
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}
		now = GetCurrentTimestamp();
		SpinLockAcquire(&sweep->mutex);
		my_slot->wanted = false;
		held = my_slot->held_until > now;
		SpinLockRelease(&sweep->mutex);
		/* Ending: what it holds is written first, as at a clean shutdown, a write kept for a lock tried again for a second as the sessions holding it end too. */
		if (got_sigterm || held)
		{
			for (i = 0; apply_coalesced(true) && i < 10; i++)
				pg_usleep(100 * 1000L);
			break;
		}
		if (now >= next_sweep)
		{
			work = sweep_once();
			MemoryContextReset(sweep_cxt);
			next_sweep = TimestampTzPlusMilliseconds(now, kyber_sweep_interval);
		}
		apply_coalesced(false);
		/* Grown past what it should keep for good, it ends here, and the launcher starts the next. */
		if (kyber_coalesce_recycle())
		{
			recycling = true;
			break;
		}
		if (!work && !kyber_coalesce_waiting())
			break;
		due = kyber_coalesce_due();
		wake = due != 0 && due < next_sweep ? due : next_sweep;
		now = GetCurrentTimestamp();
		if (wake > now)
		{
			(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, (long) ((wake - now + 999) / 1000), PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
		}
	}
	proc_exit(0);
}

/* ---------- kyber.expiry */

/* Refuses a table that cannot expire its rows, or a role that may not say it should. */
static void
check_expiring(Oid relid)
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
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is a system catalog, whose rows do not expire", name)));
	if (OidIsValid(extension) && getExtensionOfObject(RelationRelationId, relid) == extension)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is kyber's own, whose rows do not expire", name)));
	if (form->relkind != RELKIND_RELATION && form->relkind != RELKIND_PARTITIONED_TABLE)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE), errmsg("\"%s\" is not a table", name)));
	if (form->relpersistence == RELPERSISTENCE_TEMP)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" is temporary, which the sweeper, a session of its own, cannot see", name)));
	if (form->relforcerowsecurity)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" forces row-level security, so its owner's deletes would go through its policies", name),
				 errhint("ALTER TABLE %s NO FORCE ROW LEVEL SECURITY first.", quote_identifier(name))));
	ReleaseSysCache(tuple);
}

/* Whether an index is a valid btree on the whole table that leads with the column. */
static bool
index_leads(Oid indexoid, AttrNumber attnum)
{
	HeapTuple	it = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(indexoid));
	HeapTuple	rt = SearchSysCache1(RELOID, ObjectIdGetDatum(indexoid));
	bool		leads = false;

	if (HeapTupleIsValid(it) && HeapTupleIsValid(rt))
	{
		Form_pg_index index = (Form_pg_index) GETSTRUCT(it);

		leads = index->indisvalid && index->indnatts >= 1 && index->indkey.values[0] == attnum &&
			heap_attisnull(it, Anum_pg_index_indpred, NULL) && ((Form_pg_class) GETSTRUCT(rt))->relam == BTREE_AM_OID;
	}
	if (HeapTupleIsValid(it))
		ReleaseSysCache(it);
	if (HeapTupleIsValid(rt))
		ReleaseSysCache(rt);
	return leads;
}

/* Whether an index of the table but those in except leads with the column, so that a sweep reads only what has expired. */
static bool
leading_index(Oid relid, AttrNumber attnum, List *except)
{
	Relation	rel = table_open(relid, AccessShareLock);
	List	   *indexes = RelationGetIndexList(rel);
	ListCell   *lc;
	bool		found = false;

	foreach(lc, indexes)
		if (!list_member_oid(except, lfirst_oid(lc)) && index_leads(lfirst_oid(lc), attnum))
			found = true;
	list_free(indexes);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * Refuses DROP INDEX of the last index that leads with the column a table's rows expire by, which
 * would leave each sweep reading the whole table; another made first lets it go. Before the
 * statement runs, which DROP INDEX CONCURRENTLY commits as it goes.
 */
static void
check_index_drop(DropStmt *stmt)
{
	List	   *indexes = NIL;
	Expiring   *tables = NULL;
	Oid			proxies;
	ListCell   *lc;
	bool		found;
	int			n = 0;
	int			i;

	foreach(lc, stmt->objects)
	{
		Oid			indexoid = RangeVarGetRelid(makeRangeVarFromNameList((List *) lfirst(lc)), NoLock, true);

		if (OidIsValid(indexoid))
			indexes = lappend_oid(indexes, indexoid);
	}
	if (indexes == NIL)
		return;
	PushActiveSnapshot(GetTransactionSnapshot());
	found = scan_expirations(CurrentMemoryContext, &tables, &n, &proxies);
	PopActiveSnapshot();
	for (i = 0; found && i < n; i++)
	{
		Oid			relid = tables[i].relid;
		AttrNumber	attnum = get_attnum(relid, NameStr(tables[i].attname));
		bool		leads = false;

		if (attnum <= 0)
			continue;
		foreach(lc, indexes)
			if (IndexGetRelation(lfirst_oid(lc), true) == relid && index_leads(lfirst_oid(lc), attnum))
				leads = true;
		if (leads && !leading_index(relid, attnum, indexes))
			ereport(ERROR,
					(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
					 errmsg("the rows of \"%s\" expire by its column \"%s\", which no index would lead with", get_rel_name(relid), NameStr(tables[i].attname)),
					 errhint("Create another index on (\"%s\") first, or end its expiry: SELECT kyber.expiry(%s, null).", NameStr(tables[i].attname),
							 quote_literal_cstr(quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid))))));
	}
	list_free(indexes);
}

PG_FUNCTION_INFO_V1(kyber_set_expiry);

/* Names the column whose time ends each row of a table, or ends that. The table's owner may, and any member of the owning role. */
Datum
kyber_set_expiry(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Name		column;
	AttrNumber	attnum;
	Oid			type;

	kyber_refuse_in_worker();
	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("kyber.expiry needs a table")));
	relid = PG_GETARG_OID(0);
	/* Ending it needs no sweeper. */
	if (sweep == NULL && !PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("expiry needs kyber in shared_preload_libraries"),
				 errdetail("A background worker deletes what has expired, and it runs only when kyber is preloaded."),
				 errhint("Add kyber to shared_preload_libraries and restart the server.")));
	if (RecoveryInProgress())
		ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION), errmsg("a standby's rows expire as its primary deletes them"), errhint("Name the column on the primary.")));
	check_expiring(relid);
	/* Held to the end of the transaction, so that the table stays what was checked. */
	LockRelationOid(relid, AccessShareLock);
	check_expiring(relid);
	if (PG_ARGISNULL(1))
	{
		Oid			types[] = {OIDOID};
		Datum		values[] = {ObjectIdGetDatum(relid)};

		(void) kyber_write_as_owner("expirations", "delete from kyber.expirations where relid = $1::regclass", 1, types, values);
		PG_RETURN_NULL();
	}
	column = PG_GETARG_NAME(1);
	attnum = get_attnum(relid, NameStr(*column));
	if (attnum == InvalidAttrNumber)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("column \"%s\" of relation \"%s\" does not exist", NameStr(*column), get_rel_name(relid))));
	if (attnum < 0)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is a system column, which ends no row", NameStr(*column))));
	type = get_atttype(relid, attnum);
	if (getBaseType(type) != TIMESTAMPTZOID)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("column \"%s\" is %s, and a row's time to expire is a timestamptz", NameStr(*column), format_type_be(type)),
				 errdetail("A timestamp without a time zone is one moment in one zone and another in the next.")));
	if (!leading_index(relid, attnum, NIL))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("no index of \"%s\" leads with \"%s\", so each sweep would read the whole table", get_rel_name(relid), NameStr(*column)),
				 errhint("CREATE INDEX ON %s (%s) first.", quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid)), quote_identifier(NameStr(*column)))));
	{
		Oid			types[] = {OIDOID, NAMEOID};
		Datum		values[] = {ObjectIdGetDatum(relid), PG_GETARG_DATUM(1)};

		/* By name, which a dump and its restore keep, where a column's number can change. */
		(void) kyber_write_as_owner("expirations", "insert into kyber.expirations (relid, attname) values ($1::regclass, $2) on conflict (relid) do update set attname = excluded.attname", 2, types, values);
	}
	PG_RETURN_DATUM(PG_GETARG_DATUM(1));
}

PG_FUNCTION_INFO_V1(kyber_check_altered);

/* Whether a table forces row-level security, as the statement left it. */
static bool
forces_row_security(Oid relid)
{
	HeapTuple	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	bool		forces = false;

	if (HeapTupleIsValid(tuple))
	{
		forces = ((Form_pg_class) GETSTRUCT(tuple))->relforcerowsecurity;
		ReleaseSysCache(tuple);
	}
	return forces;
}

/*
 * An event trigger at the end of ALTER TABLE. A rename of the column a table's rows expire by is
 * followed, in the table and in the tables that inherit it, which take the same rename. A change that
 * leaves such a table with no timestamptz column of that name is refused, and so is forcing its
 * row-level security, which kyber.expiry refuses too: its rows would stop expiring.
 */
Datum
kyber_check_altered(PG_FUNCTION_ARGS)
{
	Expiring   *tables = NULL;
	int			n = 0;
	Oid			proxies;
	Oid		   *objids;
	AttrNumber *subids;
	int			ncommands;
	int			c;
	bool		found;

	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		ereport(ERROR, (errcode(ERRCODE_E_R_I_E_TRIGGER_PROTOCOL_VIOLATED), errmsg("kyber.check_altered is called as an event trigger only")));
	/* As the statement left it: a column it dropped has taken its row with it (kyber_forget_dropped). */
	CommandCounterIncrement();
	PushCopiedSnapshot(ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot());
	UpdateActiveSnapshotCommandId();
	found = scan_expirations(CurrentMemoryContext, &tables, &n, &proxies);
	PopActiveSnapshot();
	if (!found || n == 0)
		PG_RETURN_NULL();
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "kyber: SPI_connect failed");
	if (SPI_execute("select c.objid, c.objsubid::int2 from pg_catalog.pg_event_trigger_ddl_commands() c where c.classid = 'pg_catalog.pg_class'::pg_catalog.regclass", true, 0) != SPI_OK_SELECT)
		elog(ERROR, "kyber: reading the commands of ALTER TABLE failed");
	ncommands = (int) SPI_processed;
	objids = SPI_palloc(sizeof(Oid) * Max(ncommands, 1));
	subids = SPI_palloc(sizeof(AttrNumber) * Max(ncommands, 1));
	for (c = 0; c < ncommands; c++)
	{
		bool		isnull;

		objids[c] = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[c], SPI_tuptable->tupdesc, 1, &isnull));
		subids[c] = DatumGetInt16(SPI_getbinval(SPI_tuptable->vals[c], SPI_tuptable->tupdesc, 2, &isnull));
	}
	SPI_finish();

	for (c = 0; c < ncommands; c++)
	{
		/* A rename reports the column it renamed; nothing else ALTER TABLE does names a column. */
		char	   *renamed = subids[c] > 0 ? get_attname(objids[c], subids[c], true) : NULL;
		List	   *rels = find_all_inheritors(objids[c], NoLock, NULL);
		ListCell   *lc;

		foreach(lc, rels)
		{
			Oid			relid = lfirst_oid(lc);
			int			i;

			for (i = 0; i < n; i++)
			{
				AttrNumber	attnum;

				if (tables[i].relid != relid)
					continue;
				attnum = get_attnum(relid, NameStr(tables[i].attname));
				if (attnum == InvalidAttrNumber && renamed != NULL && get_attnum(relid, renamed) > 0)
				{
					NameData	newname;
					Oid			types[] = {OIDOID, NAMEOID};
					Datum		values[2];

					namestrcpy(&newname, renamed);
					values[0] = ObjectIdGetDatum(relid);
					values[1] = NameGetDatum(&newname);
					(void) kyber_write_as_owner("expirations", "update kyber.expirations set attname = $2 where relid = $1::regclass", 2, types, values);
					tables[i].attname = newname;
					attnum = get_attnum(relid, renamed);
				}
				if (attnum <= 0 || getBaseType(get_atttype(relid, attnum)) != TIMESTAMPTZOID)
					ereport(ERROR,
							(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
							 errmsg("the rows of \"%s\" expire by its column \"%s\", which would no longer be a timestamptz column", get_rel_name(relid), NameStr(tables[i].attname)),
							 errhint("End that first: SELECT kyber.expiry(%s, null).", quote_literal_cstr(quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid))))));
				/* Its owner's deletes would go through its policies, which may hide every row. */
				if (forces_row_security(relid))
					ereport(ERROR,
							(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
							 errmsg("the rows of \"%s\" expire by its owner's deletes, which forced row-level security would put through its policies", get_rel_name(relid)),
							 errhint("End that first: SELECT kyber.expiry(%s, null).", quote_literal_cstr(quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), get_rel_name(relid))))));
			}
		}
	}
	PG_RETURN_NULL();
}

/* ---------- kyber.connection_id */

/* The unique index on a column alone, or InvalidOid. */
static Oid
unique_index_on(Relation rel, AttrNumber attnum)
{
	List	   *indexes = RelationGetIndexList(rel);
	ListCell   *lc;
	Oid			found = InvalidOid;

	foreach(lc, indexes)
	{
		HeapTuple	it = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(lfirst_oid(lc)));

		if (HeapTupleIsValid(it))
		{
			Form_pg_index index = (Form_pg_index) GETSTRUCT(it);

			if (index->indisunique && index->indisvalid && index->indnatts == 1 && index->indkey.values[0] == attnum)
				found = index->indexrelid;
			ReleaseSysCache(it);
		}
	}
	list_free(indexes);
	return found;
}

PG_FUNCTION_INFO_V1(kyber_connection_id);

/*
 * The connection kyber.connection's token names, by the token's SHA-256 in kyber.connections: null
 * when the setting is empty, an error when it names no open connection. As a column's default, it
 * gives each row the connection that wrote it; a policy that checks the column against it keeps a
 * session from writing for a connection whose token it does not hold.
 */
Datum
kyber_connection_id(PG_FUNCTION_ARGS)
{
	const char *token = connection_token;
	uint8		digest[PG_SHA256_DIGEST_LENGTH];
	pg_cryptohash_ctx *ctx;
	bytea	   *hash;
	Oid			ns;
	Oid			relid;
	Relation	rel;
	AttrNumber	idatt;
	AttrNumber	hashatt;
	Oid			index;
	ScanKeyData key;
	SysScanDesc scan;
	HeapTuple	tuple;
	pg_uuid_t  *id = NULL;

	/* A live query that reads it would not learn of the connection's end: the worker reads this table outside the plan. */
	kyber_refuse_in_worker();
	if (token == NULL || token[0] == '\0')
		PG_RETURN_NULL();
	ctx = pg_cryptohash_create(PG_SHA256);
	if (pg_cryptohash_init(ctx) < 0 || pg_cryptohash_update(ctx, (const uint8 *) token, strlen(token)) < 0 ||
		pg_cryptohash_final(ctx, digest, sizeof(digest)) < 0)
		elog(ERROR, "kyber: could not hash the connection's token");
	pg_cryptohash_free(ctx);
	hash = palloc(VARHDRSZ + sizeof(digest));
	SET_VARSIZE(hash, VARHDRSZ + sizeof(digest));
	memcpy(VARDATA(hash), digest, sizeof(digest));

	ns = get_namespace_oid("kyber", true);
	relid = OidIsValid(ns) ? get_relname_relid("connections", ns) : InvalidOid;
	if (!OidIsValid(relid))
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("kyber.connections does not exist"), errhint("ALTER EXTENSION kyber UPDATE.")));
	idatt = get_attnum(relid, "id");
	hashatt = get_attnum(relid, "token_hash");
	rel = table_open(relid, AccessShareLock);
	/* Read only as the install script made it. */
	if (idatt <= 0 || hashatt <= 0 || TupleDescAttr(RelationGetDescr(rel), idatt - 1)->atttypid != UUIDOID ||
		TupleDescAttr(RelationGetDescr(rel), hashatt - 1)->atttypid != BYTEAOID ||
		!OidIsValid(index = unique_index_on(rel, hashatt)))
		elog(ERROR, "kyber: kyber.connections is not as kyber made it");
	ScanKeyInit(&key, hashatt, BTEqualStrategyNumber, F_BYTEAEQ, PointerGetDatum(hash));
	scan = systable_beginscan(rel, index, true, ActiveSnapshotSet() ? GetActiveSnapshot() : NULL, 1, &key);
	tuple = systable_getnext(scan);
	if (HeapTupleIsValid(tuple))
	{
		bool		isnull;
		Datum		value = heap_getattr(tuple, idatt, RelationGetDescr(rel), &isnull);

		if (!isnull)
		{
			id = palloc(sizeof(pg_uuid_t));
			memcpy(id, DatumGetUUIDP(value), sizeof(pg_uuid_t));
		}
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
	if (id == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("kyber.connection names no open connection"),
				 errdetail("It was closed, or its proxy lapsed, and its rows went with it."),
				 errhint("Open another with kyber.open_connection().")));
	PG_RETURN_UUID_P(id);
}

/* kyber.server()'s "expiry": this database's sweeper, while it runs, and the rows it has deleted since it started. */
void
kyber_sweep_json(StringInfo s)
{
	pid_t		pid = 0;
	uint64		swept = 0;
	int			i;

	if (sweep == NULL)
		return;
	SpinLockAcquire(&sweep->mutex);
	for (i = 0; i < kyber_max_databases; i++)
		if (sweep->slots[i].dboid == MyDatabaseId)
		{
			pid = sweep->slots[i].pid;
			swept = sweep->slots[i].swept;
		}
	SpinLockRelease(&sweep->mutex);
	appendStringInfo(s, ",\"expiry\":{\"sweeper\":");
	if (pid != 0)
		appendStringInfo(s, "%d", (int) pid);
	else
		appendStringInfoString(s, "null");
	appendStringInfo(s, ",\"swept\":" UINT64_FORMAT "}", swept);
}
