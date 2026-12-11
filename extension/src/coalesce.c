/*
 * Coalesced writes: a table with a loss window can also be coalesced, and its writes are then held
 * and written once per window, the newest row for each key of its primary key.
 *
 *   kyber.loss_window(regclass, interval, coalesced => true)
 *
 * The executor hook here takes a coalesced table's INSERT or DELETE before it writes anything: an
 * INSERT's rows, as its plan builds them, and the key a DELETE names, go into the transaction's
 * memory, and the statement reports them as its rows. A transaction that holds such writes writes
 * nothing else. At its commit they join its database's queue in shared memory, and the database's
 * sweeper (sweep.c) writes the queue once the oldest of them has waited its table's window: each
 * key's newest row as an upsert, or a delete by the key, as the role that wrote it under the
 * settings it had, in one transaction that waits for its flush. Live queries read that commit as
 * they read any other.
 *
 * A foreign key's action, COPY and TRUNCATE write a coalesced table at once, as any other table.
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/parallel.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_database.h"
#include "catalog/pg_index.h"
#include "catalog/pg_operator.h"
#include "catalog/namespace.h"
#include "common/hashfn.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "optimizer/planner.h"
#include "parser/parse_coerce.h"
#include "parser/parsetree.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "tcop/utility.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/dsa.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "kyber.h"

/* How many committed transactions of coalesced writes may wait for their window across the server. */
#define COALESCE_UNITS 8192
/* How long a queue whose writing failed waits before it is tried again. */
#define RETRY_MS 100

/* One committed transaction's writes, waiting in its database's queue. */
typedef struct CoalesceUnit
{
	int			next;			/* the next in its queue, or on the free list; -1 for none */
	dsa_pointer data;			/* its records, as the transaction held them */
	Size		bytes;			/* counted against kyber.coalesce_memory */
	TimestampTz due;			/* its commit plus the shortest window it wrote */
} CoalesceUnit;

/* A database's queue: its units in the order they committed. */
typedef struct CoalesceQueue
{
	Oid			dboid;			/* InvalidOid: free */
	int			head;
	int			tail;
	int			reserved;		/* units taken at pre-commit, not yet queued or given back */
	TimestampTz due;			/* the earliest any queued unit is due; 0 for none */
	Latch	   *ticker;			/* its sweeper's, while one runs */
} CoalesceQueue;

typedef struct KyberCoalesce
{
	slock_t		mutex;			/* the queues, the units' links and the free list */
	LWLock		area_lock;
	int			tranche;
	bool		area_ready;
	dsa_handle	area_handle;
	int			free;
	pg_atomic_uint64 bytes;
	pg_atomic_uint64 applied;
	pg_atomic_uint64 dropped;
	CoalesceUnit units[COALESCE_UNITS];
	CoalesceQueue queues[FLEXIBLE_ARRAY_MEMBER];	/* kyber.max_databases of them */
} KyberCoalesce;

#define KYBER_COALESCE_SIZE() add_size(offsetof(KyberCoalesce, queues), mul_size(kyber_max_databases, sizeof(CoalesceQueue)))

static KyberCoalesce *co = NULL;
static dsa_area *area = NULL;

static int	kyber_coalesce_memory = 64;

/* Set by the sweeper, whose own writes to a coalesced table, its upserts and expiry's deletes, are written at once. */
bool		kyber_in_sweeper = false;

/*
 * A record of what a transaction holds, followed by its data: for a write, the row as a
 * MinimalTuple (for a delete, the key's columns and nulls); for settings, names and values, each
 * ending in a zero byte. Records are MAXALIGNed, and a write names the settings it was made under by
 * their record's place from the start, so a unit's copy of them reads the same.
 */
typedef struct HeldRecord
{
	uint32		len;			/* the whole record's */
	uint8		kind;
	Oid			relid;
	Oid			userid;
	uint32		shape;			/* of the table as the row was written (table_shape); a settings record's length */
	uint32		settings;
} HeldRecord;

#define HELD_HEADER MAXALIGN(sizeof(HeldRecord))
#define HELD_UPSERT 1
#define HELD_DELETE 2
#define HELD_SETTINGS 3
#define HELD_DONE 4				/* a write the sweeper has written, dropped or seen replaced */

/* This transaction's records, in TopTransactionContext, and what reading them needs. */
static StringInfo held = NULL;
static int	held_count = 0;		/* writes among them */
static Oid	held_first = InvalidOid;	/* the first table written, for an error */
static int64 held_window = 0;	/* the shortest window among the tables written */
static uint64 held_cuts = 0;	/* how many times a rolled-back subtransaction took records back */
static int	last_settings = -1;

/* Where each subtransaction's records start: a rolled-back one takes back every record from its own start. */
typedef struct HeldMark
{
	SubTransactionId subid;
	int			offset;
	int			count;
} HeldMark;

static HeldMark *marks = NULL;
static int	nmarks = 0;
static int	marks_cap = 0;

/*
 * What else the transaction wrote, one for each subtransaction that did: a rolled-back one takes its
 * own back, and a committed one passes it to its parent. In TopTransactionContext.
 */
typedef struct OtherWrite
{
	SubTransactionId subid;
	Oid			relid;			/* the table written, or whose rows were locked; none for a utility statement */
	const char *what;			/* "wrote", "locked rows of", or the utility statement's command */
} OtherWrite;

static OtherWrite *others = NULL;
static int	nothers = 0;
static int	others_cap = 0;

/* Taken at pre-commit, queued at commit. */
static int	pending_unit = -1;
static int	pending_queue = -1;

/* A statement whose writes are held: found by the ModifyTable it took. */
typedef struct CoalesceStmt
{
	struct CoalesceStmt *next;
	PlanState  *ps;
	Relation	rel;
	Oid			userid;
	uint32		shape;
	int64		window;
	bool		is_delete;
	bool		done;
	int			nkeys;
	AttrNumber *keyatts;
	Oid		   *opfamilies;
	Oid		   *opcintypes;
	Oid			pkindex;
	List	  **keyexprs;		/* a DELETE's key: for each column of the primary key, the values it is equal to */
	FmgrInfo   *keyeq;			/* each key column's equality, to hold two values of one column against each other */
	Oid		   *keycoll;
	int			settings;
	uint64		settings_cuts;
	MemoryContext rowcxt;
	Datum	   *values;
	bool	   *isnull;
} CoalesceStmt;

static CoalesceStmt *stmts = NULL;

static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static planner_hook_type prev_planner = NULL;
static ProcessUtility_hook_type prev_process_utility = NULL;
#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request = NULL;
#endif
static shmem_startup_hook_type prev_shmem_startup = NULL;

/* ---------- shared memory */

#if PG_VERSION_NUM >= 150000
static void
coalesce_shmem_request(void)
{
	if (prev_shmem_request)
		prev_shmem_request();
	RequestAddinShmemSpace(MAXALIGN(KYBER_COALESCE_SIZE()));
}
#endif

static void
coalesce_shmem_startup(void)
{
	bool		found;
	int			i;

	if (prev_shmem_startup)
		prev_shmem_startup();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	co = ShmemInitStruct("kyber coalesced writes", KYBER_COALESCE_SIZE(), &found);
	if (!found)
	{
		memset(co, 0, KYBER_COALESCE_SIZE());
		SpinLockInit(&co->mutex);
#if PG_VERSION_NUM >= 190000
		co->tranche = LWLockNewTrancheId("kyber coalesce");
#else
		co->tranche = LWLockNewTrancheId();
#endif
		LWLockInitialize(&co->area_lock, co->tranche);
		pg_atomic_init_u64(&co->bytes, 0);
		pg_atomic_init_u64(&co->applied, 0);
		pg_atomic_init_u64(&co->dropped, 0);
		for (i = 0; i < COALESCE_UNITS; i++)
		{
			co->units[i].next = i + 1 < COALESCE_UNITS ? i + 1 : -1;
			co->units[i].data = InvalidDsaPointer;
		}
		co->free = 0;
		for (i = 0; i < kyber_max_databases; i++)
		{
			co->queues[i].head = -1;
			co->queues[i].tail = -1;
		}
	}
#if PG_VERSION_NUM < 190000
	LWLockRegisterTranche(co->tranche, "kyber coalesce");
#endif
	LWLockRelease(AddinShmemInitLock);
}

static Size
memory_limit(void)
{
	return (Size) kyber_coalesce_memory * 1024 * 1024;
}

/* The area that holds queued units, made by the first process that needs it and kept for the server's life; each process maps it once. */
static void
attach_area(void)
{
	MemoryContext old;

	if (area != NULL)
		return;
	old = MemoryContextSwitchTo(TopMemoryContext);
	LWLockAcquire(&co->area_lock, LW_EXCLUSIVE);
	if (co->area_ready)
		area = dsa_attach(co->area_handle);
	else
	{
		area = dsa_create(co->tranche);
		dsa_pin(area);
		co->area_handle = dsa_get_handle(area);
		co->area_ready = true;
	}
	dsa_pin_mapping(area);
	LWLockRelease(&co->area_lock);
	MemoryContextSwitchTo(old);
}

/* Memory from the area, or invalid. A shared memory device that is full raises an error with the area's lock held, and is the same answer. */
static dsa_pointer
try_allocate(Size size)
{
	MemoryContext cxt = CurrentMemoryContext;
	volatile dsa_pointer p = InvalidDsaPointer;

	static Size limit = 0;

	/* Twice the budget, as kyber.delivery_memory's area: its segments grow by doubling. */
	if (limit != memory_limit() * 2)
	{
		limit = memory_limit() * 2;
		dsa_set_size_limit(area, limit);
	}
	PG_TRY();
	{
		p = dsa_allocate_extended(area, size, DSA_ALLOC_HUGE | DSA_ALLOC_NO_OOM);
	}
	PG_CATCH();
	{
		ErrorData  *e;

		MemoryContextSwitchTo(cxt);
		e = CopyErrorData();
		FlushErrorState();
		LWLockReleaseAll();
		ereport(LOG, (errmsg("kyber: could not grow the shared memory of coalesced writes: %s", e->message)));
		FreeErrorData(e);
	}
	PG_END_TRY();
	return p;
}

/* A database's queue, or -1. Under the mutex. */
static int
find_queue(Oid dboid, bool claim)
{
	int			i;

	for (i = 0; i < kyber_max_databases; i++)
		if (co->queues[i].dboid == dboid)
			return i;
	if (!claim)
		return -1;
	for (i = 0; i < kyber_max_databases; i++)
		if (co->queues[i].dboid == InvalidOid)
		{
			CoalesceQueue *q = &co->queues[i];

			q->dboid = dboid;
			q->head = -1;
			q->tail = -1;
			q->reserved = 0;
			q->due = 0;
			q->ticker = NULL;
			return i;
		}
	return -1;
}

/* Lets a queue go once nothing is in it, on its way to it, or reading it. Under the mutex. */
static void
release_queue(CoalesceQueue *q)
{
	if (q->head < 0 && q->reserved == 0 && q->ticker == NULL)
	{
		q->dboid = InvalidOid;
		q->due = 0;
	}
}

/* ---------- what a transaction holds */

static void
note_subtransaction(void)
{
	SubTransactionId sub = GetCurrentSubTransactionId();

	if (nmarks > 0 && marks[nmarks - 1].subid == sub)
		return;
	if (nmarks == marks_cap)
	{
		marks_cap = Max(8, marks_cap * 2);
		marks = marks ? repalloc(marks, sizeof(HeldMark) * marks_cap) : MemoryContextAlloc(TopTransactionContext, sizeof(HeldMark) * marks_cap);
	}
	marks[nmarks].subid = sub;
	marks[nmarks].offset = held->len;
	marks[nmarks].count = held_count;
	nmarks++;
}

static int
append_record(uint8 kind, Oid relid, Oid userid, uint32 shape, int settings, const void *data, uint32 datalen)
{
	uint32		len = MAXALIGN(HELD_HEADER + datalen);
	int			offset = held->len;
	HeldRecord *r;

	/* Refused as it passes what every transaction's together may take, not grown to Postgres's limit first. */
	if ((Size) held->len + len > memory_limit())
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("kyber has no room for this transaction's coalesced writes"),
				 errdetail("Coalesced writes waiting for their window may take kyber.coalesce_memory (%d MB) across the server, and this transaction's alone pass it.", kyber_coalesce_memory),
				 errhint("Raise kyber.coalesce_memory, or write these rows in smaller transactions.")));
	enlargeStringInfo(held, len);
	r = (HeldRecord *) (held->data + offset);
	memset(held->data + offset, 0, len);
	r->len = len;
	r->kind = kind;
	r->relid = relid;
	r->userid = userid;
	r->shape = shape;
	r->settings = settings;
	memcpy(held->data + offset + HELD_HEADER, data, datalen);
	held->len += len;
	held->data[held->len] = '\0';
	return offset;
}

/* A custom setting and its value, as a write is applied under it. */
typedef struct CustomSetting
{
	const char *name;
	const char *value;
} CustomSetting;

static int
custom_setting_cmp(const void *a, const void *b)
{
	return strcmp(((const CustomSetting *) a)->name, ((const CustomSetting *) b)->name);
}

/*
 * The custom settings that have a value: the placeholders Postgres keeps for names no extension
 * defines, such as request.jwt.claims, that are not at their default. A parallel worker gets the
 * same from its leader. One at its default, which no one has set in its scope, reads as the empty
 * string in the writer's session and is not there in the sweeper's.
 */
static int
sorted_custom_settings(CustomSetting **out)
{
	CustomSetting *found;
	int			n;
	int			count = 0;
	int			i;
#if PG_VERSION_NUM >= 160000
	struct config_generic **vars = get_guc_variables(&n);
#else
	struct config_generic **vars = get_guc_variables();

	n = GetNumConfigOptions();
#endif
	found = palloc(sizeof(CustomSetting) * Max(n, 1));
	for (i = 0; i < n; i++)
		if ((vars[i]->flags & GUC_CUSTOM_PLACEHOLDER) && vars[i]->source != PGC_S_DEFAULT)
		{
			found[count].name = vars[i]->name;
			found[count].value = GetConfigOption(vars[i]->name, true, false);
			count++;
		}
#if PG_VERSION_NUM >= 160000
	pfree(vars);
#endif
	*out = found;
	return count;
}

#if PG_VERSION_NUM >= 160000
/*
 * From 16, listing every setting sorts all of them, which took 27 us a write on 18. Only
 * SerializeGUCState walks the list of those not at their default, writing the copy a parallel worker
 * restores, so they are read from it: a name, its value and its file, each ending in a zero byte;
 * the file's line where there is a file; then the source, context and role. That layout is the same
 * from 15 to 19. Each name read must be a setting, and each read must end inside the copy, or the
 * sorted list is the answer.
 */
static int
custom_settings(CustomSetting **out, char **storage)
{
	Size		size = EstimateGUCStateSpace();
	char	   *copy = palloc(size);
	Size		actual;
	char	   *p;
	char	   *stop;
	CustomSetting *found = palloc(sizeof(CustomSetting) * 8);
	int			count = 0;
	int			cap = 8;

	SerializeGUCState(size, copy);
	memcpy(&actual, copy, sizeof(actual));
	if (actual > size - sizeof(actual))
		goto sorted;
	p = copy + sizeof(actual);
	stop = p + actual;
	while (p < stop)
	{
		const char *name = p;
		const char *value;
		const char *file;
		Size		len;
		struct config_generic *gconf;

		len = strnlen(p, stop - p);
		if (len == (Size) (stop - p))
			goto sorted;
		p += len + 1;
		value = p;
		len = strnlen(p, stop - p);
		if (len == (Size) (stop - p))
			goto sorted;
		p += len + 1;
		file = p;
		len = strnlen(p, stop - p);
		if (len == (Size) (stop - p))
			goto sorted;
		p += len + 1;
		if (file[0])
			p += sizeof(int);
		p += sizeof(GucSource) + sizeof(GucContext) + sizeof(Oid);
		if (p > stop)
			goto sorted;
		gconf = find_option(name, false, true, DEBUG1);
		if (gconf == NULL)
			goto sorted;
		if (!(gconf->flags & GUC_CUSTOM_PLACEHOLDER))
			continue;
		if (count == cap)
		{
			cap *= 2;
			found = repalloc(found, sizeof(CustomSetting) * cap);
		}
		found[count].name = name;
		found[count].value = value;
		count++;
	}
	*out = found;
	*storage = copy;
	return count;

sorted:
	pfree(found);
	pfree(copy);
	*storage = NULL;
	return sorted_custom_settings(out);
}
#else
/* Before 16, Postgres keeps its settings in an array, sorted once, which is cheap to walk. */
static int
custom_settings(CustomSetting **out, char **storage)
{
	*storage = NULL;
	return sorted_custom_settings(out);
}
#endif

static void
add_setting(StringInfo s, const char *name, const char *value)
{
	appendBinaryStringInfo(s, name, strlen(name) + 1);
	appendBinaryStringInfo(s, value ? value : "", strlen(value ? value : "") + 1);
}

/*
 * The settings a write is applied under, as a record: search_path, kyber.connection and every custom
 * setting, with their values now. The last record is used again where they are the same.
 */
static int
capture_settings(void)
{
	StringInfoData s;
	const char *connection = GetConfigOption("kyber.connection", true, false);
	CustomSetting *custom;
	char	   *storage;
	int			n;
	int			i;
	int			offset;

	initStringInfo(&s);
	add_setting(&s, "search_path", namespace_search_path);
	if (connection && connection[0])
		add_setting(&s, "kyber.connection", connection);
	/* In one order, so that writes under the same settings share a record and a group. */
	n = custom_settings(&custom, &storage);
	qsort(custom, n, sizeof(CustomSetting), custom_setting_cmp);
	for (i = 0; i < n; i++)
		add_setting(&s, custom[i].name, custom[i].value);
	pfree(custom);
	if (storage)
		pfree(storage);
	if (last_settings >= 0 && last_settings < held->len)
	{
		HeldRecord *r = (HeldRecord *) (held->data + last_settings);

		if (r->shape == (uint32) s.len && memcmp(held->data + last_settings + HELD_HEADER, s.data, s.len) == 0)
		{
			pfree(s.data);
			return last_settings;
		}
	}
	/* A settings record's shape is its length. */
	offset = append_record(HELD_SETTINGS, InvalidOid, InvalidOid, (uint32) s.len, 0, s.data, s.len);
	last_settings = offset;
	pfree(s.data);
	return offset;
}

static MinimalTuple
form_minimal(TupleDesc desc, Datum *values, bool *isnull)
{
#if PG_VERSION_NUM >= 180000
	return heap_form_minimal_tuple(desc, values, isnull, 0);
#else
	return heap_form_minimal_tuple(desc, values, isnull);
#endif
}

/* Holds a statement's write: its row, or its key among nulls. */
static void
hold(CoalesceStmt *cs, uint8 kind, MinimalTuple tuple)
{
	Oid			relid = RelationGetRelid(cs->rel);

	if (held == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

		held = makeStringInfo();
		MemoryContextSwitchTo(old);
	}
	note_subtransaction();
	if (cs->settings < 0 || cs->settings_cuts != held_cuts)
	{
		cs->settings = capture_settings();
		cs->settings_cuts = held_cuts;
	}
	(void) append_record(kind, relid, cs->userid, cs->shape, cs->settings, tuple, tuple->t_len);
	held_count++;
	if (!OidIsValid(held_first))
		held_first = relid;
	if (held_window == 0 || cs->window < held_window)
		held_window = cs->window;
}

static void
reset_held(void)
{
	held = NULL;
	held_count = 0;
	held_first = InvalidOid;
	held_window = 0;
	last_settings = -1;
	marks = NULL;
	nmarks = 0;
	marks_cap = 0;
	pending_unit = -1;
	pending_queue = -1;
	stmts = NULL;
	others = NULL;
	nothers = 0;
	others_cap = 0;
}

/* Notes a write of anything but a coalesced table's held rows, which a transaction holding them may not make. */
static void
note_other_write(Oid relid, const char *what)
{
	SubTransactionId sub = GetCurrentSubTransactionId();

	if (nothers > 0 && others[nothers - 1].subid == sub)
		return;
	if (nothers == others_cap)
	{
		others_cap = Max(4, others_cap * 2);
		others = others ? repalloc(others, sizeof(OtherWrite) * others_cap) : MemoryContextAlloc(TopTransactionContext, sizeof(OtherWrite) * others_cap);
	}
	others[nothers].subid = sub;
	others[nothers].relid = relid;
	others[nothers].what = what;
	nothers++;
}

/* Whether a utility statement can write: all but those that read, set, lock, or run their statements through the executor, which notes their writes itself. */
static bool
utility_writes(Node *n)
{
	switch (nodeTag(n))
	{
		case T_TransactionStmt:
		case T_VariableSetStmt:
		case T_VariableShowStmt:
		case T_PrepareStmt:
		case T_ExecuteStmt:
		case T_DeallocateStmt:
		case T_DeclareCursorStmt:
		case T_FetchStmt:
		case T_ClosePortalStmt:
		case T_ExplainStmt:
		case T_LockStmt:
		case T_ListenStmt:
		case T_UnlistenStmt:
		case T_NotifyStmt:
		case T_DiscardStmt:
		case T_CallStmt:
		case T_DoStmt:
		case T_LoadStmt:
		case T_ConstraintsSetStmt:
		case T_CheckPointStmt:
		case T_VacuumStmt:
			return false;
		case T_CopyStmt:
			return ((CopyStmt *) n)->is_from;
		default:
			return true;
	}
}

static void
coalesce_process_utility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree, ProcessUtilityContext context, ParamListInfo params, QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	if (co != NULL && !kyber_in_sweeper && !IsParallelWorker() && utility_writes(pstmt->utilityStmt))
		note_other_write(InvalidOid, CreateCommandName(pstmt->utilityStmt));
	if (prev_process_utility)
		prev_process_utility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
}

/* ---------- the statement */

/* What a row's columns and a table's primary key were, so that a row is written only to the table it was read for. */
static uint32
table_shape(Relation rel, int nkeys, const AttrNumber *keyatts)
{
	TupleDesc	desc = RelationGetDescr(rel);
	uint32		h = hash_uint32((uint32) desc->natts);
	int			i;

	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		h = hash_combine(h, hash_uint32(att->attisdropped ? InvalidOid : att->atttypid));
		h = hash_combine(h, hash_uint32((uint32) att->atttypmod));
		h = hash_combine(h, hash_uint32((uint32) ((att->attgenerated << 8) | att->attidentity)));
	}
	for (i = 0; i < nkeys; i++)
		h = hash_combine(h, hash_uint32((uint32) keyatts[i]));
	return h;
}

/* The primary key's columns, each one's operator family and its input type; false for a table with none. */
static bool
primary_key(Relation rel, Oid *pkindex, int *nkeys, AttrNumber **keyatts, Oid **opfamilies, Oid **opcintypes)
{
	Relation	index;
	int			i;

	list_free(RelationGetIndexList(rel));
	*pkindex = rel->rd_pkindex;
	if (!OidIsValid(*pkindex))
		return false;
	index = index_open(*pkindex, AccessShareLock);
	*nkeys = index->rd_index->indnkeyatts;
	*keyatts = palloc(sizeof(AttrNumber) * *nkeys);
	*opfamilies = palloc(sizeof(Oid) * *nkeys);
	*opcintypes = palloc(sizeof(Oid) * *nkeys);
	for (i = 0; i < *nkeys; i++)
	{
		(*keyatts)[i] = index->rd_index->indkey.values[i];
		(*opfamilies)[i] = index->rd_opfamily[i];
		(*opcintypes)[i] = index->rd_opcintype[i];
	}
	index_close(index, AccessShareLock);
	return true;
}

static int
key_position(CoalesceStmt *cs, AttrNumber attno)
{
	int			i;

	for (i = 0; i < cs->nkeys; i++)
		if (cs->keyatts[i] == attno)
			return i;
	return -1;
}

static void
refuse_statement(const char *name, const char *msg, const char *detail, const char *hint)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("\"%s\" is coalesced, so %s", name, msg),
			 detail ? errdetail("%s", detail) : 0,
			 hint ? errhint("%s", hint) : 0));
}

static void
refuse_delete(const char *name)
{
	refuse_statement(name, "a DELETE names one row by every column of its primary key",
					 "A delete is held until the table's window passes, by the key it names, so its WHERE is one equality for each column of the primary key and nothing else.",
					 "End its coalescing to delete by anything else: SELECT kyber.loss_window(<table>, <window>).");
}

/* An INSERT's rows are the plan's, column for column (ExecInitInsertProjection), and ON CONFLICT replaces the whole row of the same primary key. */
static void
check_insert(ModifyTable *node, CoalesceStmt *cs, const char *name)
{
	TupleDesc	desc = RelationGetDescr(cs->rel);
	int			ncols = 0;
	ListCell   *lc;
	ListCell   *lcol;
	Bitmapset  *set = NULL;
	int			i;

	foreach(lc, outerPlan(node)->targetlist)
		if (!((TargetEntry *) lfirst(lc))->resjunk)
			ncols++;
	if (ncols != desc->natts || ncols != list_length(outerPlan(node)->targetlist))
		elog(ERROR, "kyber: an INSERT's plan for \"%s\" does not give its columns", name);
	if (node->onConflictAction == ONCONFLICT_NONE)
		return;
	if (node->onConflictAction == ONCONFLICT_NOTHING || node->onConflictWhere != NULL || !list_member_oid(node->arbiterIndexes, cs->pkindex))
		refuse_statement(name, "an INSERT's ON CONFLICT is on its primary key, and sets every column from EXCLUDED",
						 "Its writes are held until its window passes, and the newest row for a key then replaces the row there.",
						 "INSERT … ON CONFLICT (<primary key>) DO UPDATE SET <each column> = EXCLUDED.<column>, or a plain INSERT, which does the same.");
	forboth(lc, node->onConflictSet, lcol, node->onConflictCols)
	{
		Node	   *expr = (Node *) ((TargetEntry *) lfirst(lc))->expr;
		AttrNumber	attno = (AttrNumber) lfirst_int(lcol);

		if (IsA(expr, Var) && (((Var *) expr)->varno == INNER_VAR || ((Var *) expr)->varno == node->exclRelRTI) && ((Var *) expr)->varattno == attno)
			set = bms_add_member(set, attno);
	}
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		if (att->attisdropped || att->attgenerated || att->attidentity == ATTRIBUTE_IDENTITY_ALWAYS || key_position(cs, att->attnum) >= 0)
			continue;
		if (!bms_is_member(att->attnum, set))
			refuse_statement(name, "an INSERT's ON CONFLICT is on its primary key, and sets every column from EXCLUDED",
							 psprintf("Its writes are held until its window passes, and the newest row for a key then replaces the row there, so \"%s\" must be set to EXCLUDED.%s.",
									  NameStr(att->attname), quote_identifier(NameStr(att->attname))),
							 NULL);
	}
}

static bool
exec_param_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Param) && ((Param *) node)->paramkind != PARAM_EXTERN)
		return true;
	return expression_tree_walker(node, exec_param_walker, context);
}

/* Whether a condition is an equality of a key column with a value the statement fixes: its column's place in the key, or -1. */
static int
key_equality(Node *qual, Index rti, int nkeys, const AttrNumber *keyatts, const Oid *opfamilies, Node **value)
{
	OpExpr	   *op = (OpExpr *) qual;
	Node	   *left;
	Node	   *right;
	Var		   *var;
	Node	   *other;
	int			k;

	if (!IsA(qual, OpExpr) || list_length(op->args) != 2)
		return -1;
	left = linitial(op->args);
	right = lsecond(op->args);
	while (IsA(left, RelabelType))
		left = (Node *) ((RelabelType *) left)->arg;
	while (IsA(right, RelabelType))
		right = (Node *) ((RelabelType *) right)->arg;
	if (IsA(left, Var) && ((Var *) left)->varno == rti && ((Var *) left)->varlevelsup == 0)
	{
		var = (Var *) left;
		other = lsecond(op->args);
	}
	else if (IsA(right, Var) && ((Var *) right)->varno == rti && ((Var *) right)->varlevelsup == 0)
	{
		var = (Var *) right;
		other = linitial(op->args);
	}
	else
		return -1;
	for (k = 0; k < nkeys && keyatts[k] != var->varattno; k++)
		;
	if (k == nkeys || get_op_opfamily_strategy(op->opno, opfamilies[k]) != BTEqualStrategyNumber)
		return -1;
	if (contain_var_clause(other) || contain_volatile_functions(other) || contain_subplans(other) || exec_param_walker(other, NULL))
		return -1;
	*value = other;
	return k;
}

static void
flatten_and(Node *node, List **out)
{
	if (node != NULL && is_andclause(node))
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) node)->args)
			flatten_and(lfirst(lc), out);
	}
	else if (node != NULL)
		*out = lappend(*out, node);
}

/*
 * A DELETE of a coalesced table, as written: its WHERE is one equality for each column of the
 * primary key, against a value the statement fixes, and nothing else. Checked as it is planned,
 * before row-level security adds its policies' conditions, which the plan does not tell apart.
 */
static void
check_delete_query(Query *parse, Oid relid)
{
	Relation	rel = table_open(relid, NoLock);
	const char *name = pstrdup(RelationGetRelationName(rel));
	Oid			pkindex;
	int			nkeys;
	AttrNumber *keyatts;
	Oid		   *opfamilies;
	Oid		   *opcintypes;
	bool	   *seen;
	List	   *quals = NIL;
	ListCell   *lc;
	int			k;

	if (!primary_key(rel, &pkindex, &nkeys, &keyatts, &opfamilies, &opcintypes))
	{
		table_close(rel, NoLock);
		return;
	}
	table_close(rel, NoLock);
	if (list_length(parse->jointree->fromlist) != 1 || !IsA(linitial(parse->jointree->fromlist), RangeTblRef) ||
		((RangeTblRef *) linitial(parse->jointree->fromlist))->rtindex != parse->resultRelation)
		refuse_delete(name);
	flatten_and(parse->jointree->quals, &quals);
	seen = palloc0(sizeof(bool) * nkeys);
	foreach(lc, quals)
	{
		Node	   *value;

		k = key_equality(lfirst(lc), parse->resultRelation, nkeys, keyatts, opfamilies, &value);
		if (k < 0 || seen[k])
			refuse_delete(name);
		seen[k] = true;
	}
	for (k = 0; k < nkeys; k++)
		if (!seen[k])
			refuse_delete(name);
}

/*
 * A DELETE's key, from its plan: each column's equalities with values the statement fixes. Its WHERE
 * was checked as it was planned (check_delete_query); any other condition in the plan is a policy's,
 * which the sweeper's delete meets again as the role that wrote it.
 */
static void
check_delete(ModifyTable *node, ModifyTableState *mt, CoalesceStmt *cs, const char *name)
{
	Plan	   *sub = outerPlan(node);
	Index		rti = linitial_int(node->resultRelations);
	TupleDesc	desc = RelationGetDescr(cs->rel);
	bool		policies = cs->rel->rd_rel->relrowsecurity;
	List	   *quals;
	ListCell   *lc;
	int			i;

	quals = NIL;
	switch (nodeTag(sub))
	{
		case T_SeqScan:
			quals = sub->qual;
			break;
		case T_IndexScan:
			quals = list_concat_copy(((IndexScan *) sub)->indexqualorig, sub->qual);
			break;
		case T_BitmapHeapScan:
			quals = list_concat_copy(((BitmapHeapScan *) sub)->bitmapqualorig, sub->qual);
			break;
		default:
			refuse_delete(name);
			return;
	}
	if (((Scan *) sub)->scanrelid != rti)
		refuse_delete(name);
	cs->keyexprs = palloc0(sizeof(List *) * cs->nkeys);
	foreach(lc, quals)
	{
		Node	   *value;
		int			k = key_equality(lfirst(lc), rti, cs->nkeys, cs->keyatts, cs->opfamilies, &value);
		Oid			type;

		if (k < 0)
		{
			if (!policies)
				refuse_delete(name);
			continue;
		}
		/* The value as the column's type, which the operator's family compares it with as it is. */
		type = TupleDescAttr(desc, cs->keyatts[k] - 1)->atttypid;
		if (exprType(value) != type)
			value = coerce_to_target_type(NULL, value, exprType(value), type, -1, COERCION_IMPLICIT, COERCE_IMPLICIT_CAST, -1);
		if (value == NULL)
			refuse_statement(name, "a DELETE's key is of its columns' types",
							 psprintf("The value given for \"%s\" is not of its type, %s, and has no implicit cast to it.",
									  NameStr(TupleDescAttr(desc, cs->keyatts[k] - 1)->attname), format_type_be(type)),
							 NULL);
		cs->keyexprs[k] = lappend(cs->keyexprs[k], ExecInitExpr((Expr *) value, &mt->ps));
	}
	for (i = 0; i < cs->nkeys; i++)
		if (cs->keyexprs[i] == NIL)
			refuse_delete(name);
	cs->is_delete = true;
}

/*
 * An INSERT replaces the row of its key, as INSERT … ON CONFLICT DO UPDATE does, and the sweeper
 * writes it so: the role needs what that needs, SELECT on the key and UPDATE on every other column.
 */
static void
check_upsert_privileges(CoalesceStmt *cs, const char *name)
{
	TupleDesc	desc = RelationGetDescr(cs->rel);
	Oid			relid = RelationGetRelid(cs->rel);
	bool		select_all = pg_class_aclcheck(relid, cs->userid, ACL_SELECT) == ACLCHECK_OK;
	bool		update_all = pg_class_aclcheck(relid, cs->userid, ACL_UPDATE) == ACLCHECK_OK;
	int			i;

	if (select_all && update_all)
		return;
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);
		bool		key = key_position(cs, att->attnum) >= 0;
		AclMode		mode = key ? ACL_SELECT : ACL_UPDATE;

		if (att->attisdropped || att->attgenerated || (!key && att->attidentity == ATTRIBUTE_IDENTITY_ALWAYS))
			continue;
		if ((key ? select_all : update_all) || pg_attribute_aclcheck(relid, att->attnum, cs->userid, mode) == ACLCHECK_OK)
			continue;
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("\"%s\" is coalesced, so an INSERT on it needs %s on \"%s\"", name, key ? "SELECT" : "UPDATE", NameStr(att->attname)),
				 errdetail("Its newest row for a key replaces the row there, as INSERT … ON CONFLICT DO UPDATE does, which needs SELECT on the primary key and UPDATE on every other column.")));
	}
}

static void
forget_stmt(void *arg)
{
	CoalesceStmt **p;

	for (p = &stmts; *p != NULL; p = &(*p)->next)
		if (*p == arg)
		{
			*p = ((CoalesceStmt *) arg)->next;
			return;
		}
}

static void
hold_row(CoalesceStmt *cs, TupleTableSlot *slot)
{
	TupleDesc	desc = RelationGetDescr(cs->rel);
	MemoryContext old = MemoryContextSwitchTo(cs->rowcxt);
	MinimalTuple tuple;
	int			i;

	slot_getallattrs(slot);
	for (i = 0; i < desc->natts; i++)
	{
		cs->values[i] = slot->tts_values[i];
		cs->isnull[i] = slot->tts_isnull[i];
		/* A value stored elsewhere, which can be gone by the time the row is written, is copied in. */
		if (!cs->isnull[i] && TupleDescAttr(desc, i)->attlen == -1 &&
			VARATT_IS_EXTERNAL(DatumGetPointer(cs->values[i])) && !VARATT_IS_EXTERNAL_EXPANDED(DatumGetPointer(cs->values[i])))
			cs->values[i] = PointerGetDatum(detoast_external_attr((struct varlena *) DatumGetPointer(cs->values[i])));
	}
	tuple = form_minimal(desc, cs->values, cs->isnull);
	hold(cs, HELD_UPSERT, tuple);
	MemoryContextSwitchTo(old);
	MemoryContextReset(cs->rowcxt);
}

/* Whether two values of a key column are equal, by its operator family's equality. */
static bool
key_values_equal(CoalesceStmt *cs, int k, Datum a, Datum b)
{
	if (cs->keyeq == NULL)
	{
		cs->keyeq = MemoryContextAllocZero(GetMemoryChunkContext(cs), sizeof(FmgrInfo) * cs->nkeys);
		cs->keycoll = MemoryContextAllocZero(GetMemoryChunkContext(cs), sizeof(Oid) * cs->nkeys);
	}
	if (!OidIsValid(cs->keyeq[k].fn_oid))
	{
		Form_pg_attribute att = TupleDescAttr(RelationGetDescr(cs->rel), cs->keyatts[k] - 1);
		Oid			opno = get_opfamily_member(cs->opfamilies[k], cs->opcintypes[k], cs->opcintypes[k], BTEqualStrategyNumber);

		if (!OidIsValid(opno))
			elog(ERROR, "kyber: no equality operator in family %u for type %u", cs->opfamilies[k], cs->opcintypes[k]);
		fmgr_info_cxt(get_opcode(opno), &cs->keyeq[k], GetMemoryChunkContext(cs));
		cs->keycoll[k] = att->attcollation;
	}
	return DatumGetBool(FunctionCall2Coll(&cs->keyeq[k], cs->keycoll[k], a, b));
}

/* A DELETE's key, held as the key's columns among nulls. Where two of a column's equalities give different values, it names no row. */
static void
hold_key(CoalesceStmt *cs, EState *estate)
{
	TupleDesc	desc = RelationGetDescr(cs->rel);
	ExprContext *econtext = GetPerTupleExprContext(estate);
	MemoryContext old;
	MinimalTuple tuple;
	int			i;

	for (i = 0; i < desc->natts; i++)
		cs->isnull[i] = true;
	for (i = 0; i < cs->nkeys; i++)
	{
		AttrNumber	attno = cs->keyatts[i];
		ListCell   *lc;
		bool		first = true;

		foreach(lc, cs->keyexprs[i])
		{
			bool		isnull;
			Datum		value = ExecEvalExprSwitchContext(lfirst(lc), econtext, &isnull);

			/* An equality with null holds for no row, and so do two that disagree. */
			if (isnull || (!first && !key_values_equal(cs, i, cs->values[attno - 1], value)))
			{
				ResetExprContext(econtext);
				return;
			}
			if (first)
				cs->values[attno - 1] = value;
			first = false;
		}
		cs->isnull[attno - 1] = false;
	}
	old = MemoryContextSwitchTo(cs->rowcxt);
	for (i = 0; i < cs->nkeys; i++)
	{
		AttrNumber	attno = cs->keyatts[i];

		if (TupleDescAttr(desc, attno - 1)->attlen == -1 && VARATT_IS_EXTERNAL(DatumGetPointer(cs->values[attno - 1])) &&
			!VARATT_IS_EXTERNAL_EXPANDED(DatumGetPointer(cs->values[attno - 1])))
			cs->values[attno - 1] = PointerGetDatum(detoast_external_attr((struct varlena *) DatumGetPointer(cs->values[attno - 1])));
	}
	tuple = form_minimal(desc, cs->values, cs->isnull);
	hold(cs, HELD_DELETE, tuple);
	MemoryContextSwitchTo(old);
	MemoryContextReset(cs->rowcxt);
	ResetExprContext(econtext);
	estate->es_processed++;
}

/* The ModifyTable of a statement whose writes are held: it reads its rows, or its key, and writes nothing. */
static TupleTableSlot *
coalesce_exec(PlanState *pstate)
{
	CoalesceStmt *cs;

	for (cs = stmts; cs != NULL && cs->ps != pstate; cs = cs->next)
		;
	if (cs == NULL)
		elog(ERROR, "kyber: a coalesced write's statement is lost");
	if (cs->done)
		return NULL;
	cs->done = true;
	if (cs->is_delete)
		hold_key(cs, pstate->state);
	else
	{
		PlanState  *sub = outerPlanState(pstate);

		for (;;)
		{
			TupleTableSlot *slot;

			CHECK_FOR_INTERRUPTS();
			slot = ExecProcNode(sub);
			if (TupIsNull(slot))
				break;
			hold_row(cs, slot);
			pstate->state->es_processed++;
		}
	}
	return NULL;
}

/* Takes a statement that writes a coalesced table, or refuses it. */
static void
take_statement(QueryDesc *queryDesc, Oid relid, int64 window, int nresults)
{
	PlannedStmt *stmt = queryDesc->plannedstmt;
	const char *name = get_rel_name(relid);
	ModifyTable *node;
	ModifyTableState *mt;
	CoalesceStmt *cs;
	MemoryContextCallback *callback;
	MemoryContext old;

	if (nresults != 1 || stmt->hasModifyingCTE || !IsA(stmt->planTree, ModifyTable) || queryDesc->planstate == NULL || !IsA(queryDesc->planstate, ModifyTableState))
		refuse_statement(name, "a statement that writes it writes nothing else",
						 "Its writes are held until its window passes, and written then in a transaction of their own.",
						 NULL);
	node = (ModifyTable *) stmt->planTree;
	mt = (ModifyTableState *) queryDesc->planstate;
	if (node->operation != CMD_INSERT && node->operation != CMD_DELETE)
		refuse_statement(name, node->operation == CMD_UPDATE ? "it takes no UPDATE" : "it takes no MERGE",
						 "Its writes are held until its window passes, so a statement that reads its rows to change them would read values a newer write has replaced.",
						 "Write the whole row: INSERT … ON CONFLICT (<primary key>) DO UPDATE SET <each column> = EXCLUDED.<column>.");
	if (node->returningLists != NIL)
		refuse_statement(name, "a write to it returns no rows",
						 "Its writes are held until its window passes, after this statement ends.",
						 NULL);
	old = MemoryContextSwitchTo(queryDesc->estate->es_query_cxt);
	cs = palloc0(sizeof(CoalesceStmt));
	cs->rel = mt->resultRelInfo->ri_RelationDesc;
	if (!primary_key(cs->rel, &cs->pkindex, &cs->nkeys, &cs->keyatts, &cs->opfamilies, &cs->opcintypes))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("\"%s\" is coalesced, and has no primary key to keep its rows by", name),
				 errhint("Add one, or end its coalescing: SELECT kyber.loss_window(<table>, <window>).")));
	if (cs->rel->rd_rules != NULL)
		refuse_statement(name, "it takes no writes while it has rules",
						 "Its writes are written with INSERT … ON CONFLICT when its window passes, which a table with rules does not take.",
						 "Drop its rules, or end its coalescing: SELECT kyber.loss_window(<table>, <window>).");
	cs->userid = GetUserId();
	cs->shape = table_shape(cs->rel, cs->nkeys, cs->keyatts);
	cs->window = window;
	cs->settings = -1;
	if (node->operation == CMD_INSERT)
	{
		check_insert(node, cs, name);
		check_upsert_privileges(cs, name);
	}
	else
		check_delete(node, mt, cs, name);
	cs->values = palloc(sizeof(Datum) * RelationGetDescr(cs->rel)->natts);
	cs->isnull = palloc(sizeof(bool) * RelationGetDescr(cs->rel)->natts);
	cs->rowcxt = AllocSetContextCreate(queryDesc->estate->es_query_cxt, "kyber coalesced row", ALLOCSET_SMALL_SIZES);
	cs->ps = &mt->ps;
	cs->next = stmts;
	stmts = cs;
	callback = palloc(sizeof(MemoryContextCallback));
	callback->func = forget_stmt;
	callback->arg = cs;
	MemoryContextRegisterResetCallback(queryDesc->estate->es_query_cxt, callback);
	ExecSetExecProcNode(&mt->ps, coalesce_exec);
	MemoryContextSwitchTo(old);
}

static void
coalesce_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	PlannedStmt *stmt = queryDesc->plannedstmt;
	Oid			relid = InvalidOid;
	int64		window = 0;
	int			nresults = 0;
	ListCell   *mark;
#if PG_VERSION_NUM < 190000
	ListCell   *lc;
#endif

	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
	if ((eflags & EXEC_FLAG_EXPLAIN_ONLY) || kyber_in_sweeper || IsParallelWorker() || co == NULL)
		return;
	/* A row lock writes the row: noted, for a transaction that holds coalesced writes, as any other write is. */
	foreach(mark, stmt->rowMarks)
	{
		PlanRowMark *rc = (PlanRowMark *) lfirst(mark);

		if (RowMarkRequiresRowShareLock(rc->markType))
		{
			note_other_write(rt_fetch(rc->rti, stmt->rtable)->relid, "locked rows of");
			break;
		}
	}
	if ((stmt->commandType == CMD_SELECT && !stmt->hasModifyingCTE) || stmt->commandType == CMD_UTILITY)
		return;
#if PG_VERSION_NUM >= 190000
	{
		int			rti = -1;

		while ((rti = bms_next_member(stmt->resultRelationRelids, rti)) >= 0)
		{
			Oid			r = rt_fetch(rti, stmt->rtable)->relid;
			int64		w = OidIsValid(r) ? kyber_table_coalesced(r) : 0;

			nresults++;
			if (w == 0)
				note_other_write(r, "wrote");
			else if (!OidIsValid(relid))
			{
				relid = r;
				window = w;
			}
		}
	}
#else
	foreach(lc, stmt->resultRelations)
	{
		Oid			r = rt_fetch(lfirst_int(lc), stmt->rtable)->relid;
		int64		w = OidIsValid(r) ? kyber_table_coalesced(r) : 0;

		nresults++;
		if (w == 0)
			note_other_write(r, "wrote");
		else if (!OidIsValid(relid))
		{
			relid = r;
			window = w;
		}
	}
#endif
	if (!OidIsValid(relid))
		return;
	/* A foreign key's action, which ri_triggers.c alone runs so, writes at once, as on any table. */
	if (InNoForceRLSOperation())
		return;
	take_statement(queryDesc, relid, window, nresults);
}

/* Checks a DELETE of a coalesced table as written, before row-level security adds to it. */
static PlannedStmt *
#if PG_VERSION_NUM >= 190000
coalesce_planner(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params, ExplainState *es)
#else
coalesce_planner(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params)
#endif
{
	if (parse->commandType == CMD_DELETE && parse->resultRelation > 0 && co != NULL && !kyber_in_sweeper && !IsParallelWorker() && !InNoForceRLSOperation())
	{
		RangeTblEntry *rte = rt_fetch(parse->resultRelation, parse->rtable);

		if (rte->rtekind == RTE_RELATION && kyber_table_coalesced(rte->relid) > 0)
			check_delete_query(parse, rte->relid);
	}
#if PG_VERSION_NUM >= 190000
	return prev_planner ? prev_planner(parse, query_string, cursor_options, bound_params, es) : standard_planner(parse, query_string, cursor_options, bound_params, es);
#else
	return prev_planner ? prev_planner(parse, query_string, cursor_options, bound_params) : standard_planner(parse, query_string, cursor_options, bound_params);
#endif
}

/* ---------- the transaction */

static void
take_room(void)
{
	Size		bytes = held->len;
	CoalesceUnit *u = NULL;
	HeapTuple	db;
	bool		template;
	int			q;
	int			unit;
	int			units_waiting = 0;
	dsa_pointer p;

	if (nothers > 0)
	{
		const char *other = OidIsValid(others[0].relid) ? get_rel_name(others[0].relid) : NULL;

		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("a transaction that writes the coalesced table \"%s\" writes nothing else", get_rel_name(held_first)),
				 OidIsValid(others[0].relid) ?
				 errdetail("It also %s \"%s\". Its coalesced writes are held until their window passes, and written then in a transaction of their own, so its other writes would commit without them.",
						   others[0].what, other ? other : "a table it dropped") :
				 errdetail("It also ran %s. Its coalesced writes are held until their window passes, and written then in a transaction of their own, so its other writes would commit without them.",
						   others[0].what),
				 errhint("Commit the other writes in a transaction of their own.")));
	}
	db = SearchSysCache1(DATABASEOID, ObjectIdGetDatum(MyDatabaseId));
	template = HeapTupleIsValid(db) && ((Form_pg_database) GETSTRUCT(db))->datistemplate;
	if (HeapTupleIsValid(db))
		ReleaseSysCache(db);
	if (template)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("a template database takes no coalesced writes"),
				 errdetail("CREATE DATABASE copies a template only with no session in it, so no sweeper runs there to write them.")));
	SpinLockAcquire(&co->mutex);
	q = find_queue(MyDatabaseId, true);
	unit = q >= 0 ? co->free : -1;
	if (unit >= 0)
	{
		co->free = co->units[unit].next;
		co->queues[q].reserved++;
		pending_queue = q;
		pending_unit = unit;
		u = &co->units[unit];
		u->next = -1;
		u->data = InvalidDsaPointer;
		u->bytes = 0;
	}
	else if (q >= 0)
	{
		units_waiting = COALESCE_UNITS;
		release_queue(&co->queues[q]);
	}
	SpinLockRelease(&co->mutex);
	if (q < 0)
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("kyber has no room for this database's coalesced writes"),
				 errdetail("Each database with coalesced writes waiting takes one of kyber.max_databases (%d), and every one is taken.", kyber_max_databases)));
	if (unit < 0)
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("kyber has no room for another transaction of coalesced writes"),
				 errdetail("%d transactions of them wait for their window across the server.", units_waiting),
				 errhint("Look for a sweeper that cannot keep up in kyber.server().")));
	if (pg_atomic_add_fetch_u64(&co->bytes, bytes) > memory_limit())
	{
		pg_atomic_sub_fetch_u64(&co->bytes, bytes);
		ereport(ERROR,
				(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
				 errmsg("kyber has no room for this transaction's coalesced writes"),
				 errdetail("Coalesced writes waiting for their window may take kyber.coalesce_memory (%d MB) across the server.", kyber_coalesce_memory),
				 errhint("Raise kyber.coalesce_memory, or look for a sweeper that cannot keep up in kyber.server().")));
	}
	u->bytes = bytes;
	attach_area();
	p = try_allocate(bytes);
	if (!DsaPointerIsValid(p))
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("kyber could not get shared memory for this transaction's coalesced writes")));
	memcpy(dsa_get_address(area, p), held->data, bytes);
	u->data = p;
}

/* At commit, which may not fail: the unit joins its queue, and its sweeper is told, or asked for. */
static void
queue_unit(void)
{
	CoalesceUnit *u = &co->units[pending_unit];
	CoalesceQueue *q = &co->queues[pending_queue];
	Latch	   *wake = NULL;
	bool		running;

	u->due = GetCurrentTimestamp() + held_window;
	u->next = -1;
	SpinLockAcquire(&co->mutex);
	if (q->tail >= 0)
		co->units[q->tail].next = pending_unit;
	else
		q->head = pending_unit;
	q->tail = pending_unit;
	q->reserved--;
	if (q->due == 0 || u->due < q->due)
	{
		q->due = u->due;
		wake = q->ticker;
	}
	running = q->ticker != NULL;
	SpinLockRelease(&co->mutex);
	if (wake)
		SetLatch(wake);
	if (!running)
		kyber_want_sweeper(MyDatabaseId);
}

static void
give_back(void)
{
	CoalesceUnit *u = &co->units[pending_unit];

	if (DsaPointerIsValid(u->data))
		dsa_free(area, u->data);
	if (u->bytes > 0)
		pg_atomic_sub_fetch_u64(&co->bytes, u->bytes);
	u->data = InvalidDsaPointer;
	u->bytes = 0;
	SpinLockAcquire(&co->mutex);
	u->next = co->free;
	co->free = pending_unit;
	co->queues[pending_queue].reserved--;
	release_queue(&co->queues[pending_queue]);
	SpinLockRelease(&co->mutex);
}

static void
coalesce_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
			if (held_count > 0)
				take_room();
			break;
		case XACT_EVENT_PRE_PREPARE:
			if (held_count > 0)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("a transaction that writes the coalesced table \"%s\" cannot be prepared", get_rel_name(held_first)),
						 errdetail("Its writes are held in this server's memory until its window passes.")));
			break;
		case XACT_EVENT_COMMIT:
			if (pending_unit >= 0)
				queue_unit();
			reset_held();
			break;
		case XACT_EVENT_ABORT:
			if (pending_unit >= 0)
				give_back();
			reset_held();
			break;
		case XACT_EVENT_PREPARE:
			reset_held();
			break;
		default:
			break;
	}
}

/* A rolled-back subtransaction takes back what it held, and what its own subtransactions did. */
static void
coalesce_subxact_callback(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	int			i;

	for (i = 0; i < nothers && others[i].subid < mySubid; i++)
		;
	if (i < nothers && event == SUBXACT_EVENT_ABORT_SUB)
		nothers = i;
	else if (i < nothers && event == SUBXACT_EVENT_COMMIT_SUB)
	{
		/* Its parent's now: one for the parent is enough. */
		others[i].subid = parentSubid;
		nothers = i > 0 && others[i - 1].subid == parentSubid ? i : i + 1;
	}
	if (event != SUBXACT_EVENT_ABORT_SUB || held == NULL)
		return;
	for (i = 0; i < nmarks; i++)
		if (marks[i].subid >= mySubid)
		{
			held->len = marks[i].offset;
			held->data[held->len] = '\0';
			held_count = marks[i].count;
			nmarks = i;
			held_cuts++;
			if (last_settings >= held->len)
				last_settings = -1;
			return;
		}
}

/* Preloaded only, and with the sweeper (sweep.c), which writes what is held. */
void
kyber_coalesce_init(void)
{
	DefineCustomIntVariable("kyber.coalesce_memory",
							"The most coalesced writes waiting for their window may hold in shared memory, across the server.",
							"It grows on use, from nothing. A transaction whose writes would pass it fails at its commit.",
							&kyber_coalesce_memory, 64, 1, MAX_KILOBYTES / 1024, PGC_SIGHUP, GUC_UNIT_MB, NULL, NULL, NULL);
	if (!process_shared_preload_libraries_in_progress || IsBinaryUpgrade)
		return;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = coalesce_ExecutorStart;
	prev_planner = planner_hook;
	planner_hook = coalesce_planner;
	prev_process_utility = ProcessUtility_hook;
	ProcessUtility_hook = coalesce_process_utility;
	RegisterXactCallback(coalesce_xact_callback, NULL);
	RegisterSubXactCallback(coalesce_subxact_callback, NULL);
#if PG_VERSION_NUM >= 150000
	prev_shmem_request = shmem_request_hook;
	shmem_request_hook = coalesce_shmem_request;
#else
	RequestAddinShmemSpace(MAXALIGN(KYBER_COALESCE_SIZE()));
#endif
	prev_shmem_startup = shmem_startup_hook;
	shmem_startup_hook = coalesce_shmem_startup;
}

/* ---------- the sweeper's side */

static int	my_queue = -1;

/* The sweeper of a database starts reading its queue, or stops; stopping, whether anything is left for the next. */
bool
kyber_coalesce_ticker(Oid dboid, bool on)
{
	bool		waiting = false;

	if (co == NULL)
		return false;
	SpinLockAcquire(&co->mutex);
	if (on)
	{
		my_queue = find_queue(dboid, true);
		if (my_queue >= 0)
			co->queues[my_queue].ticker = MyLatch;
	}
	else if (my_queue >= 0)
	{
		CoalesceQueue *q = &co->queues[my_queue];

		q->ticker = NULL;
		waiting = q->head >= 0 || q->reserved > 0;
		release_queue(q);
		my_queue = -1;
	}
	SpinLockRelease(&co->mutex);
	return waiting;
}

/* When the sweeper's queue is next due, or 0 for nothing queued. */
TimestampTz
kyber_coalesce_due(void)
{
	TimestampTz due;

	if (co == NULL || my_queue < 0)
		return 0;
	SpinLockAcquire(&co->mutex);
	due = co->queues[my_queue].head >= 0 ? co->queues[my_queue].due : 0;
	SpinLockRelease(&co->mutex);
	return due;
}

/* Whether anything is queued for the sweeper's database, or on its way. */
bool
kyber_coalesce_waiting(void)
{
	bool		waiting;

	if (co == NULL || my_queue < 0)
		return false;
	SpinLockAcquire(&co->mutex);
	waiting = co->queues[my_queue].head >= 0 || co->queues[my_queue].reserved > 0;
	SpinLockRelease(&co->mutex);
	return waiting;
}

/* Frees a chain of units. */
static void
free_units(int head)
{
	int			i;
	int			tail = -1;
	uint64		bytes = 0;

	for (i = head; i >= 0; i = co->units[i].next)
	{
		if (DsaPointerIsValid(co->units[i].data))
			dsa_free(area, co->units[i].data);
		bytes += co->units[i].bytes;
		co->units[i].data = InvalidDsaPointer;
		co->units[i].bytes = 0;
		tail = i;
	}
	if (bytes > 0)
		pg_atomic_sub_fetch_u64(&co->bytes, bytes);
	if (tail < 0)
		return;
	SpinLockAcquire(&co->mutex);
	co->units[tail].next = co->free;
	co->free = head;
	SpinLockRelease(&co->mutex);
}

/* A dropped database's queue, which nothing will write. Its sweeper has ended by now. */
void
kyber_coalesce_discard(Oid dboid)
{
	int			q;
	int			head = -1;

	if (co == NULL)
		return;
	SpinLockAcquire(&co->mutex);
	q = find_queue(dboid, false);
	if (q >= 0)
	{
		head = co->queues[q].head;
		co->queues[q].head = -1;
		co->queues[q].tail = -1;
		co->queues[q].due = 0;
		release_queue(&co->queues[q]);
	}
	SpinLockRelease(&co->mutex);
	if (head >= 0)
	{
		attach_area();
		free_units(head);
	}
}

/* A table as the sweeper writes it: its statements, prepared once and kept while its shape and name hold. */
typedef struct ApplyTable
{
	Oid			relid;
	bool		gone;			/* no such table in this apply */
	uint32		shape;
	char	   *name;
	Relation	rel;			/* open for this apply */
	int			nkeys;
	AttrNumber *keyatts;
	int16	   *keylen;
	bool	   *keybyval;
	int			ncols;
	AttrNumber *cols;			/* the upsert's columns, in parameter order */
	SPIPlanPtr	upsert;
	SPIPlanPtr	remove;
	bool		busy;			/* passed over in this apply, its writes kept: locked, or an error that passes */
	char	   *refused;		/* why its statements could not be prepared in this apply, its writes dropped */
	uint64		dropped;		/* in this apply */
	char	   *why;			/* the first reason, for the log */
	uint64		kept;			/* in this apply */
	char	   *kept_why;
	uint64		used;			/* the last apply that read a write of it */
} ApplyTable;

static HTAB *apply_tables = NULL;
static MemoryContext apply_cxt = NULL;
static uint64 applies = 0;

/* What became of a write in an apply. */
typedef enum WriteState
{
	W_LIVE,						/* to be written */
	W_SUPERSEDED,				/* a newer write of its key came after it */
	W_WRITTEN,
	W_DROPPED,					/* its table refused it */
	W_KEPT,						/* its table could not take it yet: it waits for the next apply */
} WriteState;

/* One write of the queue, as read from its unit. */
typedef struct Applied
{
	HeldRecord *rec;
	ApplyTable *table;
	const char *settings;
	uint32		settings_len;
	Datum	   *values;
	bool	   *isnull;
	WriteState	state;
} Applied;

typedef struct KeyId
{
	Oid			relid;
	uint64		hash;
} KeyId;

typedef struct KeyEntry
{
	KeyId		id;
	int			last;
	char	   *image;
	int			len;
} KeyEntry;

static char *
equality_operator(Oid opfamily, Oid type)
{
	Oid			opno = get_opfamily_member(opfamily, type, type, BTEqualStrategyNumber);
	HeapTuple	tuple;
	Form_pg_operator form;
	char	   *name;

	if (!OidIsValid(opno))
		elog(ERROR, "kyber: no equality operator in family %u for type %u", opfamily, type);
	tuple = SearchSysCache1(OPEROID, ObjectIdGetDatum(opno));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for operator %u", opno);
	form = (Form_pg_operator) GETSTRUCT(tuple);
	name = psprintf("OPERATOR(%s.%s)", quote_identifier(get_namespace_name(form->oprnamespace)), NameStr(form->oprname));
	ReleaseSysCache(tuple);
	return name;
}

/* The statements that write a table: an upsert of the whole row on its primary key, and a delete by it. */
static void
prepare_table(ApplyTable *t, Oid *opfamilies, Oid *opcintypes)
{
	TupleDesc	desc = RelationGetDescr(t->rel);
	StringInfoData sql;
	StringInfoData set;
	Oid		   *types = palloc(sizeof(Oid) * Max(desc->natts, 1));
	int			i;
	int			k;

	if (t->upsert)
		SPI_freeplan(t->upsert);
	if (t->remove)
		SPI_freeplan(t->remove);
	t->upsert = NULL;
	t->remove = NULL;
	if (t->cols)
		pfree(t->cols);
	t->cols = NULL;
	t->cols = MemoryContextAlloc(TopMemoryContext, sizeof(AttrNumber) * Max(desc->natts, 1));
	t->ncols = 0;
	initStringInfo(&sql);
	initStringInfo(&set);
	appendStringInfo(&sql, "INSERT INTO %s (", t->name);
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);
		bool		key = false;

		if (att->attisdropped || att->attgenerated)
			continue;
		for (k = 0; k < t->nkeys; k++)
			key |= t->keyatts[k] == att->attnum;
		appendStringInfo(&sql, "%s%s", t->ncols > 0 ? ", " : "", quote_identifier(NameStr(att->attname)));
		/* As its base type, so that a domain's constraints are checked as the row is written, as they would be then. */
		types[t->ncols] = getBaseType(att->atttypid);
		t->cols[t->ncols++] = att->attnum;
		if (!key && att->attidentity != ATTRIBUTE_IDENTITY_ALWAYS)
			appendStringInfo(&set, "%s%s = EXCLUDED.%s", set.len > 0 ? ", " : "", quote_identifier(NameStr(att->attname)), quote_identifier(NameStr(att->attname)));
	}
	appendStringInfoString(&sql, ") OVERRIDING SYSTEM VALUE VALUES (");
	for (i = 0; i < t->ncols; i++)
		appendStringInfo(&sql, "%s$%d", i > 0 ? ", " : "", i + 1);
	appendStringInfoString(&sql, ") ON CONFLICT (");
	for (k = 0; k < t->nkeys; k++)
		appendStringInfo(&sql, "%s%s", k > 0 ? ", " : "", quote_identifier(NameStr(TupleDescAttr(desc, t->keyatts[k] - 1)->attname)));
	if (set.len > 0)
		appendStringInfo(&sql, ") DO UPDATE SET %s", set.data);
	else
		appendStringInfoString(&sql, ") DO NOTHING");
	t->upsert = SPI_prepare(sql.data, t->ncols, types);
	if (t->upsert == NULL)
		elog(ERROR, "kyber: could not prepare the coalesced writes of %s: %s", t->name, SPI_result_code_string(SPI_result));
	SPI_keepplan(t->upsert);
	resetStringInfo(&sql);
	appendStringInfo(&sql, "DELETE FROM ONLY %s WHERE ", t->name);
	for (k = 0; k < t->nkeys; k++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, t->keyatts[k] - 1);

		appendStringInfo(&sql, "%s%s %s $%d", k > 0 ? " AND " : "", quote_identifier(NameStr(att->attname)),
						 equality_operator(opfamilies[k], opcintypes[k]), k + 1);
		types[k] = att->atttypid;
	}
	t->remove = SPI_prepare(sql.data, t->nkeys, types);
	if (t->remove == NULL)
		elog(ERROR, "kyber: could not prepare the coalesced deletes of %s: %s", t->name, SPI_result_code_string(SPI_result));
	SPI_keepplan(t->remove);
}

static bool passing(ErrorData *e);

/*
 * Prepares a table's statements, which a table can refuse, as one with rules does INSERT … ON
 * CONFLICT: its writes are dropped with the reason, or kept for an error that passes, and the
 * others' written. Prepared again at the next apply.
 */
static void
prepare_in_subtransaction(ApplyTable *t, Oid *opfamilies, Oid *opcintypes)
{
	MemoryContext cxt = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	int			interrupts = InterruptHoldoffCount;
	int			cancels = QueryCancelHoldoffCount;

	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(cxt);
	PG_TRY();
	{
		prepare_table(t, opfamilies, opcintypes);
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(cxt);
		CurrentResourceOwner = owner;
	}
	PG_CATCH();
	{
		ErrorData  *e;

		/* The error zeroed both. */
		InterruptHoldoffCount = interrupts;
		QueryCancelHoldoffCount = cancels;
		MemoryContextSwitchTo(cxt);
		e = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(cxt);
		CurrentResourceOwner = owner;
		if (t->upsert)
			SPI_freeplan(t->upsert);
		if (t->remove)
			SPI_freeplan(t->remove);
		t->upsert = NULL;
		t->remove = NULL;
		if (passing(e))
		{
			t->busy = true;
			t->kept_why = MemoryContextStrdup(apply_cxt, e->message);
		}
		else
			t->refused = MemoryContextStrdup(apply_cxt, e->message);
		FreeErrorData(e);
	}
	PG_END_TRY();
}

/* A table as it is now, for the writes that name it: open, and its statements ready, or gone, or passed over. */
static ApplyTable *
apply_table(Oid relid)
{
	ApplyTable *t;
	bool		found;
	Relation	rel;
	Oid			pkindex;
	int			nkeys;
	AttrNumber *keyatts;
	Oid		   *opfamilies;
	Oid		   *opcintypes;
	uint32		shape;
	char	   *name;
	int			k;

	if (apply_tables == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(ApplyTable);
		ctl.hcxt = TopMemoryContext;
		apply_tables = hash_create("kyber coalesced tables", 16, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	t = hash_search(apply_tables, &relid, HASH_ENTER, &found);
	if (!found)
	{
		memset(((char *) t) + sizeof(Oid), 0, sizeof(ApplyTable) - sizeof(Oid));
		t->rel = NULL;
	}
	t->used = applies;
	if (t->rel != NULL || t->gone || t->busy || t->refused != NULL)
		return t;
	/*
	 * A table that another session holds a lock on against writing it, or waits for one, is passed
	 * over until the next apply, not waited on: a lock on one table holds back no other's writes.
	 */
	if (!ConditionalLockRelationOid(relid, RowExclusiveLock))
	{
		t->busy = true;
		t->kept_why = "another session holds or waits for a lock on it that writing it waits for";
		/* Named for the log, which comes after the transaction: a table it has not opened yet. */
		if (t->name == NULL && (name = get_rel_name(relid)) != NULL)
			t->name = MemoryContextStrdup(TopMemoryContext, quote_qualified_identifier(get_namespace_name(get_rel_namespace(relid)), name));
		return t;
	}
	rel = try_table_open(relid, NoLock);
	if (rel == NULL || rel->rd_rel->relkind != RELKIND_RELATION)
	{
		if (rel != NULL)
			table_close(rel, NoLock);
		t->gone = true;
		return t;
	}
	if (!primary_key(rel, &pkindex, &nkeys, &keyatts, &opfamilies, &opcintypes))
	{
		t->gone = true;
		t->rel = rel;
		return t;
	}
	shape = table_shape(rel, nkeys, keyatts);
	name = quote_qualified_identifier(get_namespace_name(RelationGetNamespace(rel)), RelationGetRelationName(rel));
	t->rel = rel;
	if (t->upsert == NULL || t->shape != shape || t->name == NULL || strcmp(t->name, name) != 0)
	{
		/* Each emptied before the next is made, so that an error between them leaves nothing freed twice. */
		if (t->name)
			pfree(t->name);
		t->name = NULL;
		if (t->keyatts)
			pfree(t->keyatts);
		t->keyatts = NULL;
		if (t->keylen)
			pfree(t->keylen);
		t->keylen = NULL;
		if (t->keybyval)
			pfree(t->keybyval);
		t->keybyval = NULL;
		/* No statement of the old shape outlives an error before the new ones are made. */
		if (t->upsert)
			SPI_freeplan(t->upsert);
		t->upsert = NULL;
		if (t->remove)
			SPI_freeplan(t->remove);
		t->remove = NULL;
		t->name = MemoryContextStrdup(TopMemoryContext, name);
		t->shape = shape;
		t->nkeys = nkeys;
		t->keyatts = MemoryContextAlloc(TopMemoryContext, sizeof(AttrNumber) * nkeys);
		t->keylen = MemoryContextAlloc(TopMemoryContext, sizeof(int16) * nkeys);
		t->keybyval = MemoryContextAlloc(TopMemoryContext, sizeof(bool) * nkeys);
		for (k = 0; k < nkeys; k++)
		{
			Form_pg_attribute att = TupleDescAttr(RelationGetDescr(rel), keyatts[k] - 1);

			t->keyatts[k] = keyatts[k];
			t->keylen[k] = att->attlen;
			t->keybyval[k] = att->attbyval;
		}
		prepare_in_subtransaction(t, opfamilies, opcintypes);
	}
	return t;
}

/* The bytes of a write's key, to find the newest write for each. */
static uint64
key_image(ApplyTable *t, Applied *a, StringInfo buf)
{
	int			k;

	resetStringInfo(buf);
	for (k = 0; k < t->nkeys; k++)
	{
		int			i = t->keyatts[k] - 1;
		Datum		v = a->values[i];

		if (a->isnull[i])
			appendStringInfoChar(buf, 'n');
		else if (t->keybyval[k])
			appendBinaryStringInfo(buf, (const char *) &v, sizeof(Datum));
		else if (t->keylen[k] > 0)
			appendBinaryStringInfo(buf, DatumGetPointer(v), t->keylen[k]);
		else if (t->keylen[k] == -1)
		{
			struct varlena *p = pg_detoast_datum_packed((struct varlena *) DatumGetPointer(v));
			uint32		len = VARSIZE_ANY_EXHDR(p);

			appendBinaryStringInfo(buf, (const char *) &len, sizeof(len));
			appendBinaryStringInfo(buf, VARDATA_ANY(p), len);
		}
		else
			appendBinaryStringInfo(buf, DatumGetCString(v), strlen(DatumGetCString(v)) + 1);
	}
	return hash_bytes_extended((const unsigned char *) buf->data, buf->len, t->relid);
}

/* The writes of a chain of units, in the order they committed, each read against its table as it is now: in the apply's memory, which they outlive SPI's in, to be counted and freed after the commit. */
static Applied *
read_units(int head, int *n)
{
	int			cap = 64;
	Applied    *out = MemoryContextAlloc(apply_cxt, sizeof(Applied) * cap);
	int			i;

	*n = 0;
	for (i = head; i >= 0; i = co->units[i].next)
	{
		char	   *base = dsa_get_address(area, co->units[i].data);
		Size		offset = 0;

		while (offset < co->units[i].bytes)
		{
			HeldRecord *rec = (HeldRecord *) (base + offset);
			Applied    *a;
			ApplyTable *t;
			HeapTupleData tuple;
			MinimalTuple mt;
			HeldRecord *settings;

			offset += rec->len;
			if (rec->kind != HELD_UPSERT && rec->kind != HELD_DELETE)
				continue;
			t = apply_table(rec->relid);
			if (*n == cap)
			{
				cap *= 2;
				out = repalloc(out, sizeof(Applied) * cap);
			}
			a = &out[(*n)++];
			a->rec = rec;
			a->table = t;
			a->values = NULL;
			a->isnull = NULL;
			if (t->busy)
			{
				a->state = W_KEPT;
				t->kept++;
				continue;
			}
			if (t->gone || t->refused != NULL || t->shape != rec->shape)
			{
				a->state = W_DROPPED;
				t->dropped++;
				if (t->why == NULL)
					t->why = t->refused ? t->refused : t->gone ? "the table is gone, or has no primary key" : "its columns or its primary key changed after the write";
				continue;
			}
			settings = (HeldRecord *) (base + rec->settings);
			a->settings = (const char *) settings + HELD_HEADER;
			a->settings_len = settings->shape;
			mt = (MinimalTuple) ((char *) rec + HELD_HEADER);
			tuple.t_len = mt->t_len + MINIMAL_TUPLE_OFFSET;
			tuple.t_data = (HeapTupleHeader) ((char *) mt - MINIMAL_TUPLE_OFFSET);
			ItemPointerSetInvalid(&tuple.t_self);
			tuple.t_tableOid = rec->relid;
			a->values = palloc(sizeof(Datum) * RelationGetDescr(t->rel)->natts);
			a->isnull = palloc(sizeof(bool) * RelationGetDescr(t->rel)->natts);
			heap_deform_tuple(&tuple, RelationGetDescr(t->rel), a->values, a->isnull);
			a->state = W_LIVE;
		}
	}
	return out;
}

/* Keeps the newest write for each key. Two keys a type calls equal with different bytes both stay, and are written in order. */
static void
keep_newest(Applied *writes, int n)
{
	HASHCTL		ctl;
	HTAB	   *keys;
	StringInfoData buf;
	int			i;

	ctl.keysize = sizeof(KeyId);
	ctl.entrysize = sizeof(KeyEntry);
	ctl.hcxt = CurrentMemoryContext;
	keys = hash_create("kyber coalesced keys", Max(n, 16), &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	initStringInfo(&buf);
	for (i = 0; i < n; i++)
	{
		KeyId		key;
		KeyEntry   *e;
		bool		found;

		if (writes[i].state != W_LIVE)
			continue;
		memset(&key, 0, sizeof(key));
		key.relid = writes[i].rec->relid;
		key.hash = key_image(writes[i].table, &writes[i], &buf);
		e = hash_search(keys, &key, HASH_ENTER, &found);
		if (!found)
		{
			e->last = i;
			e->image = palloc(buf.len);
			memcpy(e->image, buf.data, buf.len);
			e->len = buf.len;
		}
		else if (e->len == buf.len && memcmp(e->image, buf.data, buf.len) == 0)
		{
			writes[e->last].state = W_SUPERSEDED;
			e->last = i;
		}
	}
	hash_destroy(keys);
	pfree(buf.data);
}

/* The role and settings writes are applied under, between NewGUCNestLevel and its end. */
typedef struct ApplyGroup
{
	bool		on;
	Oid			userid;
	const char *settings;
	uint32		settings_len;
	int			nest;
	Oid			save_userid;
	int			save_sec_context;
} ApplyGroup;

static void
end_group(ApplyGroup *g)
{
	if (!g->on)
		return;
	AtEOXact_GUC(true, g->nest);
	SetUserIdAndSecContext(g->save_userid, g->save_sec_context);
	g->on = false;
}

/* As the role that wrote, which could have written it then, with its settings: no more than it could do itself. */
static void
start_group(ApplyGroup *g, Applied *a)
{
	const char *p;
	const char *end;

	if (g->on && g->userid == a->rec->userid && g->settings_len == a->settings_len && memcmp(g->settings, a->settings, a->settings_len) == 0)
		return;
	end_group(g);
	if (!SearchSysCacheExists1(AUTHOID, ObjectIdGetDatum(a->rec->userid)))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("the role that wrote it, of OID %u, is gone", a->rec->userid)));
	GetUserIdAndSecContext(&g->save_userid, &g->save_sec_context);
	g->nest = NewGUCNestLevel();
	SetUserIdAndSecContext(a->rec->userid, g->save_sec_context | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
	g->on = true;
	g->userid = a->rec->userid;
	g->settings = a->settings;
	g->settings_len = a->settings_len;
	p = a->settings;
	end = a->settings + a->settings_len;
	while (p < end && *p != '\0')
	{
		const char *name = p;
		const char *value = name + strlen(name) + 1;

		/* One the role may not set, or that this server's setting refuses, is passed over. */
		(void) set_config_option(name, value, PGC_USERSET, PGC_S_SESSION, GUC_ACTION_SAVE, true, DEBUG1, false);
		p = value + strlen(value) + 1;
	}
}

static void
write_one(Applied *a)
{
	ApplyTable *t = a->table;
	/* Zeroed for GCC, which cannot tell that each plan reads only what its loop fills. */
	Datum		params[MaxHeapAttributeNumber] = {0};
	char		nulls[MaxHeapAttributeNumber] = {0};
	int			i;
	int			ret;

	if (a->rec->kind == HELD_UPSERT)
	{
		for (i = 0; i < t->ncols; i++)
		{
			params[i] = a->values[t->cols[i] - 1];
			nulls[i] = a->isnull[t->cols[i] - 1] ? 'n' : ' ';
		}
		ret = SPI_execute_plan(t->upsert, params, nulls, false, 0);
		if (ret != SPI_OK_INSERT)
			elog(ERROR, "kyber: writing a coalesced row of %s failed: %s", t->name, SPI_result_code_string(ret));
	}
	else
	{
		for (i = 0; i < t->nkeys; i++)
		{
			params[i] = a->values[t->keyatts[i] - 1];
			nulls[i] = a->isnull[t->keyatts[i] - 1] ? 'n' : ' ';
		}
		ret = SPI_execute_plan(t->remove, params, nulls, false, 0);
		if (ret != SPI_OK_DELETE)
			elog(ERROR, "kyber: deleting a coalesced row of %s failed: %s", t->name, SPI_result_code_string(ret));
	}
}

/* An error that may pass, which is no refusal of the write: the write is kept for the sweeper's next try. */
static bool
passing(ErrorData *e)
{
	int			category = ERRCODE_TO_CATEGORY(e->sqlerrcode);

	return category == ERRCODE_TRANSACTION_ROLLBACK || category == ERRCODE_OPERATOR_INTERVENTION ||
		category == ERRCODE_INSUFFICIENT_RESOURCES || category == ERRCODE_SYSTEM_ERROR ||
		e->sqlerrcode == ERRCODE_LOCK_NOT_AVAILABLE || e->sqlerrcode == ERRCODE_QUERY_CANCELED;
}

/*
 * Writes the live writes from first to the end in one subtransaction, or only first's where alone.
 * Returns the error that rolled it back, or NULL.
 */
static ErrorData *
write_in_subtransaction(Applied *writes, int first, int n, bool alone)
{
	MemoryContext cxt = CurrentMemoryContext;
	ResourceOwner owner = CurrentResourceOwner;
	int			interrupts = InterruptHoldoffCount;
	int			cancels = QueryCancelHoldoffCount;
	ErrorData  *edata = NULL;

	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(cxt);
	PG_TRY();
	{
		ApplyGroup		g = {0};
		int			i;

		for (i = first; i < (alone ? first + 1 : n); i++)
		{
			if (writes[i].state != W_LIVE)
				continue;
			start_group(&g, &writes[i]);
			write_one(&writes[i]);
		}
		end_group(&g);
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
	return edata;
}

/* When the sweeper last logged a table's dropped or kept writes: each at most once a minute. */
typedef struct Logged
{
	Oid			relid;
	bool		kept;
	TimestampTz at;
} Logged;

static Logged logged[16];

static bool
log_due(Oid relid, bool kept)
{
	TimestampTz now = GetCurrentTimestamp();
	int			oldest = 0;
	int			i;

	for (i = 0; i < lengthof(logged); i++)
	{
		if (logged[i].relid == relid && logged[i].kept == kept && logged[i].at != 0)
		{
			if (!TimestampDifferenceExceeds(logged[i].at, now, 60 * 1000))
				return false;
			logged[i].at = now;
			return true;
		}
		if (logged[i].at < logged[oldest].at)
			oldest = i;
	}
	logged[oldest].relid = relid;
	logged[oldest].kept = kept;
	logged[oldest].at = now;
	return true;
}

/* Whether the last apply kept a write its table could not take yet: the next goes write by write, rather than meet it again first. */
static bool one_by_one = false;

/*
 * Writes the live writes: all in one subtransaction, or, where that fails, each in one of its own.
 * One its table refuses is dropped. One it cannot take yet, for a lock or an error that passes, is
 * kept for the next apply, and a lock waited on passes over the rest of that table's for this one.
 */
static void
write_all(Applied *writes, int n)
{
	bool		kept = false;
	int			i;

	if (!one_by_one)
	{
		ErrorData  *e = write_in_subtransaction(writes, 0, n, false);

		if (e == NULL)
		{
			for (i = 0; i < n; i++)
				if (writes[i].state == W_LIVE)
					writes[i].state = W_WRITTEN;
			return;
		}
		FreeErrorData(e);
	}
	for (i = 0; i < n; i++)
	{
		ApplyTable *t = writes[i].table;
		ErrorData  *e;

		if (writes[i].state != W_LIVE)
			continue;
		if (t->busy)
		{
			writes[i].state = W_KEPT;
			t->kept++;
			continue;
		}
		e = write_in_subtransaction(writes, i, n, true);
		if (e == NULL)
		{
			writes[i].state = W_WRITTEN;
			continue;
		}
		if (passing(e))
		{
			writes[i].state = W_KEPT;
			t->kept++;
			kept = true;
			if (t->kept_why == NULL)
				t->kept_why = MemoryContextStrdup(apply_cxt, e->message);
			if (e->sqlerrcode == ERRCODE_LOCK_NOT_AVAILABLE)
				t->busy = true;
		}
		else
		{
			writes[i].state = W_DROPPED;
			t->dropped++;
			if (t->why == NULL)
				t->why = MemoryContextStrdup(apply_cxt, e->message);
		}
		FreeErrorData(e);
	}
	one_by_one = kept;
}

/* A table the sweeper writes no more, out of its cache. Its statements need no transaction to be freed. */
static void
forget_table(ApplyTable *t)
{
	Oid			relid = t->relid;

	if (t->upsert)
		SPI_freeplan(t->upsert);
	if (t->remove)
		SPI_freeplan(t->remove);
	if (t->name)
		pfree(t->name);
	if (t->keyatts)
		pfree(t->keyatts);
	if (t->keylen)
		pfree(t->keylen);
	if (t->keybyval)
		pfree(t->keybyval);
	if (t->cols)
		pfree(t->cols);
	(void) hash_search(apply_tables, &relid, HASH_REMOVE, NULL);
}

/* Whether a unit still holds a write to try. */
static bool
unit_waits(int u)
{
	char	   *base = dsa_get_address(area, co->units[u].data);
	Size		offset = 0;

	while (offset < co->units[u].bytes)
	{
		HeldRecord *rec = (HeldRecord *) (base + offset);

		if (rec->kind == HELD_UPSERT || rec->kind == HELD_DELETE)
			return true;
		offset += rec->len;
	}
	return false;
}

/*
 * Writes the sweeper's queue once it is due, or now when all: in one transaction that waits for its
 * flush. A write its table cannot take yet waits for the next apply, in its unit; an error that
 * holds back the whole apply sends the whole queue back. Returns whether any write waits.
 */
bool
kyber_coalesce_apply(bool all)
{
	static TimestampTz failed_logged = 0;
	TimestampTz now = GetCurrentTimestamp();
	CoalesceQueue *q;
	int			head;
	int			tail;
	int			interrupts = InterruptHoldoffCount;
	int			cancels = QueryCancelHoldoffCount;
	Applied    *volatile writes = NULL;
	volatile int n = 0;
	volatile bool ok = true;
	MemoryContext old = CurrentMemoryContext;

	if (co == NULL || my_queue < 0)
		return false;
	/* Made before the queue is taken, which nothing may then leave out of reach. */
	if (apply_cxt == NULL)
		apply_cxt = AllocSetContextCreate(TopMemoryContext, "kyber coalesced apply", ALLOCSET_DEFAULT_SIZES);
	q = &co->queues[my_queue];
	SpinLockAcquire(&co->mutex);
	head = q->head;
	tail = q->tail;
	if (head < 0 || (!all && q->due > now))
		head = -1;
	else
	{
		q->head = -1;
		q->tail = -1;
		q->due = 0;
	}
	SpinLockRelease(&co->mutex);
	if (head < 0)
		return false;
	applies++;
	/*
	 * From here until its units are freed or back in the queue, only this process can reach them: an
	 * error is caught, and interrupts are held after the transaction, where a cancel taken by a
	 * LOG's check would raise one past the catch.
	 */
	PG_TRY();
	{
		Applied    *w;
		int			m;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		attach_area();
		MemoryContextSwitchTo(apply_cxt);
		kyber_tick_wait_for_flush();
		PushActiveSnapshot(GetTransactionSnapshot());
		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "kyber: SPI_connect failed");
		/* A deferred constraint is checked with its write, which can then be dropped alone. */
		if (SPI_execute("SET CONSTRAINTS ALL IMMEDIATE", false, 0) < 0)
			elog(ERROR, "kyber: SET CONSTRAINTS failed");
		w = read_units(head, &m);
		keep_newest(w, m);
		write_all(w, m);
		writes = w;
		n = m;
		SPI_finish();
		PopActiveSnapshot();
		if (apply_tables != NULL)
		{
			HASH_SEQ_STATUS status;
			ApplyTable *t;

			hash_seq_init(&status, apply_tables);
			while ((t = hash_seq_search(&status)) != NULL)
			{
				if (t->rel != NULL)
					table_close(t->rel, NoLock);
				t->rel = NULL;
			}
		}
		CommitTransactionCommand();
		HOLD_INTERRUPTS();
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		/* The error zeroed both. */
		InterruptHoldoffCount = interrupts;
		QueryCancelHoldoffCount = cancels;
		HOLD_INTERRUPTS();
		MemoryContextSwitchTo(apply_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
		ok = false;
		if (TimestampDifferenceExceeds(failed_logged, GetCurrentTimestamp(), 60 * 1000))
		{
			failed_logged = GetCurrentTimestamp();
			ereport(LOG,
					(errmsg("kyber's sweeper could not write this database's coalesced writes: %s", edata->message),
					 errdetail("It tries again in %d ms.", RETRY_MS)));
		}
		FreeErrorData(edata);
	}
	PG_END_TRY();
	/* The transaction's end left the top context current. */
	MemoryContextSwitchTo(apply_cxt);
	/* Each table's relation, closed with its transaction, is opened again by the next apply. */
	if (apply_tables != NULL)
	{
		HASH_SEQ_STATUS status;
		ApplyTable *t;

		hash_seq_init(&status, apply_tables);
		while ((t = hash_seq_search(&status)) != NULL)
		{
			const char *name = t->name ? t->name : psprintf("the table of OID %u", t->relid);

			if (ok && t->dropped > 0 && log_due(t->relid, false))
				ereport(LOG,
						(errmsg("kyber's sweeper dropped " UINT64_FORMAT " coalesced writes to %s: %s", t->dropped, name, t->why ? t->why : "refused"),
						 errdetail("A coalesced write that its table refuses when it is written is dropped, and counted in kyber.server().")));
			if (ok && t->kept > 0 && log_due(t->relid, true))
				ereport(LOG,
						(errmsg("kyber's sweeper kept " UINT64_FORMAT " coalesced writes to %s for its next try: %s", t->kept, name, t->kept_why ? t->kept_why : "not yet"),
						 errdetail("A coalesced write that its table cannot take yet waits, and holds back no other table's.")));
			/* One gone, or not written for a thousand applies, gives back its statements: made again if it is written. */
			if (t->gone || applies - t->used > 1000)
			{
				forget_table(t);
				continue;
			}
			t->rel = NULL;
			t->gone = false;
			t->busy = false;
			t->refused = NULL;
			t->dropped = 0;
			t->why = NULL;
			t->kept = 0;
			t->kept_why = NULL;
		}
	}
	MemoryContextSwitchTo(old);
	if (ok)
	{
		uint64		written = 0;
		uint64		dropped = 0;
		int			done_head = -1;
		int			done_tail = -1;
		int			back_head = -1;
		int			back_tail = -1;
		int			i;
		int			next;

		/* A write done with leaves its unit: a unit with none left goes, and one with a write kept waits for the next apply. */
		for (i = 0; i < n; i++)
		{
			if (writes[i].state == W_WRITTEN)
				written++;
			else if (writes[i].state == W_DROPPED)
				dropped++;
			if (writes[i].state != W_KEPT)
				writes[i].rec->kind = HELD_DONE;
		}
		for (i = head; i >= 0; i = next)
		{
			next = co->units[i].next;
			co->units[i].next = -1;
			if (unit_waits(i))
			{
				if (back_tail >= 0)
					co->units[back_tail].next = i;
				else
					back_head = i;
				back_tail = i;
			}
			else
			{
				if (done_tail >= 0)
					co->units[done_tail].next = i;
				else
					done_head = i;
				done_tail = i;
			}
		}
		MemoryContextReset(apply_cxt);
		free_units(done_head);
		pg_atomic_add_fetch_u64(&co->applied, written);
		if (dropped > 0)
			pg_atomic_add_fetch_u64(&co->dropped, dropped);
		if (back_head < 0)
		{
			RESUME_INTERRUPTS();
			return false;
		}
		head = back_head;
		tail = back_tail;
	}
	else
		MemoryContextReset(apply_cxt);
	/* Back at the head, ahead of anything that committed since. */
	now = GetCurrentTimestamp();
	SpinLockAcquire(&co->mutex);
	co->units[tail].next = q->head;
	if (q->head < 0)
		q->tail = tail;
	q->head = head;
	if (q->due == 0 || TimestampTzPlusMilliseconds(now, RETRY_MS) < q->due)
		q->due = TimestampTzPlusMilliseconds(now, RETRY_MS);
	SpinLockRelease(&co->mutex);
	RESUME_INTERRUPTS();
	return true;
}

/*
 * Whether the sweeper has kept so much for good that it should end, and the next start afresh: the
 * names of the custom settings its writers set, and the search paths they set, which Postgres
 * keeps for a process's life.
 */
bool
kyber_coalesce_recycle(void)
{
	static Size baseline = 0;
	Size		now = MemoryContextMemAllocated(TopMemoryContext, true);

	if (baseline == 0)
		baseline = now;
	return now > baseline + (Size) 64 * 1024 * 1024;
}

/* kyber.server()'s "coalesced": the bytes waiting, and the writes written and dropped since the server started. */
void
kyber_coalesce_json(StringInfo s)
{
	if (co == NULL)
		return;
	appendStringInfo(s, ",\"coalesced\":{\"waiting\":" UINT64_FORMAT ",\"written\":" UINT64_FORMAT ",\"dropped\":" UINT64_FORMAT "}",
					 pg_atomic_read_u64(&co->bytes), pg_atomic_read_u64(&co->applied), pg_atomic_read_u64(&co->dropped));
}
