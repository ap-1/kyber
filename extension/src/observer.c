/*
 * The observer: what a live query read, recorded as it runs.
 *
 * Between kyber_capture_begin() and kyber_capture_end(), which the worker calls around each rerun, every plan it starts is walked.
 * A scan of a table records a dependency on it:
 *
 * - an index scan or a bitmap heap scan records the range its scan keys covered, each time its
 *   keys change (a nested loop's inner side rescans with a new key per outer row), with what its
 *   filter checked beside them, and the replica identity key of every row it returned;
 * - a sequential scan records what its filter checked as its range, and those keys;
 * - any other scan (TID, index-only, in a parallel worker), and one whose filter says nothing a
 *   term can, records the whole table.
 *
 * Every relation the plan depends on (a partitioned table's parent, a view) is recorded too, so
 * that DDL on it reaches the query.
 *
 * Why that is enough: a committed change can alter the result only by making some scan return
 * something else, and the first such scan in the plan ran with the keys recorded. If the change
 * inserts or updates a row into a recorded range, the new row satisfies the range's terms; if it
 * updates or deletes a row a scan returned, the row's key is recorded. A row in a range that no
 * scan returned failed the scan's other conditions, so removing it changes nothing.
 *
 * Values and keys travel in each type's binary form (its send function), which no session setting
 * changes: a date's text depends on DateStyle, a timestamptz's on TimeZone.
 *
 * What the stream cannot report is refused rather than missed: system catalogs, sequences,
 * temporary tables, unlogged tables that kyber.track has not given a trigger (track.c),
 * foreign tables, sampled scans, writes, and the clock and other values that change with no
 * write. A scan a parallel worker runs passes nothing through this backend, so it records its
 * whole table (read_whole_below_gather).
 */
#include "postgres.h"

#include "access/amapi.h"
#include "access/detoast.h"
#include "access/stratnum.h"
#include "access/sysattr.h"
#include "access/htup_details.h"
#include "access/relation.h"
#include "access/relscan.h"
#include "access/skey.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/catalog.h"
#include "catalog/namespace.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_amop.h"
#include "catalog/pg_class.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_language.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "nodes/execnodes.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "nodes/plannodes.h"
#include "optimizer/cost.h"
#include "optimizer/planner.h"
#include "nodes/primnodes.h"
#include "parser/parse_coerce.h"
#include "parser/parser.h"
#include "port/pg_bswap.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/catcache.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

#include "kyber.h"
#include "packed.h"
#include "keypile.h"

#define MAX_RANGES_PER_REL 256
/* The terms of a filter that narrow a range, the arms of an OR that make a range each, the ranges of a table they narrow (fewer where each is one row, found by a unique index: its filter is asked of that row alone), the values of a list, each of which a write asks of every read set it is checked against, and beside an index's keys the bytes of a value, which each of those ranges holds again: past any, the range is the wider one without. */
#define MAX_FILTER_TERMS 16
#define MAX_FILTER_WAYS 16
#define MAX_FILTERED_RANGES 64
#define MAX_FILTERED_ROWS 4
#define MAX_FILTER_LIST 64
#define MAX_FILTER_VALUE 32768
/* What the ranges of one table hold between them of the values of filters beside an index's keys, as they are kept, in hex: 64 kB of values. A term past it is left out. */
#define MAX_FILTER_BYTES 131072
#define MAX_KEYS_PER_REL 20000
#define MAX_DEPENDENCIES 256
#define MAX_TYPE_DEPENDENCIES 256

typedef struct Term
{
	AttrNumber	att;			/* the table's column */
	Oid			coltype;		/* the column's type when captured */
	Oid			fn;				/* the operator's function: fn(column, value) */
	Oid			coll;
	Oid			type;			/* the value's type; for an array, the array's */
	char		kind;			/* v, a, n, m: see kyber.h */
	bool		filter;			/* of a scan's filter, or its index's predicate, and not of its index's keys */
	char	   *value;			/* the value's binary form, in hex */
} Term;

typedef struct Range
{
	int			nterms;
	Term	   *terms;
} Range;

typedef struct CapRel
{
	Oid			relid;
	char	   *name;
	bool		coarse;
	bool		coarse_by_plan;	/* coarse by what the plan is, whichever run of it this is */
	bool		seq;			/* read by a scan that takes no WatchLock past its start (a sequential scan) or none at all (a TID or custom scan): on the commit ring, a WatchLock on the whole table, every run */
	bool		begun;			/* read through an index whose access method locks it whole as its scan starts, and never again as a family's later run scans it: on the commit ring, those later runs take the table whole */
	char		mode;			/* F: old rows are whole; K: by the keys of the rows read */
	int			nkeyatts;
	AttrNumber	keyatts[INDEX_MAX_KEYS];
	Oid			keytypes[INDEX_MAX_KEYS];
	Oid			keysend[INDEX_MAX_KEYS];
	List	   *ranges;
	int			spare;			/* of them, those an OR's arms made past the one a scan's keys would: they do not bring the table nearer to being read whole */
	Size		filter_bytes;	/* the values its ranges hold of filters */
	KeyPile		keys;			/* of the rows its scans returned, where it is watched by key */
	int			nscans;			/* the scans of it started in this capture, a function's body's among them */
} CapRel;

/* One index whose scan keys bound a hooked node, and the keys it had when last recorded. */
typedef struct KeySource
{
	PlanState  *ps;				/* IndexScanState or BitmapIndexScanState */
	int			nkeys;
	Oid		   *types;			/* each key's value type, pseudo-types resolved; InvalidOid if unknown */
	int16	   *typlen;
	bool	   *typbyval;
	Datum	   *last;
	int		   *lastflags;
	bool		seen;
	Term	   *predicate;		/* of a partial index: the terms every row it holds passes */
	int			npredicate;
	bool		one_row;		/* its keys find at most one row: they are equalities on every column of a unique index */
} KeySource;

/* Per-hook state owned by cap_cxt so it remains valid after ExecutorEnd frees es_query_cxt and removes NodeHook from node_hooks. */
typedef struct CapHookState
{
	CapRel	   *rel;
	/* A sequential scan's filter is the range it read */
	bool		use_qual;
	bool		qual_recorded;
	/* What the scan's filter says of every row it returns, read at this run's first call, in cap_run_cxt */
	bool		filter_read;
	bool		filter_never;	/* no row passes it */
	List	   *filter_ways;	/* Range: each way a row can pass it, one but for an OR's; NIL where it says nothing a term can */
	/* ORDER BY ... LIMIT N watermark tracking */
	bool		wm_active;
	AttrNumber	wm_att;
	Oid			wm_coltype;
	Oid			wm_opfn;
	Oid			wm_coll;
	Oid			wm_send;
	int16		wm_typlen;
	bool		wm_typbyval;
	bool		wm_limit_seen;
	bool		wm_no_count;
	LimitOption wm_limit_opt;
	int64		wm_count;
	int64		wm_position;
	int64		wm_rows_seen;
	bool		wm_has_last;
	bool		wm_last_null;
	Datum		wm_last;
	bool		wm_keyed;		/* the scan has keys: the watermark narrows the ranges it recorded */
	List	   *wm_ranges;		/* those ranges, in cap_run_cxt, this capture's */
} CapHookState;

typedef struct NodeHook
{
	PlanState  *node;			/* the hash key */
	ExecProcNodeMtd original;
	uint64		generation;		/* the capture it records into */
	CapRel	   *rel;
	int			nsources;
	KeySource  *sources;
	LimitState *wm_limit;		/* only read while es_query_cxt is alive */
	CapHookState *state;		/* owned by cap_cxt */
	bool		noted;			/* its rows are ones the worker asked to see (kyber_capture_note) */
	struct EstateHooks *eh;		/* its executor state's */
} NodeHook;

/* The nodes one executor state hooked, removed when its memory goes. */
typedef struct EstateHooks
{
	MemoryContextCallback cb;
	PlanState  *root;
	List	   *nodes;
	Bitmapset  *fixed;			/* the executor parameters of one value for the whole run: its uncorrelated InitPlans' */
} EstateHooks;

static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static ExecutorEnd_hook_type prev_ExecutorEnd = NULL;
static planner_hook_type prev_planner = NULL;

static bool capturing = false;

/* On a standby, whether an executor started since the turn's transaction began ran a plan that does not share a run (worker.c's run_batch). */
bool		kyber_turn_watch = false;
bool		kyber_turn_tainted = false;
static bool cap_core_mode = false;
static List *cap_hooks = NIL;	/* NodeHooks active in this capture (for LIMIT watermarks & qual resets) */
/*
 * On the commit ring, each table a run read, with the terms of the one scan that read it, by which a change to it is
 * weighed (kyber_capture_hybrid_filter): a row neither version of which passes them is in no result, before or after.
 * A table two scans read, or a scan whose rows no quals say (a TID or a custom scan), has none. A scan of an executor
 * the statement's own started (a SQL function's query) weighs by constants alone: its parameters are a call's
 * arguments, which the data can change between runs.
 */
typedef struct CapHybridScan
{
	Oid			rel;
	uint32		relnum;
	TupleDesc	tupdesc;		/* in cap_cxt */
	KyberQualTerm *terms;		/* in cap_run_cxt */
	int			nterms;
	bool		empty;
	bool		none;			/* read some other way too: no filter */
	ScanState  *ss;				/* the statement's own scan, live during shared-plan family runs; cleared in forget_hooks */
	List	   *extra;
	bool		extra_exact;	/* extra is a btree index scan's condition (KyberQualTerm.indexed) */
	bool		bitmap;			/* a bitmap heap scan's, exact only where no page went lossy */
	bool		lossy;			/* a page of it did: it read rows its condition refuses */
} CapHybridScan;

static List *cap_hybrid_scans = NIL;	/* of CapHybridScan, in cap_cxt */
static PlanState *cap_hybrid_root = NULL;	/* the statement's own executor: the first one the capture started */
static bool cap_hybrid_root_ended = false;
static bool cap_hybrid_disqualified = false;
static bool hybrid_consts_only = false;	/* eval_qual_rhs takes no parameter */
/* Executors started while a probe runs uncaptured, which only a capture could account for; -1 while none is counted. */
static int	uncaptured_starts = -1;
static uint64 generation = 0;
static uint64 next_generation = 0;
static MemoryContext cap_cxt = NULL;
static MemoryContext cap_run_cxt = NULL;	/* what one run recorded: its ranges, keys and scratch */
static List *cap_sources = NIL;	/* the key sources hooked: arrays that end at a NULL ps */
static List *cap_rels = NIL;
static List *cap_depends = NIL;	/* every relation the plans depended on */
static bool cap_calls_bodies = false;	/* a plan called a function whose body no plan shows (any_procedural_function) */
static bool cap_may_set = false;	/* a plan called what could set a setting or the role under the run (session_fixed) */
static List *cap_types = NIL;	/* every type looked into for the relations of its composite types: see type_relations */
static int	cap_type_relations = 0;	/* how many of cap_depends are those */
static List *cap_watches = NIL;	/* catalog entries they depended on: a cache's id, then a hash value, in turn */
static char *cap_refused = NULL;
static StringInfo key_buf = NULL;
/* Below a Gather a parallel worker may run any scan, and what it reads is not observed here: each such table is read whole. */
static int	cap_gathers = 0;		/* how deep instrument() is below a Gather */
static List *cap_wide_scans = NIL;	/* the scans below one that a serial run would have kept keys of */
static List *cap_wide_gathers = NIL;	/* the Gather and Gather Merge nodes, for the workers they launched */
static bool cap_wide_lost = false;	/* one of those scans returned few enough rows that a serial run would have kept their keys */
static int	cap_wide_workers = 0;	/* the parallel workers this capture's plans launched */
static bool cap_widened = false;	/* widened, and the statement it was widened for not started yet */
static KyberNotes *cap_notes = NULL;	/* who sees the rows this capture's scans of some tables return, or NULL */
static EstateHooks *cap_started = NULL;	/* the last executor this capture started, until its memory goes */

/* Saved outer capture frame while a secondary probe captures its own read set cleanly. */
typedef struct KyberCaptureFrame
{
	bool		capturing;
	bool		cap_core_mode;
	List	   *cap_hooks;
	List	   *cap_hybrid_scans;
	PlanState  *cap_hybrid_root;
	bool		cap_hybrid_root_ended;
	bool		cap_hybrid_disqualified;
	int			uncaptured_starts;
	uint64		generation;
	MemoryContext cap_cxt;
	MemoryContext cap_run_cxt;
	List	   *cap_sources;
	List	   *cap_rels;
	List	   *cap_depends;
	bool		cap_calls_bodies;
	bool		cap_may_set;
	List	   *cap_types;
	int			cap_type_relations;
	List	   *cap_watches;
	char	   *cap_refused;
	StringInfo	key_buf;
	List	   *cap_wide_scans;
	List	   *cap_wide_gathers;
	bool		cap_wide_lost;
	int			cap_wide_workers;
	bool		cap_widened;
	KyberNotes *cap_notes;
	EstateHooks *cap_started;
} KyberCaptureFrame;

static KyberCaptureFrame saved_cap;
static bool saved_cap_valid = false;

/* Lives for the backend: a node keeps calling through its hook after a capture ends. */
static HTAB *node_hooks = NULL;

static List *clock_oids = NIL;
static List *moving_oids = NIL;
static List *session_oids = NIL;
static bool clock_oids_ready = false;

/*
 * What check_plan found in each plan it searched, for as long as the plan lives: a plan the plan
 * cache keeps is run again and again, and searching its text is the costliest part of a run. An
 * entry goes when the plan's memory is reset or deleted, so an address used again is a new plan;
 * and it is only taken for a plan whose shape it recorded.
 */
typedef struct PlanVerdict
{
	PlannedStmt *stmt;			/* the hash key */
	Plan	   *tree;
	NodeTag		tag;
	Cost		total_cost;
	double		rows;
	int			nrtable;
	int			nrelations;
	int			len;
	char	   *refusal;		/* NULL when it reads nothing that changes with no write */
	bool		cannot_probe;	/* see kyber_plan_probes_alone */
	bool		copies;			/* two expressions hash one sub-select: see kyber_plan_shares_a_run */
	bool		calls_bodies;	/* it calls a function whose body no plan shows: see any_procedural_function */
	bool		may_set;		/* it calls what could set a setting or the role under the run, or leave the session otherwise than it found it: see session_fixed and kyber_plan_shares_a_run */
	Bitmapset  *cast_params;	/* the parameters a cast reads as a date or a time at each run: see cast_reads */
	Oid		   *types;			/* the types of the plan's values that are not Postgres's own: see made_type */
	int			ntypes;
	uint64		epoch;			/* verdict_epoch as it was worked out */
} PlanVerdict;

static HTAB *plan_verdicts = NULL;

/*
 * Counts the cache invalidations that could change a verdict of a plan the plan cache keeps: the plan cache makes a plan again for a function the plan names or a relation it reads, and for nothing a type's values run with no node to name it (type_code). A cast to json made for a type, a send function given to one, a function's body replaced in another language: each leaves the plan as it was and its verdict wrong. So a verdict is of the catalog as of the messages taken in when it was worked out, and is worked out again after any other (plan_verdict).
 *
 * Every message counts, a CREATE TEMP TABLE's among them, which other sessions send all the time. Counting only those that name a type or a composite's relation a verdict read was built and measured: under 100 temporary tables a second neither cost more than no count at all, on any workload, so the count stays the one with nothing to get wrong.
 */
static uint64 verdict_epoch = 0;

void
kyber_verdicts_moved(void)
{
	verdict_epoch++;
}

static void refuse(const char *fmt,...) pg_attribute_printf(1, 2);

static void
refuse(const char *fmt,...)
{
	if (cap_refused != NULL)
		return;
	{
		MemoryContext old = MemoryContextSwitchTo(cap_cxt);
		StringInfoData buf;
		va_list		args;

		initStringInfo(&buf);
		for (;;)
		{
			int			needed;

			va_start(args, fmt);
			needed = appendStringInfoVA(&buf, fmt, args);
			va_end(args);
			if (needed == 0)
				break;
			enlargeStringInfo(&buf, needed);
		}
		cap_refused = buf.data;
		MemoryContextSwitchTo(old);
	}
}

static void
coarsen(CapRel *rel)
{
	rel->coarse = true;
	rel->ranges = NIL;
	if (rel->keys.data)
		pfree(rel->keys.data);
	if (rel->keys.pool)
		pfree(rel->keys.pool);
	memset(&rel->keys, 0, sizeof(KeyPile));
}

/* Every table's keys in order, each there once, and the table whole where they are too many: before anything asks what was read whole, or writes it out. */
static void
settle_keys(void)
{
	ListCell   *lc;

	foreach(lc, cap_rels)
	{
		CapRel	   *rel = lfirst(lc);

		if (rel->keys.settled == rel->keys.n)
			continue;
		pile_settle(&rel->keys, cap_run_cxt);
		if (rel->keys.n > MAX_KEYS_PER_REL)
			coarsen(rel);
	}
}

/* A type's send and receive functions, when it has both: values travel in binary. */
static bool
binary_io(Oid type, Oid *send)
{
	HeapTuple	tp;
	bool		ok;

	if (!OidIsValid(type))
		return false;
	tp = SearchSysCache1(TYPEOID, ObjectIdGetDatum(type));
	if (!HeapTupleIsValid(tp))
		return false;
	{
		Form_pg_type t = (Form_pg_type) GETSTRUCT(tp);

		ok = t->typtype != TYPTYPE_PSEUDO && OidIsValid(t->typsend) && OidIsValid(t->typreceive);
		if (ok && send)
			*send = t->typsend;
	}
	ReleaseSysCache(tp);
	return ok;
}

/* A value's binary form, in hex, through the type's send function. */
static char *
binary_hex(Oid send, Datum value)
{
	/* In the server's encoding, which the plugin compares in, whatever a function's SET clause says. */
	int			encoding = pg_get_client_encoding();
	bool		convert = encoding != GetDatabaseEncoding();
	bytea	   *b;
	size_t		len;
	char	   *hex;

	if (convert)
		SetClientEncoding(GetDatabaseEncoding());
	b = OidSendFunctionCall(send, value);
	if (convert)
		SetClientEncoding(encoding);
	len = VARSIZE(b) - VARHDRSZ;
	hex = palloc(len * 2 + 1);

	hex[hex_encode(VARDATA(b), len, hex)] = '\0';
	pfree(b);
	return hex;
}

void
kyber_append_key_part(StringInfo key, const char *hex)
{
	size_t		len = strlen(hex);

	kyber_append_uint(key, len);
	appendStringInfoChar(key, ':');
	appendBinaryStringInfo(key, hex, len);
}

/*
 * A key column's value as its type's send function would write it, for the types most keys are of: a function lookup and an allocation for every row a scan returns would cost more than all the rest of recording it. `buf` is room for a number's bytes. False for any other type, and for a value to detoast.
 */
static bool
key_bytes(Oid send, Datum value, unsigned char buf[8], const unsigned char **bytes, size_t *len)
{
	*bytes = buf;
	switch (send)
	{
		case F_INT4SEND:
		case F_DATE_SEND:
			{
				uint32		v = pg_hton32((uint32) DatumGetInt32(value));

				memcpy(buf, &v, *len = sizeof(v));
				return true;
			}
		case F_INT8SEND:
		case F_TIMESTAMP_SEND:
		case F_TIMESTAMPTZ_SEND:
			{
				uint64		v = pg_hton64((uint64) DatumGetInt64(value));

				memcpy(buf, &v, *len = sizeof(v));
				return true;
			}
		case F_INT2SEND:
			{
				uint16		v = pg_hton16((uint16) DatumGetInt16(value));

				memcpy(buf, &v, *len = sizeof(v));
				return true;
			}
		case F_UUID_SEND:
			*bytes = (const unsigned char *) DatumGetPointer(value);
			*len = 16;
			return true;
		case F_TEXTSEND:
		case F_VARCHARSEND:
		case F_BPCHARSEND:
			{
				/* Sent in the server's encoding, as binary_hex has it: the bytes as they are. */
				struct varlena *v = (struct varlena *) DatumGetPointer(value);

				if (VARATT_IS_EXTERNAL(v) || VARATT_IS_COMPRESSED(v))
					return false;
				*bytes = (const unsigned char *) VARDATA_ANY(v);
				*len = VARSIZE_ANY_EXHDR(v);
				return true;
			}
		default:
			return false;
	}
}

/*
 * A key's part made straight from the value, as its type's send function and kyber_append_key_part would make it, for the types most keys are of: those two cost a function lookup, two allocations and a copy for every row a scan returns. False for any other type, and for a value to detoast.
 */
bool
kyber_append_key_datum(StringInfo key, Oid send, Datum value)
{
	static const char digits[] = "0123456789abcdef";
	unsigned char buf[8];
	const unsigned char *from;
	size_t		len;
	size_t		i;
	char	   *to;

	if (!key_bytes(send, value, buf, &from, &len))
		return false;
	kyber_append_uint(key, len * 2);
	enlargeStringInfo(key, (int) (len * 2) + 1);
	to = key->data + key->len;
	*to++ = ':';
	for (i = 0; i < len; i++)
	{
		*to++ = digits[from[i] >> 4];
		*to++ = digits[from[i] & 15];
	}
	*to = '\0';
	key->len = (int) (to - key->data);
	return true;
}

/* The most digits a 64-bit integer takes, with its sign. */
#define INT64_DIGITS 20

void
kyber_append_int(StringInfo s, int64 value)
{
	enlargeStringInfo(s, INT64_DIGITS);
	s->len += pg_lltoa(value, s->data + s->len);
}

void
kyber_append_uint(StringInfo s, uint64 value)
{
	enlargeStringInfo(s, INT64_DIGITS);
	s->len += pg_ulltoa_n(value, s->data + s->len);
	s->data[s->len] = '\0';
}

void
kyber_append_hex(StringInfo s, uint32 value)
{
	char		digits[8];
	int			n = 0;

	do
	{
		digits[n++] = "0123456789ABCDEF"[value & 0xF];
		value >>= 4;
	} while (value != 0);
	enlargeStringInfo(s, n);
	while (n > 0)
		s->data[s->len++] = digits[--n];
	s->data[s->len] = '\0';
}

void
kyber_append_hex16(StringInfo s, uint64 value)
{
	int			i;

	enlargeStringInfo(s, 16);
	for (i = 15; i >= 0; i--)
	{
		s->data[s->len + i] = "0123456789abcdef"[value & 0xF];
		value >>= 4;
	}
	s->len += 16;
	s->data[s->len] = '\0';
}

/* The dependency on a table, validated: a table the stream cannot report is refused. */
static CapRel *
note_rel(Relation relation, bool coarse)
{
	Oid			relid = RelationGetRelid(relation);
	ListCell   *lc;
	CapRel	   *rel;
	MemoryContext old;
	char	   *name;
	char		kind = relation->rd_rel->relkind;

	foreach(lc, cap_rels)
	{
		rel = lfirst(lc);
		if (rel->relid == relid)
		{
			rel->nscans++;
			if (coarse && !rel->coarse)
				coarsen(rel);
			if (coarse)
				rel->coarse_by_plan = true;
			return rel;
		}
	}

	old = MemoryContextSwitchTo(cap_cxt);
	name = quote_qualified_identifier(get_namespace_name(RelationGetNamespace(relation)), RelationGetRelationName(relation));
	/*
	 * A materialized view is read as a table, and is never unlogged: a concurrent refresh deletes and inserts its rows, which
	 * decoding reports, and any other refresh rewrites its pg_class row, whose invalidation reaches every read set on it
	 * (reach_invalidated in decoder.c).
	 */
	if (IsCatalogRelation(relation))
		refuse("The query reads the system catalog %s, whose changes logical decoding does not report", name);
	else if (kind == RELKIND_SEQUENCE)
		refuse("The query reads the sequence %s, whose changes logical decoding does not report", name);
	else if (kind == RELKIND_FOREIGN_TABLE)
		refuse("The query reads %s, a foreign table, whose changes logical decoding does not report", name);
	else if (relation->rd_rel->relpersistence == RELPERSISTENCE_TEMP)
		refuse("The query reads %s, a temporary table, whose changes logical decoding does not report", name);
	else if (relation->rd_rel->relpersistence == RELPERSISTENCE_UNLOGGED && !cap_core_mode && !kyber_track_captures(relation))
		refuse("The query reads %s, an unlogged table, whose changes logical decoding does not report: select kyber.track(%s) tracks it", name, quote_literal_cstr(name));

	rel = palloc0(sizeof(CapRel));
	rel->relid = relid;
	rel->nscans = 1;
	rel->name = name;
	rel->coarse = coarse;
	/* A tracked table's trigger copies the whole old row, whatever its replica identity. */
	if (relation->rd_rel->relreplident == REPLICA_IDENTITY_FULL || relation->rd_rel->relpersistence == RELPERSISTENCE_UNLOGGED)
		rel->mode = 'F';
	else
	{
		Bitmapset  *key = RelationGetIndexAttrBitmap(relation, INDEX_ATTR_BITMAP_IDENTITY_KEY);
		int			x = -1;

		/* No replica identity: an update or delete says nothing of the old row. */
		if (key == NULL)
			rel->coarse = true;
		rel->mode = 'K';
		while ((x = bms_next_member(key, x)) >= 0)
		{
			AttrNumber	att = x + FirstLowInvalidHeapAttributeNumber;
			Oid			type = TupleDescAttr(RelationGetDescr(relation), att - 1)->atttypid;

			rel->keyatts[rel->nkeyatts] = att;
			rel->keytypes[rel->nkeyatts] = type;
			if (!binary_io(type, &rel->keysend[rel->nkeyatts]))
				rel->coarse = true;
			rel->nkeyatts++;
		}
	}
	rel->coarse_by_plan = rel->coarse;
	cap_rels = lappend(cap_rels, rel);
	MemoryContextSwitchTo(old);
	return rel;
}

/*
 * The type of a scan key's value. An operator class over many types (enums, arrays, ranges) gives
 * a pseudo-type as the key's subtype; the value's real type is then the column's, or for `range @>
 * element` the range's element type. InvalidOid where neither applies.
 */
static Oid
key_type(ScanKey k, Relation index, Relation heap, AttrNumber heapatt)
{
	Oid			type = OidIsValid(k->sk_subtype) ? k->sk_subtype : TupleDescAttr(RelationGetDescr(index), k->sk_attno - 1)->atttypid;

	if (get_typtype(type) == TYPTYPE_PSEUDO)
	{
		Oid			col = heapatt > 0 ? TupleDescAttr(RelationGetDescr(heap), heapatt - 1)->atttypid : InvalidOid;
		Oid			base = OidIsValid(col) ? getBaseType(col) : InvalidOid;

		if (type == ANYELEMENTOID || type == ANYCOMPATIBLEOID || type == ANYNONARRAYOID)
		{
			Oid			range = base;

#if PG_VERSION_NUM >= 140000
			if (OidIsValid(base) && type_is_multirange(base))
				range = get_multirange_range(base);
#endif
			type = OidIsValid(range) ? get_range_subtype(range) : InvalidOid;
		}
		else
			type = col;
	}
	if (OidIsValid(type) && (k->sk_flags & SK_SEARCHARRAY))
		type = get_array_type(type);
	return type;
}

/* The index and its scan keys of a key source. */
static void
source_keys(KeySource *src, ScanKey *keys, Relation *index, bool *ready)
{
	if (IsA(src->ps, IndexScanState))
	{
		IndexScanState *s = (IndexScanState *) src->ps;

		*keys = s->iss_ScanKeys;
		*index = s->iss_RelationDesc;
		*ready = s->iss_NumRuntimeKeys == 0 || s->iss_RuntimeKeysReady;
	}
	else
	{
		BitmapIndexScanState *s = (BitmapIndexScanState *) src->ps;

		*keys = s->biss_ScanKeys;
		*index = s->biss_RelationDesc;
		*ready = s->biss_NumRuntimeKeys == 0 || s->biss_RuntimeKeysReady;
	}
}

/* The key that holds a scan key's value: a row comparison's is its first column's. */
static ScanKey
value_key(ScanKey k)
{
	return k->sk_flags & SK_ROW_HEADER ? (ScanKey) DatumGetPointer(k->sk_argument) : k;
}

static void index_predicate(KeySource *src, Relation index, Relation heap);

/* Whether a scan's keys are one equality for each column of a unique index. */
static bool
finds_one_row(const ScanKeyData *keys, int nkeys, Relation index)
{
	Bitmapset  *pinned = NULL;
	int			i;

	if (!index->rd_index->indisunique || index->rd_rel->relam != BTREE_AM_OID)
		return false;
	for (i = 0; i < nkeys; i++)
		if (!(keys[i].sk_flags & (SK_ROW_HEADER | SK_SEARCHARRAY | SK_SEARCHNULL | SK_SEARCHNOTNULL)) && keys[i].sk_strategy == BTEqualStrategyNumber)
			pinned = bms_add_member(pinned, keys[i].sk_attno);
	return bms_num_members(pinned) == IndexRelationGetNumberOfKeyAttributes(index);
}

static void
key_source(KeySource *src, PlanState *ps, Relation heap)
{
	ScanKey		keys;
	Relation	index;
	bool		ready;
	int			i;

	src->ps = ps;
	src->nkeys = IsA(ps, IndexScanState) ? ((IndexScanState *) ps)->iss_NumScanKeys : ((BitmapIndexScanState *) ps)->biss_NumScanKeys;
	source_keys(src, &keys, &index, &ready);
	src->types = palloc0(sizeof(Oid) * Max(src->nkeys, 1));
	src->typlen = palloc0(sizeof(int16) * Max(src->nkeys, 1));
	src->typbyval = palloc0(sizeof(bool) * Max(src->nkeys, 1));
	src->last = palloc0(sizeof(Datum) * Max(src->nkeys, 1));
	src->lastflags = palloc0(sizeof(int) * Max(src->nkeys, 1));
	for (i = 0; i < src->nkeys; i++)
	{
		ScanKey		k = value_key(&keys[i]);

		src->types[i] = key_type(k, index, heap, k->sk_attno > 0 ? index->rd_index->indkey.values[k->sk_attno - 1] : 0);
		if (OidIsValid(src->types[i]))
			get_typlenbyval(src->types[i], &src->typlen[i], &src->typbyval[i]);
		else
			src->typbyval[i] = true;	/* unknown: the range has no term of it (record_range) */
	}
	src->one_row = finds_one_row(keys, src->nkeys, index);
	if (kyber_qual_capture && !cap_core_mode)
		index_predicate(src, index, heap);
}

/* Whether an index's terms say what a filter's does: a partial index's predicate, or a condition the scan checks again. */
static bool
has_term(const Term *terms, int n, const Term *t)
{
	int			i;

	for (i = 0; i < n; i++)
		if (terms[i].att == t->att && terms[i].kind == t->kind && terms[i].fn == t->fn && terms[i].coll == t->coll && terms[i].type == t->type &&
			(terms[i].value == t->value || (terms[i].value && t->value && strcmp(terms[i].value, t->value) == 0)))
			return true;
	return false;
}

/*
 * Keeps a range a scan read: its index's terms, with those of its filter in each way a row can pass it. Fewer terms
 * cover more rows, so a range is kept without its filter's past `most` of the table, as under a nested loop.
 */
static void
keep_range(CapRel *rel, CapHookState *st, Term *terms, int n, int most)
{
	List	   *ways = st->filter_ways;
	Range	   *range;
	ListCell   *lc;
	bool		bare = false;
	int			kept = 0;

	if (st->filter_never)
		return;
	if (n > 0 && list_length(rel->ranges) + list_length(ways) > most)
		ways = NIL;
	if (ways == NIL)
	{
		/* No term: the scan read the whole table, or the whole index. */
		if (n == 0)
		{
			coarsen(rel);
			return;
		}
		range = palloc(sizeof(Range));
		range->nterms = n;
		range->terms = terms;
		rel->ranges = lappend(rel->ranges, range);
	}
	foreach(lc, ways)
	{
		Range	   *way = lfirst(lc);
		int			i;

		range = palloc(sizeof(Range));
		range->nterms = n;
		range->terms = palloc(sizeof(Term) * (n + way->nterms));
		if (n > 0)
			memcpy(range->terms, terms, sizeof(Term) * n);
		for (i = 0; i < way->nterms; i++)
		{
			Size		len = n > 0 && way->terms[i].value ? strlen(way->terms[i].value) : 0;

			if (has_term(terms, n, &way->terms[i]) || rel->filter_bytes + len > MAX_FILTER_BYTES)
				continue;
			range->terms[range->nterms++] = way->terms[i];
			rel->filter_bytes += len;
		}
		/* Arms that kept none of their terms are one range between them, of the index's keys alone. */
		if (range->nterms == n && bare)
			continue;
		bare = bare || range->nterms == n;
		rel->ranges = lappend(rel->ranges, range);
		kept++;
	}
	/* A table is read whole past as many ranges of its scans' keys as ever: an OR's arms count as the one range they stand for. */
	if (kept > 0)
		rel->spare += kept - 1;
	if (list_length(rel->ranges) - rel->spare > MAX_RANGES_PER_REL)
		coarsen(rel);
}

/*
 * The function that bounds a row comparison's first column: `(at, id) < (x, y)` holds no row whose `at` is above x, so
 * it is that of `at <= x`. InvalidOid where the operator family has none.
 */
static Oid
row_bound_fn(Oid opfamily, Oid lefttype, Oid righttype, int strategy)
{
	Oid			opno = get_opfamily_member(opfamily, lefttype, righttype,
										   strategy == BTLessStrategyNumber || strategy == BTLessEqualStrategyNumber
										   ? BTLessEqualStrategyNumber : BTGreaterEqualStrategyNumber);

	return OidIsValid(opno) ? get_opcode(opno) : InvalidOid;
}

/* Records the range a scan's keys cover now. */
static void
record_range(CapRel *rel, CapHookState *st, KeySource *src, Relation heap)
{
	ScanKey		keys;
	Relation	index;
	bool		ready;
	Term	   *terms;
	int			most = src->one_row ? MAX_FILTERED_ROWS : MAX_FILTERED_RANGES;
	int			n = 0;
	int			i;

	source_keys(src, &keys, &index, &ready);
	terms = palloc0(sizeof(Term) * Max(src->nkeys + src->npredicate, 1));
	for (i = 0; i < src->nkeys; i++)
	{
		ScanKey		k = value_key(&keys[i]);
		AttrNumber	att = index->rd_index->indkey.values[k->sk_attno - 1];
		Term	   *t = &terms[n];
		Oid			send;

		/* An index on an expression: the term is not on a column, so it is left out. */
		if (att == 0)
			continue;
		if (k->sk_flags & SK_ISNULL)
		{
			if (k->sk_flags & SK_SEARCHNULL)
				t->kind = 'n';
			else if (k->sk_flags & SK_SEARCHNOTNULL)
				t->kind = 'm';
			else
				return;			/* compared with NULL: the range is empty */
		}
		else
		{
			Oid			fn = k->sk_func.fn_oid;

			if (k != &keys[i])
				fn = index->rd_rel->relam == BTREE_AM_OID
					? row_bound_fn(index->rd_opfamily[k->sk_attno - 1], index->rd_opcintype[k->sk_attno - 1],
								   OidIsValid(k->sk_subtype) ? k->sk_subtype : index->rd_opcintype[k->sk_attno - 1], keys[i].sk_strategy)
					: InvalidOid;
			/* A stable operator may read a setting, and the decoder calls it under the worker's, not this run's: a timestamptz against a date reads TimeZone. The term is left out, as the decoder would count it a match, and the range covers more rows. */
			if (!OidIsValid(fn) || !binary_io(src->types[i], &send) || func_volatile(fn) != PROVOLATILE_IMMUTABLE)
				continue;
			t->kind = (k->sk_flags & SK_SEARCHARRAY) ? 'a' : 'v';
			t->type = src->types[i];
			t->fn = fn;
			t->coll = k->sk_collation;
			t->value = binary_hex(send, k->sk_argument);
		}
		t->att = att;
		t->coltype = TupleDescAttr(RelationGetDescr(heap), att - 1)->atttypid;
		n++;
	}
	if (n == 0 || list_length(rel->ranges) < most)
		for (i = 0; i < src->npredicate; i++)
			terms[n++] = src->predicate[i];
	keep_range(rel, st, terms, n, most);
}

/* The flags that say what a scan key's value is: an index's own, such as a descending column's, come as its scan starts. */
#define KEY_FLAGS (SK_ISNULL | SK_SEARCHARRAY | SK_SEARCHNULL | SK_SEARCHNOTNULL)

/* Whether a scan's keys changed since they were last recorded, and the new keys kept if so. */
static bool
keys_changed(KeySource *src)
{
	ScanKey		keys;
	Relation	index;
	bool		ready;
	bool		changed = !src->seen;
	int			i;

	source_keys(src, &keys, &index, &ready);
	for (i = 0; i < src->nkeys && !changed; i++)
	{
		ScanKey		k = value_key(&keys[i]);

		if ((k->sk_flags & KEY_FLAGS) != src->lastflags[i])
			changed = true;
		else if (!(k->sk_flags & SK_ISNULL) && !datumIsEqual(k->sk_argument, src->last[i], src->typbyval[i], src->typlen[i]))
			changed = true;
	}
	if (!changed)
		return false;
	for (i = 0; i < src->nkeys; i++)
	{
		ScanKey		k = value_key(&keys[i]);

		src->lastflags[i] = k->sk_flags & KEY_FLAGS;
		src->last[i] = (k->sk_flags & SK_ISNULL) || src->typbyval[i] ? k->sk_argument : datumCopy(k->sk_argument, false, src->typlen[i]);
	}
	src->seen = true;
	return true;
}

/* Records the key of the row a scan just returned. */
static void
record_key(CapRel *rel, TupleTableSlot *slot)
{
	uint8		shape[INDEX_MAX_KEYS];
	unsigned char raw[PACKED_MAX];
	int			rawlen = 0;
	bool		fits = true;
	int			i;

	if (rel->coarse || rel->mode != 'K' || slot == NULL || TupIsNull(slot))
		return;
	for (i = 0; i < rel->nkeyatts; i++)
	{
		bool		isnull;
		Datum		d = slot_getattr(slot, rel->keyatts[i], &isnull);
		unsigned char buf[8];
		const unsigned char *bytes;
		size_t		len;

		if (isnull)
		{
			coarsen(rel);
			return;
		}
		if (!fits)
			continue;
		/* One whose text would be as long as a read set's longest is the text's to fit, below: five bytes a part are its length and the colon. */
		if (key_bytes(rel->keysend[i], d, buf, &bytes, &len) && (rawlen + len) * 2 + (i + 1) * 5 < KYBER_KEY_SIZE)
		{
			shape[i] = (uint8) len;
			memcpy(raw + rawlen, bytes, len);
			rawlen += (int) len;
		}
		else
			fits = false;
	}
#ifdef USE_ASSERT_CHECKING
	/* key_bytes repeats what the send functions write: a build with assertions makes each such key by them too, and holds the two to be one. */
	if (fits)
	{
		PackedKey	k;
		unsigned char sent[PACKED_MAX];
		bool		packed;

		resetStringInfo(key_buf);
		for (i = 0; i < rel->nkeyatts; i++)
		{
			bool		isnull;
			char	   *hex = binary_hex(rel->keysend[i], slot_getattr(slot, rel->keyatts[i], &isnull));

			kyber_append_key_part(key_buf, hex);
			pfree(hex);
		}
		key_fit(key_buf);
		packed = pack_key_text(key_buf->data, key_buf->len, &k);
		Assert(packed && k.nparts == rel->nkeyatts && k.rawlen == rawlen && memcmp(k.shape, shape, k.nparts) == 0);
		packed_raw(&k, sent);
		Assert(memcmp(sent, raw, rawlen) == 0);
	}
#endif
	if (fits)
		pile_add(&rel->keys, shape, rel->nkeyatts, raw, rawlen, cap_run_cxt);
	else
	{
		PackedKey	k;

		resetStringInfo(key_buf);
		for (i = 0; i < rel->nkeyatts; i++)
		{
			bool		isnull;
			char	   *hex = binary_hex(rel->keysend[i], slot_getattr(slot, rel->keyatts[i], &isnull));

			kyber_append_key_part(key_buf, hex);
			/* Every row a scan returns can come through here, in the capture's memory, however few its keys. */
			pfree(hex);
		}
		/* A key too long to hold whole is held as its digest, which a change to it names too. */
		key_fit(key_buf);
		if (!pack_key_text(key_buf->data, key_buf->len, &k))
		{
			coarsen(rel);
			return;
		}
		packed_raw(&k, raw);
		pile_add(&rel->keys, k.shape, k.nparts, raw, k.rawlen, cap_run_cxt);
	}
	if (rel->keys.settled > MAX_KEYS_PER_REL)
		coarsen(rel);
}

/* Whether an operator is one of Postgres's own comparisons, which a term can make of a value outside the query. */
static bool
op_is_builtin_btree(Oid opno, Oid fn)
{
	CatCList   *catlist;
	int			i;
	bool		ok = false;

	if (!OidIsValid(fn) || fn >= FirstNormalObjectId ||
		!func_strict(fn) || func_volatile(fn) != PROVOLATILE_IMMUTABLE)
		return false;
	catlist = SearchSysCacheList1(AMOPOPID, ObjectIdGetDatum(opno));
	for (i = 0; i < catlist->n_members; i++)
	{
		Form_pg_amop amop = (Form_pg_amop) GETSTRUCT(&catlist->members[i]->tuple);

		if (amop->amopmethod == BTREE_AM_OID &&
			amop->amoppurpose == AMOP_SEARCH &&
			amop->amopstrategy >= BTLessStrategyNumber &&
			amop->amopstrategy <= BTGreaterStrategyNumber)
		{
			ok = true;
			break;
		}
	}
	ReleaseSysCacheList(catlist);
	return ok;
}

static bool
eval_qual_rhs(Node *rhs, PlanState *ps, Datum *val, bool *isnull, Oid *valtype)
{
	if (rhs == NULL)
		return false;
	while (IsA(rhs, RelabelType))
		rhs = (Node *) ((RelabelType *) rhs)->arg;
	if (IsA(rhs, Const))
	{
		Const	   *c = (Const *) rhs;

		*val = c->constvalue;
		*isnull = c->constisnull;
		*valtype = c->consttype;
		return true;
	}
	if (IsA(rhs, Param) && !hybrid_consts_only)
	{
		Param	   *p = (Param *) rhs;
		ParamListInfo pli = ps->state ? ps->state->es_param_list_info : NULL;

		if (p->paramkind == PARAM_EXTERN && pli != NULL &&
			p->paramid >= 1 && p->paramid <= pli->numParams)
		{
			ParamExternData prmdata;
			ParamExternData *prm;

			if (pli->paramFetch != NULL)
				prm = pli->paramFetch(pli, p->paramid, false, &prmdata);
			else
				prm = &pli->params[p->paramid - 1];
			if (OidIsValid(prm->ptype))
			{
				*val = prm->value;
				*isnull = prm->isnull;
				*valtype = prm->ptype;
				return true;
			}
		}
	}
	return false;
}

static bool
has_qual_rhs_shape(Node *rhs, Oid *valtype)
{
	if (rhs == NULL)
		return false;
	while (IsA(rhs, RelabelType))
		rhs = (Node *) ((RelabelType *) rhs)->arg;
	if (IsA(rhs, Const))
	{
		*valtype = ((Const *) rhs)->consttype;
		return OidIsValid(*valtype);
	}
	if (IsA(rhs, Param))
	{
		Param	   *p = (Param *) rhs;

		if (p->paramkind == PARAM_EXTERN && OidIsValid(p->paramtype))
		{
			*valtype = p->paramtype;
			return true;
		}
	}
	return false;
}

/*
 * What a scan's filter says of the rows it returns, as terms beside its index's: a filter `status = 'open'` over an
 * index on `project` refuses every row of the project that is not open, so a change to one reaches no result. A clause
 * no term can say, such as a function's, is left out, and the range covers more rows. So is one that takes its value
 * from another row, which a join or a sublink passes down.
 */
typedef enum FilterSays
{
	SAYS_NOTHING,
	SAYS_TERM,
	SAYS_NEVER					/* no row passes it */
} FilterSays;

typedef struct FilterOf
{
	Relation	heap;
	Index		varno;			/* the table's, in the clauses */
	PlanState  *ps;				/* whose parameters they take; NULL for an index's predicate, which takes none */
	const Bitmapset *fixed;		/* EstateHooks.fixed */
	bool		shape;			/* whether a term could say each, and no more: as the executor starts, a probe's parameters have no values yet */
	Size		most;			/* the longest value taken */
} FilterOf;

/* The table's column an expression is, through a cast that changes no byte. */
static Var *
filter_column(Node *node, const FilterOf *of)
{
	TupleDesc	desc = RelationGetDescr(of->heap);
	Var		   *v;

	while (node && IsA(node, RelabelType))
		node = (Node *) ((RelabelType *) node)->arg;
	if (node == NULL || !IsA(node, Var))
		return NULL;
	v = (Var *) node;
	if (v->varno != of->varno || v->varlevelsup != 0 || v->varattno < 1 || v->varattno > desc->natts || TupleDescAttr(desc, v->varattno - 1)->attisdropped)
		return NULL;
	return v;
}

static bool hybrid_safe_scalar_type(Oid typid);

/* A type whose values are read and written by code of Postgres's own that calls no other: a scalar of hybrid_safe_scalar_type's, a list of one, json, or a role's name. */
static bool
plain_type(Oid type)
{
	return type == JSONOID || type == JSONBOID || type == NAMEOID || hybrid_safe_scalar_type(type) ||
		hybrid_safe_scalar_type(get_element_type(type));
}

/*
 * Whether a setting and the role are for the whole run what they are now: nothing the run calls could set one between two rows of a scan. A function of the database's own can: a SQL function's body by a SET, a procedural one's by an expression no executor sees. So can whatever runs one with no plan naming it: a domain's check, what a type runs for its values (type_code: its cast to json, a range's own functions, a base type's, the check of a domain a composite holds), for the types of the plan's values and those a FROM item's column list names, a query that one of Postgres's own functions runs (table_to_xml and its kind, none of them parallel safe), a type's input run by the type's name or OID (pg_input_is_valid, record_in), a custom scan. A type that runs none leaves the session fixed: an enum, a composite of Postgres's own types, a domain's column only read, an extension's type whose functions are in C. A statement's own plan is noted before any of its scans reads a filter, and every other plan of the run is one of those started. set_config itself is refused. Of a type's operator classes only its defaults are asked: a class an index or ORDER BY ... USING names is not counted, and a default class made of functions its family already holds writes only pg_opclass, whose message no callback here hears. Each takes a superuser. That is where the rule stops, and no argument that such a function does no harm.
 */
static bool
session_fixed(void)
{
	return !cap_may_set && !cap_calls_bodies;
}

/* Whether a function gives one value for the whole run: one of Postgres's own that looks at nothing but what it is given, or current_setting where the session's state is fixed (session_fixed). */
static bool
fixed_function(Oid fn)
{
	if (fn == F_CURRENT_SETTING_TEXT || fn == F_CURRENT_SETTING_TEXT_BOOL)
		return session_fixed();
	return fn < FirstNormalObjectId && func_volatile(fn) == PROVOLATILE_IMMUTABLE && !get_func_retset(fn) && plain_type(get_func_rettype(fn));
}

/*
 * Whether an expression could have a value for one row of the run and another for the next, or one this cannot say: for
 * anything but constants, parameters, settings, the role, an uncorrelated sub-select's value once it has run, and
 * Postgres's own immutable functions and casts of those, as a row-level security policy compares a column with.
 */
static bool
varies(Node *node, void *context)
{
	const FilterOf *of = context;

	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Const:
		case T_CaseTestExpr:	/* an element under an array's cast */
			return false;
		case T_Param:
			{
				Param	   *p = (Param *) node;

				if (p->paramkind == PARAM_EXTERN)
					return false;
				return p->paramkind != PARAM_EXEC || !bms_is_member(p->paramid, of->fixed) ||
					(!of->shape && of->ps->state->es_param_exec_vals[p->paramid].execPlan != NULL);
			}
		case T_SQLValueFunction:
			switch (((SQLValueFunction *) node)->op)
			{
				case SVFOP_CURRENT_ROLE:
				case SVFOP_CURRENT_USER:
				case SVFOP_USER:
				case SVFOP_SESSION_USER:
					return !session_fixed();
				default:
					return true;
			}
		case T_CoerceViaIO:
			if (!plain_type(((CoerceViaIO *) node)->resulttype) || !plain_type(exprType((Node *) ((CoerceViaIO *) node)->arg)))
				return true;
			break;
		case T_ArrayCoerceExpr:
			if (!plain_type(((ArrayCoerceExpr *) node)->resulttype))
				return true;
			break;
		case T_FuncExpr:
			if (!fixed_function(((FuncExpr *) node)->funcid))
				return true;
			break;
		case T_OpExpr:
		case T_NullIfExpr:
			if (!fixed_function(get_opcode(((OpExpr *) node)->opno)))
				return true;
			break;
		case T_RelabelType:
		case T_CoalesceExpr:
		case T_ArrayExpr:
		case T_List:
			break;
		default:
			return true;
	}
	return expression_tree_walker(node, varies, context);
}

/*
 * The value of an expression that has one for the whole run (varies). The executor works it out for each row it weighs,
 * so it raises nothing new where a row was weighed; where none was, what it raises is no failure of the run, and the
 * clause says nothing. What runs is Postgres's own code over plain values, which holds nothing an error would leave.
 */
static bool
run_value(Node *node, const FilterOf *of, Datum *val, bool *isnull, Oid *type)
{
	MemoryContext old = CurrentMemoryContext;
	uint32		interrupts = InterruptHoldoffCount;
	uint32		cancels = QueryCancelHoldoffCount;
	volatile bool said = false;

	if (of->ps == NULL || varies(node, (void *) of))
		return false;
	*type = exprType(node);
	if (of->shape)
		return true;
	PG_TRY();
	{
		ExprState  *state = ExecInitExpr((Expr *) node, of->ps);

		*val = ExecEvalExprSwitchContext(state, of->ps->ps_ExprContext, isnull);
		said = true;
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(old);
		if (!kyber_term_fault(geterrcode()))
			PG_RE_THROW();
		FlushErrorState();
		InterruptHoldoffCount = interrupts;
		QueryCancelHoldoffCount = cancels;
	}
	PG_END_TRY();
	return said;
}

/* The value a column is compared with: a constant, a parameter, or a list of them, as a plan kept for any parameters leaves `x in ($1, $2)`, or an expression of one value for the run. False for anything else. */
static bool
filter_value(Node *rhs, const FilterOf *of, Datum *val, bool *isnull, Oid *type)
{
	ArrayExpr  *list = (ArrayExpr *) rhs;
	Datum	   *items;
	bool	   *nulls;
	int			n;
	int			lower = 1;
	int			i = 0;
	ListCell   *lc;
	int16		len;
	bool		byval;
	char		align;

	if (rhs == NULL || !IsA(rhs, ArrayExpr))
		return (of->shape ? has_qual_rhs_shape(rhs, type) : eval_qual_rhs(rhs, of->ps, val, isnull, type)) ||
			run_value(rhs, of, val, isnull, type);
	if (list->multidims || list->elements == NIL)
		return false;
	n = list_length(list->elements);
	items = palloc(sizeof(Datum) * n);
	nulls = palloc(sizeof(bool) * n);
	foreach(lc, list->elements)
	{
		Oid			item;

		if (of->shape ? !has_qual_rhs_shape(lfirst(lc), &item) : !eval_qual_rhs(lfirst(lc), of->ps, &items[i], &nulls[i], &item))
			return run_value(rhs, of, val, isnull, type);
		if (!IsBinaryCoercible(item, list->element_typeid))
			return false;
		i++;
	}
	*type = list->array_typeid;
	if (of->shape)
		return true;
	get_typlenbyvalalign(list->element_typeid, &len, &byval, &align);
	*val = PointerGetDatum(construct_md_array(items, nulls, 1, &n, &lower, list->element_typeid, len, byval, align));
	*isnull = false;
	return true;
}

/* `column op value`, or `column op any (list)`, of a value in hand. */
static FilterSays
filter_compared(Term *t, Var *v, Oid opno, Oid coll, Datum val, bool isnull, Oid type, bool list, const FilterOf *of)
{
	Oid			send;

	/* The operator is strict: compared with NULL, no row passes. */
	if (isnull)
		return SAYS_NEVER;
	if (!binary_io(type, &send) || (list && !OidIsValid(get_element_type(type))))
		return SAYS_NOTHING;
	t->att = v->varattno;
	t->coltype = TupleDescAttr(RelationGetDescr(of->heap), v->varattno - 1)->atttypid;
	if (get_typtype(t->coltype) == TYPTYPE_PSEUDO)
		return SAYS_NOTHING;
	t->kind = list ? 'a' : 'v';
	t->fn = get_opcode(opno);
	t->coll = coll;
	t->type = type;
	if (of->shape)
		return SAYS_TERM;
	if (get_typlen(type) == -1 && toast_raw_datum_size(val) > of->most)
		return SAYS_NOTHING;
	if (list)
	{
		ArrayType  *values = DatumGetArrayTypeP(val);

		if (ArrayGetNItems(ARR_NDIM(values), ARR_DIMS(values)) > MAX_FILTER_LIST)
			return SAYS_NOTHING;
	}
	t->value = binary_hex(send, val);
	return SAYS_TERM;
}

/* `column op value`, or `column op any (list)`. */
static FilterSays
filter_comparison(Term *t, Var *v, Oid opno, Oid coll, Node *rhs, bool list, const FilterOf *of)
{
	Oid			type;
	Datum		val = (Datum) 0;
	bool		isnull = false;

	if (!op_is_builtin_btree(opno, get_opcode(opno)) || !filter_value(rhs, of, &val, &isnull, &type))
		return SAYS_NOTHING;
	return filter_compared(t, v, opno, coll, val, isnull, type, list, of);
}

/*
 * `column in (select …)` where the executor hashed what the sub-select returned, as it does for a row-level security
 * policy on a table of members: the rows the scan returns have one of those values in the column. A change to what the
 * sub-select read reaches the query by what that read. A run that follows records the values it has then. On the delta
 * path nothing records them until a run: the probe for the changed member's value (kyber_sec_probe_stmt) adds a range of
 * that value with no list, beside the ranges that keep the last run's. The values are a list like any other a filter has,
 * and past as many, the range is the wider one without.
 */
static FilterSays
filter_members(Term *t, SubPlan *sub, const FilterOf *of)
{
	OpExpr	   *op = (OpExpr *) sub->testexpr;
	SubPlanState *state = NULL;
	Node	   *member;
	Var		   *v;
	Oid			type;
	Oid			list;
	TupleHashIterator iter;
	TupleHashEntry entry;
	TupleTableSlot *slot;
	ArrayBuildState *values;
	ListCell   *lc;

	if (sub->subLinkType != ANY_SUBLINK || !sub->useHashTable || sub->parParam != NIL || op == NULL || !IsA(op, OpExpr) || list_length(op->args) != 2)
		return SAYS_NOTHING;
	v = filter_column(linitial(op->args), of);
	member = lsecond(op->args);
	while (member && IsA(member, RelabelType))
		member = (Node *) ((RelabelType *) member)->arg;
	if (v == NULL || member == NULL || !IsA(member, Param) || !op_is_builtin_btree(op->opno, get_opcode(op->opno)))
		return SAYS_NOTHING;
	type = ((Param *) member)->paramtype;
	type = type == VARCHAROID ? TEXTOID : type;
	list = get_array_type(type);
	if (!OidIsValid(list) || of->ps == NULL)
		return SAYS_NOTHING;
	if (of->shape)
		return filter_compared(t, v, op->opno, op->inputcollid, (Datum) 0, false, list, true, of);
	foreach(lc, of->ps->subPlan)
		if (((SubPlanState *) lfirst(lc))->subplan == sub)
			state = lfirst(lc);
	/* Not made yet, where no row came as far as this clause, or another run's, which this one has not made again. The mark is on the plan state every copy of the sub-select shares, and the first copy to make its table again clears it for the rest: a table another query's turn left in a second copy would pass here, and a plan with two copies takes no such turn (kyber_plan_shares_a_run). */
	if (state == NULL || state->hashtable == NULL || state->planstate->chgParam != NULL || !bms_is_subset(state->planstate->plan->extParam, of->fixed))
		return SAYS_NOTHING;
	if (state->hashtable->hashtab->members > MAX_FILTER_LIST)
		return SAYS_NOTHING;
	/* Its slot is the table's own, which the executor fills for each row it looks up. */
	slot = MakeSingleTupleTableSlot(state->hashtable->tableslot->tts_tupleDescriptor, &TTSOpsMinimalTuple);
	values = initArrayResult(type, CurrentMemoryContext, false);
	InitTupleHashIterator(state->hashtable, &iter);
	while ((entry = ScanTupleHashTable(state->hashtable, &iter)) != NULL)
	{
		Datum		val;
		bool		isnull;

#if PG_VERSION_NUM >= 180000
		ExecStoreMinimalTuple(TupleHashEntryGetTuple(entry), slot, false);
#else
		ExecStoreMinimalTuple(entry->firstTuple, slot, false);
#endif
		val = slot_getattr(slot, 1, &isnull);
		if (!isnull)
			values = accumArrayResult(values, val, false, type, CurrentMemoryContext);
	}
	TermTupleHashIterator(&iter);
	ExecDropSingleTupleTableSlot(slot);
	if (values->nelems == 0)
		return SAYS_NEVER;
	return filter_compared(t, v, op->opno, op->inputcollid, makeArrayResult(values, CurrentMemoryContext), false, list, true, of);
}

/* A boolean column by itself, or under NOT, which is what the planner makes of `done = true` and `done = false`. */
static FilterSays
filter_flag(Term *t, Node *node, bool value, const FilterOf *of)
{
	Var		   *v = filter_column(node, of);

	if (v == NULL || TupleDescAttr(RelationGetDescr(of->heap), v->varattno - 1)->atttypid != BOOLOID)
		return SAYS_NOTHING;
	t->att = v->varattno;
	t->coltype = t->type = BOOLOID;
	t->kind = 'v';
	t->fn = F_BOOLEQ;
	t->value = value ? "01" : "00";
	return SAYS_TERM;
}

static FilterSays
filter_null(Term *t, Node *node, bool null, const FilterOf *of)
{
	Var		   *v = filter_column(node, of);

	if (v == NULL)
		return SAYS_NOTHING;
	t->att = v->varattno;
	t->coltype = TupleDescAttr(RelationGetDescr(of->heap), v->varattno - 1)->atttypid;
	t->kind = null ? 'n' : 'm';
	return SAYS_TERM;
}

/* What one clause of a filter says. */
static FilterSays
filter_clause(Term *t, Node *node, const FilterOf *of)
{
	Var		   *v;

	if (node == NULL)
		return SAYS_NOTHING;
	switch (nodeTag(node))
	{
		case T_Var:
			return filter_flag(t, node, true, of);
		case T_BoolExpr:
			if (((BoolExpr *) node)->boolop != NOT_EXPR)
				return SAYS_NOTHING;
			return filter_flag(t, linitial(((BoolExpr *) node)->args), false, of);
		case T_BooleanTest:
			{
				BooleanTest *b = (BooleanTest *) node;

				switch (b->booltesttype)
				{
					case IS_TRUE:
					case IS_FALSE:
						return filter_flag(t, (Node *) b->arg, b->booltesttype == IS_TRUE, of);
					case IS_UNKNOWN:
					case IS_NOT_UNKNOWN:
						return filter_null(t, (Node *) b->arg, b->booltesttype == IS_UNKNOWN, of);
					default:
						return SAYS_NOTHING;
				}
			}
		case T_NullTest:
			if (((NullTest *) node)->argisrow)
				return SAYS_NOTHING;
			return filter_null(t, (Node *) ((NullTest *) node)->arg, ((NullTest *) node)->nulltesttype == IS_NULL, of);
		case T_SubPlan:
			return filter_members(t, (SubPlan *) node, of);
		case T_OpExpr:
			{
				OpExpr	   *op = (OpExpr *) node;
				Oid			opno;

				if (list_length(op->args) != 2)
					return SAYS_NOTHING;
				if ((v = filter_column(linitial(op->args), of)) != NULL)
					return filter_comparison(t, v, op->opno, op->inputcollid, lsecond(op->args), false, of);
				if ((v = filter_column(lsecond(op->args), of)) != NULL && OidIsValid(opno = get_commutator(op->opno)))
					return filter_comparison(t, v, opno, op->inputcollid, linitial(op->args), false, of);
				return SAYS_NOTHING;
			}
		case T_ScalarArrayOpExpr:
			{
				ScalarArrayOpExpr *op = (ScalarArrayOpExpr *) node;

				if (!op->useOr || (v = filter_column(linitial(op->args), of)) == NULL)
					return SAYS_NOTHING;
				return filter_comparison(t, v, op->opno, op->inputcollid, lsecond(op->args), true, of);
			}
		case T_RowCompareExpr:
			{
				RowCompareExpr *row = (RowCompareExpr *) node;
				Node	   *value = linitial(row->rargs);
				Oid			lefttype;
				Oid			righttype;
				Oid			opno;
#if PG_VERSION_NUM >= 180000
				bool		less = row->cmptype == COMPARE_LT || row->cmptype == COMPARE_LE;
#else
				bool		less = row->rctype == ROWCOMPARE_LT || row->rctype == ROWCOMPARE_LE;
#endif

				op_input_types(linitial_oid(row->opnos), &lefttype, &righttype);
				v = filter_column(linitial(row->largs), of);
				if (v == NULL)
				{
					Oid			swap = lefttype;

					v = filter_column(linitial(row->rargs), of);
					value = linitial(row->largs);
					lefttype = righttype;
					righttype = swap;
					less = !less;
				}
				if (v == NULL)
					return SAYS_NOTHING;
				/* `(at, id) < (x, y)` passes no row whose `at` is above x. */
				opno = get_opfamily_member(linitial_oid(row->opfamilies), lefttype, righttype, less ? BTLessEqualStrategyNumber : BTGreaterEqualStrategyNumber);
				if (!OidIsValid(opno))
					return SAYS_NOTHING;
				return filter_comparison(t, v, opno, linitial_oid(row->inputcollids), value, false, of);
			}
		default:
			return SAYS_NOTHING;
	}
}

/* Adds the terms of clauses a row passes together to `range`. False where no row passes them. */
static bool
filter_terms(Range *range, List *clauses, const FilterOf *of)
{
	ListCell   *lc;

	foreach(lc, clauses)
	{
		Term		t;

		if (range->nterms == MAX_FILTER_TERMS)
			break;
		memset(&t, 0, sizeof(t));
		t.filter = true;
		switch (filter_clause(&t, lfirst(lc), of))
		{
			case SAYS_NEVER:
				return false;
			case SAYS_TERM:
				range->terms[range->nterms++] = t;
				break;
			case SAYS_NOTHING:
				break;
		}
	}
	return true;
}

static Range *
filter_range(const Range *with)
{
	Range	   *range = palloc(sizeof(Range));

	range->terms = palloc(sizeof(Term) * MAX_FILTER_TERMS);
	range->nterms = with ? with->nterms : 0;
	if (range->nterms > 0)
		memcpy(range->terms, with->terms, sizeof(Term) * range->nterms);
	return range;
}

/*
 * The ways a row can pass a filter, each a range: the terms of its clauses together, and where one is an OR whose every
 * arm says something, that arm's with them. One such OR, the first: two would take a range for each pair of their arms.
 * NIL where no term says anything, and where no row passes (*never). `also` is clauses every row passes too, whose ORs
 * are taken elsewhere.
 */
static List *
filter_ways(List *clauses, List *also, const FilterOf *of, bool *never)
{
	Range	   *all = filter_range(NULL);
	ListCell   *lc;

	*never = !filter_terms(all, clauses, of) || !filter_terms(all, also, of);
	if (*never)
		return NIL;
	foreach(lc, clauses)
	{
		BoolExpr   *either = lfirst(lc);
		List	   *ways = NIL;
		bool		silent = false;
		ListCell   *ac;

		if (!is_orclause(either) || list_length(either->args) > MAX_FILTER_WAYS)
			continue;
		foreach(ac, either->args)
		{
			Node	   *arm = lfirst(ac);
			Range	   *way = filter_range(all);

			if (!filter_terms(way, is_andclause(arm) ? ((BoolExpr *) arm)->args : list_make1(arm), of))
				continue;
			if (way->nterms == all->nterms)
			{
				silent = true;
				break;
			}
			ways = lappend(ways, way);
		}
		if (silent)
			continue;
		*never = ways == NIL;
		return ways;
	}
	return all->nterms > 0 ? list_make1(all) : NIL;
}

/* Whether a scan's filter says anything of the rows that pass it, as the executor starts. */
static bool
filter_has_terms(ScanState *ss, Relation heap, const EstateHooks *eh)
{
	FilterOf	of = {heap, ((Scan *) ss->ps.plan)->scanrelid, &ss->ps, eh->fixed, true, 0};
	bool		never;

	return filter_ways(ss->ps.plan->qual, NIL, &of, &never) != NIL;
}

/* Reads a scan's filter, with this run's parameters. Beside an index's keys, its values are kept once for each range, so a long one is left out. */
static void
read_filter(CapHookState *st, ScanState *ss, Relation heap, const EstateHooks *eh, bool beside_keys)
{
	FilterOf	of = {heap, ((Scan *) ss->ps.plan)->scanrelid, &ss->ps, eh->fixed, false, beside_keys ? MAX_FILTER_VALUE : MaxAllocHugeSize};

	List	   *also = NIL;

	/* Where a bitmap is the AND of several indexes' rows, the first one's keys are the range (collect_bitmap_sources), and the rest are in the condition the scan checks again. */
	if (IsA(ss, BitmapHeapScanState) && IsA(outerPlanState(ss), BitmapAndState))
		also = ((BitmapHeapScan *) ss->ps.plan)->bitmapqualorig;
	st->filter_read = true;
	if (kyber_qual_capture && (ss->ps.plan->qual != NIL || also != NIL))
		st->filter_ways = filter_ways(ss->ps.plan->qual, also, &of, &st->filter_never);
}

/* What a partial index's predicate says of every row it holds. The planner leaves a clause the predicate implies out of the scan's filter. */
static void
index_predicate(KeySource *src, Relation index, Relation heap)
{
	FilterOf	of = {heap, 1, NULL, NULL, false, MAX_FILTER_VALUE};
	Range	   *range;

	if (heap_attisnull(index->rd_indextuple, Anum_pg_index_indpred, NULL))
		return;
	range = filter_range(NULL);
	/* A predicate no row passes is left out whole: its index is empty, and the planner's to use or not. */
	if (!filter_terms(range, RelationGetIndexPredicate(index), &of))
		return;
	src->predicate = range->terms;
	src->npredicate = range->nterms;
}

/*
 * Pure built-in scalar types whose built-in immutable strict operators never
 * touch syscache, typcache, or CurrentResourceOwner — safe to evaluate outside
 * a transaction while decoding Commit Ring tuples.
 * Note: array types (e.g. text[]) have typtype == TYPTYPE_BASE in pg_type, so
 * checking typtype alone is unsafe (arrayoverlap calls lookup_type_cache!).
 */
static bool
hybrid_safe_scalar_type(Oid typid)
{
	switch (typid)
	{
		case BOOLOID:
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case FLOAT4OID:
		case FLOAT8OID:
		case NUMERICOID:
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
		case BYTEAOID:
		case DATEOID:
		case TIMEOID:
		case TIMETZOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case INTERVALOID:
		case UUIDOID:
		case OIDOID:
			return true;
		default:
			return false;
	}
}

/*
 * A type a filter term can weigh outside a transaction: one of hybrid_safe_scalar_type's, an array of one, or a domain
 * over either, whose constraints a filter has no need to check. `array` says which. An array's operators find its
 * element type in the type cache, and keep what they found in their call's own state: kyber_capture_hybrid_filter has
 * each term's run once, inside the run's transaction (hybrid_term_warm), so that none looks there again.
 */
static bool
hybrid_safe_type(Oid typid, bool *array)
{
	Oid			base = getBaseType(typid);
	Oid			elem;

	*array = false;
	if (hybrid_safe_scalar_type(base))
		return true;
	elem = get_element_type(base);
	if (OidIsValid(elem) && hybrid_safe_scalar_type(elem))
	{
		*array = true;
		return true;
	}
	return false;
}

/* An array operator's function that keeps its element type's cache entry in its call's state after its first call. */
static bool
hybrid_array_fn(Oid fn)
{
	return fn == F_ARRAYCONTAINS || fn == F_ARRAYCONTAINED || fn == F_ARRAYOVERLAP || fn == F_ARRAY_EQ || fn == F_ARRAY_NE;
}

/*
 * The most elements an array term's value may have. Containment and overlap compare every element of one array with
 * every element of the other, and the worker weighs a row against its queries' terms with no time limit, as decoding
 * does every query's: with this, and a row's array weighed only when stored uncompressed, which a page bounds, a term
 * costs a row at most some hundred thousand comparisons.
 */
#define HYBRID_ARRAY_ITEMS 64

/*
 * Extracts strict immutable WHERE predicates from a single-table scan in Gear 2
 * core mode so worker.c can suppress shared-page and unindexed SeqScan false
 * wakeups directly against Commit Ring HeapTuples with zero catalog reads.
 */
static void
extract_hybrid_qual_list(List *quals, Index scanrelid, PlanState *ps, Relation heap,
						 KyberQualTerm **terms_io, int *nterms_io, int *cap_io, bool *empty_io)
{
	ListCell   *lc;
	TupleDesc	td = RelationGetDescr(heap);

	foreach(lc, quals)
	{
		Node	   *q = lfirst(lc);

		if (IsA(q, NullTest))
		{
			NullTest   *nt = (NullTest *) q;
			Node	   *arg = (Node *) nt->arg;

			while (arg && IsA(arg, RelabelType))
				arg = (Node *) ((RelabelType *) arg)->arg;
			if (!nt->argisrow && arg && IsA(arg, Var))
			{
				Var		   *v = (Var *) arg;

				if (v->varno == scanrelid && v->varattno > 0 &&
					v->varattno <= td->natts &&
					!TupleDescAttr(td, v->varattno - 1)->attisdropped)
				{
					KyberQualTerm *t;

					if (*nterms_io >= *cap_io)
					{
						*cap_io = *cap_io == 0 ? 8 : *cap_io * 2;
						*terms_io = *terms_io == NULL
							? palloc0(sizeof(KyberQualTerm) * (*cap_io))
							: repalloc(*terms_io, sizeof(KyberQualTerm) * (*cap_io));
					}
					t = &(*terms_io)[(*nterms_io)++];
					memset(t, 0, sizeof(*t));
					t->att = v->varattno;
					t->coltype = TupleDescAttr(td, v->varattno - 1)->atttypid;
					t->kind = (nt->nulltesttype == IS_NULL) ? 'n' : 'm';
				}
			}
		}
		else if (IsA(q, OpExpr))
		{
			OpExpr	   *op = (OpExpr *) q;
			Node	   *a;
			Node	   *b;
			Var		   *v = NULL;
			Node	   *other = NULL;
			Oid			opno = op->opno;

			if (list_length(op->args) != 2)
				continue;
			a = linitial(op->args);
			b = lsecond(op->args);
			while (a && IsA(a, RelabelType))
				a = (Node *) ((RelabelType *) a)->arg;
			while (b && IsA(b, RelabelType))
				b = (Node *) ((RelabelType *) b)->arg;
			if (a && IsA(a, Var) && ((Var *) a)->varno == scanrelid && ((Var *) a)->varattno > 0)
			{
				v = (Var *) a;
				other = b;
			}
			else if (b && IsA(b, Var) && ((Var *) b)->varno == scanrelid && ((Var *) b)->varattno > 0)
			{
				opno = get_commutator(op->opno);
				if (!OidIsValid(opno))
					continue;
				v = (Var *) b;
				other = a;
			}
			if (v != NULL && other != NULL && v->varattno <= td->natts &&
				!TupleDescAttr(td, v->varattno - 1)->attisdropped)
			{
				Datum		val;
				bool		isnull;
				Oid			valtype;
				Oid			fn = get_opcode(opno);
				Oid			coltype = TupleDescAttr(td, v->varattno - 1)->atttypid;
				bool		array;
				bool		val_array;

				/*
				 * Hybrid filter evaluates outside a transaction during ring
				 * decode: only built-in immutable strict operators on built-in
				 * base types, arrays of them and domains over either, and
				 * built-in collations, are safe without syscache or transaction
				 * state (hybrid_safe_type).
				 */
				if (!OidIsValid(fn) || fn >= FirstNormalObjectId ||
					func_volatile(fn) != PROVOLATILE_IMMUTABLE || !func_strict(fn))
					continue;
				if (!hybrid_safe_type(coltype, &array) || (array && !hybrid_array_fn(fn)))
					continue;
				if (OidIsValid(op->inputcollid) && op->inputcollid >= FirstNormalObjectId)
					continue;
				if (!eval_qual_rhs(other, ps, &val, &isnull, &valtype))
					continue;
				if (isnull)
				{
					*empty_io = true;
					return;
				}
				if (!hybrid_safe_type(valtype, &val_array) || val_array != array)
					continue;
				if (array)
				{
					ArrayType  *a = DatumGetArrayTypeP(val);

					if (ArrayGetNItems(ARR_NDIM(a), ARR_DIMS(a)) > HYBRID_ARRAY_ITEMS)
						continue;
					val = PointerGetDatum(a);
				}
				{
					int16		typlen;
					bool		typbyval;
					KyberQualTerm *t;

					get_typlenbyval(valtype, &typlen, &typbyval);
					/* Never store external TOAST pointers in long-lived filter context */
					if (!typbyval && typlen == -1 && VARATT_IS_EXTERNAL(DatumGetPointer(val)))
						val = PointerGetDatum(PG_DETOAST_DATUM_COPY(val));
					if (*nterms_io >= *cap_io)
					{
						*cap_io = *cap_io == 0 ? 8 : *cap_io * 2;
						*terms_io = *terms_io == NULL
							? palloc0(sizeof(KyberQualTerm) * (*cap_io))
							: repalloc(*terms_io, sizeof(KyberQualTerm) * (*cap_io));
					}
					t = &(*terms_io)[(*nterms_io)++];
					memset(t, 0, sizeof(*t));
					t->att = v->varattno;
					t->coltype = coltype;
					t->opfn = fn;
					t->coll = op->inputcollid;
					t->kind = 'v';
					t->array = array;
					t->val_byval = typbyval;
					t->val_len = typlen;
					t->val = typbyval ? val : datumCopy(val, false, typlen);
					/* An equality a hash speaks for, by built-in hash functions; text's only under a collation that needs no lookup, and no array's, whose hash function looks up its element type. */
					{
						Oid			lhs;
						Oid			rhs;

						if (!array && get_op_hash_functions(opno, &lhs, &rhs) && OidIsValid(lhs) && OidIsValid(rhs) &&
							lhs < FirstNormalObjectId && rhs < FirstNormalObjectId &&
							(!OidIsValid(op->inputcollid) || op->inputcollid == DEFAULT_COLLATION_OID || op->inputcollid == C_COLLATION_OID))
						{
							t->hashcol = lhs;
							t->hashval = rhs;
						}
					}
				}
			}
		}
	}
}

/*
 * Whether a bitmap heap scan read a page lossy, which returns every row on it: its condition then refuses rows the scan
 * read. Its pages are exact while the bitmap fits in work_mem, and a btree index's are then the rows its condition finds.
 */
static void
hybrid_scan_lossy(CapHybridScan *h)
{
	BitmapHeapScanState *b;

	if (!h->bitmap || h->ss == NULL || !IsA(h->ss, BitmapHeapScanState))
		return;
	b = (BitmapHeapScanState *) h->ss;
#if PG_VERSION_NUM >= 180000
	if (b->stats.lossy_pages > 0)
#else
	if (b->lossy_pages > 0)
#endif
		h->lossy = true;
}

static bool is_btree(Relation index);

/* Whether every index a bitmap scan reads through is a btree index, whose pages a scan reads only the rows of its condition from. */
static bool
bitmap_exact(PlanState *ps)
{
	if (ps == NULL)
		return false;
	if (IsA(ps, BitmapIndexScanState))
		return is_btree(((BitmapIndexScanState *) ps)->biss_RelationDesc);
	if (IsA(ps, BitmapAndState))
	{
		BitmapAndState *b = (BitmapAndState *) ps;

		for (int i = 0; i < b->nplans; i++)
			if (!bitmap_exact(b->bitmapplans[i]))
				return false;
		return b->nplans > 0;
	}
	if (IsA(ps, BitmapOrState))
	{
		BitmapOrState *b = (BitmapOrState *) ps;

		for (int i = 0; i < b->nplans; i++)
			if (!bitmap_exact(b->bitmapplans[i]))
				return false;
		return b->nplans > 0;
	}
	return false;
}

/* A scan's terms, in cap_run_cxt: its quals', then its index condition's, marked where the scan never read a row that fails one (KyberQualTerm.indexed). */
static void
hybrid_scan_terms(CapHybridScan *h, ScanState *ss, Relation heap, List *extra, bool exact)
{
	MemoryContext old = MemoryContextSwitchTo(cap_run_cxt);
	int			cap = 0;

	h->terms = NULL;
	h->nterms = 0;
	h->empty = false;
	if (ss->ps.plan->qual != NIL)
		extract_hybrid_qual_list(ss->ps.plan->qual, ((Scan *) ss->ps.plan)->scanrelid, &ss->ps, heap, &h->terms, &h->nterms, &cap, &h->empty);
	if (!h->empty && extra != NIL)
	{
		int			from = h->nterms;

		extract_hybrid_qual_list(extra, ((Scan *) ss->ps.plan)->scanrelid, &ss->ps, heap, &h->terms, &h->nterms, &cap, &h->empty);
		for (int i = from; i < h->nterms; i++)
			h->terms[i].indexed = exact;
	}
	MemoryContextSwitchTo(old);
}

/* The capture's entry for a table, made where it has none. */
static CapHybridScan *
hybrid_scan_for(Relation heap, bool *found)
{
	ListCell   *lc;
	CapHybridScan *h;
	MemoryContext old;

	foreach(lc, cap_hybrid_scans)
	{
		h = lfirst(lc);
		if (h->rel == RelationGetRelid(heap))
		{
			*found = true;
			return h;
		}
	}
	*found = false;
	old = MemoryContextSwitchTo(cap_cxt);
	h = palloc0(sizeof(CapHybridScan));
	h->rel = RelationGetRelid(heap);
#if PG_VERSION_NUM >= 160000
	h->relnum = (uint32) heap->rd_locator.relNumber;
#else
	h->relnum = (uint32) heap->rd_node.relNode;
#endif
	cap_hybrid_scans = lappend(cap_hybrid_scans, h);
	MemoryContextSwitchTo(old);
	return h;
}

/* A table read by a scan no filter can speak for: a change to it is weighed by nothing. */
static void
hybrid_scan_none(Relation heap)
{
	bool		found;

	if (!cap_core_mode || heap == NULL)
		return;
	hybrid_scan_for(heap, &found)->none = true;
}

static void
capture_hybrid_scan(ScanState *ss, List *extra_quals, bool exact, EstateHooks *eh)
{
	Relation	heap = ss->ss_currentRelation;
	CapHybridScan *h;
	bool		found;
	bool		nested;

	if (!cap_core_mode || !kyber_qual_capture || cap_hybrid_disqualified || heap == NULL)
		return;
	h = hybrid_scan_for(heap, &found);
	if (found || heap->rd_rel->relkind != RELKIND_RELATION)
	{
		h->none = true;
		h->ss = NULL;
		return;
	}
	nested = cap_hybrid_root_ended || eh->root != cap_hybrid_root;
	{
		MemoryContext old = MemoryContextSwitchTo(cap_cxt);

		h->tupdesc = CreateTupleDescCopy(RelationGetDescr(heap));
		MemoryContextSwitchTo(old);
	}
	hybrid_consts_only = nested;
	PG_TRY();
	{
		hybrid_scan_terms(h, ss, heap, extra_quals, exact);
	}
	PG_FINALLY();
	{
		hybrid_consts_only = false;
	}
	PG_END_TRY();
	if (!nested)
	{
		h->ss = ss;
		h->extra = extra_quals;
		h->extra_exact = exact;
		h->bitmap = IsA(ss, BitmapHeapScanState);
	}
	/* A nested executor's ends before the run does, and nothing reads whether it went lossy. */
	else if (IsA(ss, BitmapHeapScanState))
		for (int i = 0; i < h->nterms; i++)
			h->terms[i].indexed = false;
}

/* An index column of an index-only scan as the table's column it is: a column of an expression, or one the index cannot return, stays the index's, which the filter leaves out. */
static Node *
index_var_on_heap(Node *node, void *context)
{
	IndexOnlyScan *ios = context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var) && ((Var *) node)->varno == INDEX_VAR)
	{
		Var		   *v = (Var *) node;
		TargetEntry *te = v->varattno >= 1 && v->varattno <= list_length(ios->indextlist) ? list_nth(ios->indextlist, v->varattno - 1) : NULL;

		if (te != NULL && IsA(te->expr, Var) && ((Var *) te->expr)->varno == ios->scan.scanrelid && ((Var *) te->expr)->varattno > 0)
			return (Node *) copyObject(te->expr);
		return copyObject(node);
	}
	return expression_tree_mutator(node, index_var_on_heap, context);
}

/* An index-only scan's index conditions on the table's columns, in the memory its plan's state lives in, for capture_hybrid_scan. */
static List *
index_only_quals(IndexOnlyScanState *ioss)
{
	IndexOnlyScan *ios = (IndexOnlyScan *) ioss->ss.ps.plan;
	MemoryContext old = MemoryContextSwitchTo(ioss->ss.ps.state->es_query_cxt);
	List	   *quals = (List *) index_var_on_heap((Node *) ios->indexqual, ios);

	MemoryContextSwitchTo(old);
	return quals;
}

/* Every hooked scan runs through here: the scan, then what it read. */
static TupleTableSlot *
observe(PlanState *node)
{
	NodeHook   *h = hash_search(node_hooks, &node, HASH_FIND, NULL);
	TupleTableSlot *slot;

	if (h == NULL)
		elog(ERROR, "kyber: a hooked plan node has no hook");
	slot = h->original(node);
	/* Whatever the read set keeps of its table. */
	if (h->noted && cap_notes != NULL && capturing && h->generation == generation)
	{
		if (!TupIsNull(slot))
			cap_notes->see(cap_notes, KYBER_NOTED_ROW, ((ScanState *) node)->ss_currentRelation, ((ScanState *) node)->ss_ScanTupleSlot);
		else if (IsA(node, SeqScanState) && node->qual == NULL)
			cap_notes->see(cap_notes, KYBER_NOTED_ALL, ((ScanState *) node)->ss_currentRelation, NULL);
	}
	if (capturing && h->generation == generation && !h->rel->coarse)
	{
		MemoryContext old = MemoryContextSwitchTo(cap_run_cxt);
		Relation	heap = ((ScanState *) node)->ss_currentRelation;
		CapHookState *st = h->state;
		int			i;

		/* On the commit ring a scan is hooked for its Limit's watermark alone: it records no read set. */
		if (!st->filter_read && !cap_core_mode)
			read_filter(st, (ScanState *) node, heap, h->eh, h->nsources > 0);
		if (st->use_qual && !st->qual_recorded && !cap_core_mode)
		{
			keep_range(h->rel, st, NULL, 0, MAX_FILTERED_RANGES);
			st->qual_recorded = true;
		}
		for (i = 0; i < h->nsources && !h->rel->coarse && !cap_core_mode; i++)
		{
			ScanKey		keys;
			Relation	index;
			bool		ready;

			/* A scan whose runtime keys were never computed read nothing with them. */
			source_keys(&h->sources[i], &keys, &index, &ready);
			if (ready && keys_changed(&h->sources[i]))
			{
				if (h->sources[i].nkeys > 0 || !st->wm_active)
				{
					int			had = list_length(h->rel->ranges);

					record_range(h->rel, st, &h->sources[i], heap);
					for (; st->wm_keyed && had < list_length(h->rel->ranges); had++)
						st->wm_ranges = lappend(st->wm_ranges, list_nth(h->rel->ranges, had));
				}
			}
		}
		if (!TupIsNull(slot))
		{
			TupleTableSlot *scanslot = ((ScanState *) node)->ss_ScanTupleSlot;

			if (!cap_core_mode)
				record_key(h->rel, scanslot);
			if (h->wm_limit != NULL && st != NULL && st->wm_active && st->wm_att > 0 &&
				scanslot != NULL && !TupIsNull(scanslot))
			{
				bool		isnull;
				Datum		d = slot_getattr(scanslot, st->wm_att, &isnull);

				st->wm_rows_seen++;
				st->wm_no_count = h->wm_limit->noCount;
				st->wm_limit_opt = h->wm_limit->limitOption;
				st->wm_count = h->wm_limit->count;
				st->wm_limit_seen = true;
				if (st->wm_has_last && !st->wm_last_null && !st->wm_typbyval &&
					st->wm_last != (Datum) 0)
					pfree(DatumGetPointer(st->wm_last));
				st->wm_has_last = true;
				st->wm_last_null = isnull;
				st->wm_last = (Datum) 0;
				if (!isnull)
					st->wm_last = st->wm_typbyval ? d : datumCopy(d, false, st->wm_typlen);
			}
		}
		MemoryContextSwitchTo(old);
	}
	return slot;
}

/*
 * The index column where a Limit over this ordered scan stops: the first whose rows are not all
 * equal, each column before it pinned by an equality key. -1 where every column is pinned, or a key
 * is one the scan does not read in index order: an array.
 * *bounded says a key compares that column, which a btree scan's strict operators keep from NULL.
 */
static int
watermark_column(IndexScanState *iss, bool *bounded)
{
	Relation	index = iss->iss_RelationDesc;
	int			ncols = index->rd_index->indnkeyatts;
	bool		pinned[INDEX_MAX_KEYS] = {0};
	int			i;
	int			k;

	for (i = 0; i < iss->iss_NumScanKeys; i++)
	{
		ScanKey		sk = &iss->iss_ScanKeys[i];

		if (sk->sk_flags & SK_SEARCHARRAY)
			return -1;
		/* A row comparison bounds its first column, as `IS NOT NULL` does its own, and `IS NULL` pins it. */
		if (cap_core_mode && (sk->sk_flags & (SK_ROW_HEADER | SK_ISNULL)))
			return -1;
		if (sk->sk_attno < 1 || sk->sk_attno > ncols)
			return -1;
		if (sk->sk_flags & SK_ROW_HEADER)
			continue;
		if (sk->sk_flags & SK_ISNULL ? (sk->sk_flags & SK_SEARCHNULL) != 0 : sk->sk_strategy == BTEqualStrategyNumber)
			pinned[sk->sk_attno - 1] = true;
	}
	for (k = 0; k < ncols && pinned[k]; k++)
		;
	*bounded = false;
	for (i = 0; i < iss->iss_NumScanKeys; i++)
		if (iss->iss_ScanKeys[i].sk_attno == k + 1)
			*bounded = true;
	return k < ncols ? k : -1;
}

/* The watermark as a term: the column at most, in the scan's order, its last row's value. */
static Term
watermark_term(CapHookState *st)
{
	Term		wt;

	memset(&wt, 0, sizeof(wt));
	wt.att = st->wm_att;
	wt.coltype = st->wm_coltype;
	wt.fn = st->wm_opfn;
	wt.coll = st->wm_coll;
	wt.type = st->wm_coltype;
	wt.kind = 'v';
	wt.value = binary_hex(st->wm_send, st->wm_last);
	return wt;
}

static void
forget_hooks(void *arg)
{
	EstateHooks *eh = arg;
	ListCell   *lc;

	/* The statement's own executor ends, and its scans with it: the terms stay. */
	if (eh == cap_started)
		cap_started = NULL;
	if (saved_cap_valid && eh == saved_cap.cap_started)
		saved_cap.cap_started = NULL;
	if (eh->root == cap_hybrid_root && !cap_hybrid_root_ended)
	{
		foreach(lc, cap_hybrid_scans)
		{
			CapHybridScan *h = lfirst(lc);

			hybrid_scan_lossy(h);
			h->ss = NULL;
			h->extra = NIL;
		}
		cap_hybrid_root_ended = true;
	}
	if (node_hooks == NULL)
		return;
	foreach(lc, eh->nodes)
	{
		PlanState  *node = lfirst(lc);
		NodeHook   *h = hash_search(node_hooks, &node, HASH_FIND, NULL);

		if (h != NULL && h->wm_limit != NULL && h->state != NULL &&
			capturing && h->generation == generation)
		{
			CapHookState *st = h->state;

			st->wm_no_count = h->wm_limit->noCount;
			st->wm_limit_opt = h->wm_limit->limitOption;
			st->wm_count = h->wm_limit->count;
			st->wm_position = h->wm_limit->position;
			st->wm_limit_seen = true;
			h->wm_limit = NULL;
		}
		hash_search(node_hooks, &node, HASH_REMOVE, NULL);
	}
}

/*
 * Whether an index's access method takes no lock on its pages, so that index_beginscan locks the index whole once and
 * a rescan locks nothing (BRIN, SP-GiST).
 */
static bool
locks_at_start(Relation index)
{
	return index != NULL && !index->rd_indam->ampredlocks;
}

/* A btree's scan returns no row its condition refuses, since its operators are exact, and locks the leaf pages a new row in that range would go to. */
static bool
is_btree(Relation index)
{
	return index != NULL && index->rd_rel->relam == BTREE_AM_OID;
}

/* Whether any index scan under a bitmap's sources locks its index only as it starts. */
static bool
bitmap_locks_at_start(PlanState *ps)
{
	int			i;

	if (ps == NULL)
		return false;
	if (IsA(ps, BitmapIndexScanState))
		return locks_at_start(((BitmapIndexScanState *) ps)->biss_RelationDesc);
	if (IsA(ps, BitmapAndState))
	{
		for (i = 0; i < ((BitmapAndState *) ps)->nplans; i++)
			if (bitmap_locks_at_start(((BitmapAndState *) ps)->bitmapplans[i]))
				return true;
	}
	else if (IsA(ps, BitmapOrState))
	{
		for (i = 0; i < ((BitmapOrState *) ps)->nplans; i++)
			if (bitmap_locks_at_start(((BitmapOrState *) ps)->bitmapplans[i]))
				return true;
	}
	return false;
}

/*
 * The index scans whose keys bound a bitmap: every child of an OR, and the first child of an AND,
 * which always runs (the AND stops at the first child that finds nothing) and whose rows hold the
 * AND's.
 */
static void
collect_bitmap_sources(PlanState *ps, List **out)
{
	if (ps == NULL)
		return;
	if (IsA(ps, BitmapIndexScanState))
		*out = lappend(*out, ps);
	else if (IsA(ps, BitmapAndState))
	{
		BitmapAndState *b = (BitmapAndState *) ps;

		if (b->nplans > 0)
			collect_bitmap_sources(b->bitmapplans[0], out);
	}
	else if (IsA(ps, BitmapOrState))
	{
		BitmapOrState *b = (BitmapOrState *) ps;
		int			i;

		for (i = 0; i < b->nplans; i++)
			collect_bitmap_sources(b->bitmapplans[i], out);
	}
}

/*
 * Whether the executor steps through an array key of these scans, on an index that cannot search
 * arrays itself: the scan key holds only its last element, and no value at all for an array that is
 * empty or NULL, so it says nothing of the range the scan read.
 */
static bool
steps_array_keys(List *sources)
{
	ListCell   *lc;

	foreach(lc, sources)
		if (((BitmapIndexScanState *) lfirst(lc))->biss_NumArrayKeys > 0)
			return true;
	return false;
}

static void
hook_node(PlanState *node, CapRel *rel, List *sources, EstateHooks *eh)
{
	NodeHook   *h;
	KeySource  *srcs;
	CapHookState *state;
	MemoryContext old;
	ListCell   *lc;
	int			n = list_length(sources);
	int			i = 0;

	if (hash_search(node_hooks, &node, HASH_FIND, NULL) != NULL)
		return;

	/*
	 * Its executor's end forgets a node by this list (forget_hooks), so the node is on it before it is in node_hooks: an
	 * error between the two, as its keys and its index's predicate are read, leaves no entry for another executor's node
	 * at this address to find.
	 */
	old = MemoryContextSwitchTo(GetMemoryChunkContext(eh));
	eh->nodes = lappend(eh->nodes, node);
	MemoryContextSwitchTo(old);
	srcs = MemoryContextAllocZero(cap_cxt, sizeof(KeySource) * (n + 1));
	foreach(lc, sources)
		key_source(&srcs[i++], lfirst(lc), ((ScanState *) node)->ss_currentRelation);
	state = MemoryContextAllocZero(cap_cxt, sizeof(CapHookState));
	state->rel = rel;
	cap_sources = lappend(cap_sources, srcs);
	cap_hooks = lappend(cap_hooks, state);
	/* Nothing after the entry is made can fail. */
	h = hash_search(node_hooks, &node, HASH_ENTER, NULL);
	memset((char *) h + sizeof(PlanState *), 0, sizeof(NodeHook) - sizeof(PlanState *));
	h->original = node->ExecProcNodeReal;
	h->generation = generation;
	h->rel = rel;
	h->eh = eh;
	h->nsources = n;
	h->sources = srcs;
	h->state = state;
	ExecSetExecProcNode(node, observe);
}

/* Has the scans below a node that read the noted tables show their rows (kyber_capture_note). */
static bool
note_scans(PlanState *ps, void *context)
{
	EstateHooks *eh = context;

	if (ps == NULL || cap_notes == NULL)
		return false;
	switch (nodeTag(ps))
	{
		case T_SeqScanState:
		case T_IndexScanState:
		case T_BitmapHeapScanState:
		case T_TidScanState:
		case T_TidRangeScanState:
		case T_IndexOnlyScanState:
		case T_SampleScanState:
		case T_ForeignScanState:
		case T_CustomScanState:
			{
				Relation	heap = ((ScanState *) ps)->ss_currentRelation;
				NodeHook   *h;
				int			i;

				for (i = 0; heap != NULL && i < cap_notes->nrels && cap_notes->rels[i] != RelationGetRelid(heap); i++)
					;
				if (heap == NULL || i == cap_notes->nrels)
					break;
				/* A row a parallel worker's scan returned passes through no other process, and one of an index's, or of a scan of another's making, is not the table's whole. */
				if (cap_gathers > 0 || !(IsA(ps, SeqScanState) || IsA(ps, IndexScanState) || IsA(ps, BitmapHeapScanState) || IsA(ps, TidScanState) || IsA(ps, TidRangeScanState)))
				{
					cap_notes->see(cap_notes, KYBER_NOTED_HIDDEN, heap, NULL);
					break;
				}
				h = hash_search(node_hooks, &ps, HASH_FIND, NULL);
				if (h == NULL)
				{
					ListCell   *lc;

					/* A scan the capture keeps no reads of, its table held whole. */
					foreach(lc, cap_rels)
						if (((CapRel *) lfirst(lc))->relid == RelationGetRelid(heap))
						{
							hook_node(ps, lfirst(lc), NIL, eh);
							h = hash_search(node_hooks, &ps, HASH_FIND, NULL);
							break;
						}
				}
				if (h != NULL)
					h->noted = true;
				else
					cap_notes->see(cap_notes, KYBER_NOTED_HIDDEN, heap, NULL);
				break;
			}
		case T_GatherState:
		case T_GatherMergeState:
			{
				bool		done;

				cap_gathers++;
				done = planstate_tree_walker(ps, note_scans, context);
				cap_gathers--;
				return done;
			}
		default:
			break;
	}
	return planstate_tree_walker(ps, note_scans, context);
}

/*
 * From here on in this capture, and in the executor it started last, each row a scan returns of the tables `notes` names goes to notes->see as the scan returns it: the whole row, past the scan's own filter. A capture that nests in this one notes nothing unless it asks.
 */
void
kyber_capture_note(KyberNotes *notes)
{
	MemoryContext old;

	if (!capturing || cap_core_mode)
		return;
	cap_notes = notes;
	if (cap_started == NULL)
		return;
	old = MemoryContextSwitchTo(cap_cxt);
	(void) note_scans(cap_started->root, cap_started);
	MemoryContextSwitchTo(old);
}

/*
 * A scan below a Gather, which a parallel worker may run: nothing it returns there passes through this backend, so its table is read whole, as by every run of the plan. One a serial run would have kept the keys of, by its terms or its index, is counted after the run (wide_rows): with few enough rows, the next run is serial again (kyber_capture_wide_lost). False for a node that is not a table's scan.
 */
static bool
read_whole_below_gather(PlanState *ps, const EstateHooks *eh)
{
	Relation	heap = NULL;
	CapRel	   *rel;
	bool		keyable = false;

	switch (nodeTag(ps))
	{
		case T_SeqScanState:
			heap = ((ScanState *) ps)->ss_currentRelation;
			if (kyber_qual_capture && ps->plan->qual != NIL)
			{
				MemoryContext old = MemoryContextSwitchTo(cap_run_cxt);

				keyable = filter_has_terms((ScanState *) ps, heap, eh);
				MemoryContextSwitchTo(old);
			}
			break;
		case T_IndexScanState:
			keyable = true;
			break;
		case T_BitmapHeapScanState:
			{
				List	   *sources = NIL;

				collect_bitmap_sources(outerPlanState(ps), &sources);
				keyable = sources != NIL && !steps_array_keys(sources);
			}
			break;
		case T_IndexOnlyScanState:
		case T_TidScanState:
		case T_TidRangeScanState:
			break;
		default:
			return false;
	}
	heap = ((ScanState *) ps)->ss_currentRelation;
	rel = note_rel(heap, false);
	if (keyable && !rel->coarse)
		cap_wide_scans = lappend(cap_wide_scans, ps);
	if (!rel->coarse)
		coarsen(rel);
	rel->coarse_by_plan = true;
	return true;
}

static bool
instrument(PlanState *ps, void *context)
{
	EstateHooks *eh = context;
	ListCell   *lc;

	if (ps == NULL)
		return false;
	/* An InitPlan runs once, at its value's first use, unless it takes another's: before a scan below it reads the value. */
	foreach(lc, ps->initPlan)
	{
		SubPlanState *s = lfirst(lc);
		ListCell   *pc;

		if (s->subplan->subLinkType != CTE_SUBLINK && bms_is_subset(s->planstate->plan->extParam, eh->fixed))
			foreach(pc, s->subplan->setParam)
			{
				MemoryContext old = MemoryContextSwitchTo(GetMemoryChunkContext(eh));

				eh->fixed = bms_add_member(eh->fixed, lfirst_int(pc));
				MemoryContextSwitchTo(old);
			}
	}
	if (cap_gathers > 0 && !cap_core_mode && read_whole_below_gather(ps, eh))
		return planstate_tree_walker(ps, instrument, context);
	switch (nodeTag(ps))
	{
		case T_SeqScanState:
			{
				Relation	heap = ((ScanState *) ps)->ss_currentRelation;

				if (cap_core_mode)
					capture_hybrid_scan((ScanState *) ps, NIL, false, eh);
				if (!cap_core_mode && kyber_qual_capture && ps->plan->qual != NIL)
				{
					MemoryContext old = MemoryContextSwitchTo(cap_run_cxt);
					bool		has_q = filter_has_terms((ScanState *) ps, heap, eh);

					MemoryContextSwitchTo(old);
					if (has_q)
					{
						CapRel	   *rel = note_rel(heap, false);

						if (!rel->coarse)
						{
							NodeHook   *h;

							hook_node(ps, rel, NIL, eh);
							h = hash_search(node_hooks, &ps, HASH_FIND, NULL);
							if (h && h->state)
								h->state->use_qual = true;
						}
						break;
					}
				}
				note_rel(heap, true)->seq = cap_core_mode;
				break;
			}
		case T_TidScanState:
		case T_TidRangeScanState:
			{
				CapRel	   *rel;

				hybrid_scan_none(((ScanState *) ps)->ss_currentRelation);
				rel = note_rel(((ScanState *) ps)->ss_currentRelation, true);
				/* A TID scan locks only the rows it finds, and a TID range scan none: a row that comes to its positions is on no lock. */
				if (cap_core_mode)
					rel->seq = true;
				break;
			}
		case T_IndexOnlyScanState:
			{
				CapRel	   *rel;

				/* Its index conditions name the index's columns (INDEX_VAR), so they reach the filter as the table's. */
				if (cap_core_mode)
					capture_hybrid_scan((ScanState *) ps, index_only_quals((IndexOnlyScanState *) ps), is_btree(((IndexOnlyScanState *) ps)->ioss_RelationDesc), eh);
				rel = note_rel(((ScanState *) ps)->ss_currentRelation, true);
				if (cap_core_mode && locks_at_start(((IndexOnlyScanState *) ps)->ioss_RelationDesc))
					rel->begun = true;
				break;
			}
		case T_SampleScanState:
			if (cap_core_mode)
				cap_hybrid_disqualified = true;
			note_rel(((ScanState *) ps)->ss_currentRelation, true);
			refuse("The query samples a table (TABLESAMPLE), which returns other rows with no write");
			break;
		case T_IndexScanState:
			{
				CapRel	   *rel;

				if (cap_core_mode)
					capture_hybrid_scan((ScanState *) ps, ((IndexScan *) ps->plan)->indexqualorig, is_btree(((IndexScanState *) ps)->iss_RelationDesc), eh);
				if (node_hooks != NULL && hash_search(node_hooks, &ps, HASH_FIND, NULL) != NULL)
					break;
				rel = note_rel(((ScanState *) ps)->ss_currentRelation, false);
				if (cap_core_mode && locks_at_start(((IndexScanState *) ps)->iss_RelationDesc))
					rel->begun = true;

				if (!cap_core_mode && !rel->coarse)
					hook_node(ps, rel, list_make1(ps), eh);
				break;
			}
		case T_BitmapHeapScanState:
			{
				List	   *sources = NIL;
				CapRel	   *rel;

				if (cap_core_mode)
					capture_hybrid_scan((ScanState *) ps, ((BitmapHeapScan *) ps->plan)->bitmapqualorig, bitmap_exact(outerPlanState(ps)), eh);
				collect_bitmap_sources(outerPlanState(ps), &sources);
				/* Coarse by what the plan is, so for every run of it: a family's later queries and a probe's later keys start from what note_rel keeps, and this scan records nothing for them. */
				rel = note_rel(((ScanState *) ps)->ss_currentRelation, sources == NIL || steps_array_keys(sources));
				if (cap_core_mode && bitmap_locks_at_start(outerPlanState(ps)))
					rel->begun = true;
				if (!cap_core_mode && !rel->coarse)
					hook_node(ps, rel, sources, eh);
				break;
			}
		case T_NestLoopState:
		case T_HashJoinState:
		case T_MergeJoinState:
		case T_AppendState:
		case T_MergeAppendState:
		case T_SubqueryScanState:
		case T_CteScanState:
		case T_FunctionScanState:
		case T_RecursiveUnionState:
		case T_ValuesScanState:
		case T_WorkTableScanState:
		case T_TableFuncScanState:
		case T_NamedTuplestoreScanState:
		case T_SetOpState:
		case T_LockRowsState:
			/*
			 * None reads a table of its own: each table it reads is a scan's beneath it, which takes no row its quals
			 * refuse to it. A parameter a join or a sublink passes down varies from row to row, and is no term
			 * (eval_qual_rhs).
			 */
			break;
		case T_LimitState:
			/*
			 * A LIMIT keeps the hybrid filter: a row neither of whose versions passes the scan's quals is in no window before
			 * or after, and moves none.
			 *
			 * Attach ORDER BY ... LIMIT N watermark tracking onto a top-level Limit over a direct
			 * ordered btree IndexScan. The Limit stops after N rows, so the scan read its keys' range
			 * up to the last row's value in the first index column whose rows are not all equal, and
			 * no further: a row past it sorts after the Nth. Without keys the watermark is the range
			 * read; with them it narrows the range the scan recorded, a cursor's page to a window.
			 * On the commit ring, the statement's own Limit's watermark is one more term of its scan's
			 * filter (kyber_capture_hybrid_filter): the scan locked the index's leaf pages it read, and a
			 * row past the watermark on one of them is in no window but a run's after a row of the
			 * window leaves it, which reaches the query by the row that left.
			 */
			if (kyber_qual_capture &&
				ps == eh->root && (!cap_core_mode || (ps == cap_hybrid_root && !cap_hybrid_root_ended)) &&
				((Limit *) ps->plan)->limitOffset == NULL &&
				outerPlanState(ps) != NULL &&
				IsA(outerPlanState(ps), IndexScanState))
			{
				IndexScanState *iss = (IndexScanState *) outerPlanState(ps);
				Relation	index = iss->iss_RelationDesc;
				Relation	heap = iss->ss.ss_currentRelation;
				bool		bounded = false;
				int			k = index != NULL ? watermark_column(iss, &bounded) : -1;

				if (heap != NULL && k >= 0 &&
					index->rd_rel->relam == BTREE_AM_OID &&
					index->rd_index->indkey.values[k] > 0)
				{
					AttrNumber	att = index->rd_index->indkey.values[k];
					Form_pg_attribute attr = TupleDescAttr(RelationGetDescr(heap), att - 1);
					Oid			coltype = attr->atttypid;
					Oid			opfamily = index->rd_opfamily[k];
					Oid			opcintype = index->rd_opcintype[k];
					ScanDirection dir = ((IndexScan *) iss->ss.ps.plan)->indexorderdir;
					bool		desc_col = (index->rd_indoption[k] & INDOPTION_DESC) != 0;
					bool		eff_desc = ScanDirectionIsBackward(dir) ? !desc_col : desc_col;
					bool		nulls_first = (index->rd_indoption[k] & INDOPTION_NULLS_FIRST) != 0;
					bool		eff_nulls_first = ScanDirectionIsBackward(dir) ? !nulls_first : nulls_first;
					StrategyNumber strat = eff_desc
						? BTGreaterEqualStrategyNumber : BTLessEqualStrategyNumber;
					Oid			opno = get_opfamily_member(opfamily, opcintype, opcintype, strat);
					Oid			opfn = OidIsValid(opno) ? get_opcode(opno) : InvalidOid;
					Oid			send;

					/* Skip watermark if NULLs can sort ahead of the watermark on a nullable column the scan's keys let them through */
					if (!attr->attisdropped &&
						get_typtype(coltype) != TYPTYPE_PSEUDO &&
						(!eff_nulls_first || kyber_att_never_null(RelationGetDescr(heap), att - 1) || bounded) &&
						OidIsValid(opfn) && opfn < FirstNormalObjectId &&
						func_strict(opfn) && func_volatile(opfn) == PROVOLATILE_IMMUTABLE &&
						binary_io(coltype, &send))
					{
						CapRel	   *rel = note_rel(heap, false);

						if (!rel->coarse)
						{
							NodeHook   *h;

							hook_node((PlanState *) iss, rel, cap_core_mode ? NIL : list_make1(iss), eh);
							h = hash_search(node_hooks, &iss, HASH_FIND, NULL);
							if (h != NULL && h->state != NULL)
							{
								CapHookState *st = h->state;

								h->wm_limit = (LimitState *) ps;
								st->wm_active = true;
								st->wm_keyed = iss->iss_NumScanKeys > 0;
								st->wm_att = att;
								st->wm_coltype = coltype;
								st->wm_opfn = opfn;
								st->wm_coll = index->rd_indcollation[k];
								st->wm_send = send;
								get_typlenbyval(coltype, &st->wm_typlen, &st->wm_typbyval);
							}
						}
					}
				}
			}
			break;
		case T_ForeignScanState:
			if (cap_core_mode)
				cap_hybrid_disqualified = true;
			refuse("The query reads a foreign table, whose changes logical decoding does not report");
			break;
		case T_CustomScanState:
			if (cap_core_mode && ((ScanState *) ps)->ss_currentRelation == NULL)
				cap_hybrid_disqualified = true;
			hybrid_scan_none(((ScanState *) ps)->ss_currentRelation);
			if (((ScanState *) ps)->ss_currentRelation)
			{
				CapRel	   *rel = note_rel(((ScanState *) ps)->ss_currentRelation, true);

				if (cap_core_mode)
					rel->seq = true;
			}
			else
				refuse("The query runs a custom scan, whose reads are not observed");
			break;
		case T_ModifyTableState:
			refuse("A live query cannot write");
			break;
		case T_GatherState:
		case T_GatherMergeState:
			if (!cap_core_mode)
			{
				bool		done;

				cap_wide_gathers = lappend(cap_wide_gathers, ps);
				cap_gathers++;
				done = planstate_tree_walker(ps, instrument, context);
				cap_gathers--;
				return done;
			}
			break;
		default:
			break;
	}
	return planstate_tree_walker(ps, instrument, context);
}

/* The functions whose value changes with no write, by name, in pg_catalog. */
static void
load_clock_oids(void)
{
	/* Values that move with time or from call to call, refused wherever they are planned, a PL/pgSQL expression included (kyber_plan_refused_call). Called by name, the input functions read the clock from a word in their text, 'now' among them. */
	static const char *const moving[] = {
		"now", "statement_timestamp", "transaction_timestamp", "clock_timestamp", "timeofday",
		"current_date", "current_time", "current_timestamp", "localtime", "localtimestamp",
		"random", "random_normal", "setseed", "gen_random_uuid", "uuidv4", "uuidv7",
		"date_in", "time_in", "timetz_in", "timestamp_in", "timestamptz_in",
	};
	/* And these, refused where the executor plans them. */
	static const char *const others[] = {
		"nextval", "currval", "lastval", "setval", "txid_current", "pg_current_xact_id",
		"txid_current_if_assigned", "pg_current_xact_id_if_assigned", "pg_sleep",
		"pg_current_snapshot", "txid_current_snapshot", "pg_backend_pid",
		/* What these read changes with no message any read set is on: a grant on a table the query does not read, a table not there yet. */
		"has_table_privilege", "has_column_privilege", "has_any_column_privilege", "has_sequence_privilege", "has_database_privilege",
		"has_type_privilege", "has_largeobject_privilege", "has_parameter_privilege", "has_server_privilege", "has_foreign_data_wrapper_privilege",
		"has_tablespace_privilege", "to_regclass", "to_regtype", "to_regtypemod",
	};
	/*
	 * What says which session runs the query, refused wherever they are planned too: a live query runs
	 * in the worker, whose connection is none of its clients', so a policy on inet_client_addr() would
	 * filter its rows by no address. The worker's session user is the query's role, where a client that
	 * set its role has its login, and the worker holds none of a client's cursors, prepared statements
	 * or channels.
	 */
	static const char *const session[] = {
		"inet_client_addr", "inet_client_port", "inet_server_addr", "inet_server_port", "pg_show_all_settings", "pg_my_temp_schema", "pg_is_other_temp_schema",
		"session_user", "pg_cursor", "pg_prepared_statement", "pg_listening_channels",
	};
	MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
	int			i;

	for (i = 0; i < lengthof(moving) + lengthof(others) + lengthof(session); i++)
	{
		const char *name = i < lengthof(moving) ? moving[i] : i < lengthof(moving) + lengthof(others) ? others[i - lengthof(moving)] : session[i - lengthof(moving) - lengthof(others)];
		CatCList   *list = SearchSysCacheList1(PROCNAMEARGSNSP, CStringGetDatum(name));
		int			j;

		for (j = 0; j < list->n_members; j++)
		{
			Form_pg_proc p = (Form_pg_proc) GETSTRUCT(&list->members[j]->tuple);

			if (p->pronamespace != PG_CATALOG_NAMESPACE)
				continue;
			if (i >= lengthof(moving) + lengthof(others))
				session_oids = lappend_oid(session_oids, p->oid);
			else
				clock_oids = lappend_oid(clock_oids, p->oid);
			if (i < lengthof(moving))
				moving_oids = lappend_oid(moving_oids, p->oid);
		}
		ReleaseSysCacheList(list);
	}
	/* How far the transaction counter has gone since, which every transaction moves and no commit says of the row: `age(xmin)` grows with no write to it. By number, since age() is also a timestamp's. */
	clock_oids = lappend_oid(lappend_oid(clock_oids, F_AGE_XID), F_MXID_AGE);
	moving_oids = lappend_oid(lappend_oid(moving_oids, F_AGE_XID), F_MXID_AGE);
	MemoryContextSwitchTo(old);
	clock_oids_ready = true;
}

/*
 * Whether a function is one whose reads the observer cannot see: a volatile function in C, such as
 * lo_get(), pg_relation_size() or dblink(), which reads tables, files or other servers with no plan,
 * or a statistics function, which is only stable. A function in a procedural language is not: what
 * it reads goes through the executor.
 */
static bool
reads_unobserved(Oid fn)
{
	HeapTuple	tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn));
	bool		unobserved = false;

	if (HeapTupleIsValid(tp))
	{
		Form_pg_proc p = (Form_pg_proc) GETSTRUCT(tp);

		/* Kyber's own: each refuses a live query that calls it, saying so (refuse_in_worker in worker.c). */
		if ((p->prolang == INTERNALlanguageId || p->prolang == ClanguageId) &&
			strcmp(get_namespace_name(p->pronamespace), "kyber") != 0)
			unobserved = p->provolatile == PROVOLATILE_VOLATILE ||
				strncmp(NameStr(p->proname), "pg_stat_", strlen("pg_stat_")) == 0;
		ReleaseSysCache(tp);
	}
	return unobserved;
}

/*
 * What a plan calls and holds, found by walking its trees. Never by printing them: a constant the planner folded (a literal, or a parameter in a custom plan) would be printed byte by byte, megabytes of it, where nothing checks for an interrupt.
 */
typedef struct PlanCalls
{
	List	   *funcs;			/* each FuncExpr's function */
	List	   *opfuncs;		/* each operator's function, those of = ANY's hashing and negation included */
	List	   *aggs;			/* each Aggref's aggregate */
	List	   *wins;			/* each WindowFunc's function */
	List	   *support;		/* the support functions of each aggregate, its final function among them, which no expression names */
	List	   *types;			/* each type a node has a value of, but for Postgres's own: see made_type */
	List	   *made;			/* those of them a node makes a value of, and does not only hand on (hands_on): see type_code */
	bool		clock;			/* CURRENT_DATE, CURRENT_TIMESTAMP, LOCALTIME and the like */
	bool		domain;			/* a value coerced to a domain, which its check is run on: a domain a type holds is type_code's to find */
	bool		populates;		/* json_populate_record or one of its kind, which fills a row of a type its result need not name: see note_makers */
	bool		inputs;			/* a type's input called as a function, for a type an argument names: see note_makers */
	bool		pruning;		/* partitions pruned as the executor starts or runs */
	bool		cte;
	bool		function_scan;
	bool		custom;
	bool		gather;			/* a Gather or Gather Merge, which hands its workers the plan's parameters once, as they start */
	List	   *hashed;			/* the plan ids of the sub-selects an expression keeps as a hash table */
	bool		hashed_twice;	/* two expressions keep one of them, each in a hash table of its own: see kyber_plan_shares_a_run */
	NodeTag		unknown;		/* a plan node this walk does not know: T_Invalid for none */
	/* What a cast to a date or a time reads as the plan runs: see cast_reads. */
	char	   *cast_text;		/* a constant with a date's word in it */
	Bitmapset  *cast_params;	/* the statement's parameters, whose values each run brings */
	bool		cast_subquery;	/* what a subquery returns */
	char	   *date_word;		/* a string constant, anywhere in the plan, that is only a date's word */
	char	   *setting;		/* a setting current_setting() reads that the worker's session holds otherwise, or "" for a name it computes */
} PlanCalls;

static bool has_clock_word(const char *s);
static bool is_date_word(const char *value);
static bool holds_dates(Oid type);

/* A value as its type's output writes it, which is what a cast from it to another type's input reads. */
static char *
output_text(Oid type, Datum value)
{
	Oid			out;
	bool		varlena;

	getTypeOutputInfo(type, &out, &varlena);
	return OidOutputFunctionCall(out, value);
}

/* A short string constant that is only a date's word, wherever the plan holds it. */
static void
note_date_word(Const *k, PlanCalls *c)
{
	char	   *value;

	if (c->date_word != NULL || k->constisnull)
		return;
	if (k->consttype == NAMEOID)
		value = pstrdup(NameStr(*DatumGetName(k->constvalue)));
	else if (k->consttype == TEXTOID || k->consttype == VARCHAROID || k->consttype == BPCHAROID)
	{
		struct varlena *v = (struct varlena *) DatumGetPointer(k->constvalue);

		/* The four words and a time fit; a compressed or external value holds more than that. */
		if ((VARATT_IS_EXTENDED(v) && !VARATT_IS_SHORT(v)) || VARSIZE_ANY_EXHDR(v) > 32)
			return;
		value = text_to_cstring((text *) v);
	}
	else
		return;
	if (is_date_word(value))
		c->date_word = value;
	else
		pfree(value);
}

typedef struct CastInputs
{
	bool		row;			/* a column */
	bool		subquery;		/* what a subquery returns, or an outer row hands down */
	List	   *consts;
	Bitmapset  *params;
} CastInputs;

static bool
cast_inputs_walker(Node *node, void *context)
{
	CastInputs *in = context;

	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Var:
			in->row = true;
			return false;
		case T_SubPlan:
		case T_AlternativeSubPlan:
			in->subquery = true;
			return false;
		case T_Param:
			if (((Param *) node)->paramkind == PARAM_EXTERN)
				in->params = bms_add_member(in->params, ((Param *) node)->paramid);
			else
				in->subquery = true;
			return false;
		case T_Const:
			in->consts = lappend(in->consts, node);
			return false;
		default:
			break;
	}
	return expression_tree_walker(node, cast_inputs_walker, context);
}

/*
 * What a cast to a date or a time reads as the plan runs. A cast from text that the planner left in the plan reads its text at each run, and one of the words 'now', 'today', 'tomorrow' and 'yesterday' in it as the time of that run, so the result moves with no write. The parser's literal ('now'::timestamptz, kyber_clock_literal) is one spelling; here are the rest: a constant the planner folded to the word (`upper('now')`, `'n' || 'ow'`, a JSON field of a constant), a name, a parameter bound to it, what a subquery returns.
 *
 * What hands a value on is looked through: another cast, COALESCE, CASE, GREATEST and LEAST, an array or a row. A constant that reaches the cast is read as the cast will read it, through its type's output. A parameter that does is noted, and its value read as each run starts (check_cast_params). A subquery's output is only noted: its run alone gives it (cast_refusal). And a call the planner did not fold, a stable function's, counts for what it is given: with constants and parameters alone, each of them is read as if it reached the cast, since the text is the statement's own; with a subquery's output among them, it is noted as that output is; with a column among them and no subquery, nothing is read, since the text is then a row's, which is not looked at (`(data->>'today')::date` reads the field named today).
 */
static void
cast_reads(Node *node, PlanCalls *c)
{
	ListCell   *lc;

	if (node == NULL)
		return;
	check_stack_depth();
	switch (nodeTag(node))
	{
		case T_Const:
			{
				Const	   *k = (Const *) node;

				if (!k->constisnull && c->cast_text == NULL)
				{
					char	   *text = output_text(k->consttype, k->constvalue);

					if (has_clock_word(text))
						c->cast_text = text;
					else
						pfree(text);
				}
			}
			return;
		case T_Param:
			if (((Param *) node)->paramkind == PARAM_EXTERN)
				c->cast_params = bms_add_member(c->cast_params, ((Param *) node)->paramid);
			else
				c->cast_subquery = true;
			return;
		case T_SubPlan:
		case T_AlternativeSubPlan:
			c->cast_subquery = true;
			return;
		case T_Var:
			return;
		case T_RelabelType:
			cast_reads((Node *) ((RelabelType *) node)->arg, c);
			return;
		case T_CoerceViaIO:
			cast_reads((Node *) ((CoerceViaIO *) node)->arg, c);
			return;
		case T_ArrayCoerceExpr:
			cast_reads((Node *) ((ArrayCoerceExpr *) node)->arg, c);
			return;
		case T_CollateExpr:
			cast_reads((Node *) ((CollateExpr *) node)->arg, c);
			return;
		case T_CoerceToDomain:
			cast_reads((Node *) ((CoerceToDomain *) node)->arg, c);
			return;
		case T_CoalesceExpr:
			foreach(lc, ((CoalesceExpr *) node)->args)
				cast_reads(lfirst(lc), c);
			return;
		case T_MinMaxExpr:
			foreach(lc, ((MinMaxExpr *) node)->args)
				cast_reads(lfirst(lc), c);
			return;
		case T_ArrayExpr:
			foreach(lc, ((ArrayExpr *) node)->elements)
				cast_reads(lfirst(lc), c);
			return;
		case T_RowExpr:
			foreach(lc, ((RowExpr *) node)->args)
				cast_reads(lfirst(lc), c);
			return;
		case T_CaseExpr:
			foreach(lc, ((CaseExpr *) node)->args)
				cast_reads((Node *) lfirst_node(CaseWhen, lc)->result, c);
			cast_reads((Node *) ((CaseExpr *) node)->defresult, c);
			return;
		default:
			break;
	}
	{
		CastInputs	in = {false, false, NIL, NULL};

		(void) cast_inputs_walker(node, &in);
		if (in.subquery)
			c->cast_subquery = true;
		else if (!in.row)
		{
			foreach(lc, in.consts)
				cast_reads(lfirst(lc), c);
			c->cast_params = bms_add_members(c->cast_params, in.params);
		}
		list_free(in.consts);
		bms_free(in.params);
	}
}

/* Why a cast to a date or a time reads the clock as the plan runs, or NULL. A subquery's output is not known until it runs, so a cast that reads one is refused when the statement holds one of the words as a constant anywhere: `(select 'now')::timestamptz`. */
static char *
cast_refusal(PlanCalls *c)
{
	if (c->cast_text)
	{
		c->cast_text[pg_mbcliplen(c->cast_text, strlen(c->cast_text), 64)] = '\0';
		return psprintf("The query reads the clock through the text '%s', which a cast to a date or a time reads as the time of each run, so no commit can say when its result changes", c->cast_text);
	}
	if (c->cast_subquery && c->date_word)
		return psprintf("The query casts what a subquery returns to a date or a time, and holds the text '%s', which such a cast reads as the time of each run, so no commit can say when its result changes", c->date_word);
	return NULL;
}

static void
note_aggregate(PlanCalls *c, Oid agg)
{
	HeapTuple	tp;

	if (list_member_oid(c->aggs, agg))
		return;
	c->aggs = lappend_oid(c->aggs, agg);
	tp = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(agg));
	if (HeapTupleIsValid(tp))
	{
		Form_pg_aggregate a = (Form_pg_aggregate) GETSTRUCT(tp);
		Oid			fns[] = {a->aggtransfn, a->aggfinalfn, a->aggcombinefn, a->aggserialfn, a->aggdeserialfn, a->aggmtransfn, a->aggminvtransfn, a->aggmfinalfn};
		int			i;

		for (i = 0; i < lengthof(fns); i++)
			if (OidIsValid(fns[i]))
				c->support = list_append_unique_oid(c->support, fns[i]);
		ReleaseSysCache(tp);
	}
}

/*
 * The settings the worker's session holds for its runs whatever its subscribers set: its name, its
 * transaction, its own limits and its connection's. current_setting() of one reads the worker's
 * value, not the one the client's own query would. Those docs/design.md gives as the server's
 * (client_encoding, work_mem and the rest) read as it says, and the tests read them so.
 */
static bool
held_by_worker(const char *name)
{
	static const char *const held[] = {
		"application_name", "default_transaction_isolation", "enable_indexonlyscan", "lock_timeout", "max_parallel_workers_per_gather", "tcp_keepalives_count",
		"tcp_keepalives_idle", "tcp_keepalives_interval", "tcp_user_timeout", "transaction_isolation", "transaction_read_only", "role", "session_authorization",
	};
	int			i;

	for (i = 0; i < lengthof(held); i++)
		if (pg_strcasecmp(name, held[i]) == 0)
			return true;
	return false;
}

/* What current_setting() is asked for: one of those, or a name the plan computes, which could be. */
static void
note_setting(Node *name, PlanCalls *c)
{
	while (name != NULL && IsA(name, RelabelType))
		name = (Node *) ((RelabelType *) name)->arg;
	if (c->setting != NULL)
		return;
	if (name == NULL || !IsA(name, Const) || (((Const *) name)->consttype != TEXTOID && ((Const *) name)->consttype != VARCHAROID))
		c->setting = pstrdup("");
	else if (!((Const *) name)->constisnull)
	{
		char	   *value = TextDatumGetCString(((Const *) name)->constvalue);

		if (held_by_worker(value))
			c->setting = value;
		else
			pfree(value);
	}
}

/*
 * The type of the value a node makes, for every node that can make a value of a type none of the nodes under it has: a column, a constant, a parameter, what a function returns, a cast's result, a row or an array built in place. The others (a CASE, a COALESCE, a subplan) hand on a value made below them, in an expression this walk reaches too.
 */
static Oid
made_type(Node *node)
{
	switch (nodeTag(node))
	{
		case T_Var:
			return ((Var *) node)->vartype;
		case T_Const:
			return ((Const *) node)->consttype;
		case T_Param:
			return ((Param *) node)->paramtype;
		case T_Aggref:
			return ((Aggref *) node)->aggtype;
		case T_WindowFunc:
			return ((WindowFunc *) node)->wintype;
		case T_FuncExpr:
			return ((FuncExpr *) node)->funcresulttype;
		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			return ((OpExpr *) node)->opresulttype;
		case T_SubscriptingRef:
			return ((SubscriptingRef *) node)->refrestype;
		case T_FieldSelect:
			return ((FieldSelect *) node)->resulttype;
		case T_FieldStore:
			return ((FieldStore *) node)->resulttype;
		case T_RelabelType:
			return ((RelabelType *) node)->resulttype;
		case T_CoerceViaIO:
			return ((CoerceViaIO *) node)->resulttype;
		case T_ArrayCoerceExpr:
			return ((ArrayCoerceExpr *) node)->resulttype;
		case T_ConvertRowtypeExpr:
			return ((ConvertRowtypeExpr *) node)->resulttype;
		case T_CoerceToDomain:
			return ((CoerceToDomain *) node)->resulttype;
		case T_RowExpr:
			return ((RowExpr *) node)->row_typeid;
		case T_ArrayExpr:
			return ((ArrayExpr *) node)->array_typeid;
		case T_CaseExpr:
			return ((CaseExpr *) node)->casetype;
		case T_CoalesceExpr:
			return ((CoalesceExpr *) node)->coalescetype;
		case T_MinMaxExpr:
			return ((MinMaxExpr *) node)->minmaxtype;
#if PG_VERSION_NUM >= 160000
		case T_JsonConstructorExpr:
			return ((JsonConstructorExpr *) node)->returning ? ((JsonConstructorExpr *) node)->returning->typid : InvalidOid;
#endif
#if PG_VERSION_NUM >= 170000
		case T_JsonExpr:
			return ((JsonExpr *) node)->returning ? ((JsonExpr *) node)->returning->typid : InvalidOid;
#endif
		default:
			return InvalidOid;
	}
}

/*
 * Whether a node only hands on a value made elsewhere, so that no check runs for it: a column's, which a write made; a parameter's, made as it was bound (kyber_type_runs_own) or by the expression that set it, which this walk reaches; a field read out of a row; an arm of a CASE, a COALESCE, a GREATEST.
 */
static bool
hands_on(Node *node)
{
	switch (nodeTag(node))
	{
		case T_Var:
		case T_Param:
		case T_FieldSelect:
		case T_CaseExpr:
		case T_CoalesceExpr:
		case T_MinMaxExpr:
			return true;
		default:
			return false;
	}
}

/*
 * The functions of Postgres's own that make a value of a type their result does not name. json_populate_record and its kind fill a row of their first argument's type: that can be a record built in place from columns that are only read (`row(t.label)`), whose type is Postgres's own, and jsonb_populate_record_valid returns a boolean. A plan that calls one makes a value of any type it has. A type's input called as a function (record_in, domain_in, array_in, range_in) takes its type as an OID an expression can compute, so no walk says which: it counts as a domain's check does, which it can run.
 */
static void
note_makers(FuncExpr *f, PlanCalls *c)
{
	ListCell   *lc;

	switch (f->funcid)
	{
		case F_JSON_POPULATE_RECORD:
		case F_JSON_POPULATE_RECORDSET:
		case F_JSONB_POPULATE_RECORD:
		case F_JSONB_POPULATE_RECORDSET:
#if PG_VERSION_NUM >= 170000
		case F_JSONB_POPULATE_RECORD_VALID:
#endif
			c->populates = true;
			break;
		default:
			break;
	}
	foreach(lc, f->args)
		if (exprType(lfirst(lc)) == CSTRINGOID)
			c->inputs = true;
}

static bool
calls_walker(Node *node, void *context)
{
	PlanCalls  *c = context;
	Oid			type;

	if (node == NULL)
		return false;
	/* A plan of millions of nodes takes its time too, and a rerun's timeout ends it. */
	CHECK_FOR_INTERRUPTS();
	/* Postgres's own types never change. */
	type = made_type(node);
	if (type >= FirstNormalObjectId)
	{
		c->types = list_append_unique_oid(c->types, type);
		if (!hands_on(node))
			c->made = list_append_unique_oid(c->made, type);
	}
	switch (nodeTag(node))
	{
		case T_Const:
			note_date_word((Const *) node, c);
			return false;
		case T_CoerceViaIO:
			if (holds_dates(((CoerceViaIO *) node)->resulttype))
				cast_reads((Node *) ((CoerceViaIO *) node)->arg, c);
			break;
		case T_ArrayCoerceExpr:
			if (holds_dates(((ArrayCoerceExpr *) node)->resulttype))
				cast_reads((Node *) ((ArrayCoerceExpr *) node)->arg, c);
			break;
		case T_FuncExpr:
			c->funcs = list_append_unique_oid(c->funcs, ((FuncExpr *) node)->funcid);
			if (((FuncExpr *) node)->funcid == F_CURRENT_SETTING_TEXT || ((FuncExpr *) node)->funcid == F_CURRENT_SETTING_TEXT_BOOL)
				note_setting(linitial(((FuncExpr *) node)->args), c);
			note_makers((FuncExpr *) node, c);
			break;
		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			c->opfuncs = list_append_unique_oid(c->opfuncs, ((OpExpr *) node)->opfuncid);
			break;
		case T_ScalarArrayOpExpr:
			{
				ScalarArrayOpExpr *e = (ScalarArrayOpExpr *) node;

				c->opfuncs = list_append_unique_oid(c->opfuncs, e->opfuncid);
				if (OidIsValid(e->hashfuncid))
					c->opfuncs = list_append_unique_oid(c->opfuncs, e->hashfuncid);
#if PG_VERSION_NUM >= 150000
				if (OidIsValid(e->negfuncid))
					c->opfuncs = list_append_unique_oid(c->opfuncs, e->negfuncid);
#endif
			}
			break;
		case T_Aggref:
			note_aggregate(c, ((Aggref *) node)->aggfnoid);
			break;
		case T_WindowFunc:
			c->wins = list_append_unique_oid(c->wins, ((WindowFunc *) node)->winfnoid);
			if (((WindowFunc *) node)->winagg)
				note_aggregate(c, ((WindowFunc *) node)->winfnoid);
			break;
		case T_SQLValueFunction:
			if (((SQLValueFunction *) node)->op <= SVFOP_LOCALTIMESTAMP_N)
				c->clock = true;
			/* As the function of that name, which says which session runs the query. */
			if (((SQLValueFunction *) node)->op == SVFOP_SESSION_USER)
				c->funcs = list_append_unique_oid(c->funcs, F_SESSION_USER);
			break;
		case T_CoerceToDomain:
			c->domain = true;
			break;
		case T_SubPlan:
			if (((SubPlan *) node)->useHashTable)
			{
				if (list_member_int(c->hashed, ((SubPlan *) node)->plan_id))
					c->hashed_twice = true;
				else
					c->hashed = lappend_int(c->hashed, ((SubPlan *) node)->plan_id);
			}
			break;
		default:
			break;
	}
	return expression_tree_walker(node, calls_walker, context);
}

static void
walk_exprs(void *node, PlanCalls *c)
{
	(void) calls_walker((Node *) node, c);
}

static void walk_plan(Plan *plan, PlanCalls *c);

static void
walk_plans(List *plans, PlanCalls *c)
{
	ListCell   *lc;

	foreach(lc, plans)
		walk_plan(lfirst(lc), c);
}

/*
 * The types a FROM item's column list names (`as x(k kind)`, XMLTABLE's COLUMNS). The executor makes a row of them, and what fills or reads that row runs their code (type_code), while no node of the plan makes a value of one: a reference to the row whole has the type record.
 */
static void
note_column_types(List *types, PlanCalls *c)
{
	ListCell   *lc;

	foreach(lc, types)
		if (lfirst_oid(lc) >= FirstNormalObjectId)
		{
			c->types = list_append_unique_oid(c->types, lfirst_oid(lc));
			c->made = list_append_unique_oid(c->made, lfirst_oid(lc));
		}
}

/* The expressions run-time pruning compares partitions' bounds with. */
static void
walk_pruning(PartitionPruneInfo *info, PlanCalls *c)
{
	ListCell   *lc;

	if (info == NULL)
		return;
	c->pruning = true;
	foreach(lc, info->prune_infos)
	{
		ListCell   *rc;

		foreach(rc, (List *) lfirst(lc))
		{
			PartitionedRelPruneInfo *rel = lfirst(rc);
			List	   *steps = list_concat_copy(rel->initial_pruning_steps, rel->exec_pruning_steps);
			ListCell   *sc;

			foreach(sc, steps)
				if (IsA(lfirst(sc), PartitionPruneStepOp))
					walk_exprs(((PartitionPruneStepOp *) lfirst(sc))->exprs, c);
			list_free(steps);
		}
	}
}

/*
 * Every expression of a plan node and of the nodes below it. A node of a kind this does not know is noted, and the plan is refused: what it holds is not looked at. Nothing in a ModifyTable runs in a read-only run, which the executor refuses before it starts.
 */
static void
walk_plan(Plan *plan, PlanCalls *c)
{
	if (plan == NULL)
		return;
	check_stack_depth();
	walk_exprs(plan->targetlist, c);
	walk_exprs(plan->qual, c);
	walk_exprs(plan->initPlan, c);
	switch (nodeTag(plan))
	{
		case T_Result:
			walk_exprs(((Result *) plan)->resconstantqual, c);
			break;
		case T_ProjectSet:
		case T_ModifyTable:
		case T_RecursiveUnion:
		case T_SeqScan:
		case T_NamedTuplestoreScan:
		case T_WorkTableScan:
		case T_Material:
		case T_Sort:
		case T_IncrementalSort:
		case T_Group:
		case T_Unique:
		case T_SetOp:
		case T_LockRows:
			break;
		case T_Gather:
		case T_GatherMerge:
			c->gather = true;
			break;
		case T_Append:
			walk_plans(((Append *) plan)->appendplans, c);
#if PG_VERSION_NUM < 180000
			walk_pruning(((Append *) plan)->part_prune_info, c);
#endif
			break;
		case T_MergeAppend:
			walk_plans(((MergeAppend *) plan)->mergeplans, c);
#if PG_VERSION_NUM < 180000
			walk_pruning(((MergeAppend *) plan)->part_prune_info, c);
#endif
			break;
		case T_BitmapAnd:
			walk_plans(((BitmapAnd *) plan)->bitmapplans, c);
			break;
		case T_BitmapOr:
			walk_plans(((BitmapOr *) plan)->bitmapplans, c);
			break;
		case T_SampleScan:
			walk_exprs(((SampleScan *) plan)->tablesample, c);
			break;
		case T_IndexScan:
			walk_exprs(((IndexScan *) plan)->indexqual, c);
			walk_exprs(((IndexScan *) plan)->indexqualorig, c);
			walk_exprs(((IndexScan *) plan)->indexorderby, c);
			walk_exprs(((IndexScan *) plan)->indexorderbyorig, c);
			break;
		case T_IndexOnlyScan:
			walk_exprs(((IndexOnlyScan *) plan)->indexqual, c);
			walk_exprs(((IndexOnlyScan *) plan)->recheckqual, c);
			walk_exprs(((IndexOnlyScan *) plan)->indexorderby, c);
			walk_exprs(((IndexOnlyScan *) plan)->indextlist, c);
			break;
		case T_BitmapIndexScan:
			walk_exprs(((BitmapIndexScan *) plan)->indexqual, c);
			walk_exprs(((BitmapIndexScan *) plan)->indexqualorig, c);
			break;
		case T_BitmapHeapScan:
			walk_exprs(((BitmapHeapScan *) plan)->bitmapqualorig, c);
			break;
		case T_TidScan:
			walk_exprs(((TidScan *) plan)->tidquals, c);
			break;
		case T_TidRangeScan:
			walk_exprs(((TidRangeScan *) plan)->tidrangequals, c);
			break;
		case T_SubqueryScan:
			walk_plan(((SubqueryScan *) plan)->subplan, c);
			break;
		case T_FunctionScan:
			{
				ListCell   *lc;

				c->function_scan = true;
				walk_exprs(((FunctionScan *) plan)->functions, c);
				foreach(lc, ((FunctionScan *) plan)->functions)
					note_column_types(lfirst_node(RangeTblFunction, lc)->funccoltypes, c);
				break;
			}
		case T_ValuesScan:
			walk_exprs(((ValuesScan *) plan)->values_lists, c);
			break;
		case T_TableFuncScan:
			walk_exprs(((TableFuncScan *) plan)->tablefunc, c);
			note_column_types(((TableFuncScan *) plan)->tablefunc->coltypes, c);
			break;
		case T_CteScan:
			c->cte = true;
			break;
		case T_ForeignScan:
			walk_exprs(((ForeignScan *) plan)->fdw_exprs, c);
			walk_exprs(((ForeignScan *) plan)->fdw_scan_tlist, c);
			walk_exprs(((ForeignScan *) plan)->fdw_recheck_quals, c);
			break;
		case T_CustomScan:
			c->custom = true;
			walk_exprs(((CustomScan *) plan)->custom_exprs, c);
			walk_exprs(((CustomScan *) plan)->custom_scan_tlist, c);
			walk_plans(((CustomScan *) plan)->custom_plans, c);
			break;
		case T_NestLoop:
			{
				ListCell   *lc;

				walk_exprs(((Join *) plan)->joinqual, c);
				foreach(lc, ((NestLoop *) plan)->nestParams)
					walk_exprs(((NestLoopParam *) lfirst(lc))->paramval, c);
			}
			break;
		case T_MergeJoin:
			walk_exprs(((Join *) plan)->joinqual, c);
			walk_exprs(((MergeJoin *) plan)->mergeclauses, c);
			break;
		case T_HashJoin:
			walk_exprs(((Join *) plan)->joinqual, c);
			walk_exprs(((HashJoin *) plan)->hashclauses, c);
			walk_exprs(((HashJoin *) plan)->hashkeys, c);
			break;
		case T_Memoize:
			walk_exprs(((Memoize *) plan)->param_exprs, c);
			break;
		case T_Agg:
			walk_plans(((Agg *) plan)->chain, c);
			break;
		case T_WindowAgg:
			walk_exprs(((WindowAgg *) plan)->startOffset, c);
			walk_exprs(((WindowAgg *) plan)->endOffset, c);
#if PG_VERSION_NUM >= 150000
			walk_exprs(((WindowAgg *) plan)->runCondition, c);
			walk_exprs(((WindowAgg *) plan)->runConditionOrig, c);
#endif
			break;
		case T_Hash:
			walk_exprs(((Hash *) plan)->hashkeys, c);
			break;
		case T_Limit:
			walk_exprs(((Limit *) plan)->limitOffset, c);
			walk_exprs(((Limit *) plan)->limitCount, c);
			break;
		default:
			if (c->unknown == T_Invalid)
				c->unknown = nodeTag(plan);
			return;
	}
	walk_plan(plan->lefttree, c);
	walk_plan(plan->righttree, c);
}

/* The whole statement: its plan, and every subplan, InitPlans and CTEs' plans among them. */
static void
plan_calls(PlannedStmt *stmt, PlanCalls *c)
{
	memset(c, 0, sizeof(PlanCalls));
	c->unknown = T_Invalid;
	walk_plan(stmt->planTree, c);
	walk_plans(stmt->subplans, c);
#if PG_VERSION_NUM >= 180000
	{
		ListCell   *lc;

		foreach(lc, stmt->partPruneInfos)
			walk_pruning(lfirst(lc), c);
	}
#endif
}

static void
free_plan_calls(PlanCalls *c)
{
	list_free(c->funcs);
	list_free(c->opfuncs);
	list_free(c->aggs);
	list_free(c->wins);
	list_free(c->support);
	list_free(c->types);
	list_free(c->made);
	list_free(c->hashed);
	bms_free(c->cast_params);
	if (c->cast_text)
		pfree(c->cast_text);
	if (c->date_word)
		pfree(c->date_word);
	if (c->setting)
		pfree(c->setting);
}

/* Whether any of these functions is the database's own: what it does to the session, only a rollback undoes. */
static bool
any_own_function(List *fns)
{
	ListCell   *lc;

	foreach(lc, fns)
		if (lfirst_oid(lc) >= FirstNormalObjectId)
			return true;
	return false;
}

/* Whether any of these functions is not parallel safe. Of Postgres's own, those that run a query are none of them. */
static bool
any_unsafe_function(List *fns)
{
	ListCell   *lc;

	foreach(lc, fns)
		if (OidIsValid(lfirst_oid(lc)) && func_parallel(lfirst_oid(lc)) != PROPARALLEL_SAFE)
			return true;
	return false;
}

/* Whether any of these functions is volatile, or keeps what a parameter's value resolved to for the rest of the statement. */
static bool
any_unrepeatable_function(List *fns)
{
	ListCell   *lc;

	foreach(lc, fns)
	{
		Oid			fn = lfirst_oid(lc);

		if (OidIsValid(fn) && func_volatile(fn) == PROVOLATILE_VOLATILE)
			return true;
#if PG_VERSION_NUM >= 160000
		/* These keep what their type's name resolved to when a parameter names it, taking its value not to change during a statement. */
		if (fn == F_PG_INPUT_IS_VALID || fn == F_PG_INPUT_ERROR_INFO)
			return true;
#endif
	}
	return false;
}

/*
 * Whether any of these functions is the database's own in a procedural language. Such a function's body holds what no plan shows: a variable of a table's row type, read by no statement, is the table's shape as the function last compiled it. A run that calls one says so in its read set, and a table's shape changing reaches it (decoder.c, changes_a_type). A function in SQL runs its body through the executor, where each statement's plan is looked at as any is and a value of the row type is one of the plan's types (made_type), and one in C is taken to hold no table's row type.
 */
static bool
any_procedural_function(List *fns)
{
	ListCell   *lc;

	foreach(lc, fns)
	{
		Oid			fn = lfirst_oid(lc);
		HeapTuple	tp;
		Oid			lang;

		if (fn < FirstNormalObjectId)
			continue;
		tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn));
		/* Dropped under the plan that names it: the run says so. */
		if (!HeapTupleIsValid(tp))
			continue;
		lang = ((Form_pg_proc) GETSTRUCT(tp))->prolang;
		ReleaseSysCache(tp);
		if (lang != INTERNALlanguageId && lang != ClanguageId && lang != SQLlanguageId)
			return true;
	}
	return false;
}

/* The first of these functions whose value changes with no write, or that reads what the executor does not, as the reason; NULL for none. */
static char *
unobserved_call(List *fns)
{
	ListCell   *lc;

	foreach(lc, fns)
	{
		Oid			fn = lfirst_oid(lc);

		if (list_member_oid(clock_oids, fn))
			return psprintf("The query calls %s(), whose value changes with no write, so no commit can say when its result changes", get_func_name(fn));
		if (reads_unobserved(fn))
			return psprintf("The query calls %s(), which reads what the executor does not, so no commit can say when its result changes", get_func_name(fn));
	}
	return NULL;
}

/* The clock or a random value among these functions, said as unobserved_call says it. */
static char *
moving_call(List *fns)
{
	ListCell   *lc;

	foreach(lc, fns)
		if (list_member_oid(moving_oids, lfirst_oid(lc)))
			return psprintf("The query calls %s(), whose value changes with no write, so no commit can say when its result changes", get_func_name(lfirst_oid(lc)));
	return NULL;
}

/* A function among these that says which session runs the query, or a setting the worker's session holds, as the reason; NULL for none. */
static char *
session_refusal(List *fns, const char *setting)
{
	ListCell   *lc;

	foreach(lc, fns)
		if (list_member_oid(session_oids, lfirst_oid(lc)))
			return psprintf("The query calls %s(), which describes the session that runs it, and a live query runs in the server's worker, not on this connection", get_func_name(lfirst_oid(lc)));
	if (setting != NULL && setting[0] != '\0')
		return psprintf("The query reads the setting %s, which the server's worker that runs live queries sets for itself", setting);
	if (setting != NULL)
		return pstrdup("The query calls current_setting() with a name it computes, and the server's worker that runs live queries sets some settings for itself");
	return NULL;
}

#ifdef KYBER_CHECK_PLAN_WALK
#include "tcop/tcopprot.h"

/*
 * A build for tests holds the walk against the plan's text, which names every function and node the walk is to find: a function or a node the text names and the walk did not is a gap in the walk, logged as a warning for the tests to find.
 */
static void
check_plan_walk(PlannedStmt *stmt, PlanCalls *c)
{
	static const struct
	{
		const char *field;
		int			list;
	}			fields[] = {{":funcid ", 0}, {":opfuncid ", 1}, {":aggfnoid ", 2}, {":winfnoid ", 3}};
	static const struct
	{
		const char *tag;
		int			flag;
	}			tags[] = {{"{COERCETODOMAIN", 0}, {"{PARTITIONPRUNEINFO", 1}, {"{CTESCAN", 2}, {"{FUNCTIONSCAN", 3}, {"{CUSTOMSCAN", 4}};
	char	   *text;
	int			i;

	if (stmt->commandType != CMD_SELECT || stmt->hasModifyingCTE || c->unknown != T_Invalid)
		return;
	text = nodeToString(stmt);
	for (i = 0; i < lengthof(fields); i++)
	{
		List	   *found = fields[i].list == 0 ? c->funcs : fields[i].list == 1 ? c->opfuncs : fields[i].list == 2 ? c->aggs : c->wins;
		const char *p;

		for (p = strstr(text, fields[i].field); p; p = strstr(p + 1, fields[i].field))
		{
			Oid			fn = (Oid) strtoul(p + strlen(fields[i].field), NULL, 10);

			if (OidIsValid(fn) && !list_member_oid(found, fn))
				elog(WARNING, "kyber: the plan walk missed %s%u in: %s", fields[i].field, fn, debug_query_string ? debug_query_string : "");
		}
	}
	for (i = 0; i < lengthof(tags); i++)
	{
		bool		walked = tags[i].flag == 0 ? c->domain : tags[i].flag == 1 ? c->pruning : tags[i].flag == 2 ? c->cte : tags[i].flag == 3 ? c->function_scan : c->custom;

		bool		named = strstr(text, tags[i].tag) != NULL;

		if (named != walked)
			elog(WARNING, "kyber: the plan walk and the text disagree on %s in: %s", tags[i].tag, debug_query_string ? debug_query_string : "");
	}
	{
		const char *p;
		bool		clock = false;

		for (p = strstr(text, "{SQLVALUEFUNCTION :op "); p; p = strstr(p + 1, "{SQLVALUEFUNCTION :op "))
			if (atoi(p + strlen("{SQLVALUEFUNCTION :op ")) <= SVFOP_LOCALTIMESTAMP_N)
				clock = true;
		if (clock != c->clock)
			elog(WARNING, "kyber: the plan walk and the text disagree on the clock in: %s", debug_query_string ? debug_query_string : "");
	}
	pfree(text);
}
#endif

/*
 * A type and every type a value of it holds: the type under a domain, an array's elements, a range's subtype, a multirange's range, a composite's attributes, and each of those in turn. `visit` is called once for each, the type itself first, with its row in pg_type, and the walk ends where it returns true, which this returns then. `seen` keeps the types looked into, across calls. A type below `floor` is neither visited nor looked into: under FirstNormalObjectId they are Postgres's own, which never change and hold none of the database's.
 *
 * Whatever is asked of what a type holds is asked through this one walk, so that no answer looks less deep than another: the relations a composite's attributes live in (type_relations), whether a value holds a date (holds_dates), and the code a type runs that no plan names (type_code).
 */
typedef bool (*TypeVisit) (Oid type, Form_pg_type row, void *arg);

static bool
walk_type(Oid type, Oid floor, List **seen, TypeVisit visit, void *arg)
{
	HeapTuple	tp;
	Form_pg_type t;
	char		kind;
	Oid			element;
	Oid			base;
	bool		stop;

	if (type < floor || list_member_oid(*seen, type))
		return false;
	check_stack_depth();
	*seen = lappend_oid(*seen, type);
	tp = SearchSysCache1(TYPEOID, ObjectIdGetDatum(type));
	/* A type dropped under a plan that still names it: the run says so, or never reads it. */
	if (!HeapTupleIsValid(tp))
		return false;
	t = (Form_pg_type) GETSTRUCT(tp);
	kind = t->typtype;
	element = t->typelem;
	base = t->typbasetype;
	stop = visit(type, t, arg);
	ReleaseSysCache(tp);
	if (stop)
		return true;
	switch (kind)
	{
		case TYPTYPE_COMPOSITE:
			{
				TupleDesc	desc = lookup_rowtype_tupdesc_noerror(type, -1, true);
				Oid		   *attributes;
				int			n = 0;
				int			i;

				if (desc == NULL)
					return false;
				/* Copied, so that no descriptor is held while the attributes' own are read. */
				attributes = palloc(sizeof(Oid) * Max(desc->natts, 1));
				for (i = 0; i < desc->natts; i++)
					if (!TupleDescAttr(desc, i)->attisdropped)
						attributes[n++] = TupleDescAttr(desc, i)->atttypid;
				ReleaseTupleDesc(desc);
				for (i = 0; i < n && !stop; i++)
					stop = walk_type(attributes[i], floor, seen, visit, arg);
				pfree(attributes);
				return stop;
			}
		case TYPTYPE_DOMAIN:
			return walk_type(base, floor, seen, visit, arg);
		case TYPTYPE_RANGE:
			return walk_type(get_range_subtype(type), floor, seen, visit, arg);
		case TYPTYPE_MULTIRANGE:
			return walk_type(get_multirange_range(type), floor, seen, visit, arg);
		default:
			return OidIsValid(element) && walk_type(element, floor, seen, visit, arg);
	}
}

typedef struct TypeRelations
{
	List	  **rels;
	int			max;
} TypeRelations;

static bool
type_relations_visit(Oid type, Form_pg_type row, void *arg)
{
	TypeRelations *r = arg;

	if (row->typtype == TYPTYPE_COMPOSITE && OidIsValid(row->typrelid))
		*r->rels = list_append_unique_oid(*r->rels, row->typrelid);
	return list_length(*r->rels) > r->max;
}

/*
 * The relations that hold the attributes of every composite type a value of this type has in it (walk_type). ALTER TYPE writes a composite type's attributes there as ALTER TABLE writes a table's columns, and a table's row type is the table. No plan depends on such a relation and no row is written to it, so its invalidation alone says that a value changed its shape, or an attribute its name. `seen` keeps the types looked into, and the search ends once it has found more than `max`.
 */
static void
type_relations(Oid type, List **seen, List **rels, int max)
{
	TypeRelations r = {rels, max};

	if (list_length(*rels) <= max)
		(void) walk_type(type, FirstNormalObjectId, seen, type_relations_visit, &r);
}

static bool
holds_dates_visit(Oid type, Form_pg_type row, void *arg)
{
	switch (type)
	{
		case DATEOID:
		case TIMEOID:
		case TIMETZOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return true;
	}
	return false;
}

/* Whether a value of this type is, or holds, a date or a time (walk_type): its input reads the words has_clock_word knows. Postgres's own types hold them too, a range of dates among them. */
static bool
holds_dates(Oid type)
{
	List	   *seen = NIL;
	bool		holds = walk_type(type, InvalidOid, &seen, holds_dates_visit, NULL);

	list_free(seen);
	return holds;
}

/*
 * The code of the database's own that a value's type runs with no node of a plan to name it. A domain's check runs when a value is made: by the type's input (a cast through text, record_in for a composite that holds it, jsonb_populate_record, XMLTABLE's columns, a parameter as it is bound, a literal as the statement is parsed) and by whatever of Postgres's own returns one. A column's value was made by a write, and reading it checks nothing. The rest runs for a value however it came: a base type's input and output, its default classes' comparison and hash functions, which sort and group it; a type's cast to json, which to_json and its kind look up for themselves; a range's canonical function, its subtype's comparison and its difference function, which the planner calls to estimate a condition on a column of the range.
 *
 * A function among these counts where it is the database's own in a language a role can write (type_code_fn). One in C is taken to do what it is for, as Postgres's own are: an extension's type (citext, hstore, a geometry) runs none that counts. Who made a function says less: PL/Tcl compiles a range's canonical function for any role, and the owner of a function a superuser made in C can replace its body in PL/pgSQL.
 */
typedef struct TypeCode
{
	bool		made;			/* the types are of values being made, not only read */
	bool		domain;			/* a domain is among them, whose check can call anything */
	List	   *fns;			/* the functions they run that count */
} TypeCode;

static void
type_code_fn(TypeCode *code, Oid fn)
{
	HeapTuple	tp;
	Oid			lang;

	if (fn < FirstNormalObjectId || list_member_oid(code->fns, fn))
		return;
	tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn));
	/* Dropped under the type that names it: a value that needs it fails the run. */
	if (!HeapTupleIsValid(tp))
		return;
	lang = ((Form_pg_proc) GETSTRUCT(tp))->prolang;
	ReleaseSysCache(tp);
	if (lang != INTERNALlanguageId && lang != ClanguageId)
		code->fns = lappend_oid(code->fns, fn);
}

static void
type_code_op(TypeCode *code, Oid op)
{
	if (OidIsValid(op))
		type_code_fn(code, get_opcode(op));
}

static bool
type_code_visit(Oid type, Form_pg_type row, void *arg)
{
	TypeCode   *code = arg;
	Oid			cast;

	if (row->typtype == TYPTYPE_DOMAIN)
	{
		/* Nothing under a domain adds to what its check can do. Read, it is its base type's value, and json.c looks there for a cast. */
		if (code->made)
			code->domain = true;
		return code->made;
	}
	type_code_fn(code, row->typinput);
	type_code_fn(code, row->typoutput);
	type_code_fn(code, row->typreceive);
	type_code_fn(code, row->typsend);
	/* As json.c looks for it. An array's and a composite's it takes apart first, and theirs is asked for all the same: the answer can only be wider. */
	if (find_coercion_pathway(JSONOID, type, COERCION_EXPLICIT, &cast) == COERCION_PATH_FUNC)
		type_code_fn(code, cast);
	if (row->typtype == TYPTYPE_RANGE)
	{
		TypeCacheEntry *range = lookup_type_cache(type, TYPECACHE_RANGE_INFO);

		type_code_fn(code, range->rng_canonical_finfo.fn_oid);
		type_code_fn(code, range->rng_cmp_proc_finfo.fn_oid);
		type_code_fn(code, range->rng_subdiff_finfo.fn_oid);
	}
	/* Its default classes' functions, which sort, group and hash it. An array's, a composite's, an enum's and a range's are Postgres's own, which ask their elements' in turn (walk_type), until a class is made for the type itself. A shell has none to ask for. */
	if (row->typisdefined && row->typtype != TYPTYPE_PSEUDO)
	{
		TypeCacheEntry *own = lookup_type_cache(type, TYPECACHE_EQ_OPR | TYPECACHE_LT_OPR | TYPECACHE_GT_OPR | TYPECACHE_CMP_PROC | TYPECACHE_HASH_PROC | TYPECACHE_HASH_EXTENDED_PROC);

		type_code_op(code, own->eq_opr);
		type_code_op(code, own->lt_opr);
		type_code_op(code, own->gt_opr);
		type_code_fn(code, own->cmp_proc);
		type_code_fn(code, own->hash_proc);
		type_code_fn(code, own->hash_extended_proc);
	}
	return false;
}

/* That code for every type in `types` and every type they hold (walk_type), added to `code`: for values being made where `made`, and for values only read where not. Postgres's own types run none of the database's. */
static void
type_code(List *types, bool made, TypeCode *code)
{
	List	   *seen = NIL;
	ListCell   *lc;

	code->made = made;
	foreach(lc, types)
		if (walk_type(lfirst_oid(lc), FirstNormalObjectId, &seen, type_code_visit, code))
			break;
	list_free(seen);
}

/* The code a plan's values run: of every type its nodes have a value of, and of those a node makes a value of (PlanCalls), which is any of them once the plan fills a row from JSON (note_makers). */
static void
plan_type_code(const PlanCalls *c, TypeCode *code)
{
	memset(code, 0, sizeof(TypeCode));
	type_code(c->types, false, code);
	type_code(c->populates ? c->types : c->made, true, code);
}

/* Whether making a value of this type runs code of the database's own (type_code): a parameter of such a type is made as it is bound, in the turn of the query that binds it. */
bool
kyber_type_runs_own(Oid type)
{
	List	   *types = list_make1_oid(type);
	TypeCode	code;
	bool		own;

	memset(&code, 0, sizeof(TypeCode));
	type_code(types, true, &code);
	own = code.domain || code.fns != NIL;
	list_free(code.fns);
	list_free(types);
	return own;
}

/* Whether a plan calls a function of the database's own, has a value whose type runs one (type_code), checks a domain, calls a type's input by the type's OID (note_makers), or holds a node kyber does not know: what can run code of the database's own. */
static bool
calls_own(const PlanCalls *c, const TypeCode *code)
{
	return c->unknown != T_Invalid || c->domain || c->inputs || code->domain || code->fns != NIL || any_own_function(c->funcs) || any_own_function(c->opfuncs) || any_own_function(c->aggs) || any_own_function(c->wins) ||
		any_own_function(c->support);
}

/*
 * Why a plan reads something no write changes, or NULL. Every expression of the plan counts, a SQL function's inlined body included, and an aggregate's support functions.
 */
static char *
plan_refusal(PlannedStmt *stmt, bool *cannot_probe, bool *copies, bool *calls_bodies, bool *may_set, Bitmapset **cast_params, List **types)
{
	PlanCalls	c;
	TypeCode	code;
	char	   *why;

	if (!clock_oids_ready)
		load_clock_oids();
	plan_calls(stmt, &c);
#ifdef KYBER_CHECK_PLAN_WALK
	check_plan_walk(stmt, &c);
#endif
	plan_type_code(&c, &code);
	*cannot_probe = c.unknown != T_Invalid || any_unrepeatable_function(c.funcs) || any_unrepeatable_function(c.opfuncs) || any_unrepeatable_function(c.aggs) || any_unrepeatable_function(c.wins) ||
		c.pruning || c.cte || c.function_scan || c.custom || c.gather || c.cast_params != NULL;
	*copies = c.hashed_twice;
	/* A domain's check is an expression no plan holds, which can call anything, and so is what a type runs for its values (type_code). */
	*calls_bodies = any_procedural_function(c.funcs) || any_procedural_function(c.opfuncs) || any_procedural_function(c.support) || any_procedural_function(c.wins) || c.domain || c.inputs || code.domain || any_procedural_function(code.fns);
	/* See session_fixed. pg_input_is_valid and its kind are among the unrepeatable. */
	*may_set = calls_own(&c, &code) || c.custom || any_unrepeatable_function(c.funcs) || any_unrepeatable_function(c.opfuncs) || any_unrepeatable_function(c.aggs) || any_unrepeatable_function(c.wins) ||
		any_unsafe_function(c.funcs) || any_unsafe_function(c.opfuncs) || any_unsafe_function(c.aggs) || any_unsafe_function(c.wins) || any_unsafe_function(c.support);
	list_free(code.fns);
	*cast_params = bms_copy(c.cast_params);
	*types = list_copy(c.types);
	why = unobserved_call(c.funcs);
	if (why == NULL)
		why = unobserved_call(c.support);
	if (why == NULL)
		why = session_refusal(c.funcs, c.setting);
	if (why == NULL)
		why = session_refusal(c.support, NULL);
	if (why == NULL && c.clock)
		why = pstrdup("The query reads the clock (CURRENT_DATE, CURRENT_TIMESTAMP, LOCALTIME), which changes with no write");
	if (why == NULL)
		why = cast_refusal(&c);
	if (why == NULL && c.unknown != T_Invalid)
		why = psprintf("The query's plan has a node kyber does not know (%d), so it cannot say what the query reads", (int) c.unknown);
	free_plan_calls(&c);
	return why;
}

static void
forget_verdict(void *arg)
{
	PlannedStmt *stmt = arg;
	PlanVerdict *v = hash_search(plan_verdicts, &stmt, HASH_FIND, NULL);

	if (v == NULL)
		return;
	if (v->refusal)
		pfree(v->refusal);
	bms_free(v->cast_params);
	if (v->types)
		pfree(v->types);
	hash_search(plan_verdicts, &stmt, HASH_REMOVE, NULL);
}

/* Whether a verdict was recorded for this very plan: its address, and its shape. */
static bool
same_plan(PlanVerdict *v, PlannedStmt *stmt)
{
	return v->tree == stmt->planTree &&
		v->tag == (stmt->planTree ? nodeTag(stmt->planTree) : T_Invalid) &&
		v->total_cost == (stmt->planTree ? stmt->planTree->total_cost : 0) &&
		v->rows == (stmt->planTree ? stmt->planTree->plan_rows : 0) &&
		v->nrtable == list_length(stmt->rtable) &&
		v->nrelations == list_length(stmt->relationOids) &&
		v->len == stmt->stmt_len;
}

static void
note_watch(int cacheid, uint32 hash)
{
	cap_watches = lappend_int(cap_watches, cacheid);
	cap_watches = lappend_int(cap_watches, (int) hash);
}

/*
 * The catalog entries a plan depends on that a worker cannot sweep on: other sessions write those
 * caches all the time, a CREATE TEMP TABLE among them. They are the domains a plan coerces to, and,
 * for each relation, its name in each schema before its own on the search path, where a new relation
 * of that name would take its place at the next parse.
 */
static void
note_plan_watches(PlannedStmt *stmt)
{
	MemoryContext old = MemoryContextSwitchTo(cap_cxt);
	List	   *path = fetch_search_path(false);
	ListCell   *lc;

	foreach(lc, stmt->invalItems)
	{
		PlanInvalItem *item = lfirst(lc);

		if (item->cacheId == TYPEOID)
			note_watch(TYPEOID, item->hashValue);
	}
	foreach(lc, stmt->relationOids)
	{
		Oid			relid = lfirst_oid(lc);
		char	   *name = get_rel_name(relid);
		Oid			own = get_rel_namespace(relid);
		ListCell   *pc;

		if (name == NULL)
			continue;
		foreach(pc, path)
		{
			if (lfirst_oid(pc) == own)
				break;
			note_watch(RELNAMENSP, GetSysCacheHashValue2(RELNAMENSP, CStringGetDatum(name), ObjectIdGetDatum(lfirst_oid(pc))));
		}
	}
	MemoryContextSwitchTo(old);
}

static List *slot_oids = NIL;
static bool slot_oids_ready = false;

/*
 * What a plan calls that a rerun must not, whichever role asks, or NULL. pg_logical_emit_message() is open to any role and writes WAL in a read-only run: its message is non-transactional, so no rollback takes it back. A function that works on replication slots takes one, and the worker holds one: most assert first that a process holds none, some before they look at who is calling, so on a build with assertions any role's call would end every session, and on any build a role with REPLICATION would take the worker's own. Every expression of the plan counts, an inlined SQL function's body among them, and an operator's function and an aggregate's support functions, its final function included.
 */
const char *
kyber_plan_refused_call(PlannedStmt *stmt, bool *emits_message, char **unobserved)
{
	PlanCalls	c;
	const char *name = NULL;
	int			k;

	if (!slot_oids_ready)
	{
		static const char *const names[] = {
			"pg_logical_slot_get_changes", "pg_logical_slot_peek_changes", "pg_logical_slot_get_binary_changes", "pg_logical_slot_peek_binary_changes",
			"pg_replication_slot_advance", "pg_create_physical_replication_slot", "pg_create_logical_replication_slot", "pg_drop_replication_slot",
			"pg_copy_physical_replication_slot", "pg_copy_logical_replication_slot", "pg_sync_replication_slots",
		};
		MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
		int			i;

		for (i = 0; i < lengthof(names); i++)
		{
			CatCList   *list = SearchSysCacheList1(PROCNAMEARGSNSP, CStringGetDatum(names[i]));
			int			j;

			for (j = 0; j < list->n_members; j++)
			{
				Form_pg_proc f = (Form_pg_proc) GETSTRUCT(&list->members[j]->tuple);

				if (f->pronamespace == PG_CATALOG_NAMESPACE)
					slot_oids = lappend_oid(slot_oids, f->oid);
			}
			ReleaseSysCacheList(list);
		}
		MemoryContextSwitchTo(old);
		slot_oids_ready = true;
	}
	if (!clock_oids_ready)
		load_clock_oids();
	plan_calls(stmt, &c);
	*unobserved = moving_call(c.funcs);
	if (*unobserved == NULL)
		*unobserved = moving_call(c.support);
	if (*unobserved == NULL)
		*unobserved = session_refusal(c.funcs, c.setting);
	if (*unobserved == NULL)
		*unobserved = session_refusal(c.support, NULL);
	if (*unobserved == NULL && c.clock)
		*unobserved = pstrdup("The query reads the clock (CURRENT_DATE, CURRENT_TIMESTAMP, LOCALTIME), which changes with no write");
	if (*unobserved == NULL)
		*unobserved = cast_refusal(&c);
	for (k = 0; k < 3; k++)
	{
		ListCell   *lc;

		foreach(lc, k == 0 ? c.funcs : k == 1 ? c.opfuncs : c.support)
		{
			Oid			fn = lfirst_oid(lc);

			if (fn == 3577 || fn == 3578)	/* its text and bytea forms, whose names in fmgroids.h differ by version */
				*emits_message = true;
			else if (name == NULL && list_member_oid(slot_oids, fn))
				name = get_func_name(fn);
		}
	}
	free_plan_calls(&c);
	return name;
}

/* What the plan's text says about it: searched once for as long as the plan lives and the catalog says the same (verdict_epoch). */
static PlanVerdict *
plan_verdict(PlannedStmt *stmt)
{
	PlanVerdict *v;
	bool		found;

	if (plan_verdicts == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(PlannedStmt *);
		ctl.entrysize = sizeof(PlanVerdict);
		ctl.hcxt = TopMemoryContext;
		plan_verdicts = hash_create("kyber plan verdicts", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	v = hash_search(plan_verdicts, &stmt, HASH_FIND, NULL);
	if (v != NULL && !same_plan(v, stmt))
	{
		forget_verdict(stmt);
		v = NULL;
	}
	if (v == NULL || v->epoch != verdict_epoch)
	{
		/* Read first: a message taken in while it is worked out leaves it to be worked out again. */
		uint64		epoch = verdict_epoch;
		bool		cannot_probe;
		bool		copies;
		bool		calls_bodies;
		bool		may_set;
		Bitmapset  *cast_params;
		List	   *types;
		char	   *why = plan_refusal(stmt, &cannot_probe, &copies, &calls_bodies, &may_set, &cast_params, &types);
		MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
		char	   *kept_why = why ? pstrdup(why) : NULL;
		Bitmapset  *kept_params = bms_copy(cast_params);
		int			ntypes = list_length(types);
		Oid		   *kept_types = ntypes > 0 ? palloc(sizeof(Oid) * ntypes) : NULL;
		ListCell   *lc;

		/* Copied before the entry is made or changed: an entry is found again by its plan, so one a failed copy left half filled would be read. */
		MemoryContextSwitchTo(old);
		ntypes = 0;
		foreach(lc, types)
			kept_types[ntypes++] = lfirst_oid(lc);
		list_free(types);
		bms_free(cast_params);
		if (v == NULL)
		{
			MemoryContextCallback *cb;

			/* A keyed probe's plan may come here with no capture: what it watches is what the statement's run registered. */
			if (cap_cxt)
				note_plan_watches(stmt);
			/* The entry goes with the plan's memory: asked for first, so that an entry is never left without it. */
			cb = MemoryContextAllocZero(GetMemoryChunkContext(stmt), sizeof(MemoryContextCallback));
			v = hash_search(plan_verdicts, &stmt, HASH_ENTER, &found);
			v->tree = stmt->planTree;
			v->tag = stmt->planTree ? nodeTag(stmt->planTree) : T_Invalid;
			v->total_cost = stmt->planTree ? stmt->planTree->total_cost : 0;
			v->rows = stmt->planTree ? stmt->planTree->plan_rows : 0;
			v->nrtable = list_length(stmt->rtable);
			v->nrelations = list_length(stmt->relationOids);
			v->len = stmt->stmt_len;
			cb->func = forget_verdict;
			cb->arg = stmt;
			MemoryContextRegisterResetCallback(GetMemoryChunkContext(stmt), cb);
		}
		else
		{
			/* The same plan under a catalog that moved: the entry and its one callback stay, and only what it says is replaced. */
			if (v->refusal)
				pfree(v->refusal);
			bms_free(v->cast_params);
			if (v->types)
				pfree(v->types);
		}
		v->refusal = kept_why;
		v->cannot_probe = cannot_probe;
		v->copies = copies;
		v->calls_bodies = calls_bodies;
		v->may_set = may_set;
		v->cast_params = kept_params;
		v->types = kept_types;
		v->ntypes = ntypes;
		v->epoch = epoch;
	}
	return v;
}

static void check_cast_params(Bitmapset *ids, ParamListInfo params);

/* Refuses a plan that writes, or that reads something no write changes: by what the plan is, and by what this run's parameters hand a cast that reads the clock from a word. */
static void
check_plan(PlannedStmt *stmt, ParamListInfo params)
{
	PlanVerdict *v;

	if (stmt->commandType != CMD_SELECT)
	{
		refuse("A live query cannot write");
		return;
	}
	v = plan_verdict(stmt);
	if (v->refusal)
		refuse("%s", v->refusal);
	else if (v->cast_params != NULL)
		check_cast_params(v->cast_params, params);
}

/* Whether a text holds one of the words a date or time's input reads as the clock: 'now', 'today', 'tomorrow', 'yesterday', alone or among other words, as 'today 12:00'. */
static bool
has_clock_word(const char *s)
{
	static const char *const words[] = {"now", "today", "tomorrow", "yesterday"};

	while (*s)
	{
		size_t		n = 0;
		int			i;

		while (s[n] != '\0' && isalpha((unsigned char) s[n]))
			n++;
		for (i = 0; i < lengthof(words) && n > 0; i++)
			if (strlen(words[i]) == n && pg_strncasecmp(s, words[i], n) == 0)
				return true;
		s += Max(n, 1);
	}
	return false;
}

bool
kyber_value_reads_clock(Oid type, const char *value)
{
	return has_clock_word(value) && holds_dates(type);
}

/* Whether a value's text holds one of those words, whatever its type: what kyber_value_reads_clock asks first, with no catalog read. */
bool
kyber_value_names_clock(const char *value)
{
	return has_clock_word(value);
}

/*
 * The values this run binds to the parameters a cast reads as a date or a time (cast_reads). A parameter of a date's own type is read once, as it is bound, and the worker refuses the word there; one of another type, text above all, is cast by the plan at each run, so `$1::text::timestamptz` bound to 'now' is the time of each. A generic plan keeps the parameter, so its value is read here; a custom plan folded it to a constant the walk has read. Where a hook hands out the values, a PL/pgSQL function's variables, it is asked only for what it gives without work, as the planner asks.
 */
static void
check_cast_params(Bitmapset *ids, ParamListInfo params)
{
	int			id = -1;

	if (params == NULL)
		return;
	while ((id = bms_next_member(ids, id)) >= 0)
	{
		ParamExternData work;
		ParamExternData *prm;
		char	   *text;

		if (id < 1 || id > params->numParams)
			continue;
		prm = params->paramFetch ? params->paramFetch(params, id, true, &work) : &params->params[id - 1];
		if (prm == NULL || !OidIsValid(prm->ptype) || prm->isnull)
			continue;
		text = output_text(prm->ptype, prm->value);
		if (has_clock_word(text))
		{
			text[pg_mbcliplen(text, strlen(text), 64)] = '\0';
			refuse("The query's parameter $%d is '%s', which a cast to a date or a time reads as the time of each run, so no commit can say when its result changes", id, text);
			return;
		}
		pfree(text);
	}
}

/* The text of the string constant that starts here, escapes undone but for those of an E string's bytes; NULL for anything else. */
static char *
literal_at(const char *p)
{
	bool		backslash = false;
	StringInfoData out;

	if (*p == 'e' || *p == 'E')
	{
		backslash = true;
		p++;
	}
	else if ((*p == 'u' || *p == 'U') && p[1] == '&')
		p += 2;
	if (*p == '$')
	{
		const char *close = strchr(p + 1, '$');
		const char *body;
		const char *end;

		if (close == NULL)
			return NULL;
		body = close + 1;
		for (end = body; *end && strncmp(end, p, close - p + 1) != 0; end++)
			;
		return pnstrdup(body, end - body);
	}
	if (*p != '\'')
		return NULL;
	initStringInfo(&out);
	for (p++; *p; p++)
	{
		if (*p == '\'')
		{
			if (p[1] != '\'')
				break;
			p++;
		}
		else if (backslash && *p == '\\' && p[1])
			p++;
		appendStringInfoChar(&out, *p);
	}
	return out.data;
}

/* Whether a text with no type to go by is only a date input's word, or the word and a time: 'today', 'today 12:00', and not a label such as 'now open'. */
static bool
is_date_word(const char *value)
{
	const char *p = value;
	size_t		n;
	char	   *word;
	bool		is;

	while (*p == ' ')
		p++;
	for (n = 0; isalpha((unsigned char) p[n]); n++)
		;
	if (n == 0 || !(p[n] == '\0' || (p[n] == ' ' && isdigit((unsigned char) p[n + 1]))))
		return false;
	word = pnstrdup(p, n);
	is = has_clock_word(word);
	pfree(word);
	return is;
}

typedef struct ClockLiterals
{
	const char *source;
	int			length;
	char	   *found;
} ClockLiterals;

static bool
clock_literal_walker(Node *node, void *context)
{
	ClockLiterals *c = context;

	if (node == NULL)
		return false;
	if (IsA(node, Const))
	{
		Const	   *k = (Const *) node;

		if (k->location >= 0 && k->location < c->length && !k->constisnull && holds_dates(k->consttype))
		{
			char	   *text = literal_at(c->source + k->location);

			if (text != NULL && has_clock_word(text))
			{
				c->found = text;
				return true;
			}
		}
		return false;
	}
	/* 'now'::text::timestamptz: a text constant whose cast reads it at each run. */
	if (IsA(node, CoerceViaIO) && IsA(((CoerceViaIO *) node)->arg, Const) && holds_dates(((CoerceViaIO *) node)->resulttype))
	{
		Const	   *k = (Const *) ((CoerceViaIO *) node)->arg;

		if (!k->constisnull && (k->consttype == TEXTOID || k->consttype == VARCHAROID || k->consttype == BPCHAROID))
		{
			char	   *value = TextDatumGetCString(k->constvalue);

			if (has_clock_word(value))
			{
				c->found = value;
				return true;
			}
		}
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, clock_literal_walker, context, 0);
	return expression_tree_walker(node, clock_literal_walker, context);
}

/*
 * A literal a date or time's input read as the clock in a statement just parsed, or NULL. The parser has turned it into a constant, but the constant still says where in the text it came from, and the text says what it was. A constant with no place in this text is one a view or a BEGIN ATOMIC body stored when it was made, whose value does not move.
 */
char *
kyber_clock_literal(Query *parse, const char *source)
{
	ClockLiterals c = {source, source ? (int) strlen(source) : 0, NULL};

	if (source == NULL)
		return NULL;
	(void) clock_literal_walker((Node *) parse, &c);
	/*
	 * A PL/pgSQL expression that is only a string, as in `v timestamptz := 'now'` or `return 'now'`, is cast when it is assigned, by PL/pgSQL, with no plan: its type here is text, so only a string that is nothing but the word is taken for a date.
	 */
	if (c.found == NULL && parse->commandType == CMD_SELECT && parse->rtable == NIL && list_length(parse->targetList) == 1 && IsA(linitial_node(TargetEntry, parse->targetList)->expr, Const))
	{
		const char *p = source;
		size_t		n;

		while (isspace((unsigned char) *p))
			p++;
		n = strlen(p);
		while (n > 0 && isspace((unsigned char) p[n - 1]))
			n--;
		if (n >= 2 && p[0] == '\'' && p[n - 1] == '\'' && memchr(p + 1, '\'', n - 2) == NULL)
		{
			char	   *value = pnstrdup(p + 1, n - 2);

			if (is_date_word(value))
				c.found = value;
		}
	}
	return c.found;
}

static bool
raw_clock_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, A_Const) && IsA(&((A_Const *) node)->val, String))
	{
		const char *value = strVal(&((A_Const *) node)->val);

		if (is_date_word(value))
		{
			*(char **) context = pstrdup(value);
			return true;
		}
		return false;
	}
	return raw_expression_tree_walker(node, raw_clock_walker, context);
}

/*
 * A literal the clock would be read from in the text of a SQL function's body, or NULL. The planner parses a body it inlines where no hook sees the constants, so the body's text is read before: a string that is only a date input's word is taken for a date, which refuses the odd function that returns the text 'today' as well.
 */
char *
kyber_sql_body_clock_literal(const char *source)
{
	char	   *found = NULL;
	List	   *statements;
	ListCell   *lc;

	if (!has_clock_word(source))
		return NULL;
	statements = raw_parser(source, RAW_PARSE_DEFAULT);
	foreach(lc, statements)
	{
		Node	   *statement = lfirst_node(RawStmt, lc)->stmt;

		if (IsA(statement, SelectStmt) && raw_clock_walker(statement, &found))
			break;
	}
	return found;
}

/*
 * Whether several queries, differing by parameters and placeholder settings, can run this plan one after another on one executor state in one subtransaction. Only a rollback undoes what a function did to the session, and a function need not be volatile to do it (a STABLE PL/pgSQL function can call a volatile one that runs SET or PREPARE), so one query's turn could reach the next's, across identities: the plan calls only built-in functions that are not volatile and are parallel safe, after inlining, so a policy's own count too, and has no value whose type runs code of the database's own with no node to name it (type_code): a domain's check as a value is made, a composite's that holds one, a function not in C that a type runs for its values. That is session_fixed's question of a whole plan, and one answer serves both (may_set): what could set a setting between two rows of a scan could leave it set for the next query. The plan cache's generic plan is the one each would run; partitions pruned as the executor starts are pruned by the first query's parameters, and a WITH query's plan and a function in FROM are run again only for a change of the plan's own parameters, so a plan with any of these runs for each query alone. So does a custom scan, whose rescan is its own, and a Gather, which hands its workers the parameters once, as they start. Nor do they share a plan in which two expressions hash one sub-select, as the copies of a policy's `in (select …)` in each partition's scan do: each copy keeps a hash table of its own, the one plan under them says once that it is to run again, the first copy asked takes that, and the others would go on reading the last query's rows.
 */
bool
kyber_plan_shares_a_run(PlannedStmt *stmt)
{
	PlanVerdict *v;

	if (stmt->commandType != CMD_SELECT || stmt->hasModifyingCTE || stmt->rowMarks != NIL)
		return false;
	v = plan_verdict(stmt);
	return !v->may_set && !v->cannot_probe && !v->copies;
}

/*
 * Whether one query can run this plan for each of its keys, one after another on one executor state, where several queries cannot: in a subtransaction of its own, rolled back and the session's state reset (reset_session_state) before any other query's turn, as a run alone is (run_one). Its keys share one role and one set of settings, so a function of the database's own and a domain's check may be in it: what they do to the session reaches only the same query's later keys, as a run's earlier rows reach its later ones, and the rollback keeps it from every other identity. A key's equality is a parameter of the plan's own, so what kyber_plan_shares_a_run keeps from a change of parameters still needs an executor per key: a partition pruned as the executor starts, a WITH query's plan, a function in FROM, a custom scan and a Gather. So does a cast that reads a date or a time from a parameter (cast_reads), a volatile function, which can answer for a call before, and a node kyber does not know. A sub-select two expressions hash needs none: a key's equality is on the driving table, or on each arm of a UNION, so the sub-select reads nothing of it, and a copy that keeps its table between keys keeps what this query read at this snapshot.
 */
bool
kyber_plan_probes_alone(PlannedStmt *stmt)
{
	return stmt->commandType == CMD_SELECT && !stmt->hasModifyingCTE && stmt->rowMarks == NIL && !plan_verdict(stmt)->cannot_probe;
}

/* Those relations for every type a plan's values have (made_type) and every type in `ptypes`, a statement's parameters: a value bound to one is read as its type is then, whether or not the plan kept it. */
List *
kyber_plan_type_relations(PlannedStmt *stmt, const Oid *ptypes, int nptypes)
{
	List	   *seen = NIL;
	List	   *rels = NIL;
	int			i;

	if (stmt->commandType == CMD_SELECT)
	{
		PlanVerdict *v = plan_verdict(stmt);

		for (i = 0; i < v->ntypes; i++)
			type_relations(v->types[i], &seen, &rels, MAX_TYPE_DEPENDENCIES);
	}
	for (i = 0; i < nptypes; i++)
		type_relations(ptypes[i], &seen, &rels, MAX_TYPE_DEPENDENCIES);
	list_free(seen);
	return rels;
}

/* Each type a parse's nodes make a value of (made_type), into the list at `context`, through every query under them. */
static bool
query_types_walker(Node *node, void *context)
{
	List	  **types = context;
	Oid			type;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, query_types_walker, context, 0);
	type = made_type(node);
	if (type >= FirstNormalObjectId)
		*types = list_append_unique_oid(*types, type);
	return expression_tree_walker(node, query_types_walker, context);
}

/*
 * The relations of the composite types a parse's values have (type_relations), as kyber_plan_type_relations finds a plan's: for each of the analyzed queries `queries` and each type in `ptypes`. The plan cache parses again for none of them, and a parameter's type can be inferred from an attribute's. *over is set once they pass the most a capture keeps.
 */
List *
kyber_query_type_relations(List *queries, const Oid *ptypes, int nptypes, bool *over)
{
	List	   *types = NIL;
	List	   *seen = NIL;
	List	   *rels = NIL;
	ListCell   *lc;
	int			i;

	foreach(lc, queries)
		query_types_walker(lfirst(lc), &types);
	for (i = 0; i < nptypes; i++)
		types = list_append_unique_oid(types, ptypes[i]);
	foreach(lc, types)
		type_relations(lfirst_oid(lc), &seen, &rels, MAX_TYPE_DEPENDENCIES);
	*over = list_length(rels) > MAX_TYPE_DEPENDENCIES;
	list_free(types);
	list_free(seen);
	return rels;
}

/*
 * What a parse calls, for a function's message (worker.c, functions_reach). A function's body, its
 * grants and its overloads change results with no relation's invalidation to say so, and a body in a
 * procedural language calls functions no parse names, so the worker could only rerun every query on
 * one. A parse that can reach no code but Postgres's own functions in C, each named in it, can only be
 * changed by a message for one of those, or by a new function of one of their names that a fresh parse
 * would choose instead. The walk is of the parse the plan cache keeps, before the planner folds an
 * immutable function's value into the plan or inlines a function in SQL, neither of which leaves the
 * function in the plan.
 */
typedef struct QueryCalls
{
	List	   *fns;			/* each function it names, an operator's and an aggregate's support functions among them */
	bool		open;			/* it can reach code no such list says */
} QueryCalls;

/* Whether a function of Postgres's own reads which functions there are or who may call them, which a message for any function can change. */
static bool
reads_functions(const char *name)
{
	static const char *const names[] = {
		"to_regproc", "to_regprocedure", "pg_function_is_visible", "pg_describe_object", "pg_identify_object",
		"pg_identify_object_as_address", "pg_input_is_valid", "pg_input_error_info",
	};
	int			i;

	if (strncmp(name, "pg_get_", strlen("pg_get_")) == 0 || (strncmp(name, "has_", strlen("has_")) == 0 && strstr(name, "_privilege") != NULL))
		return true;
	for (i = 0; i < lengthof(names); i++)
		if (strcmp(name, names[i]) == 0)
			return true;
	return false;
}

/* A function a parse calls: noted where it is Postgres's own, in C or internal, and reads no function's catalog row; anything else opens the parse. One in SQL is planned apart from the statement, where it is not inlined. */
static void
note_call(QueryCalls *c, Oid fn)
{
	HeapTuple	tp;

	if (c->open)
		return;
	if (!OidIsValid(fn) || fn >= FirstNormalObjectId)
	{
		c->open = true;
		return;
	}
	if (list_member_oid(c->fns, fn))
		return;
	tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn));
	if (!HeapTupleIsValid(tp))
	{
		c->open = true;
		return;
	}
	{
		Form_pg_proc p = (Form_pg_proc) GETSTRUCT(tp);

		if ((p->prolang != INTERNALlanguageId && p->prolang != ClanguageId) || reads_functions(NameStr(p->proname)))
			c->open = true;
	}
	ReleaseSysCache(tp);
	c->fns = lappend_oid(c->fns, fn);
}

/* An aggregate and the functions that run it, which no expression names. */
static void
note_aggregate_call(QueryCalls *c, Oid agg)
{
	HeapTuple	tp;

	note_call(c, agg);
	if (c->open)
		return;
	tp = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(agg));
	if (!HeapTupleIsValid(tp))
	{
		c->open = true;
		return;
	}
	{
		Form_pg_aggregate a = (Form_pg_aggregate) GETSTRUCT(tp);
		Oid			fns[] = {a->aggtransfn, a->aggfinalfn, a->aggcombinefn, a->aggserialfn, a->aggdeserialfn, a->aggmtransfn, a->aggminvtransfn, a->aggmfinalfn};
		int			i;

		for (i = 0; i < lengthof(fns); i++)
			if (OidIsValid(fns[i]))
				note_call(c, fns[i]);
	}
	ReleaseSysCache(tp);
}

/* Whether a list of SortGroupClause sorts or groups by an operator of the database's own, whose operator class's functions no parse names. */
static bool
own_operators(List *clauses)
{
	ListCell   *lc;

	foreach(lc, clauses)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);

		if (sgc->sortop >= FirstNormalObjectId || sgc->eqop >= FirstNormalObjectId)
			return true;
	}
	return false;
}

static bool
own_set_operators(Node *node)
{
	SetOperationStmt *op;

	if (node == NULL || !IsA(node, SetOperationStmt))
		return false;
	op = (SetOperationStmt *) node;
	return own_operators(op->groupClauses) || own_set_operators(op->larg) || own_set_operators(op->rarg);
}

/* Whether a relation a parse reads opens it: a catalog of functions read as a table, a key of a type of the database's own, or (from Postgres 18) a column computed as it is read, by an expression the planner puts in place of the column. */
static bool
opens_calls(RangeTblEntry *rte)
{
	Relation	rel;
	TupleDesc	desc;
	Bitmapset  *primary;
	Bitmapset  *identity;
	bool		open = false;
	int			att;

	if (rte->tablesample != NULL)
		return true;
	if (rte->rtekind != RTE_RELATION)
		return false;
	if (rte->relid == ProcedureRelationId || rte->relid == AggregateRelationId || rte->relid == LanguageRelationId)
		return true;
	rel = try_relation_open(rte->relid, AccessShareLock);
	if (rel == NULL)
		return true;
	desc = RelationGetDescr(rel);
#if PG_VERSION_NUM >= 180000
	open = desc->constr != NULL && desc->constr->has_generated_virtual;
#endif
	/* A row's key is written by its type's own send function, though the statement need not name the column: by its primary key or replica identity, or by every column with neither. */
	primary = RelationGetIndexAttrBitmap(rel, INDEX_ATTR_BITMAP_PRIMARY_KEY);
	identity = RelationGetIndexAttrBitmap(rel, INDEX_ATTR_BITMAP_IDENTITY_KEY);
	for (att = 1; !open && att <= desc->natts; att++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, att - 1);
		int			member = att - FirstLowInvalidHeapAttributeNumber;

		if (!a->attisdropped && a->atttypid >= FirstNormalObjectId &&
			((primary == NULL && identity == NULL) || bms_is_member(member, primary) || bms_is_member(member, identity)))
			open = true;
	}
	bms_free(primary);
	bms_free(identity);
	relation_close(rel, AccessShareLock);
	return open;
}

static bool
query_calls_walker(Node *node, void *context)
{
	QueryCalls *c = context;
	Oid			type;

	if (node == NULL)
		return false;
	if (c->open)
		return true;
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *lc;

		if (own_operators(q->sortClause) || own_operators(q->groupClause) || own_operators(q->distinctClause) || own_set_operators(q->setOperations))
			c->open = true;
		foreach(lc, q->windowClause)
		{
			WindowClause *wc = lfirst_node(WindowClause, lc);

			if (own_operators(wc->partitionClause) || own_operators(wc->orderClause))
				c->open = true;
		}
		foreach(lc, q->rtable)
			if (!c->open && opens_calls(lfirst_node(RangeTblEntry, lc)))
				c->open = true;
		if (c->open)
			return true;
		return query_tree_walker(q, query_calls_walker, context, 0);
	}
	/* A value of a type of the database's own is read, written and compared by functions of its own; one that names a function prints the function's name. */
	type = made_type(node);
	if (type >= FirstNormalObjectId || type == REGPROCOID || type == REGPROCEDUREOID)
	{
		c->open = true;
		return true;
	}
	switch (nodeTag(node))
	{
		case T_FuncExpr:
			note_call(c, ((FuncExpr *) node)->funcid);
			break;
		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			note_call(c, get_opcode(((OpExpr *) node)->opno));
			break;
		case T_ScalarArrayOpExpr:
			note_call(c, get_opcode(((ScalarArrayOpExpr *) node)->opno));
			break;
		case T_RowCompareExpr:
			{
				ListCell   *lc;

				foreach(lc, ((RowCompareExpr *) node)->opnos)
					note_call(c, get_opcode(lfirst_oid(lc)));
			}
			break;
		case T_Aggref:
			note_aggregate_call(c, ((Aggref *) node)->aggfnoid);
			break;
		case T_WindowFunc:
			if (((WindowFunc *) node)->winagg)
				note_aggregate_call(c, ((WindowFunc *) node)->winfnoid);
			else
				note_call(c, ((WindowFunc *) node)->winfnoid);
			break;
		case T_SubscriptingRef:
			if (((SubscriptingRef *) node)->refcontainertype >= FirstNormalObjectId)
				c->open = true;
			break;
		/* A domain's check is an expression no parse holds. */
		case T_CoerceToDomain:
			c->open = true;
			break;
		default:
			break;
	}
	if (c->open)
		return true;
	return expression_tree_walker(node, query_calls_walker, context);
}

/*
 * The functions the analyzed queries `queries` call (above), or NIL with *open set where they can reach code no list of functions says. A parse that calls no function at all gives NIL with *open clear.
 */
List *
kyber_query_calls(List *queries, bool *open)
{
	QueryCalls	c = {NIL, false};
	ListCell   *lc;

	foreach(lc, queries)
		if (!c.open)
			(void) query_calls_walker(lfirst(lc), &c);
	*open = c.open;
	if (c.open)
	{
		list_free(c.fns);
		return NIL;
	}
	return c.fns;
}

/*
 * Every relation a plan depends on: DDL on any of them (a partition attached, a view replaced) reaches the query. And the relations of the composite types its values and its parameters' have in them (type_relations), found at each run: an attribute given to one can be of another.
 */
static void
note_depends(PlannedStmt *stmt, ParamListInfo params)
{
	ListCell   *lc;
	List	   *rels = NIL;
	int			known = list_length(cap_types);
	bool		over;
	int			i;

	foreach(lc, stmt->relationOids)
	{
		Oid			relid = lfirst_oid(lc);

		if (list_length(cap_depends) - cap_type_relations >= MAX_DEPENDENCIES)
			break;
		if (!list_member_oid(cap_depends, relid))
			cap_depends = lappend_oid(cap_depends, relid);
	}
	/* A plan that is no SELECT was refused. */
	if (stmt->commandType == CMD_SELECT)
	{
		PlanVerdict *v = plan_verdict(stmt);

		for (i = 0; i < v->ntypes; i++)
			type_relations(v->types[i], &cap_types, &rels, MAX_TYPE_DEPENDENCIES);
		if (v->calls_bodies)
			cap_calls_bodies = true;
		if (v->may_set)
			cap_may_set = true;
	}
	/* The parameters as they were bound. Those a caller fetches one by one (PL/pgSQL's variables) are in the plan that reads them. */
	if (params != NULL && params->paramFetch == NULL)
		for (i = 0; i < params->numParams; i++)
			type_relations(params->params[i].ptype, &cap_types, &rels, MAX_TYPE_DEPENDENCIES);
	/* A search that passed the limit ended there: what it found may not be all there is. */
	over = list_length(rels) > MAX_TYPE_DEPENDENCIES;
	foreach(lc, rels)
	{
		Oid			relid = lfirst_oid(lc);

		if (over)
			break;
		if (list_member_oid(cap_depends, relid))
			continue;
		over = cap_type_relations >= MAX_TYPE_DEPENDENCIES;
		if (!over)
		{
			cap_depends = lappend_oid(cap_depends, relid);
			cap_type_relations++;
		}
	}
	if (over)
		refuse("The query's values hold more than %d composite types, and kyber watches no more than that for a change", MAX_TYPE_DEPENDENCIES);
	list_free(rels);
	/* Each type's own row holds its name and its schema, which the statement's text is parsed by, and goes when the type is dropped: no relation speaks for a type that is not composite. */
	for (i = known; i < list_length(cap_types); i++)
		note_watch(TYPEOID, GetSysCacheHashValue1(TYPEOID, ObjectIdGetDatum(list_nth_oid(cap_types, i))));
}

static void
kyber_ExecutorStart(QueryDesc *queryDesc, int eflags)
{
	/* What a parallel worker's scans returned reaches this backend only in the executor's own counts (wide_rows). */
	if (capturing && !cap_core_mode && !(eflags & EXEC_FLAG_EXPLAIN_ONLY) && queryDesc->plannedstmt->parallelModeNeeded)
		queryDesc->instrument_options |= INSTRUMENT_ROWS;
	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);

	if (uncaptured_starts >= 0)
		uncaptured_starts++;
	/* The widened statement has its plan, its Gathers their workers: what is planned while it runs, a function's own queries, plans serially, as in any run. */
	if (capturing && cap_widened && !(eflags & EXEC_FLAG_EXPLAIN_ONLY))
	{
		cap_widened = false;
		set_config_option("max_parallel_workers_per_gather", "0", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
	}
	if (kyber_turn_watch && !kyber_turn_tainted && !kyber_plan_shares_a_run(queryDesc->plannedstmt))
		kyber_turn_tainted = true;
	if (!capturing || (eflags & EXEC_FLAG_EXPLAIN_ONLY))
		return;
	check_plan(queryDesc->plannedstmt, queryDesc->params);
	{
		MemoryContext qcxt = queryDesc->estate->es_query_cxt;
		EstateHooks *eh = MemoryContextAllocZero(qcxt, sizeof(EstateHooks));
		MemoryContext old;

		eh->cb.func = forget_hooks;
		eh->cb.arg = eh;
		eh->root = queryDesc->planstate;
		MemoryContextRegisterResetCallback(qcxt, &eh->cb);
		old = MemoryContextSwitchTo(cap_cxt);
		/* The first executor a capture starts is the statement's own: one its plan's functions start reads by their arguments (capture_hybrid_scan). */
		if (cap_core_mode && cap_hybrid_root == NULL && !cap_hybrid_root_ended)
			cap_hybrid_root = queryDesc->planstate;
		note_depends(queryDesc->plannedstmt, queryDesc->params);
		instrument(queryDesc->planstate, eh);
		cap_started = eh;
		(void) note_scans(queryDesc->planstate, eh);
		MemoryContextSwitchTo(old);
	}
}

/*
 * After a plan with a Gather ran, its workers' counts added in (ExecShutdownNode): the workers each Gather launched, and whether a scan below one that a serial run would have kept the keys of returned few enough rows that it would have kept them, rather than reading the table whole (MAX_KEYS_PER_REL).
 */
static void
wide_rows(EState *estate)
{
	ListCell   *lc;

	foreach(lc, cap_wide_gathers)
	{
		PlanState  *ps = lfirst(lc);

		if (ps->state != estate)
			continue;
		cap_wide_workers += IsA(ps, GatherState) ? ((GatherState *) ps)->nworkers_launched : ((GatherMergeState *) ps)->nworkers_launched;
		cap_wide_gathers = foreach_delete_current(cap_wide_gathers, lc);
	}
	foreach(lc, cap_wide_scans)
	{
		PlanState  *ps = lfirst(lc);

		if (ps->state != estate)
			continue;
		if (ps->instrument == NULL || ps->instrument->ntuples + ps->instrument->tuplecount <= MAX_KEYS_PER_REL)
			cap_wide_lost = true;
		cap_wide_scans = foreach_delete_current(cap_wide_scans, lc);
	}
}

static void
kyber_ExecutorEnd(QueryDesc *queryDesc)
{
	if (capturing && cap_wide_gathers != NIL)
		wide_rows(queryDesc->estate);
	if (prev_ExecutorEnd)
		prev_ExecutorEnd(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
}

/* Whether a plan can run code of the database's own (calls_own). */
static bool
plan_calls_own(PlannedStmt *stmt)
{
	PlanCalls	c;
	TypeCode	code;
	bool		own;

	if (!clock_oids_ready)
		load_clock_oids();
	plan_calls(stmt, &c);
	plan_type_code(&c, &code);
	own = calls_own(&c, &code);
	list_free(code.fns);
	free_plan_calls(&c);
	return own;
}

/*
 * A parallel worker's reads are not observed. The scans below a Gather read their tables whole (instrument), but a function of the database's own can read any table, from a worker as from the leader, so a plan in parallel that calls one is made again, serial. Postgres's own functions that run a query are none of them parallel safe. The planner writes on the query it plans, so the second plan is made from a copy.
 */
static PlannedStmt *
#if PG_VERSION_NUM >= 190000
kyber_planner(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params, ExplainState *es)
#else
kyber_planner(Query *parse, const char *query_string, int cursor_options, ParamListInfo bound_params)
#endif
{
	Query	   *again = NULL;
	PlannedStmt *stmt;

	if (capturing && !cap_core_mode && (cursor_options & CURSOR_OPT_PARALLEL_OK) && max_parallel_workers_per_gather > 0)
		again = copyObject(parse);
#if PG_VERSION_NUM >= 190000
	stmt = prev_planner ? prev_planner(parse, query_string, cursor_options, bound_params, es) : standard_planner(parse, query_string, cursor_options, bound_params, es);
	if (again != NULL && stmt->parallelModeNeeded && plan_calls_own(stmt))
		stmt = prev_planner ? prev_planner(again, query_string, cursor_options & ~CURSOR_OPT_PARALLEL_OK, bound_params, es) : standard_planner(again, query_string, cursor_options & ~CURSOR_OPT_PARALLEL_OK, bound_params, es);
#else
	stmt = prev_planner ? prev_planner(parse, query_string, cursor_options, bound_params) : standard_planner(parse, query_string, cursor_options, bound_params);
	if (again != NULL && stmt->parallelModeNeeded && plan_calls_own(stmt))
		stmt = prev_planner ? prev_planner(again, query_string, cursor_options & ~CURSOR_OPT_PARALLEL_OK, bound_params) : standard_planner(again, query_string, cursor_options & ~CURSOR_OPT_PARALLEL_OK, bound_params);
#endif
	return stmt;
}

void
kyber_capture_count_starts(bool on)
{
	uncaptured_starts = on ? 0 : -1;
}

/* Stops counting executors across one the worker starts itself under a probe, and says where the count stood; kyber_capture_release_starts puts it back. */
int
kyber_capture_hold_starts(void)
{
	int			was = uncaptured_starts;

	uncaptured_starts = -1;
	return was;
}

void
kyber_capture_release_starts(int held)
{
	uncaptured_starts = held;
}

bool
kyber_capture_pause(int *saved_starts)
{
	bool		was = capturing;

	if (saved_starts)
		*saved_starts = uncaptured_starts;
	capturing = false;
	uncaptured_starts = 0;
	return was;
}

void
kyber_capture_resume(bool prev, int saved_starts)
{
	capturing = prev;
	uncaptured_starts = saved_starts;
}

/*
 * Pushes the active capture (e.g. the primary probe's) and starts a clean nested capture for a
 * secondary probe, with a unique generation so the outer executor's hooked plan nodes stay intact.
 * Cleaned up automatically by kyber_capture_reset() on error or transaction end.
 */
void
kyber_capture_push(void)
{
	HASHCTL		ctl;

	Assert(!saved_cap_valid);
	saved_cap.capturing = capturing;
	saved_cap.cap_core_mode = cap_core_mode;
	saved_cap.cap_hooks = cap_hooks;
	saved_cap.cap_hybrid_scans = cap_hybrid_scans;
	saved_cap.cap_hybrid_root = cap_hybrid_root;
	saved_cap.cap_hybrid_root_ended = cap_hybrid_root_ended;
	saved_cap.cap_hybrid_disqualified = cap_hybrid_disqualified;
	saved_cap.uncaptured_starts = uncaptured_starts;
	saved_cap.generation = generation;
	saved_cap.cap_cxt = cap_cxt;
	saved_cap.cap_run_cxt = cap_run_cxt;
	saved_cap.cap_sources = cap_sources;
	saved_cap.cap_rels = cap_rels;
	saved_cap.cap_depends = cap_depends;
	saved_cap.cap_calls_bodies = cap_calls_bodies;
	saved_cap.cap_may_set = cap_may_set;
	saved_cap.cap_types = cap_types;
	saved_cap.cap_type_relations = cap_type_relations;
	saved_cap.cap_watches = cap_watches;
	saved_cap.cap_refused = cap_refused;
	saved_cap.key_buf = key_buf;
	saved_cap.cap_wide_scans = cap_wide_scans;
	saved_cap.cap_wide_gathers = cap_wide_gathers;
	saved_cap.cap_wide_lost = cap_wide_lost;
	saved_cap.cap_wide_workers = cap_wide_workers;
	saved_cap.cap_widened = cap_widened;
	saved_cap.cap_notes = cap_notes;
	saved_cap.cap_started = cap_started;
	saved_cap_valid = true;

	capturing = false;
	cap_core_mode = false;
	cap_hooks = NIL;
	cap_hybrid_scans = NIL;
	cap_hybrid_root = NULL;
	cap_hybrid_root_ended = false;
	cap_hybrid_disqualified = false;
	cap_rels = NIL;
	cap_depends = NIL;
	cap_calls_bodies = false;
	cap_may_set = false;
	cap_types = NIL;
	cap_type_relations = 0;
	cap_watches = NIL;
	cap_refused = NULL;
	cap_sources = NIL;
	key_buf = NULL;
	cap_cxt = NULL;
	cap_run_cxt = NULL;
	cap_gathers = 0;
	cap_wide_scans = NIL;
	cap_wide_gathers = NIL;
	cap_wide_lost = false;
	cap_wide_workers = 0;
	cap_widened = false;
	cap_notes = NULL;
	cap_started = NULL;

	if (node_hooks == NULL)
	{
		ctl.keysize = sizeof(PlanState *);
		ctl.entrysize = sizeof(NodeHook);
		ctl.hcxt = TopMemoryContext;
		node_hooks = hash_create("kyber plan nodes", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	cap_cxt = AllocSetContextCreate(TopTransactionContext, "kyber sec capture", ALLOCSET_DEFAULT_SIZES);
	cap_run_cxt = AllocSetContextCreate(cap_cxt, "kyber sec capture run", ALLOCSET_DEFAULT_SIZES);
	{
		MemoryContext old = MemoryContextSwitchTo(cap_cxt);

		key_buf = makeStringInfo();
		MemoryContextSwitchTo(old);
	}
	generation = ++next_generation;
	uncaptured_starts = 0;
	capturing = true;
}

void
kyber_capture_pop(void)
{
	if (cap_cxt)
	{
		MemoryContextDelete(cap_cxt);
		cap_cxt = NULL;
		cap_run_cxt = NULL;
	}
	if (!saved_cap_valid)
		return;
	capturing = saved_cap.capturing;
	cap_core_mode = saved_cap.cap_core_mode;
	cap_hooks = saved_cap.cap_hooks;
	cap_hybrid_scans = saved_cap.cap_hybrid_scans;
	cap_hybrid_root = saved_cap.cap_hybrid_root;
	cap_hybrid_root_ended = saved_cap.cap_hybrid_root_ended;
	cap_hybrid_disqualified = saved_cap.cap_hybrid_disqualified;
	uncaptured_starts = saved_cap.uncaptured_starts;
	generation = saved_cap.generation;
	cap_cxt = saved_cap.cap_cxt;
	cap_run_cxt = saved_cap.cap_run_cxt;
	cap_sources = saved_cap.cap_sources;
	cap_rels = saved_cap.cap_rels;
	cap_depends = saved_cap.cap_depends;
	cap_calls_bodies = saved_cap.cap_calls_bodies;
	cap_may_set = saved_cap.cap_may_set;
	cap_types = saved_cap.cap_types;
	cap_type_relations = saved_cap.cap_type_relations;
	cap_watches = saved_cap.cap_watches;
	cap_refused = saved_cap.cap_refused;
	key_buf = saved_cap.key_buf;
	cap_wide_scans = saved_cap.cap_wide_scans;
	cap_wide_gathers = saved_cap.cap_wide_gathers;
	cap_wide_lost = saved_cap.cap_wide_lost;
	cap_wide_workers = saved_cap.cap_wide_workers;
	cap_widened = saved_cap.cap_widened;
	cap_notes = saved_cap.cap_notes;
	cap_started = saved_cap.cap_started;
	saved_cap_valid = false;
}

int
kyber_capture_starts(void)
{
	return uncaptured_starts;
}

/* The relations this run's plans depended on so far (note_depends), copied into `cxt`. *complete is false once they reached the most the capture keeps, past which it noted no more, and once a plan called a function with a body of its own, which can depend on a table's shape with no plan of it (any_procedural_function). */
List *
kyber_capture_depends(MemoryContext cxt, bool *complete)
{
	MemoryContext old = MemoryContextSwitchTo(cxt);
	List	   *depends = list_copy(cap_depends);

	MemoryContextSwitchTo(old);
	*complete = list_length(cap_depends) - cap_type_relations < MAX_DEPENDENCIES && !cap_calls_bodies;
	return depends;
}

/* What kyber_capture_depends says of its relations: whether they are every one the plans named, and whether a plan called a function with a body of its own, past which a table's shape can be depended on unseen. */
void
kyber_capture_depends_shape(bool *held, bool *bodies)
{
	*held = list_length(cap_depends) - cap_type_relations < MAX_DEPENDENCIES;
	*bodies = cap_calls_bodies;
}

void
kyber_capture_reset(void)
{
	capturing = false;
	cap_core_mode = false;
	cap_hooks = NIL;
	cap_hybrid_scans = NIL;
	cap_hybrid_root = NULL;
	cap_hybrid_root_ended = false;
	cap_hybrid_disqualified = false;
	cap_rels = NIL;
	cap_depends = NIL;
	cap_calls_bodies = false;
	cap_may_set = false;
	cap_types = NIL;
	cap_type_relations = 0;
	cap_watches = NIL;
	cap_refused = NULL;
	cap_sources = NIL;
	key_buf = NULL;
	cap_gathers = 0;
	cap_wide_scans = NIL;
	cap_wide_gathers = NIL;
	cap_wide_lost = false;
	cap_wide_workers = 0;
	cap_widened = false;
	cap_notes = NULL;
	cap_started = NULL;
	if (cap_cxt)
	{
		MemoryContextDelete(cap_cxt);
		cap_cxt = NULL;
		cap_run_cxt = NULL;
	}
	if (saved_cap_valid)
	{
		if (saved_cap.cap_cxt)
			MemoryContextDelete(saved_cap.cap_cxt);
		memset(&saved_cap, 0, sizeof(saved_cap));
		saved_cap_valid = false;
	}
}

static void
xact_callback(XactEvent event, void *arg)
{
	if (capturing || cap_cxt || saved_cap_valid)
		kyber_capture_reset();
}

void
kyber_capture_begin_core(void)
{
	kyber_capture_reset();
	if (node_hooks == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(PlanState *);
		ctl.entrysize = sizeof(NodeHook);
		ctl.hcxt = TopMemoryContext;
		node_hooks = hash_create("kyber plan nodes", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	cap_cxt = AllocSetContextCreate(TopTransactionContext, "kyber capture", ALLOCSET_DEFAULT_SIZES);
	cap_run_cxt = AllocSetContextCreate(cap_cxt, "kyber capture run", ALLOCSET_DEFAULT_SIZES);
	generation = ++next_generation;
	capturing = true;
	cap_core_mode = true;
	/* Gear 2 core WatchLocks natively support IndexOnlyScan and Parallel Query! */
}

void
kyber_capture_begin(void)
{
	HASHCTL		ctl;

	kyber_capture_reset();
	if (node_hooks == NULL)
	{
		ctl.keysize = sizeof(PlanState *);
		ctl.entrysize = sizeof(NodeHook);
		ctl.hcxt = TopMemoryContext;
		node_hooks = hash_create("kyber plan nodes", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	cap_cxt = AllocSetContextCreate(TopTransactionContext, "kyber capture", ALLOCSET_DEFAULT_SIZES);
	cap_run_cxt = AllocSetContextCreate(cap_cxt, "kyber capture run", ALLOCSET_DEFAULT_SIZES);
	{
		MemoryContext old = MemoryContextSwitchTo(cap_cxt);

		key_buf = makeStringInfo();
		MemoryContextSwitchTo(old);
	}
	generation = ++next_generation;
	capturing = true;
	/* Serial unless widened: a scan a parallel worker runs is read whole (read_whole_below_gather). An index-only scan returns no row to key. */
	set_config_option("max_parallel_workers_per_gather", "0", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
	set_config_option("enable_indexonlyscan", "off", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
}

/* Lets this capture's statements be planned in parallel, with as many workers for each Gather as a client's run of the query would plan with (the worker's run_parallel_workers): none leaves them serial. */
void
kyber_capture_widen(int workers)
{
	if (workers > 0)
	{
		set_config_option("max_parallel_workers_per_gather", psprintf("%d", workers), PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
		cap_widened = true;
	}
}

/* Whether a scan below a Gather returned few enough rows that a serial run would have kept their keys, where this capture reads the table whole. */
bool
kyber_capture_wide_lost(void)
{
	return cap_wide_lost;
}

/* The parallel workers this capture's plans launched. */
int
kyber_capture_wide_workers(void)
{
	return cap_wide_workers;
}

/* Whether every table this capture's plans read, they read whole: so would a plan in parallel. */
bool
kyber_capture_reads_whole(void)
{
	ListCell   *lc;

	settle_keys();
	foreach(lc, cap_rels)
		if (!((CapRel *) lfirst(lc))->coarse)
			return false;
	return true;
}

/* The statement being captured reaches a function the planner may have folded into a plan, which then names it nowhere: its body counts as called (any_procedural_function). */
void
kyber_capture_note_bodies(void)
{
	cap_calls_bodies = true;
}

/*
 * The plans started so far run again, for another query: what the last run recorded goes, and each scan records its keys again, even keys equal to the last run's. What a plan is (a table it scans whole, a refusal, a relation it depends on) stays.
 */
void
kyber_capture_next_run(void)
{
	ListCell   *lc;

	MemoryContextReset(cap_run_cxt);
	foreach(lc, cap_rels)
	{
		CapRel	   *rel = lfirst(lc);

		rel->ranges = NIL;
		rel->spare = 0;
		rel->filter_bytes = 0;
		memset(&rel->keys, 0, sizeof(KeyPile));	/* with cap_run_cxt */
		rel->coarse = rel->coarse_by_plan;
	}
	foreach(lc, cap_sources)
	{
		KeySource  *src;

		for (src = lfirst(lc); src->ps != NULL; src++)
			src->seen = false;
	}
	foreach(lc, cap_hooks)
	{
		CapHookState *st = lfirst(lc);

		st->qual_recorded = false;
		st->filter_read = false;
		st->filter_never = false;
		st->filter_ways = NIL;
		st->wm_limit_seen = false;
		st->wm_rows_seen = 0;
		st->wm_position = 0;
		st->wm_has_last = false;
		st->wm_last_null = false;
		st->wm_last = (Datum) 0;
		st->wm_ranges = NIL;
	}
	/* In shared-plan family runs, the statement's scans stay alive across members; kyber_capture_hybrid_filter reads each member's parameters from them again. */
	foreach(lc, cap_hybrid_scans)
	{
		CapHybridScan *h = lfirst(lc);

		h->terms = NULL;
		h->nterms = 0;
		h->empty = false;
	}
}

static void
append_bytes(StringInfo s, const char *tag, const char *value)
{
	size_t		len = strlen(value);

	appendStringInfo(s, "%s %zu\n", tag, len);
	appendBinaryStringInfo(s, value, len);
	appendStringInfoChar(s, '\n');
}

/* The snapshot a read set opens with: the decoder reports every recent commit it does not show that wrote a table the query read. */
void
kyber_capture_snapshot(StringInfo readset)
{
	Snapshot	snap = GetActiveSnapshot();
	int			i;

	/* A standby's snapshot keeps every xid in progress among its subtransactions'. */
	int			nxip = snap->takenDuringRecovery ? snap->subxcnt : snap->xcnt;
	TransactionId *xip = snap->takenDuringRecovery ? snap->subxip : snap->xip;

	appendStringInfo(readset, "S %u %u ", snap->xmin, snap->xmax);
	for (i = 0; i < nxip; i++)
		appendStringInfo(readset, i ? ",%u" : "%u", xip[i]);
	appendStringInfoChar(readset, '\n');
}

static void capture_rels(StringInfo readset, const Oid *except, int nexcept);

/*
 * The read set as the decoder reads it. The read set opens with the
 * snapshot the query ran in: the decoder reports every recent commit it does not show that wrote
 * a table the query read, since a commit can be in the WAL before the read set and still not be
 * visible to the query.
 */
void
kyber_capture_end(StringInfo readset)
{
	ListCell   *lc;

	if (!capturing && cap_refused == NULL)
		return;
	/* Apply ORDER BY ... LIMIT N watermarks for full windows before serializing read set */
	if (!cap_core_mode && cap_hooks != NIL && cap_run_cxt != NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(cap_run_cxt);

		foreach(lc, cap_hooks)
		{
			CapHookState *st = lfirst(lc);

			bool		filled;

			if (!st->wm_active || st->rel->coarse)
				continue;
			filled = st->wm_limit_seen && !st->wm_no_count && st->wm_limit_opt == LIMIT_OPTION_COUNT &&
				st->wm_count > 0 && Max(st->wm_position, st->wm_rows_seen) >= st->wm_count &&
				st->wm_has_last && !st->wm_last_null;
			if (st->wm_keyed)
			{
				ListCell   *rc;

				/* A Limit the scan did not fill read the whole of its keys' range, which stands as recorded. */
				if (!filled)
					continue;
				foreach(rc, st->wm_ranges)
				{
					Range	   *r = lfirst(rc);

					r->terms = repalloc(r->terms, sizeof(Term) * (r->nterms + 1));
					r->terms[r->nterms++] = watermark_term(st);
				}
				continue;
			}
			if (filled)
			{
				Term	   *wt = palloc(sizeof(Term));

				*wt = watermark_term(st);
				keep_range(st->rel, st, wt, 1, MAX_FILTERED_RANGES);
			}
			else
				keep_range(st->rel, st, NULL, 0, MAX_FILTERED_RANGES);
		}
		MemoryContextSwitchTo(old);
	}
	kyber_capture_snapshot(readset);
	foreach(lc, cap_depends)
		appendStringInfo(readset, "D %u\n", lfirst_oid(lc));
	if (cap_calls_bodies)
		appendStringInfoString(readset, "F\n");
	capture_rels(readset, NULL, 0);
}

/* What a run read of every relation but the driving table, or its partitions: a keyed probe's own read set, beside the run's. */
void
kyber_capture_others(StringInfo readset, const Oid *driving, int ndriving)
{
	if (capturing)
		capture_rels(readset, driving, ndriving);
}

/* The relations the capture under way has read but these, each once. */
List *
kyber_capture_relids(const Oid *except, int nexcept)
{
	List	   *out = NIL;
	ListCell   *lc;

	if (!capturing)
		return NIL;
	foreach(lc, cap_rels)
	{
		CapRel	   *rel = lfirst(lc);
		int			ex;

		for (ex = 0; ex < nexcept && except[ex] != rel->relid; ex++)
			;
		if (ex == nexcept)
			out = list_append_unique_oid(out, rel->relid);
	}
	return out;
}

/* How many scans of one of these relations have started in this capture, a function's body's among them: the most of any. */
int
kyber_capture_scans(const Oid *relids, int nrelids)
{
	ListCell   *lc;
	int			most = 0;
	int			i;

	foreach(lc, cap_rels)
		for (i = 0; i < nrelids; i++)
			if (((CapRel *) lfirst(lc))->relid == relids[i])
				most = Max(most, ((CapRel *) lfirst(lc))->nscans);
	return most;
}

static void
capture_rels(StringInfo readset, const Oid *except, int nexcept)
{
	ListCell   *lc;

	settle_keys();
	foreach(lc, cap_rels)
	{
		CapRel	   *rel = lfirst(lc);
		int			ex;

		for (ex = 0; ex < nexcept && except[ex] != rel->relid; ex++)
			;
		if (ex < nexcept)
			continue;
		if (rel->coarse)
		{
			appendStringInfo(readset, "R %u C\n", rel->relid);
			continue;
		}
		if (rel->mode == 'F')
			appendStringInfo(readset, "R %u F\n", rel->relid);
		else
		{
			int			i;

			appendStringInfo(readset, "R %u K ", rel->relid);
			for (i = 0; i < rel->nkeyatts; i++)
				appendStringInfo(readset, i ? ",%d:%u" : "%d:%u", rel->keyatts[i], rel->keytypes[i]);
			appendStringInfoChar(readset, '\n');
		}
		{
			ListCell   *rc;

			foreach(rc, rel->ranges)
			{
				Range	   *range = lfirst(rc);
				int			i;

				appendStringInfoString(readset, "G\n");
				for (i = 0; i < range->nterms; i++)
				{
					Term	   *t = &range->terms[i];
					char		tag[128];

					snprintf(tag, sizeof(tag), "%c %d %u %u %u %u %c", t->filter ? 'W' : 'T', t->att, t->coltype, t->fn, t->coll, t->type, t->kind);
					append_bytes(readset, tag, t->value ? t->value : "");
				}
			}
		}
		pile_write(readset, &rel->keys);
	}
}

bool
kyber_capture_refused(void)
{
	return cap_refused != NULL || !capturing;
}

/*
 * The tables this capture read whole, which every write to them reaches, by name; NULL for none. On the commit ring, the
 * tables a sequential scan read, which take a WatchLock on the whole table, but those whose writes `filters` (a
 * query's hybrid filters) weigh by value.
 */
char *
kyber_capture_coarse(MemoryContext cxt, const KyberHybridFilter *filters)
{
	ListCell   *lc;
	StringInfoData names;

	names.data = NULL;
	settle_keys();
	foreach(lc, cap_rels)
	{
		CapRel	   *rel = lfirst(lc);
		MemoryContext old;
		bool		filtered = false;

		for (const KyberHybridFilter *f = filters; f != NULL && !filtered; f = f->next)
			filtered = f->relid == rel->relid;
		if (cap_core_mode ? !rel->seq || filtered : !rel->coarse)
			continue;
		old = MemoryContextSwitchTo(cxt);
		if (names.data == NULL)
			initStringInfo(&names);
		else
			appendStringInfoString(&names, ", ");
		appendStringInfoString(&names, rel->name);
		MemoryContextSwitchTo(old);
	}
	return names.data;
}

/*
 * On the commit ring, the tables a run must take a WatchLock on whole for what its scans lock of themselves to cover what
 * it read: those its `seq` scans read, and once a family's rescan has started its index scans for an earlier query
 * (`rescanned`), those it read through an index locked whole only as a scan starts. Their count, in a palloc'd array.
 */
int
kyber_capture_whole_rels(bool rescanned, Oid **relids)
{
	ListCell   *lc;
	int			n = 0;

	*relids = palloc(sizeof(Oid) * Max(list_length(cap_rels), 1));
	if (!cap_core_mode)
		return 0;
	foreach(lc, cap_rels)
	{
		CapRel	   *rel = lfirst(lc);

		if (rel->seq || (rescanned && rel->begun))
			(*relids)[n++] = rel->relid;
	}
	return n;
}

/* Whether, on the commit ring, this capture's runs take a WatchLock on the whole of relid (kyber_capture_whole_rels). */
bool
kyber_capture_whole(Oid relid)
{
	ListCell   *lc;

	if (!cap_core_mode)
		return false;
	foreach(lc, cap_rels)
		if (((CapRel *) lfirst(lc))->relid == relid)
			return ((CapRel *) lfirst(lc))->seq;
	return false;
}

/* Hands over the catalog entries this capture's plans depend on (note_plan_watches). */
void
kyber_capture_watches(void (*add) (int cacheid, uint32 hash))
{
	int			i;

	for (i = 0; i + 1 < list_length(cap_watches); i += 2)
		add(list_nth_int(cap_watches, i), (uint32) list_nth_int(cap_watches, i + 1));
}

/* Why the capture was refused, copied before the capture ends. */
char *
kyber_capture_refusal(void)
{
	return pstrdup(cap_refused != NULL ? cap_refused : "No capture is active");
}


/*
 * A term's function run once, inside the run's transaction, on the term's own value, where its first call looks
 * something up: an array's element type in the type cache, or a collation. It keeps what it found in its call's state
 * or a cache of the process's, so that the worker, weighing a row outside a transaction, reads no catalog. Both sides
 * of such a term have the same type: no operator on two of hybrid_safe_type's collatable types or arrays takes two.
 * A term whose own error stops it (kyber_term_fault) weighs nothing, every row a match; any other error is the run's.
 */
static void
hybrid_term_warm(KyberQualTerm *t)
{
	MemoryContext save_cxt = CurrentMemoryContext;
	uint32		save_holdoff = InterruptHoldoffCount;
	uint32		save_qcancel = QueryCancelHoldoffCount;

	if (!OidIsValid(t->coll) && !OidIsValid(get_element_type(getBaseType(t->coltype))))
		return;
	PG_TRY();
	{
		(void) FunctionCall2Coll(&t->flinfo, t->coll, t->val, t->val);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(save_cxt);
		if (!kyber_term_fault(geterrcode()))
			PG_RE_THROW();
		FlushErrorState();
		InterruptHoldoffCount = save_holdoff;
		QueryCancelHoldoffCount = save_qcancel;
		t->att = 0;
	}
	PG_END_TRY();
}

/*
 * The watermark of the statement's own ORDER BY ... LIMIT N over this table's index scan, where the Limit filled its
 * window with a row whose value is not NULL: a row past it sorts after the Nth (the Limit's case in instrument). NULL
 * for none.
 */
static CapHookState *
hybrid_watermark(const CapHybridScan *h)
{
	ListCell   *lc;

	foreach(lc, cap_hooks)
	{
		CapHookState *st = lfirst(lc);
		bool		array;

		/* Its comparison weighs rows outside a transaction, as any term does: on a type and collation that look up nothing. */
		if (st->wm_active && st->rel != NULL && st->rel->relid == h->rel && !st->rel->coarse &&
			hybrid_safe_type(st->wm_coltype, &array) && !array && (!OidIsValid(st->wm_coll) || st->wm_coll < FirstNormalObjectId) &&
			st->wm_limit_seen && !st->wm_no_count && st->wm_limit_opt == LIMIT_OPTION_COUNT && st->wm_count > 0 &&
			Max(st->wm_position, st->wm_rows_seen) >= st->wm_count && st->wm_has_last && !st->wm_last_null)
			return st;
	}
	return NULL;
}

/*
 * The filters of the tables the run read, one for each table one scan read with terms it can weigh a row by, linked
 * by `next`, in `cxt`; NULL for none. A plan that called a function with a body of its own has none: the body reads
 * what no plan shows.
 */
KyberHybridFilter *
kyber_capture_hybrid_filter(MemoryContext cxt)
{
	KyberHybridFilter *head = NULL;
	KyberHybridFilter **tail = &head;
	ListCell   *lc;
	CapHookState *wm;

	if (!cap_core_mode || !kyber_qual_capture || cap_hybrid_disqualified || cap_calls_bodies)
		return NULL;
	foreach(lc, cap_hybrid_scans)
	{
		CapHybridScan *h = lfirst(lc);
		KyberHybridFilter *f;
		MemoryContext old;

		if (h->none)
			continue;
		/* A shared-plan family's member: its own parameters, from the scan still live. */
		if (h->ss != NULL && h->ss->ss_currentRelation != NULL && cap_run_cxt != NULL)
			hybrid_scan_terms(h, h->ss, h->ss->ss_currentRelation, h->extra, h->extra_exact);
		hybrid_scan_lossy(h);
		if (h->lossy)
			for (int i = 0; i < h->nterms; i++)
				h->terms[i].indexed = false;
		wm = hybrid_watermark(h);
		if (h->tupdesc == NULL || (h->nterms == 0 && !h->empty && wm == NULL))
			continue;
		old = MemoryContextSwitchTo(cxt);
		f = (KyberHybridFilter *) palloc0(sizeof(KyberHybridFilter));
		f->relid = h->rel;
		f->relnumber = h->relnum;
		f->tupdesc = CreateTupleDescCopy(h->tupdesc);
		f->empty_always = h->empty;
		f->nterms = h->nterms;
		if (wm != NULL)
		{
			KyberQualTerm *t;

			f->terms = (KyberQualTerm *) palloc0(sizeof(KyberQualTerm) * (h->nterms + 1));
			t = &f->terms[f->nterms++];
			t->att = wm->wm_att;
			t->coltype = wm->wm_coltype;
			t->opfn = wm->wm_opfn;
			t->coll = wm->wm_coll;
			t->kind = 'v';
			t->indexed = !h->lossy;
			t->val_byval = wm->wm_typbyval;
			t->val_len = wm->wm_typlen;
			t->val = wm->wm_typbyval ? wm->wm_last : datumCopy(wm->wm_last, false, wm->wm_typlen);
			fmgr_info_cxt(wm->wm_opfn, &t->flinfo, cxt);
			hybrid_term_warm(t);
		}
		if (h->nterms > 0)
		{
			if (f->terms == NULL)
				f->terms = (KyberQualTerm *) palloc0(sizeof(KyberQualTerm) * h->nterms);
			for (int i = 0; i < h->nterms; i++)
			{
				KyberQualTerm *src = &h->terms[i];
				KyberQualTerm *dst = &f->terms[i];

				*dst = *src;
				if (src->kind == 'v')
				{
					dst->val = src->val_byval ? src->val : datumCopy(src->val, false, src->val_len);
					fmgr_info_cxt(src->opfn, &dst->flinfo, cxt);
					hybrid_term_warm(dst);
					dst->hashed = false;
					if (dst->att > 0 && OidIsValid(src->hashcol))
					{
						fmgr_info_cxt(src->hashcol, &dst->hashinfo, cxt);
						dst->valhash = DatumGetUInt32(OidFunctionCall1Coll(src->hashval, src->coll, dst->val));
						dst->hashed = true;
					}
				}
			}
		}
		MemoryContextSwitchTo(old);
		*tail = f;
		tail = &f->next;
	}
	return head;
}

/* Whether a tuple passes the filter's terms, or with `indexed` only those of its scan's index condition (KyberQualTerm.indexed). Anything it cannot judge passes. */
static bool
filter_matches(const KyberHybridFilter *f, HeapTuple tuple, bool indexed)
{
	int			i;

	if (f == NULL || tuple == NULL || f->tupdesc == NULL)
		return true;
	/* A contradiction among the other terms leaves the scan reading the rows its index condition found. */
	if (f->empty_always)
		return indexed;

	for (i = 0; i < f->nterms; i++)
	{
		const KyberQualTerm *t = &f->terms[i];
		Form_pg_attribute attr;
		bool		isnull;
		Datum		d;

		if (indexed && !t->indexed)
			continue;

		if (t->att <= 0 || t->att > f->tupdesc->natts)
			return true;
		attr = TupleDescAttr(f->tupdesc, t->att - 1);
		if (attr->attisdropped || attr->atttypid != t->coltype)
			return true;

		d = heap_getattr(tuple, t->att, f->tupdesc, &isnull);
		if (!isnull && attr->attlen == -1 && VARATT_IS_EXTERNAL(DatumGetPointer(d)))
			return true;		/* Never fetch external TOAST storage outside a transaction */

		if (t->kind == 'n')
		{
			if (!isnull)
				return false;
		}
		else if (t->kind == 'm')
		{
			if (isnull)
				return false;
		}
		else if (t->kind == 'v')
		{
			volatile bool matched = true;
			MemoryContext save_cxt = CurrentMemoryContext;
			uint32		save_holdoff = InterruptHoldoffCount;
			uint32		save_qcancel = QueryCancelHoldoffCount;

			if (isnull)
				return false;
			/* Unpacked, a compressed array could cost what no row should (HYBRID_ARRAY_ITEMS): this term refuses nothing. */
			if (t->array && VARATT_IS_COMPRESSED(DatumGetPointer(d)))
				continue;

			PG_TRY();
			{
				Datum		res = FunctionCall2Coll((FmgrInfo *) &t->flinfo, t->coll, d, t->val);

				matched = DatumGetBool(res);
			}
			PG_CATCH();
			{
				MemoryContextSwitchTo(save_cxt);
				FlushErrorState();
				InterruptHoldoffCount = save_holdoff;
				QueryCancelHoldoffCount = save_qcancel;
				matched = true;	/* Safe fallback: error counts as a match */
			}
			PG_END_TRY();

			if (!matched)
				return false;
		}
	}
	return true;
}

bool
kyber_hybrid_filter_matches_tuple(const KyberHybridFilter *f, HeapTuple tuple)
{
	return filter_matches(f, tuple, false);
}

/* Whether the scan could have read a tuple: it passes every term of the scan's index condition. */
bool
kyber_hybrid_filter_index_matches(const KyberHybridFilter *f, HeapTuple tuple)
{
	return filter_matches(f, tuple, true);
}

void
kyber_observer_init(void)
{
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = kyber_ExecutorStart;
	prev_ExecutorEnd = ExecutorEnd_hook;
	ExecutorEnd_hook = kyber_ExecutorEnd;
	prev_planner = planner_hook;
	planner_hook = kyber_planner;
	RegisterXactCallback(xact_callback, NULL);
}
