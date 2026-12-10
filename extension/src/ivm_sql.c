/*
 * ivm_sql.c: Postgres-Native SQL-Driven Z-Set IVM Engine
 *
 * Parses, analyzes, rewrites, and classifies arbitrary SQL inside Postgres
 * (full observer.c refusal parity, $1..$n params, as_role, settings, RLS
 * without sublinks, views, and partitioned tables) and maintains views
 * incrementally in O(|delta|) from Gear 2's KyberRingShmem:
 *
 *   1. Single-table aggregates / GROUP BY / SELECT DISTINCT:
 *      COUNT(*), COUNT(expr), COUNT(DISTINCT expr), SUM(expr), AVG(expr),
 *      MIN(expr), MAX(expr), unlimited aggregates per query, FILTER (WHERE ...),
 *      exact __int128 / Postgres Numeric arithmetic, post-aggregation SELECT
 *      expressions, HAVING, multi-column ORDER BY (exact Postgres SortSupport),
 *      LIMIT, and OFFSET.
 *
 *   2. 2-table INNER JOIN aggregates & lists via exact bilinear ENR delta joins:
 *      d(A JOIN B) = (dA JOIN B_snap) + (A_snap JOIN dB) - (dA JOIN dB)
 *      executed through Postgres's own planner, indexes, and QueryEnvironment
 *      ENRs (_kyber_da, _kyber_db) with zero base-table copies in RAM.
 */
#include "postgres.h"

#if defined(__has_include)
#if __has_include("access/kyber_ring.h")
#define HAVE_KYBER_CORE 1
#include "access/kyber_ring.h"
#endif
#endif
#ifndef HAVE_KYBER_CORE
#define HAVE_KYBER_CORE 0
#endif

#include "access/htup_details.h"
#include "access/relation.h"
#include "access/subtrans.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/namespace.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_language.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/analyze.h"
#include "parser/parse_oper.h"
#include "parser/parse_param.h"
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "port/atomics.h"
#include "utils/syscache.h"
#include "rewrite/rewriteHandler.h"
#include "storage/lmgr.h"
#include "storage/procarray.h"
#include "tcop/tcopprot.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/queryenvironment.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/sortsupport.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

#include "kyber.h"

#define IVM_SQL_MAX_GROUPS			100000
#define IVM_SQL_MAX_ROWS			100000
#define IVM_SQL_MAX_BAG_DISTINCT	4096
#define IVM_SQL_MAX_DELTA_TUPS		8192

#if HAVE_KYBER_CORE

typedef enum IvmSqlMode
{
	IVM_SQL_SINGLE_AGG = 0,		/* Single table: agg / GROUP BY / DISTINCT */
	IVM_SQL_JOIN_AGG = 1,		/* 2-table INNER JOIN: agg / GROUP BY / DISTINCT */
	IVM_SQL_JOIN_LIST = 2		/* 2-table INNER JOIN: non-aggregate row list */
} IvmSqlMode;

typedef enum IvmSqlAggKind
{
	IVM_SAGG_COUNT_STAR = 0,
	IVM_SAGG_COUNT = 1,
	IVM_SAGG_COUNT_DISTINCT = 2,
	IVM_SAGG_SUM = 3,
	IVM_SAGG_AVG = 4,
	IVM_SAGG_MIN = 5,
	IVM_SAGG_MAX = 6
} IvmSqlAggKind;

typedef enum IvmSqlNumStore
{
	IVM_SNUM_NONE = 0,
	IVM_SNUM_INT128 = 1,
	IVM_SNUM_NUMERIC = 2,
	IVM_SNUM_FLOAT = 3
} IvmSqlNumStore;

/* Variable-length binary key for HTAB lookups (group keys, distinct bags, list rows). */
typedef struct IvmBinKey
{
	const char *data;
	uint32		len;
} IvmBinKey;

static uint32
ivm_binkey_hash(const void *key, Size keysize)
{
	const IvmBinKey *k = (const IvmBinKey *) key;

	(void) keysize;
	return DatumGetUInt32(hash_any((const unsigned char *) k->data, (int) k->len));
}

static int
ivm_binkey_match(const void *key1, const void *key2, Size keysize)
{
	const IvmBinKey *a = (const IvmBinKey *) key1;
	const IvmBinKey *b = (const IvmBinKey *) key2;

	(void) keysize;
	if (a->len != b->len)
		return 1;
	return memcmp(a->data, b->data, a->len);
}

/* Multiset entry inside a per-group value bag (COUNT(DISTINCT) / MIN / MAX). */
typedef struct IvmBagEntry
{
	IvmBinKey	key;			/* serialized binary/text value key in view->cxt */
	Datum		val;			/* Datum copy in view->cxt (used by MIN/MAX) */
	int64		count;
	bool		rep_mixed;		/* true if equal values with distinct text reps (e.g. 1.0/1.00, -0.0/0.0) share this entry */
} IvmBagEntry;

/* Per-group state for one aggregate slot. */
typedef struct IvmAggState
{
	int64		nonnull_count;
	__int128	sum_i128;
	Datum		sum_num;
	bool		sum_num_set;
	double		sum_f64;
	/* For COUNT(DISTINCT), MIN, MAX: */
	HTAB	   *bag;			/* IvmBagEntry keyed by IvmBinKey; NULL if overflowed */
	bool		bag_overflowed;
	int64		distinct_count;
	/* Cached extremum for MIN/MAX (fast O(1) path even when bag overflowed): */
	bool		has_ext;
	Datum		ext_val;
	int64		ext_count;
	bool		ext_dirty;		/* true if extremum deleted after bag overflowed -> overrun */
} IvmAggState;

/* Group entry in v->groups HTAB (for SINGLE_AGG and JOIN_AGG). */
typedef struct IvmSqlGroup
{
	IvmBinKey	key;			/* serialized binary key in view->cxt */
	int64		count;			/* total matching rows in group */
	bool		rep_mixed;		/* true if members with distinct numeric scale or float +/-0.0 joined this group */
	Datum	   *group_vals;		/* [ngroups] Datum copies in view->cxt */
	bool	   *group_nulls;	/* [ngroups] */
	IvmAggState *aggs;			/* [naggs] */
} IvmSqlGroup;

/* Row entry in v->rows HTAB (for JOIN_LIST). */
typedef struct IvmSqlListRow
{
	IvmBinKey	key;			/* serialized key of visible+sort columns in view->cxt */
	int64		count;			/* Z-set multiplicity (>0) */
	Datum	   *vals;			/* [ncols + nsort] Datum copies in view->cxt */
	bool	   *nulls;			/* [ncols + nsort] */
} IvmSqlListRow;

/* Metadata for one aggregate expression. */
typedef struct IvmSqlAggMeta
{
	IvmSqlAggKind kind;
	IvmSqlNumStore num_store;
	Oid			arg_type;
	int16		arg_len;
	bool		arg_byval;
	Oid			arg_coll;
	FmgrInfo	arg_outfn;		/* text output for bag key serialization */
	Oid			agg_type;		/* Postgres return type of this Aggref */
	Oid			agg_coll;
	Expr	   *arg_expr;		/* original argument Expr (NULL for COUNT(*)) */
	Expr	   *filter_expr;	/* optional FILTER (WHERE ...) Expr */
	ExprState  *arg_state;		/* compiled against scan_slot (SINGLE_AGG) */
	ExprState  *filter_state;	/* compiled against scan_slot (SINGLE_AGG) */
	int			join_arg_col;	/* 1-based col in join_base_query (JOIN_AGG) */
	int			join_filter_col;/* 1-based col in join_base_query, or 0 */
	SortSupportData ssup;		/* comparator for MIN/MAX */
	bool		has_ssup;
	Aggref	   *orig_aggref;	/* pointer into classified query (for mutator matching) */
} IvmSqlAggMeta;

/* Watched relation + its leaf partitions. */
typedef struct IvmWatchedRel
{
	Oid			root_relid;
	int			nparts;
	Oid		   *relids;
#if PG_VERSION_NUM >= 160000
	RelFileNumber *relnumbers;
#else
	Oid		   *relnumbers;
#endif
	TupleDesc	tupdesc;
	ExprState  *rls_state;		/* compiled rte->securityQuals for ENR pre-filtering */
} IvmWatchedRel;

typedef struct IvmSqlView
{
	int64		view_id;
	MemoryContext cxt;
	IvmSqlMode	mode;
	char	   *sql;			/* original SQL */
	Oid			as_role;
	int			nsettings;
	char	  **settings;		/* alternating name, value pairs in cxt */

	/* Parameters */
	int			nparams;
	ParamListInfo params;		/* values copied into cxt */

	/* Watched base relation(s): nrels = 1 for SINGLE_AGG, 2 for JOIN_* */
	int			nrels;
	IvmWatchedRel rels[2];

	/* Single-table scan evaluation (SINGLE_AGG) */
	ExprContext *scan_econtext;
	TupleTableSlot *scan_slot;
	ExprState  *where_state;

	/* Join evaluation (JOIN_AGG / JOIN_LIST) */
	Query	   *join_base_query;/* rewritten query projecting needed input cols */
	int			rtA;
	int			rtB;

	/* Grouping (SINGLE_AGG & JOIN_AGG) */
	int			ngroups;
	Expr	  **group_exprs;
	Oid		   *group_types;
	int32	   *group_typmods;
	Oid		   *group_colls;
	int16	   *group_lens;
	bool	   *group_byvals;
	FmgrInfo   *group_outfns;
	ExprState **group_states;	/* compiled against scan_slot (SINGLE_AGG) */

	/* Aggregates (SINGLE_AGG & JOIN_AGG) */
	int			naggs;
	IvmSqlAggMeta *aggs;

	/* Post-aggregation / output projection */
	TupleDesc	out_in_desc;	/* synthetic [groups..., aggs...] TupleDesc */
	TupleTableSlot *out_in_slot;
	ExprContext *out_econtext;
	ExprState  *having_state;

	int			ncols;			/* visible SELECT columns */
	char	  **col_names;
	Oid		   *col_types;		/* base type OID for wire/JSON RowDescription */
	Oid		   *col_orig_types;
	int16	   *col_lens;
	bool	   *col_byvals;
	FmgrInfo   *col_outfns;
	ExprState **proj_states;	/* [ncols] compiled against out_in_slot (AGG modes) */

	/* ORDER BY (exact Postgres SortSupport!) */
	int			nsort;
	Oid		   *sort_types;
	int16	   *sort_lens;
	bool	   *sort_byvals;
	FmgrInfo   *sort_outfns;	/* text output for JOIN_LIST sort-key hashing */
	ExprState **sort_states;	/* [nsort] compiled against out_in_slot (AGG modes) */
	SortSupportData *sort_ss;	/* [nsort] */

	bool		poisoned;		/* set if a sync errored mid-batch; forces overrun */

	/* LIMIT / OFFSET */
	bool		has_limit;
	int64		limit_count;
	int64		limit_offset;

	/* Materialized Z-Set state */
	HTAB	   *groups;			/* IvmSqlGroup (AGG modes) */
	HTAB	   *list_rows;		/* IvmSqlListRow (JOIN_LIST mode) */
	int64		live_entries;

	/* Commit Ring cursor + settle/horizon tracking */
	uint64		ring_pos;
	uint64		csn;
	bool		horizon;
	uint64		horizon_xmax;
	int			horizon_nxip;
	uint64	   *horizon_xip;
	uint64		watched_from;
	int			nunseen;
	uint64	   *unseen;
	uint64		deltas_applied;
} IvmSqlView;

typedef struct IvmSqlSlot
{
	int64		view_id;
	IvmSqlView *view;
} IvmSqlSlot;

static MemoryContext ivm_sql_top_cxt = NULL;
static HTAB *ivm_sql_views = NULL;

static void
ensure_ivm_sql_registry(void)
{
	HASHCTL		ctl;

	if (ivm_sql_views != NULL)
		return;
	ivm_sql_top_cxt = AllocSetContextCreate(TopMemoryContext,
											"kyber ivm_sql views",
											ALLOCSET_DEFAULT_SIZES);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(IvmSqlSlot);
	ctl.hcxt = ivm_sql_top_cxt;
	ivm_sql_views = hash_create("kyber ivm_sql views", 32, &ctl,
								HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/* =========================================================================
 * Helpers: text array unpacking, varparams, settings, int128, Datum copy
 * =========================================================================
 */

static char **
sql_unpack_text_array(ArrayType *arr, int *n_out, bool **nulls_out)
{
	Datum	   *elems;
	bool	   *nulls;
	int			n;
	char	  **vals;
	int			i;

	deconstruct_array_builtin(arr, TEXTOID, &elems, &nulls, &n);
	vals = (char **) palloc0(sizeof(char *) * Max(n, 1));
	for (i = 0; i < n; i++)
		if (!nulls[i])
			vals[i] = TextDatumGetCString(elems[i]);
	*n_out = n;
	if (nulls_out)
		*nulls_out = nulls;
	return vals;
}

typedef struct IvmVarParams
{
	Oid		   *types;
	int			nparams;
} IvmVarParams;

static void
ivm_var_param_setup(ParseState *pstate, void *arg)
{
	IvmVarParams *vp = (IvmVarParams *) arg;

#if PG_VERSION_NUM >= 150000
	setup_parse_variable_parameters(pstate, &vp->types, &vp->nparams);
#else
	parse_variable_parameters(pstate, &vp->types, &vp->nparams);
#endif
}

#define IVM_MAX_TRACKED_GUCS 64
static char *ivm_tracked_tz[IVM_MAX_TRACKED_GUCS];
static int	ivm_ntracked_tz = 0;
static char *ivm_tracked_custom[IVM_MAX_TRACKED_GUCS];
static int	ivm_ntracked_custom = 0;

static bool
ivm_setting_skipped(const char *name)
{
	return kyber_setting_skipped(name);
}

static bool
ivm_check_settings_bound(int nsettings, char **settings)
{
	int			i,
				j;

	for (i = 0; i < nsettings; i += 2)
	{
		if (settings[i] == NULL || ivm_setting_skipped(settings[i]))
			continue;
		if (pg_strcasecmp(settings[i], "TimeZone") == 0 && settings[i + 1] != NULL)
		{
			bool		seen = false;

			for (j = 0; j < ivm_ntracked_tz; j++)
				if (pg_strcasecmp(ivm_tracked_tz[j], settings[i + 1]) == 0)
				{
					seen = true;
					break;
				}
			if (!seen)
			{
				if (ivm_ntracked_tz >= IVM_MAX_TRACKED_GUCS)
					return false;
				ivm_tracked_tz[ivm_ntracked_tz++] = MemoryContextStrdup(TopMemoryContext, settings[i + 1]);
			}
		}
		else if (strchr(settings[i], '.') != NULL)
		{
			bool		seen = false;

			for (j = 0; j < ivm_ntracked_custom; j++)
				if (pg_strcasecmp(ivm_tracked_custom[j], settings[i]) == 0)
				{
					seen = true;
					break;
				}
			if (!seen)
			{
				if (ivm_ntracked_custom >= IVM_MAX_TRACKED_GUCS)
					return false;
				ivm_tracked_custom[ivm_ntracked_custom++] = MemoryContextStrdup(TopMemoryContext, settings[i]);
			}
		}
	}
	return true;
}

static void
ivm_apply_settings(int nsettings, char **settings)
{
	int			i;

	for (i = 0; i < nsettings; i += 2)
	{
		if (settings[i] == NULL || ivm_setting_skipped(settings[i]))
			continue;
		(void) set_config_option(settings[i], settings[i + 1],
								 PGC_USERSET, PGC_S_SESSION,
								 GUC_ACTION_LOCAL, true, 0, false);
	}
}

static Datum
ivm_copy_datum(Datum d, bool byval, int16 len)
{
	if (byval)
		return d;
	if (len == -1)
	{
		struct varlena *orig = (struct varlena *) DatumGetPointer(d);
		struct varlena *det = pg_detoast_datum_packed(orig);

		/* If detoasting already allocated a fresh copy in CurrentMemoryContext, return it directly without leaking a duplicate. */
		if (det != orig)
			return PointerGetDatum(det);
		return datumCopy(PointerGetDatum(det), false, -1);
	}
	return datumCopy(d, false, len);
}

static void
ivm_free_datum(Datum d, bool byval)
{
	if (!byval && DatumGetPointer(d) != NULL)
		pfree(DatumGetPointer(d));
}

static void
ivm_append_int128(StringInfo out, __int128 v)
{
	char		buf[64];
	int			pos = sizeof(buf) - 1;
	unsigned __int128 uv;
	bool		neg = v < 0;

	buf[pos] = '\0';
	uv = neg ? (unsigned __int128) (-(v + 1)) + 1 : (unsigned __int128) v;
	if (uv == 0)
		buf[--pos] = '0';
	else
		while (uv > 0)
		{
			buf[--pos] = '0' + (char) (uv % 10);
			uv /= 10;
		}
	if (neg)
		buf[--pos] = '-';
	appendStringInfoString(out, &buf[pos]);
}

/* Whether type + collation has canonical text equality (after -0.0 and numeric trim_scale normalization). */
static bool
ivm_type_has_canonical_text(Oid typid, Oid collid)
{
	Oid			base = getBaseType(typid);

	if (OidIsValid(collid) && !get_collation_isdeterministic(collid))
		return false;
	switch (base)
	{
		case BOOLOID:
		case INT2OID:
		case INT4OID:
		case INT8OID:
		case OIDOID:
		case UUIDOID:
		case DATEOID:
		case TIMEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
		case TEXTOID:
		case VARCHAROID:
		case NAMEOID:
		case CHAROID:
		case BYTEAOID:
		case INETOID:
		case CIDROID:
		case MACADDROID:
		case MACADDR8OID:
		case FLOAT4OID:
		case FLOAT8OID:
		case NUMERICOID:
			return true;
		default:
			return type_is_enum(base);
	}
}

/* Serialize one Datum (or NULL) into a canonical length-prefixed binary-safe key fragment. */
static void
ivm_append_key_datum(StringInfo buf, Datum val, bool isnull, Oid typid, FmgrInfo *outfn)
{
	if (isnull)
	{
		appendStringInfoChar(buf, 'N');
		appendStringInfoChar(buf, ';');
	}
	else
	{
		Oid			base = getBaseType(typid);
		Datum		norm = val;
		bool		free_norm = false;
		char	   *s;
		size_t		slen;

		if (base == FLOAT4OID)
		{
			float4		f = DatumGetFloat4(val);

			if (f == 0.0f)
				norm = Float4GetDatum(0.0f);
		}
		else if (base == FLOAT8OID)
		{
			double		f = DatumGetFloat8(val);

			if (f == 0.0)
				norm = Float8GetDatum(0.0);
		}
		else if (base == NUMERICOID)
		{
			norm = DirectFunctionCall1(numeric_trim_scale, val);
			free_norm = (DatumGetPointer(norm) != DatumGetPointer(val));
		}
		s = OutputFunctionCall(outfn, norm);
		slen = strlen(s);
		appendStringInfo(buf, "V%zu:", slen);
		appendBinaryStringInfo(buf, s, (int) slen);
		appendStringInfoChar(buf, ';');
		pfree(s);
		if (free_norm)
			pfree(DatumGetPointer(norm));
	}
}

/*
 * Whether two equal Datums of typid can have different text output forms
 * (numeric scale 1.0 vs 1.00, or float4/float8 -0.0 vs 0.0).
 */
static bool
ivm_datum_rep_differs(Datum a, Datum b, Oid typid)
{
	Oid			base = getBaseType(typid);

	if (base == FLOAT4OID)
	{
		float4		fa = DatumGetFloat4(a);
		float4		fb = DatumGetFloat4(b);

		return memcmp(&fa, &fb, sizeof(float4)) != 0;
	}
	if (base == FLOAT8OID)
	{
		double		da = DatumGetFloat8(a);
		double		db = DatumGetFloat8(b);

		return memcmp(&da, &db, sizeof(double)) != 0;
	}
	if (base == NUMERICOID)
		return !datumIsEqual(a, b, false, -1);
	return false;
}

/* Check whether a TupleDesc matches parent's live column layout (attnums, names, types, typmods, collations). */
static bool
tupdesc_layout_compatible(TupleDesc a, TupleDesc b)
{
	int			i;

	if (a->natts != b->natts)
		return false;
	for (i = 0; i < a->natts; i++)
	{
		Form_pg_attribute aa = TupleDescAttr(a, i);
		Form_pg_attribute ba = TupleDescAttr(b, i);

		if (aa->attisdropped != ba->attisdropped)
			return false;
		if (!aa->attisdropped)
		{
			if (aa->atttypid != ba->atttypid ||
				aa->atttypmod != ba->atttypmod ||
				aa->attcollation != ba->attcollation ||
				strcmp(NameStr(aa->attname), NameStr(ba->attname)) != 0)
				return false;
		}
	}
	return true;
}

static bool
lock_rels_walker(Node *node, void *ctx)
{
	(void) ctx;
	if (node == NULL)
		return false;
	if (IsA(node, RangeTblEntry))
	{
		RangeTblEntry *rte = (RangeTblEntry *) node;

		if (rte->rtekind == RTE_RELATION && OidIsValid(rte->relid))
			LockRelationOid(rte->relid, AccessShareLock);
		return false;
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, lock_rels_walker, NULL, QTW_EXAMINE_RTES_BEFORE);
	return expression_tree_walker(node, lock_rels_walker, NULL);
}

static PlannedStmt *
ivm_plan_query(Query *q, const char *sql, ParamListInfo params)
{
#if PG_VERSION_NUM >= 190000
	return pg_plan_query(q, sql, 0, params, NULL);
#else
	return pg_plan_query(q, sql, 0, params);
#endif
}

/* =========================================================================
 * Bounded Value Bag (COUNT(DISTINCT), MIN, MAX)
 * =========================================================================
 */

static void
ivm_bag_destroy(IvmAggState *as, const IvmSqlAggMeta *am)
{
	if (as->bag != NULL)
	{
		HASH_SEQ_STATUS st;
		IvmBagEntry *be;

		hash_seq_init(&st, as->bag);
		while ((be = (IvmBagEntry *) hash_seq_search(&st)) != NULL)
		{
			if (be->key.data)
				pfree((char *) be->key.data);
			if (am->kind == IVM_SAGG_MIN || am->kind == IVM_SAGG_MAX)
				ivm_free_datum(be->val, am->arg_byval);
		}
		hash_destroy(as->bag);
		as->bag = NULL;
	}
}

/* Recompute cached MIN/MAX extremum from the in-memory bag (O(|distinct| <= 4096)). */
static void
ivm_bag_recompute_extremum(IvmAggState *as, IvmSqlAggMeta *am, MemoryContext vcxt)
{
	HASH_SEQ_STATUS st;
	IvmBagEntry *be;
	bool		found = false;
	Datum		best = (Datum) 0;
	int64		best_cnt = 0;
	bool		is_max = (am->kind == IVM_SAGG_MAX);

	if (as->has_ext)
	{
		ivm_free_datum(as->ext_val, am->arg_byval);
		as->has_ext = false;
		as->ext_val = (Datum) 0;
		as->ext_count = 0;
	}
	if (as->bag == NULL)
		return;
	hash_seq_init(&st, as->bag);
	while ((be = (IvmBagEntry *) hash_seq_search(&st)) != NULL)
	{
		if (be->count <= 0)
			continue;
		if (!found)
		{
			best = be->val;
			best_cnt = be->count;
			found = true;
		}
		else
		{
			int			cmp = ApplySortComparator(be->val, false, best, false, &am->ssup);

			if (is_max ? (cmp > 0) : (cmp < 0))
			{
				best = be->val;
				best_cnt = be->count;
			}
		}
	}
	if (found)
	{
		MemoryContext oldc = MemoryContextSwitchTo(vcxt);

		as->has_ext = true;
		as->ext_val = ivm_copy_datum(best, am->arg_byval, am->arg_len);
		as->ext_count = best_cnt;
		MemoryContextSwitchTo(oldc);
	}
}

/* Update one aggregate slot for a single non-null value with weight (+1 or -1). */
static bool
ivm_agg_update_val(IvmSqlView *v, IvmAggState *as, IvmSqlAggMeta *am, Datum val, int weight)
{
	as->nonnull_count += weight;

	switch (am->kind)
	{
		case IVM_SAGG_COUNT_STAR:
		case IVM_SAGG_COUNT:
			return true;

		case IVM_SAGG_SUM:
		case IVM_SAGG_AVG:
			if (am->num_store == IVM_SNUM_INT128)
			{
				int64		iv = 0;

				if (am->arg_type == INT2OID)
					iv = (int64) DatumGetInt16(val);
				else if (am->arg_type == INT4OID)
					iv = (int64) DatumGetInt32(val);
				else
					iv = DatumGetInt64(val);
				as->sum_i128 += (__int128) weight * (__int128) iv;
			}
			else if (am->num_store == IVM_SNUM_NUMERIC)
			{
				/* Compute in caller's temp context so detoasted/intermediate Numerics never leak into v->cxt. */
				Datum		nv = val;
				Datum		tmp_next;
				Datum		copied;
				MemoryContext oldc;

				if (weight < 0 && (numeric_is_nan(DatumGetNumeric(nv)) || numeric_is_inf(DatumGetNumeric(nv))))
					return false;
				if (!as->sum_num_set)
				{
					tmp_next = (weight > 0) ? nv : DirectFunctionCall1(numeric_uminus, nv);
					oldc = MemoryContextSwitchTo(v->cxt);
					copied = ivm_copy_datum(tmp_next, false, -1);
					MemoryContextSwitchTo(oldc);
					if (weight < 0 && DatumGetPointer(tmp_next) != DatumGetPointer(nv))
						pfree(DatumGetPointer(tmp_next));
					as->sum_num = copied;
					as->sum_num_set = true;
				}
				else
				{
					Datum		prev = as->sum_num;

					if (weight < 0 && (numeric_is_nan(DatumGetNumeric(prev)) || numeric_is_inf(DatumGetNumeric(prev))))
						return false;
					tmp_next = (weight > 0) ? DirectFunctionCall2(numeric_add, prev, nv) : DirectFunctionCall2(numeric_sub, prev, nv);
					oldc = MemoryContextSwitchTo(v->cxt);
					copied = datumCopy(tmp_next, false, -1);
					MemoryContextSwitchTo(oldc);
					as->sum_num = copied;
					pfree(DatumGetPointer(prev));
					pfree(DatumGetPointer(tmp_next));
				}
			}
			else if (am->num_store == IVM_SNUM_FLOAT)
			{
				double		fv = (am->arg_type == FLOAT4OID) ? (double) DatumGetFloat4(val) : DatumGetFloat8(val);

				/*
				 * Floating-point subtraction is non-invertible (catastrophic cancellation
				 * such as (1e16 + 1.0) - 1e16 == 0, NaN/Inf, -0.0, and overflow ordering).
				 * Force a clean overrun on delete so fresh SQL / re-hydration recomputes.
				 */
				if (weight < 0)
					return false;

				if (am->kind == IVM_SAGG_SUM && am->arg_type == FLOAT4OID)
				{
					float4		f4 = DatumGetFloat4(val);

					if (as->nonnull_count == 1)
						as->sum_f64 = (double) f4;
					else
					{
						float4		cur = (float4) as->sum_f64;
						float4		next = cur + f4;

						if (unlikely(isinf(next)) && !isinf(cur) && !isinf(f4))
							ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
											errmsg("value out of range: overflow")));
						as->sum_f64 = (double) next;
					}
				}
				else
				{
					if (as->nonnull_count == 1)
						as->sum_f64 = fv;
					else
					{
						double		next = as->sum_f64 + fv;

						if (unlikely(isinf(next)) && !isinf(as->sum_f64) && !isinf(fv))
							ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
											errmsg("value out of range: overflow")));
						as->sum_f64 = next;
					}
				}
			}
			return true;

		case IVM_SAGG_COUNT_DISTINCT:
		case IVM_SAGG_MIN:
		case IVM_SAGG_MAX:
			{
				bool		is_minmax = (am->kind == IVM_SAGG_MIN || am->kind == IVM_SAGG_MAX);
				bool		is_max = (am->kind == IVM_SAGG_MAX);

				/* Update fast extremum tracker first for MIN/MAX */
				if (is_minmax && as->bag_overflowed)
				{
					/*
					 * In 2-table join bilinear deltas, intermediate terms can produce negative
					 * weights that later cancel; once the exact bag overflows, force a clean
					 * re-hydration rather than risk a phantom extremum.
					 */
					if (v->mode == IVM_SQL_JOIN_AGG)
					{
						as->ext_dirty = true;
						return false;
					}
					if (weight > 0)
					{
						if (!as->has_ext)
						{
							MemoryContext oldc = MemoryContextSwitchTo(v->cxt);

							as->has_ext = true;
							as->ext_val = ivm_copy_datum(val, am->arg_byval, am->arg_len);
							as->ext_count = weight;
							MemoryContextSwitchTo(oldc);
						}
						else
						{
							int			cmp = ApplySortComparator(val, false, as->ext_val, false, &am->ssup);

							if (cmp == 0)
								as->ext_count += weight;
							else if (is_max ? (cmp > 0) : (cmp < 0))
							{
								MemoryContext oldc = MemoryContextSwitchTo(v->cxt);

								ivm_free_datum(as->ext_val, am->arg_byval);
								as->ext_val = ivm_copy_datum(val, am->arg_byval, am->arg_len);
								as->ext_count = weight;
								MemoryContextSwitchTo(oldc);
							}
						}
					}
					else if (as->has_ext)
					{
						int			cmp = ApplySortComparator(val, false, as->ext_val, false, &am->ssup);

						if (cmp == 0)
						{
							as->ext_count += weight;
							if (as->ext_count <= 0)
							{
								/* Extremum deleted after bag overflow -> signal overrun so proxy re-hydrates */
								as->ext_dirty = true;
								return false;
							}
						}
					}
					return true;
				}

				/* In-memory exact multiset bag */
				if (as->bag == NULL && !as->bag_overflowed)
				{
					HASHCTL		bctl;

					memset(&bctl, 0, sizeof(bctl));
					bctl.keysize = sizeof(IvmBinKey);
					bctl.entrysize = sizeof(IvmBagEntry);
					bctl.hash = ivm_binkey_hash;
					bctl.match = ivm_binkey_match;
					bctl.hcxt = v->cxt;
					as->bag = hash_create("kyber ivm bag", 16, &bctl,
										  HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
				}
				if (as->bag != NULL)
				{
					StringInfoData kbuf;
					IvmBinKey	lk;
					IvmBagEntry *be;
					bool		found;

					initStringInfo(&kbuf);
					ivm_append_key_datum(&kbuf, val, false, am->arg_type, &am->arg_outfn);
					lk.data = kbuf.data;
					lk.len = (uint32) kbuf.len;

					be = (IvmBagEntry *) hash_search(as->bag, &lk, HASH_ENTER, &found);
					if (!found)
					{
						if (as->distinct_count >= IVM_SQL_MAX_BAG_DISTINCT)
						{
							hash_search(as->bag, &lk, HASH_REMOVE, NULL);
							pfree(kbuf.data);
							if (!is_minmax)
							{
								/* COUNT(DISTINCT) exceeded distinct cap -> overrun */
								return false;
							}
							/* MIN/MAX: drop bag, keep exact extremum fast path! */
							ivm_bag_destroy(as, am);
							as->bag_overflowed = true;
							/* Re-apply this value via overflowed extremum path */
							as->nonnull_count -= weight;
							return ivm_agg_update_val(v, as, am, val, weight);
						}
						{
							MemoryContext oldc = MemoryContextSwitchTo(v->cxt);
							char	   *kcopy = palloc(lk.len + 1);

							memcpy(kcopy, lk.data, lk.len);
							kcopy[lk.len] = '\0';
							be->key.data = kcopy;
							be->key.len = lk.len;
							be->val = is_minmax ? ivm_copy_datum(val, am->arg_byval, am->arg_len) : (Datum) 0;
							be->count = 0;
							be->rep_mixed = false;
							MemoryContextSwitchTo(oldc);
						}
					}
					else if (is_minmax)
					{
						if (weight < 0 && be->rep_mixed)
						{
							pfree(kbuf.data);
							return false;
						}
						if (weight > 0)
						{
							if (be->count == 0)
							{
								MemoryContext oldc = MemoryContextSwitchTo(v->cxt);

								ivm_free_datum(be->val, am->arg_byval);
								be->val = ivm_copy_datum(val, am->arg_byval, am->arg_len);
								be->rep_mixed = false;
								MemoryContextSwitchTo(oldc);
							}
							else if (ivm_datum_rep_differs(val, be->val, am->arg_type))
								be->rep_mixed = true;
						}
					}
					{
						int64		prev_cnt = be->count;
						int64		new_cnt = prev_cnt + weight;

						be->count = new_cnt;
						if (prev_cnt <= 0 && new_cnt > 0)
							as->distinct_count++;
						else if (prev_cnt > 0 && new_cnt <= 0)
							as->distinct_count--;
						if (new_cnt == 0)
						{
							char	   *oldk = (char *) be->key.data;
							Datum		oldv = be->val;

							hash_search(as->bag, &lk, HASH_REMOVE, NULL);
							if (oldk)
								pfree(oldk);
							if (is_minmax)
								ivm_free_datum(oldv, am->arg_byval);
						}
						pfree(kbuf.data);

						/* Keep cached extremum in sync for MIN/MAX */
						if (is_minmax)
						{
							if (v->mode == IVM_SQL_JOIN_AGG || prev_cnt < 0 || new_cnt < 0 || as->ext_dirty)
							{
								/* Defer exact extremum recomputation until end-of-batch when all Z-set weights settle. */
								as->ext_dirty = true;
							}
							else if (weight > 0)
							{
								if (!as->has_ext)
								{
									MemoryContext oldc = MemoryContextSwitchTo(v->cxt);

									as->has_ext = true;
									as->ext_val = ivm_copy_datum(val, am->arg_byval, am->arg_len);
									as->ext_count = weight;
									MemoryContextSwitchTo(oldc);
								}
								else
								{
									int			cmp = ApplySortComparator(val, false, as->ext_val, false, &am->ssup);

									if (cmp == 0)
										as->ext_count += weight;
									else if (is_max ? (cmp > 0) : (cmp < 0))
									{
										MemoryContext oldc = MemoryContextSwitchTo(v->cxt);

										ivm_free_datum(as->ext_val, am->arg_byval);
										as->ext_val = ivm_copy_datum(val, am->arg_byval, am->arg_len);
										as->ext_count = weight;
										MemoryContextSwitchTo(oldc);
									}
								}
							}
							else if (as->has_ext)
							{
								int			cmp = ApplySortComparator(val, false, as->ext_val, false, &am->ssup);

								if (cmp == 0)
								{
									as->ext_count += weight;
									if (as->ext_count <= 0)
										ivm_bag_recompute_extremum(as, am, v->cxt);
								}
							}
						}
					}
				}
				return true;
			}
	}
	return true;
}

/* Produce the Postgres Datum + isnull for one aggregate slot (in CurrentMemoryContext). */
static Datum
ivm_agg_finalize(const IvmSqlGroup *g, const IvmAggState *as, const IvmSqlAggMeta *am, bool *isnull)
{
	switch (am->kind)
	{
		case IVM_SAGG_COUNT_STAR:
			*isnull = false;
			return Int64GetDatum(as ? as->nonnull_count : 0);

		case IVM_SAGG_COUNT:
			*isnull = false;
			return Int64GetDatum(as ? as->nonnull_count : 0);

		case IVM_SAGG_COUNT_DISTINCT:
			*isnull = false;
			return Int64GetDatum(as ? as->distinct_count : 0);

		case IVM_SAGG_SUM:
			if (as == NULL || as->nonnull_count <= 0)
			{
				*isnull = true;
				return (Datum) 0;
			}
			*isnull = false;
			if (am->agg_type == INT8OID && am->num_store == IVM_SNUM_INT128)
				return Int64GetDatum((int64) as->sum_i128);
			if (am->agg_type == NUMERICOID)
			{
				if (am->num_store == IVM_SNUM_INT128)
				{
					StringInfoData sbuf;
					Datum		res;

					initStringInfo(&sbuf);
					ivm_append_int128(&sbuf, as->sum_i128);
					res = DirectFunctionCall3(numeric_in, CStringGetDatum(sbuf.data), ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
					pfree(sbuf.data);
					return res;
				}
				return datumCopy(as->sum_num, false, -1);
			}
			if (am->agg_type == FLOAT4OID)
				return Float4GetDatum((float4) as->sum_f64);
			return Float8GetDatum(as->sum_f64);

		case IVM_SAGG_AVG:
			if (as == NULL || as->nonnull_count <= 0)
			{
				*isnull = true;
				return (Datum) 0;
			}
			*isnull = false;
			if (am->agg_type == NUMERICOID)
			{
				Datum		num_sum;
				Datum		num_cnt = DirectFunctionCall1(int8_numeric, Int64GetDatum(as->nonnull_count));

				if (am->num_store == IVM_SNUM_INT128)
				{
					StringInfoData sbuf;

					initStringInfo(&sbuf);
					ivm_append_int128(&sbuf, as->sum_i128);
					num_sum = DirectFunctionCall3(numeric_in, CStringGetDatum(sbuf.data), ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
					pfree(sbuf.data);
				}
				else
					num_sum = as->sum_num;
				return DirectFunctionCall2(numeric_div, num_sum, num_cnt);
			}
			return Float8GetDatum(as->sum_f64 / (double) as->nonnull_count);

		case IVM_SAGG_MIN:
		case IVM_SAGG_MAX:
			if (as == NULL || !as->has_ext)
			{
				*isnull = true;
				return (Datum) 0;
			}
			*isnull = false;
			return as->ext_val;
	}
	*isnull = true;
	return (Datum) 0;
}

/* =========================================================================
 * AST Classification & Mutators
 * =========================================================================
 */

typedef struct CollectAggsCtx
{
	List	   *aggs;			/* List of Aggref* */
	bool		unsupported;
	const char *reason;
} CollectAggsCtx;

static bool
has_aggref_walker(Node *node, void *ctx)
{
	(void) ctx;
	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
		return true;
	return expression_tree_walker(node, has_aggref_walker, NULL);
}

static bool
collect_aggs_walker(Node *node, CollectAggsCtx *ctx)
{
	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
	{
		Aggref	   *a = (Aggref *) node;
		ListCell   *lc;

		/* Reject nested aggregates, ORDER BY inside agg, variadic, or non-normal aggkind */
		if (a->agglevelsup != 0 || a->aggorder != NIL || a->aggvariadic || a->aggkind != AGGKIND_NORMAL)
		{
			ctx->unsupported = true;
			ctx->reason = "aggregate with ORDER BY, WITHIN GROUP, or variadic args";
			return true;
		}
		/* Check for nested Aggref inside args or filter */
		if (has_aggref_walker((Node *) a->args, NULL) || has_aggref_walker((Node *) a->aggfilter, NULL))
		{
			ctx->unsupported = true;
			ctx->reason = "nested aggregate";
			return true;
		}
		/* Deduplicate identical Aggrefs */
		foreach(lc, ctx->aggs)
			if (equal(lfirst(lc), a))
				return false;
		ctx->aggs = lappend(ctx->aggs, a);
		return false;
	}
	if (IsA(node, SubLink) || IsA(node, WindowFunc) || IsA(node, GroupingFunc))
	{
		ctx->unsupported = true;
		ctx->reason = "sublink, window function, or grouping()";
		return true;
	}
	return expression_tree_walker(node, collect_aggs_walker, ctx);
}

typedef struct RewriteOutCtx
{
	IvmSqlView *v;
	bool		failed;
} RewriteOutCtx;

/* Replaces Aggrefs and GROUP BY expressions with Vars pointing to synthetic out_in_slot. */
static Node *
rewrite_out_mutator(Node *node, RewriteOutCtx *ctx)
{
	int			i;

	if (node == NULL)
		return NULL;
	if (IsA(node, Aggref))
	{
		for (i = 0; i < ctx->v->naggs; i++)
		{
			if (equal(node, ctx->v->aggs[i].orig_aggref))
			{
				IvmSqlAggMeta *am = &ctx->v->aggs[i];

				return (Node *) makeVar(1, (AttrNumber) (ctx->v->ngroups + i + 1),
										am->agg_type, -1, am->agg_coll, 0);
			}
		}
		ctx->failed = true;
		return node;
	}
	for (i = 0; i < ctx->v->ngroups; i++)
	{
		if (equal(node, ctx->v->group_exprs[i]))
			return (Node *) makeVar(1, (AttrNumber) (i + 1),
									ctx->v->group_types[i],
									ctx->v->group_typmods[i],
									ctx->v->group_colls[i], 0);
	}
	if (IsA(node, Var))
	{
		/* Any remaining Var wasn't covered by GROUP BY or an Aggref -> unsupported */
		ctx->failed = true;
		return node;
	}
	return expression_tree_mutator(node, rewrite_out_mutator, ctx);
}

#if PG_VERSION_NUM >= 180000
/* In Postgres 18+, the parser adds an RTE_GROUP entry and rewrites grouped targetList Vars to reference rte->groupexprs. Expand those Vars back to base-table expressions. */
static Node *
flatten_group_vars_mutator(Node *node, List *rtable)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varlevelsup == 0 && v->varno >= 1 && v->varno <= list_length(rtable))
		{
			RangeTblEntry *rte = rt_fetch(v->varno, rtable);

			if (rte->rtekind == RTE_GROUP && v->varattno >= 1 && v->varattno <= list_length(rte->groupexprs))
				return flatten_group_vars_mutator((Node *) copyObject(list_nth(rte->groupexprs, v->varattno - 1)), rtable);
		}
		return (Node *) copyObject(v);
	}
	return expression_tree_mutator(node, flatten_group_vars_mutator, rtable);
}
#endif

/* Rewrites a Var's varno to 1 (used for single-table expressions whose RTE might be > 1 after view flattening). */
typedef struct RemapVarnoCtx
{
	int			from_varno;
	int			to_varno;
	bool		foreign_var;
} RemapVarnoCtx;

static Node *
remap_varno_mutator(Node *node, RemapVarnoCtx *ctx)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) copyObject(node);

		if (v->varlevelsup == 0 && v->varno == ctx->from_varno)
		{
			v->varno = ctx->to_varno;
			return (Node *) v;
		}
		ctx->foreign_var = true;
		return (Node *) v;
	}
	return expression_tree_mutator(node, remap_varno_mutator, ctx);
}

/* Flatten rte->securityQuals (a list of barrier-level sublists) into a flat list of planned Exprs. */
static List *
flatten_security_quals(List *secquals, RemapVarnoCtx *ctx)
{
	List	   *out = NIL;
	ListCell   *lc;

	foreach(lc, secquals)
	{
		Node	   *level = (Node *) lfirst(lc);

		if (IsA(level, List))
		{
			ListCell   *ilc;

			foreach(ilc, (List *) level)
			{
				Node	   *mapped = remap_varno_mutator((Node *) copyObject(lfirst(ilc)), ctx);

				if (ctx->foreign_var)
					return NIL;
				out = list_concat(out, make_ands_implicit((Expr *) expression_planner((Expr *) mapped)));
			}
		}
		else
		{
			Node	   *mapped = remap_varno_mutator((Node *) copyObject(level), ctx);

			if (ctx->foreign_var)
				return NIL;
			out = list_concat(out, make_ands_implicit((Expr *) expression_planner((Expr *) mapped)));
		}
	}
	return out;
}

/* Open a base or partitioned relation and collect all leaf partitions (verifying compatible layout). */
static bool
init_watched_rel(IvmWatchedRel *wr, Oid relid, bool inh, MemoryContext vcxt, const char **reason)
{
	Relation	rel = table_open(relid, AccessShareLock);
	List	   *parts = NIL;
	ListCell   *lc;
	MemoryContext oldc;
	int			idx = 0;

	if (rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT)
	{
		table_close(rel, AccessShareLock);
		*reason = "unlogged or temporary table";
		return false;
	}
	if (rel->rd_rel->relkind != RELKIND_RELATION && rel->rd_rel->relkind != RELKIND_PARTITIONED_TABLE)
	{
		table_close(rel, AccessShareLock);
		*reason = "not an ordinary or partitioned table";
		return false;
	}
	if (rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE && !inh)
	{
		table_close(rel, AccessShareLock);
		*reason = "ONLY on partitioned table";
		return false;
	}
	if (rel->rd_rel->relkind == RELKIND_RELATION && inh && rel->rd_rel->relhassubclass)
	{
		table_close(rel, AccessShareLock);
		*reason = "legacy table inheritance";
		return false;
	}

	oldc = MemoryContextSwitchTo(vcxt);
	wr->root_relid = relid;
	wr->tupdesc = CreateTupleDescCopyConstr(RelationGetDescr(rel));
	MemoryContextSwitchTo(oldc);

	if (rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE)
	{
		List	   *all = find_all_inheritors(relid, AccessShareLock, NULL);

		foreach(lc, all)
		{
			Oid			poid = lfirst_oid(lc);
			Relation	prel;

			if (poid == relid)
				continue;
			prel = table_open(poid, AccessShareLock);
			if (prel->rd_rel->relkind == RELKIND_RELATION)
			{
				if (prel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
					!tupdesc_layout_compatible(wr->tupdesc, RelationGetDescr(prel)))
				{
					table_close(prel, AccessShareLock);
					list_free(all);
					list_free(parts);
					table_close(rel, AccessShareLock);
					*reason = "partition shape differs from parent";
					return false;
				}
				parts = lappend_oid(parts, poid);
			}
			else if (prel->rd_rel->relkind != RELKIND_PARTITIONED_TABLE)
			{
				table_close(prel, AccessShareLock);
				list_free(all);
				list_free(parts);
				table_close(rel, AccessShareLock);
				*reason = "non-ordinary partition (e.g. foreign table)";
				return false;
			}
			table_close(prel, AccessShareLock);
		}
		list_free(all);
		if (parts == NIL)
		{
			table_close(rel, AccessShareLock);
			*reason = "partitioned table with no leaf partitions";
			return false;
		}
	}
	else
		parts = list_make1_oid(relid);

	table_close(rel, AccessShareLock);

	oldc = MemoryContextSwitchTo(vcxt);
	wr->nparts = list_length(parts);
	wr->relids = (Oid *) palloc(sizeof(Oid) * wr->nparts);
#if PG_VERSION_NUM >= 160000
	wr->relnumbers = (RelFileNumber *) palloc(sizeof(RelFileNumber) * wr->nparts);
#else
	wr->relnumbers = (Oid *) palloc(sizeof(Oid) * wr->nparts);
#endif
	MemoryContextSwitchTo(oldc);

	foreach(lc, parts)
	{
		Oid			poid = lfirst_oid(lc);
		Relation	prel = table_open(poid, AccessShareLock);

		wr->relids[idx] = poid;
#if PG_VERSION_NUM >= 160000
		wr->relnumbers[idx] = prel->rd_locator.relNumber;
#else
		wr->relnumbers[idx] = prel->rd_node.relNode;
#endif
		table_close(prel, AccessShareLock);
		idx++;
	}
	list_free(parts);
	return true;
}

static bool
watched_rel_matches(const IvmWatchedRel *wr, Oid relid,
#if PG_VERSION_NUM >= 160000
					RelFileNumber relnumber
#else
					Oid relnumber
#endif
)
{
	int			i;

	for (i = 0; i < wr->nparts; i++)
		if ((OidIsValid(relid) && wr->relids[i] == relid) ||
			(relnumber != 0 && wr->relnumbers[i] == relnumber))
			return true;
	return false;
}

/* Classify an Aggref into IvmSqlAggMeta. Returns false if unsupported. */
static bool
classify_aggref(Aggref *a, IvmSqlAggMeta *am, MemoryContext vcxt, const char **reason)
{
	char	   *fname = get_func_name(a->aggfnoid);
	Oid			fspace = get_func_namespace(a->aggfnoid);
	MemoryContext oldc;

	if (fname == NULL || fspace != PG_CATALOG_NAMESPACE)
	{
		*reason = "non-builtin aggregate function";
		return false;
	}
	memset(am, 0, sizeof(*am));
	am->agg_type = a->aggtype;
	am->agg_coll = a->aggcollid;
	am->orig_aggref = a;
	am->filter_expr = a->aggfilter;

	if (strcmp(fname, "count") == 0)
	{
		if (a->aggstar || a->args == NIL)
		{
			if (a->aggdistinct != NIL)
			{
				*reason = "count(distinct *)";
				return false;
			}
			am->kind = IVM_SAGG_COUNT_STAR;
			return true;
		}
		if (list_length(a->args) != 1)
		{
			*reason = "multi-arg count";
			return false;
		}
		am->arg_expr = linitial_node(TargetEntry, a->args)->expr;
		am->arg_type = exprType((Node *) am->arg_expr);
		am->arg_coll = exprCollation((Node *) am->arg_expr);
		get_typlenbyval(am->arg_type, &am->arg_len, &am->arg_byval);
		if (a->aggdistinct != NIL)
		{
			Oid			outfn;
			bool		varlena;

			am->kind = IVM_SAGG_COUNT_DISTINCT;
			getTypeOutputInfo(am->arg_type, &outfn, &varlena);
			oldc = MemoryContextSwitchTo(vcxt);
			fmgr_info_cxt(outfn, &am->arg_outfn, vcxt);
			MemoryContextSwitchTo(oldc);
		}
		else
			am->kind = IVM_SAGG_COUNT;
		return true;
	}

	if (a->aggdistinct != NIL)
	{
		*reason = "DISTINCT inside non-count aggregate";
		return false;
	}
	if (list_length(a->args) != 1)
	{
		*reason = "multi-arg aggregate";
		return false;
	}
	am->arg_expr = linitial_node(TargetEntry, a->args)->expr;
	am->arg_type = exprType((Node *) am->arg_expr);
	am->arg_coll = exprCollation((Node *) am->arg_expr);
	get_typlenbyval(am->arg_type, &am->arg_len, &am->arg_byval);

	if (strcmp(fname, "sum") == 0 || strcmp(fname, "avg") == 0)
	{
		am->kind = (strcmp(fname, "sum") == 0) ? IVM_SAGG_SUM : IVM_SAGG_AVG;
		switch (am->arg_type)
		{
			case INT2OID:
			case INT4OID:
			case INT8OID:
				am->num_store = IVM_SNUM_INT128;
				return true;
			case NUMERICOID:
				am->num_store = IVM_SNUM_NUMERIC;
				return true;
			case FLOAT4OID:
			case FLOAT8OID:
				am->num_store = IVM_SNUM_FLOAT;
				return true;
			default:
				*reason = "unsupported sum/avg input type";
				return false;
		}
	}

	if (strcmp(fname, "min") == 0 || strcmp(fname, "max") == 0)
	{
		Oid			ltop = InvalidOid;
		Oid			outfn;
		bool		varlena;

		get_sort_group_operators(am->arg_type, true, false, false, &ltop, NULL, NULL, NULL);
		if (!OidIsValid(ltop))
		{
			*reason = "non-sortable min/max type";
			return false;
		}
		am->kind = (strcmp(fname, "min") == 0) ? IVM_SAGG_MIN : IVM_SAGG_MAX;
		getTypeOutputInfo(am->arg_type, &outfn, &varlena);
		oldc = MemoryContextSwitchTo(vcxt);
		fmgr_info_cxt(outfn, &am->arg_outfn, vcxt);
		am->ssup.ssup_cxt = vcxt;
		am->ssup.ssup_collation = am->arg_coll;
		am->ssup.ssup_nulls_first = false;
		PrepareSortSupportFromOrderingOp(ltop, &am->ssup);
		am->has_ssup = true;
		MemoryContextSwitchTo(oldc);
		return true;
	}

	*reason = "unsupported aggregate function";
	return false;
}

/* Evaluates a constant/param LIMIT or OFFSET expression into int64. */
static bool
eval_limit_expr(Expr *expr, ParamListInfo params, int64 *out)
{
	Expr	   *planned = (Expr *) expression_planner((Expr *) copyObject(expr));
	ExprState  *es;
	ExprContext *ec;
	bool		isnull;
	Datum		d;

	if (contain_var_clause((Node *) planned) || contain_volatile_functions((Node *) planned))
		return false;
	ec = CreateStandaloneExprContext();
	ec->ecxt_param_list_info = params;
	es = ExecInitExpr(planned, NULL);
	d = ExecEvalExpr(es, ec, &isnull);
	FreeExprContext(ec, true);
	if (isnull)
	{
		*out = -1;				/* LIMIT NULL means no limit in Postgres */
		return true;
	}
	*out = DatumGetInt64(d);
	if (*out < 0)
		return false;
	return true;
}

/* =========================================================================
 * Z-Set Row / Group Application
 * =========================================================================
 */

static void
ivm_sql_free_group_contents(IvmSqlView *v, IvmSqlGroup *g)
{
	int			i;

	if (g->key.data)
		pfree((char *) g->key.data);
	for (i = 0; i < v->ngroups; i++)
		if (!g->group_nulls[i])
			ivm_free_datum(g->group_vals[i], v->group_byvals[i]);
	if (g->group_vals)
		pfree(g->group_vals);
	if (g->group_nulls)
		pfree(g->group_nulls);
	for (i = 0; i < v->naggs; i++)
	{
		IvmAggState *as = &g->aggs[i];
		IvmSqlAggMeta *am = &v->aggs[i];

		if (as->sum_num_set && DatumGetPointer(as->sum_num) != NULL)
			pfree(DatumGetPointer(as->sum_num));
		ivm_bag_destroy(as, am);
		if (as->has_ext)
			ivm_free_datum(as->ext_val, am->arg_byval);
	}
	if (g->aggs)
		pfree(g->aggs);
}

/* Apply one evaluated group + agg values tuple with Z-set weight (+1 or -1). */
static bool
ivm_sql_apply_agg_values(IvmSqlView *v,
						 Datum *gvals, bool *gnulls,
						 Datum *avals, bool *anulls, bool *apass,
						 int weight)
{
	StringInfoData kbuf;
	IvmBinKey	lk;
	IvmSqlGroup *g;
	bool		found;
	int			i;
	bool		ok = true;

	initStringInfo(&kbuf);
	for (i = 0; i < v->ngroups; i++)
		ivm_append_key_datum(&kbuf, gvals[i], gnulls[i], v->group_types[i], &v->group_outfns[i]);
	lk.data = kbuf.data;
	lk.len = (uint32) kbuf.len;

	g = (IvmSqlGroup *) hash_search(v->groups, &lk, HASH_ENTER, &found);
	if (!found)
	{
		if (v->live_entries >= IVM_SQL_MAX_GROUPS)
		{
			hash_search(v->groups, &lk, HASH_REMOVE, NULL);
			pfree(kbuf.data);
			return false;
		}
		{
			MemoryContext oldc = MemoryContextSwitchTo(v->cxt);
			char	   *kcopy = palloc(lk.len + 1);

			memcpy(kcopy, lk.data, lk.len);
			kcopy[lk.len] = '\0';
			g->key.data = kcopy;
			g->key.len = lk.len;
			g->count = 0;
			g->rep_mixed = false;
			g->group_vals = v->ngroups > 0 ? palloc0(sizeof(Datum) * v->ngroups) : NULL;
			g->group_nulls = v->ngroups > 0 ? palloc0(sizeof(bool) * v->ngroups) : NULL;
			for (i = 0; i < v->ngroups; i++)
			{
				g->group_nulls[i] = gnulls[i];
				g->group_vals[i] = gnulls[i] ? (Datum) 0 : ivm_copy_datum(gvals[i], v->group_byvals[i], v->group_lens[i]);
			}
			g->aggs = v->naggs > 0 ? palloc0(sizeof(IvmAggState) * v->naggs) : NULL;
			MemoryContextSwitchTo(oldc);
			v->live_entries++;
		}
	}
	else if (v->ngroups > 0)
	{
		if (weight < 0 && g->rep_mixed)
		{
			/* Deleting from a group with mixed numeric scale or +/-0.0: overrun so re-hydration picks a live representative. */
			pfree(kbuf.data);
			return false;
		}
		if (weight > 0)
		{
			if (g->count == 0)
			{
				MemoryContext oldc = MemoryContextSwitchTo(v->cxt);

				for (i = 0; i < v->ngroups; i++)
				{
					if (!g->group_nulls[i])
						ivm_free_datum(g->group_vals[i], v->group_byvals[i]);
					g->group_nulls[i] = gnulls[i];
					g->group_vals[i] = gnulls[i] ? (Datum) 0 : ivm_copy_datum(gvals[i], v->group_byvals[i], v->group_lens[i]);
				}
				g->rep_mixed = false;
				MemoryContextSwitchTo(oldc);
			}
			else if (!g->rep_mixed)
			{
				for (i = 0; i < v->ngroups; i++)
				{
					if (!gnulls[i] && !g->group_nulls[i] &&
						ivm_datum_rep_differs(gvals[i], g->group_vals[i], v->group_types[i]))
					{
						g->rep_mixed = true;
						break;
					}
				}
			}
		}
	}

	g->count += weight;
	for (i = 0; i < v->naggs; i++)
	{
		IvmSqlAggMeta *am = &v->aggs[i];

		if (!apass[i])
			continue;
		if (am->kind == IVM_SAGG_COUNT_STAR)
		{
			g->aggs[i].nonnull_count += weight;
			continue;
		}
		if (!anulls[i])
		{
			if (!ivm_agg_update_val(v, &g->aggs[i], am, avals[i], weight))
				ok = false;
		}
	}

	/*
	 * Do NOT remove g when g->count == 0 mid-batch! In a bilinear join delta
	 * (dA JOIN B) + (A JOIN dB) - (dA JOIN dB), Term 1 can apply -(old) and +(new)
	 * to a group that Term 2 is about to create, temporarily hitting count == 0
	 * while carrying non-zero sum/bag accumulators. ivm_sql_finalize_batch() GCs
	 * zero-count groups once all terms of the batch have settled.
	 */
	pfree(kbuf.data);
	v->deltas_applied++;
	return ok;
}

/*
 * Finalize a completed delta batch: garbage-collect groups/rows whose settled
 * multiplicity is <= 0 and refresh any dirty MIN/MAX extrema from their bags.
 */
static bool
ivm_sql_finalize_batch(IvmSqlView *v)
{
	if (v->groups != NULL)
	{
		HASH_SEQ_STATUS st;
		IvmSqlGroup *g;
		IvmBinKey  *dead_keys = NULL;
		int			ndead = 0,
					dcap = 0;
		int			i;

		hash_seq_init(&st, v->groups);
		while ((g = (IvmSqlGroup *) hash_seq_search(&st)) != NULL)
		{
			if (g->count <= 0)
			{
				if (ndead >= dcap)
				{
					dcap = dcap ? dcap * 2 : 16;
					dead_keys = dead_keys ? repalloc(dead_keys, sizeof(IvmBinKey) * dcap)
						: palloc(sizeof(IvmBinKey) * dcap);
				}
				dead_keys[ndead++] = g->key;
			}
			else
			{
				for (i = 0; i < v->naggs; i++)
				{
					IvmAggState *as = &g->aggs[i];
					IvmSqlAggMeta *am = &v->aggs[i];

					if ((am->kind == IVM_SAGG_MIN || am->kind == IVM_SAGG_MAX) && as->ext_dirty)
					{
						if (as->bag_overflowed)
						{
							hash_seq_term(&st);
							if (dead_keys)
								pfree(dead_keys);
							return false;
						}
						ivm_bag_recompute_extremum(as, am, v->cxt);
						as->ext_dirty = false;
					}
				}
			}
		}

		for (i = 0; i < ndead; i++)
		{
			IvmSqlGroup *dg = (IvmSqlGroup *) hash_search(v->groups, &dead_keys[i], HASH_FIND, NULL);

			if (dg != NULL)
			{
				IvmSqlGroup copy = *dg;

				hash_search(v->groups, &dead_keys[i], HASH_REMOVE, NULL);
				ivm_sql_free_group_contents(v, &copy);
				v->live_entries--;
			}
		}
		if (dead_keys)
			pfree(dead_keys);
	}

	if (v->list_rows != NULL)
	{
		HASH_SEQ_STATUS st;
		IvmSqlListRow *lr;
		IvmBinKey  *dead_keys = NULL;
		int			ndead = 0,
					dcap = 0;
		int			i;

		hash_seq_init(&st, v->list_rows);
		while ((lr = (IvmSqlListRow *) hash_seq_search(&st)) != NULL)
		{
			if (lr->count <= 0)
			{
				if (ndead >= dcap)
				{
					dcap = dcap ? dcap * 2 : 16;
					dead_keys = dead_keys ? repalloc(dead_keys, sizeof(IvmBinKey) * dcap)
						: palloc(sizeof(IvmBinKey) * dcap);
				}
				dead_keys[ndead++] = lr->key;
			}
		}
		for (i = 0; i < ndead; i++)
		{
			IvmSqlListRow *dlr = (IvmSqlListRow *) hash_search(v->list_rows, &dead_keys[i], HASH_FIND, NULL);

			if (dlr != NULL)
			{
				char	   *oldk = (char *) dlr->key.data;
				Datum	   *oldv = dlr->vals;
				bool	   *oldn = dlr->nulls;
				int			j;

				hash_search(v->list_rows, &dead_keys[i], HASH_REMOVE, NULL);
				if (oldk)
					pfree(oldk);
				for (j = 0; j < v->ncols; j++)
					if (!oldn[j])
						ivm_free_datum(oldv[j], v->col_byvals[j]);
				for (j = 0; j < v->nsort; j++)
					if (!oldn[v->ncols + j])
						ivm_free_datum(oldv[v->ncols + j], v->sort_byvals[j]);
				pfree(oldv);
				pfree(oldn);
				v->live_entries--;
			}
		}
		if (dead_keys)
			pfree(dead_keys);
	}
	return true;
}

/* Apply one base HeapTuple on SINGLE_AGG view. Returns false on overrun/cap exceeded. */
static bool
ivm_sql_apply_single_tuple(IvmSqlView *v, HeapTuple tup, int weight, bool *matched_out)
{
	Datum	   *gvals = NULL;
	bool	   *gnulls = NULL;
	Datum	   *avals = NULL;
	bool	   *anulls = NULL;
	bool	   *apass = NULL;
	int			i;
	bool		ok;

	if (matched_out)
		*matched_out = false;
	if (tup == NULL)
		return true;

	ExecStoreHeapTuple(tup, v->scan_slot, false);
	ResetExprContext(v->scan_econtext);
	v->scan_econtext->ecxt_scantuple = v->scan_slot;
	v->scan_econtext->ecxt_param_list_info = v->params;

	if (v->where_state != NULL && !ExecQual(v->where_state, v->scan_econtext))
		return true;

	if (matched_out)
		*matched_out = true;

	if (v->ngroups > 0)
	{
		gvals = (Datum *) palloc(sizeof(Datum) * v->ngroups);
		gnulls = (bool *) palloc(sizeof(bool) * v->ngroups);
		for (i = 0; i < v->ngroups; i++)
			gvals[i] = ExecEvalExprSwitchContext(v->group_states[i], v->scan_econtext, &gnulls[i]);
	}
	if (v->naggs > 0)
	{
		avals = (Datum *) palloc0(sizeof(Datum) * v->naggs);
		anulls = (bool *) palloc0(sizeof(bool) * v->naggs);
		apass = (bool *) palloc(sizeof(bool) * v->naggs);
		for (i = 0; i < v->naggs; i++)
		{
			IvmSqlAggMeta *am = &v->aggs[i];

			apass[i] = (am->filter_state == NULL) ? true : ExecQual(am->filter_state, v->scan_econtext);
			if (apass[i] && am->arg_state != NULL)
				avals[i] = ExecEvalExprSwitchContext(am->arg_state, v->scan_econtext, &anulls[i]);
			else
				anulls[i] = true;
		}
	}

	ok = ivm_sql_apply_agg_values(v, gvals, gnulls, avals, anulls, apass, weight);
	if (gvals)
		pfree(gvals);
	if (gnulls)
		pfree(gnulls);
	if (avals)
		pfree(avals);
	if (anulls)
		pfree(anulls);
	if (apass)
		pfree(apass);
	return ok;
}

/* Apply one joined TupleTableSlot (from hydration or ENR bilinear join) with Z-set weight. */
static bool
ivm_sql_apply_joined_slot(IvmSqlView *v, TupleTableSlot *slot, int col_offset, int weight)
{
	int			i;

	slot_getallattrs(slot);

	if (v->mode == IVM_SQL_JOIN_AGG)
	{
		Datum	   *gvals = v->ngroups > 0 ? palloc(sizeof(Datum) * v->ngroups) : NULL;
		bool	   *gnulls = v->ngroups > 0 ? palloc(sizeof(bool) * v->ngroups) : NULL;
		Datum	   *avals = v->naggs > 0 ? palloc0(sizeof(Datum) * v->naggs) : NULL;
		bool	   *anulls = v->naggs > 0 ? palloc0(sizeof(bool) * v->naggs) : NULL;
		bool	   *apass = v->naggs > 0 ? palloc(sizeof(bool) * v->naggs) : NULL;
		bool		ok;

		for (i = 0; i < v->ngroups; i++)
			gvals[i] = slot_getattr(slot, col_offset + i + 1, &gnulls[i]);
		for (i = 0; i < v->naggs; i++)
		{
			IvmSqlAggMeta *am = &v->aggs[i];

			if (am->join_filter_col > 0)
			{
				bool		fnull;
				Datum		fd = slot_getattr(slot, col_offset + am->join_filter_col, &fnull);

				apass[i] = (!fnull && DatumGetBool(fd));
			}
			else
				apass[i] = true;
			if (apass[i] && am->join_arg_col > 0)
				avals[i] = slot_getattr(slot, col_offset + am->join_arg_col, &anulls[i]);
			else
				anulls[i] = true;
		}
		ok = ivm_sql_apply_agg_values(v, gvals, gnulls, avals, anulls, apass, weight);
		if (gvals)
			pfree(gvals);
		if (gnulls)
			pfree(gnulls);
		if (avals)
			pfree(avals);
		if (anulls)
			pfree(anulls);
		if (apass)
			pfree(apass);
		return ok;
	}
	else
	{
		/* IVM_SQL_JOIN_LIST: maintain exact multiset of [visible cols..., sort cols...] */
		int			total = v->ncols + v->nsort;
		Datum	   *vals = palloc(sizeof(Datum) * Max(total, 1));
		bool	   *nulls = palloc(sizeof(bool) * Max(total, 1));
		StringInfoData kbuf;
		IvmBinKey	lk;
		IvmSqlListRow *lr;
		bool		found;

		initStringInfo(&kbuf);
		for (i = 0; i < v->ncols; i++)
		{
			vals[i] = slot_getattr(slot, col_offset + i + 1, &nulls[i]);
			ivm_append_key_datum(&kbuf, vals[i], nulls[i], v->col_orig_types[i], &v->col_outfns[i]);
		}
		for (i = 0; i < v->nsort; i++)
		{
			vals[v->ncols + i] = slot_getattr(slot, col_offset + v->ncols + i + 1, &nulls[v->ncols + i]);
			ivm_append_key_datum(&kbuf, vals[v->ncols + i], nulls[v->ncols + i], v->sort_types[i], &v->sort_outfns[i]);
		}
		lk.data = kbuf.data;
		lk.len = (uint32) kbuf.len;

		lr = (IvmSqlListRow *) hash_search(v->list_rows, &lk, HASH_ENTER, &found);
		if (!found)
		{
			if (v->live_entries >= IVM_SQL_MAX_ROWS)
			{
				hash_search(v->list_rows, &lk, HASH_REMOVE, NULL);
				pfree(kbuf.data);
				pfree(vals);
				pfree(nulls);
				return false;
			}
			{
				MemoryContext oldc = MemoryContextSwitchTo(v->cxt);
				char	   *kcopy = palloc(lk.len + 1);

				memcpy(kcopy, lk.data, lk.len);
				kcopy[lk.len] = '\0';
				lr->key.data = kcopy;
				lr->key.len = lk.len;
				lr->count = 0;
				lr->vals = palloc0(sizeof(Datum) * Max(total, 1));
				lr->nulls = palloc0(sizeof(bool) * Max(total, 1));
				for (i = 0; i < v->ncols; i++)
				{
					lr->nulls[i] = nulls[i];
					lr->vals[i] = nulls[i] ? (Datum) 0 : ivm_copy_datum(vals[i], v->col_byvals[i], v->col_lens[i]);
				}
				for (i = 0; i < v->nsort; i++)
				{
					lr->nulls[v->ncols + i] = nulls[v->ncols + i];
					lr->vals[v->ncols + i] = nulls[v->ncols + i] ? (Datum) 0 :
						ivm_copy_datum(vals[v->ncols + i], v->sort_byvals[i], v->sort_lens[i]);
				}
				MemoryContextSwitchTo(oldc);
				v->live_entries++;
			}
		}
		lr->count += weight;
		if (lr->count == 0)
		{
			char	   *oldk = (char *) lr->key.data;
			Datum	   *oldv = lr->vals;
			bool	   *oldn = lr->nulls;

			hash_search(v->list_rows, &lk, HASH_REMOVE, NULL);
			if (oldk)
				pfree(oldk);
			for (i = 0; i < v->ncols; i++)
				if (!oldn[i])
					ivm_free_datum(oldv[i], v->col_byvals[i]);
			for (i = 0; i < v->nsort; i++)
				if (!oldn[v->ncols + i])
					ivm_free_datum(oldv[v->ncols + i], v->sort_byvals[i]);
			pfree(oldv);
			pfree(oldn);
			v->live_entries--;
		}
		pfree(kbuf.data);
		pfree(vals);
		pfree(nulls);
		v->deltas_applied++;
		return true;
	}
}

/* =========================================================================
 * Join Hydration & ENR Bilinear Delta Execution
 * =========================================================================
 */

typedef struct JoinDest
{
	DestReceiver pub;
	IvmSqlView *v;
	int			nweights;		/* 0 for hydration (+1), 1 for dA/dB, 2 for -(dA*dB) */
	bool		negate_product;
	bool		failed;
	int			rows_seen;
} JoinDest;

static void
join_dest_noop(DestReceiver *self)
{
	(void) self;
}

static void
join_dest_startup(DestReceiver *self, int operation, TupleDesc typeinfo)
{
	(void) self;
	(void) operation;
	(void) typeinfo;
}

static bool
join_dest_receive(TupleTableSlot *slot, DestReceiver *self)
{
	JoinDest   *d = (JoinDest *) self;
	int			weight = 1;

	if (d->nweights == 1)
	{
		bool		wnull;
		Datum		wd = slot_getattr(slot, 1, &wnull);

		weight = wnull ? 0 : DatumGetInt32(wd);
	}
	else if (d->nweights == 2)
	{
		bool		n1,
					n2;
		int32		w1 = DatumGetInt32(slot_getattr(slot, 1, &n1));
		int32		w2 = DatumGetInt32(slot_getattr(slot, 2, &n2));

		weight = (n1 || n2) ? 0 : (d->negate_product ? -(w1 * w2) : (w1 * w2));
	}
	if (weight == 0)
		return true;
	if (!ivm_sql_apply_joined_slot(d->v, slot, d->nweights, weight))
	{
		d->failed = true;
		return false;
	}
	d->rows_seen++;
	return true;
}

/* Build an ENR Tuplestore holding (col1..colN, _kyber_w int4) matching base table's attnums. */
typedef struct DeltaTup
{
	HeapTuple	tup;
	int32		weight;
} DeltaTup;

static EphemeralNamedRelation
build_delta_enr(const char *enrname, const IvmWatchedRel *wr, DeltaTup *tups, int ntups,
				ParamListInfo params, TupleDesc *enr_desc_out)
{
	TupleDesc	base = wr->tupdesc;
	int			natts = base->natts;
	TupleDesc	td = CreateTemplateTupleDesc(natts + 1);
	Tuplestorestate *ts;
	EphemeralNamedRelation enr;
	Datum	   *vals = palloc(sizeof(Datum) * (natts + 1));
	bool	   *nulls = palloc(sizeof(bool) * (natts + 1));
	TupleTableSlot *rls_slot = NULL;
	ExprContext *rls_ec = NULL;
	int			i;
	int			kept = 0;

	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(base, i);

		if (a->attisdropped)
		{
			TupleDescInitEntry(td, (AttrNumber) (i + 1), "", INT4OID, -1, 0);
			TupleDescAttr(td, i)->attisdropped = true;
		}
		else
			TupleDescInitEntry(td, (AttrNumber) (i + 1), NameStr(a->attname),
							   a->atttypid, a->atttypmod, a->attndims);
		TupleDescAttr(td, i)->attcollation = a->attcollation;
	}
	TupleDescInitEntry(td, (AttrNumber) (natts + 1), "_kyber_w", INT4OID, -1, 0);
#if PG_VERSION_NUM >= 190000
	TupleDescFinalize(td);
#endif
	BlessTupleDesc(td);

	if (wr->rls_state != NULL)
	{
		rls_slot = MakeSingleTupleTableSlot(base, &TTSOpsHeapTuple);
		rls_ec = CreateStandaloneExprContext();
		rls_ec->ecxt_param_list_info = params;
	}

	ts = tuplestore_begin_heap(false, false, work_mem);
	for (i = 0; i < ntups; i++)
	{
		int			c;

		if (rls_slot != NULL)
		{
			ExecStoreHeapTuple(tups[i].tup, rls_slot, false);
			ResetExprContext(rls_ec);
			rls_ec->ecxt_scantuple = rls_slot;
			if (!ExecQual(wr->rls_state, rls_ec))
				continue;
		}
		heap_deform_tuple(tups[i].tup, base, vals, nulls);
		for (c = 0; c < natts; c++)
			if (TupleDescAttr(base, c)->attisdropped)
			{
				vals[c] = (Datum) 0;
				nulls[c] = true;
			}
		vals[natts] = Int32GetDatum(tups[i].weight);
		nulls[natts] = false;
		tuplestore_putvalues(ts, td, vals, nulls);
		kept++;
	}

	if (rls_slot != NULL)
	{
		ExecDropSingleTupleTableSlot(rls_slot);
		FreeExprContext(rls_ec, true);
	}
	pfree(vals);
	pfree(nulls);

	enr = (EphemeralNamedRelation) palloc0(sizeof(EphemeralNamedRelationData));
	enr->md.name = pstrdup(enrname);
	enr->md.reliddesc = InvalidOid;
	enr->md.tupdesc = td;
	enr->md.enrtype = ENR_NAMED_TUPLESTORE;
	enr->md.enrtuples = (double) Max(kept, 1);
	enr->reldata = ts;
	if (enr_desc_out)
		*enr_desc_out = td;
	return enr;
}

/* Convert an RTE_RELATION in a copied Query to an RTE_NAMEDTUPLESTORE pointing to `enr`. */
static void
swap_rte_to_enr(RangeTblEntry *rte, const char *enrname, TupleDesc enr_td, double nrows)
{
	int			i;
	List	   *colnames = NIL;
	List	   *coltypes = NIL;
	List	   *coltypmods = NIL;
	List	   *colcolls = NIL;

	for (i = 0; i < enr_td->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(enr_td, i);

		if (a->attisdropped)
		{
			colnames = lappend(colnames, makeString(pstrdup("")));
			coltypes = lappend_oid(coltypes, InvalidOid);
			coltypmods = lappend_int(coltypmods, -1);
			colcolls = lappend_oid(colcolls, InvalidOid);
		}
		else
		{
			colnames = lappend(colnames, makeString(pstrdup(NameStr(a->attname))));
			coltypes = lappend_oid(coltypes, a->atttypid);
			coltypmods = lappend_int(coltypmods, a->atttypmod);
			colcolls = lappend_oid(colcolls, a->attcollation);
		}
	}

	rte->rtekind = RTE_NAMEDTUPLESTORE;
	rte->relid = InvalidOid;
	rte->relkind = 0;
	rte->rellockmode = 0;
	rte->inh = false;
	rte->securityQuals = NIL;	/* already evaluated when building ENR */
#if PG_VERSION_NUM >= 160000
	rte->perminfoindex = 0;
#endif
	rte->enrname = pstrdup(enrname);
	rte->enrtuples = nrows;
	rte->coltypes = coltypes;
	rte->coltypmods = coltypmods;
	rte->colcollations = colcolls;
	rte->eref = makeAlias(rte->eref ? pstrdup(rte->eref->aliasname) : pstrdup(enrname), colnames);
}

static bool
run_join_query(IvmSqlView *v, Query *q, QueryEnvironment *qenv, Snapshot snap,
			   int nweights, bool negate_product, int *rows_out)
{
	PlannedStmt *stmt;
	JoinDest	dest;
	QueryDesc  *qd;

	(void) query_tree_walker(q, lock_rels_walker, NULL, QTW_EXAMINE_RTES_BEFORE);
	stmt = ivm_plan_query(q, v->sql, v->params);
	memset(&dest, 0, sizeof(dest));
	dest.pub.receiveSlot = join_dest_receive;
	dest.pub.rStartup = join_dest_startup;
	dest.pub.rShutdown = join_dest_noop;
	dest.pub.rDestroy = join_dest_noop;
	dest.pub.mydest = DestTuplestore;
	dest.v = v;
	dest.nweights = nweights;
	dest.negate_product = negate_product;

	qd = CreateQueryDesc(stmt, v->sql, snap, InvalidSnapshot, &dest.pub, v->params, qenv, 0);
	ExecutorStart(qd, 0);
	ExecutorRun(qd, ForwardScanDirection, 0
#if PG_VERSION_NUM < 180000
				,false
#endif
		);
	ExecutorFinish(qd);
	ExecutorEnd(qd);
	FreeQueryDesc(qd);
	if (rows_out)
		*rows_out += dest.rows_seen;
	return !dest.failed;
}

/* Execute bilinear ENR delta join: (dA JOIN B) + (A JOIN dB) - (dA JOIN dB) at `snap`. */
static bool
ivm_sql_apply_join_deltas(IvmSqlView *v, DeltaTup *da, int nda, DeltaTup *db, int ndb,
						  Snapshot snap, int *rows_applied)
{
	QueryEnvironment *qenv;
	EphemeralNamedRelation enrA = NULL;
	EphemeralNamedRelation enrB = NULL;
	TupleDesc	tdA = NULL;
	TupleDesc	tdB = NULL;
	bool		ok = true;

	if (nda == 0 && ndb == 0)
		return true;

	qenv = create_queryEnv();
	if (nda > 0)
	{
		enrA = build_delta_enr("_kyber_da", &v->rels[0], da, nda, v->params, &tdA);
		register_ENR(qenv, enrA);
	}
	if (ndb > 0)
	{
		enrB = build_delta_enr("_kyber_db", &v->rels[1], db, ndb, v->params, &tdB);
		register_ENR(qenv, enrB);
	}

	/* Term 1: dA JOIN B_snap */
	if (ok && nda > 0)
	{
		Query	   *q1 = copyObject(v->join_base_query);
		RangeTblEntry *rA = rt_fetch(v->rtA, q1->rtable);
		ListCell   *lc;
		TargetEntry *wtle;

		swap_rte_to_enr(rA, "_kyber_da", tdA, enrA->md.enrtuples);
		foreach(lc, q1->targetList)
			lfirst_node(TargetEntry, lc)->resno++;
		wtle = makeTargetEntry((Expr *) makeVar(v->rtA, (AttrNumber) tdA->natts, INT4OID, -1, InvalidOid, 0),
							   1, "_kyber_w", false);
		q1->targetList = lcons(wtle, q1->targetList);
		ok = run_join_query(v, q1, qenv, snap, 1, false, rows_applied);
	}

	/* Term 2: A_snap JOIN dB */
	if (ok && ndb > 0)
	{
		Query	   *q2 = copyObject(v->join_base_query);
		RangeTblEntry *rB = rt_fetch(v->rtB, q2->rtable);
		ListCell   *lc;
		TargetEntry *wtle;

		swap_rte_to_enr(rB, "_kyber_db", tdB, enrB->md.enrtuples);
		foreach(lc, q2->targetList)
			lfirst_node(TargetEntry, lc)->resno++;
		wtle = makeTargetEntry((Expr *) makeVar(v->rtB, (AttrNumber) tdB->natts, INT4OID, -1, InvalidOid, 0),
							   1, "_kyber_w", false);
		q2->targetList = lcons(wtle, q2->targetList);
		ok = run_join_query(v, q2, qenv, snap, 1, false, rows_applied);
	}

	/* Term 3: -(dA JOIN dB) */
	if (ok && nda > 0 && ndb > 0)
	{
		Query	   *q3 = copyObject(v->join_base_query);
		RangeTblEntry *rA = rt_fetch(v->rtA, q3->rtable);
		RangeTblEntry *rB = rt_fetch(v->rtB, q3->rtable);
		ListCell   *lc;
		TargetEntry *w1,
				   *w2;

		swap_rte_to_enr(rA, "_kyber_da", tdA, enrA->md.enrtuples);
		swap_rte_to_enr(rB, "_kyber_db", tdB, enrB->md.enrtuples);
		foreach(lc, q3->targetList)
			lfirst_node(TargetEntry, lc)->resno += 2;
		w2 = makeTargetEntry((Expr *) makeVar(v->rtB, (AttrNumber) tdB->natts, INT4OID, -1, InvalidOid, 0),
							 2, "_kyber_wb", false);
		w1 = makeTargetEntry((Expr *) makeVar(v->rtA, (AttrNumber) tdA->natts, INT4OID, -1, InvalidOid, 0),
							 1, "_kyber_wa", false);
		q3->targetList = lcons(w1, lcons(w2, q3->targetList));
		ok = run_join_query(v, q3, qenv, snap, 2, true, rows_applied);
	}

	if (enrA)
		tuplestore_end((Tuplestorestate *) enrA->reldata);
	if (enrB)
		tuplestore_end((Tuplestorestate *) enrB->reldata);
	if (ok && !ivm_sql_finalize_batch(v))
		ok = false;
	return ok;
}

/* =========================================================================
 * Materialization: HAVING + Projection + Postgres SortSupport + LIMIT/OFFSET
 * =========================================================================
 */

typedef struct MatRow
{
	char	   *json;			/* pre-formatted JSON array "[...]" */
	int64		rep_count;		/* Z-set multiplicity (1 for AGG, lr->count for JOIN_LIST) */
	Datum	   *sort_vals;		/* [nsort] */
	bool	   *sort_nulls;		/* [nsort] */
} MatRow;

typedef struct MatSortCtx
{
	int			nsort;
	SortSupportData *ss;
} MatSortCtx;

static int
mat_row_cmp(const void *a, const void *b, void *arg)
{
	const MatRow *ra = (const MatRow *) a;
	const MatRow *rb = (const MatRow *) b;
	MatSortCtx *ctx = (MatSortCtx *) arg;
	int			i;

	for (i = 0; i < ctx->nsort; i++)
	{
		int			cmp = ApplySortComparator(ra->sort_vals[i], ra->sort_nulls[i],
											  rb->sort_vals[i], rb->sort_nulls[i],
											  &ctx->ss[i]);

		if (cmp != 0)
			return cmp;
	}
	return strcmp(ra->json, rb->json);
}

static void
format_row_json(StringInfo rbuf, IvmSqlView *v, Datum *vals, bool *nulls)
{
	int			c;

	resetStringInfo(rbuf);
	appendStringInfoChar(rbuf, '[');
	for (c = 0; c < v->ncols; c++)
	{
		if (c > 0)
			appendStringInfoChar(rbuf, ',');
		if (nulls[c])
			appendStringInfoString(rbuf, "null");
		else
		{
			char	   *s = OutputFunctionCall(&v->col_outfns[c], vals[c]);

			escape_json(rbuf, s);
			pfree(s);
		}
	}
	appendStringInfoChar(rbuf, ']');
}

/* Evaluate one group (or empty synthetic ungrouped row) and append to MatRow array if HAVING passes. */
static void
materialize_one_group(IvmSqlView *v, const IvmSqlGroup *g,
					  MatRow **rows_arr, int *nrows, int *cap,
					  Datum *in_vals, bool *in_nulls,
					  Datum *proj_vals, bool *proj_nulls,
					  StringInfo rbuf)
{
	int			i;

	ResetExprContext(v->out_econtext);
	v->out_econtext->ecxt_param_list_info = v->params;
	for (i = 0; i < v->ngroups; i++)
	{
		in_vals[i] = g ? g->group_vals[i] : (Datum) 0;
		in_nulls[i] = g ? g->group_nulls[i] : true;
	}
	for (i = 0; i < v->naggs; i++)
		in_vals[v->ngroups + i] = ivm_agg_finalize(g, g ? &g->aggs[i] : NULL, &v->aggs[i], &in_nulls[v->ngroups + i]);

	ExecClearTuple(v->out_in_slot);
	memcpy(v->out_in_slot->tts_values, in_vals, sizeof(Datum) * (v->ngroups + v->naggs));
	memcpy(v->out_in_slot->tts_isnull, in_nulls, sizeof(bool) * (v->ngroups + v->naggs));
	ExecStoreVirtualTuple(v->out_in_slot);
	v->out_econtext->ecxt_scantuple = v->out_in_slot;

	if (v->having_state != NULL && !ExecQual(v->having_state, v->out_econtext))
		return;

	for (i = 0; i < v->ncols; i++)
		proj_vals[i] = ExecEvalExprSwitchContext(v->proj_states[i], v->out_econtext, &proj_nulls[i]);

	format_row_json(rbuf, v, proj_vals, proj_nulls);

	if (*nrows >= *cap)
	{
		*cap = Max(*cap * 2, 32);
		*rows_arr = (MatRow *) repalloc(*rows_arr, sizeof(MatRow) * (*cap));
	}
	{
		MatRow	   *mr = &(*rows_arr)[*nrows];

		mr->json = pnstrdup(rbuf->data, rbuf->len);
		mr->rep_count = 1;
		if (v->nsort > 0)
		{
			mr->sort_vals = palloc(sizeof(Datum) * v->nsort);
			mr->sort_nulls = palloc(sizeof(bool) * v->nsort);
			for (i = 0; i < v->nsort; i++)
			{
				Datum		sv = ExecEvalExprSwitchContext(v->sort_states[i], v->out_econtext, &mr->sort_nulls[i]);

				mr->sort_vals[i] = mr->sort_nulls[i] ? (Datum) 0 :
					ivm_copy_datum(sv, v->sort_byvals[i], v->sort_lens[i]);
			}
		}
		else
		{
			mr->sort_vals = NULL;
			mr->sort_nulls = NULL;
		}
		(*nrows)++;
	}
}

/* Append "cols":[...],"rows":[...],"csn":...,"settle":... to `out` (in caller's context). */
static void
ivm_sql_append_result(StringInfo out, IvmSqlView *v)
{
	MemoryContext mat_cxt = AllocSetContextCreate(CurrentMemoryContext, "kyber ivm_sql mat", ALLOCSET_DEFAULT_SIZES);
	MemoryContext oldc = MemoryContextSwitchTo(mat_cxt);
	int			cap = 64;
	int			nrows = 0;
	MatRow	   *rows = (MatRow *) palloc(sizeof(MatRow) * cap);
	StringInfoData rbuf;
	int			i;
	int64		start,
				end;

	initStringInfo(&rbuf);

	if (v->mode == IVM_SQL_JOIN_LIST)
	{
		HASH_SEQ_STATUS st;
		IvmSqlListRow *lr;

		hash_seq_init(&st, v->list_rows);
		while ((lr = (IvmSqlListRow *) hash_seq_search(&st)) != NULL)
		{
			if (lr->count <= 0)
				continue;
			format_row_json(&rbuf, v, lr->vals, lr->nulls);
			if (nrows >= cap)
			{
				cap *= 2;
				rows = (MatRow *) repalloc(rows, sizeof(MatRow) * cap);
			}
			rows[nrows].json = pnstrdup(rbuf.data, rbuf.len);
			rows[nrows].rep_count = lr->count;
			if (v->nsort > 0)
			{
				rows[nrows].sort_vals = &lr->vals[v->ncols];
				rows[nrows].sort_nulls = &lr->nulls[v->ncols];
			}
			else
			{
				rows[nrows].sort_vals = NULL;
				rows[nrows].sort_nulls = NULL;
			}
			nrows++;
		}
	}
	else
	{
		Datum	   *in_vals = palloc0(sizeof(Datum) * Max(v->ngroups + v->naggs, 1));
		bool	   *in_nulls = palloc0(sizeof(bool) * Max(v->ngroups + v->naggs, 1));
		Datum	   *proj_vals = palloc0(sizeof(Datum) * Max(v->ncols, 1));
		bool	   *proj_nulls = palloc0(sizeof(bool) * Max(v->ncols, 1));

		if (v->ngroups == 0)
		{
			IvmBinKey	empty_key = {"", 0};
			IvmSqlGroup *g = (IvmSqlGroup *) hash_search(v->groups, &empty_key, HASH_FIND, NULL);

			materialize_one_group(v, g, &rows, &nrows, &cap, in_vals, in_nulls, proj_vals, proj_nulls, &rbuf);
		}
		else
		{
			HASH_SEQ_STATUS st;
			IvmSqlGroup *g;

			hash_seq_init(&st, v->groups);
			while ((g = (IvmSqlGroup *) hash_seq_search(&st)) != NULL)
			{
				if (g->count <= 0)
					continue;
				materialize_one_group(v, g, &rows, &nrows, &cap, in_vals, in_nulls, proj_vals, proj_nulls, &rbuf);
			}
		}
	}

	if (nrows > 1)
	{
		MatSortCtx	sctx;

		sctx.nsort = v->nsort;
		sctx.ss = v->sort_ss;
		qsort_arg(rows, nrows, sizeof(MatRow), mat_row_cmp, &sctx);
	}

	{
		int64		total_rows = 0;

		for (i = 0; i < nrows; i++)
			total_rows += rows[i].rep_count;
		start = v->limit_offset > 0 ? Min(v->limit_offset, total_rows) : 0;
		end = total_rows;
		if (v->has_limit && v->limit_count >= 0)
			end = Min(end, start + v->limit_count);
		if (kyber_max_result_rows > 0 && (end - start) > (int64) kyber_max_result_rows)
		{
			MemoryContextSwitchTo(oldc);
			MemoryContextDelete(mat_cxt);
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("the live query's result has more than %d rows, the most kyber.max_result_rows allows", kyber_max_result_rows)));
		}
	}

	MemoryContextSwitchTo(oldc);

	/* Columns */
	appendStringInfoString(out, "\"cols\":[");
	for (i = 0; i < v->ncols; i++)
	{
		if (i > 0)
			appendStringInfoChar(out, ',');
		appendStringInfoChar(out, '[');
		escape_json(out, v->col_names[i]);
		appendStringInfo(out, ",%u]", v->col_types[i]);
	}
	appendStringInfoString(out, "],\"rows\":[");
	{
		int64		pos = 0;
		int64		emitted = 0;
		Size		row_bytes = 0;

		for (i = 0; i < nrows && pos < end; i++)
		{
			int64		cnt = rows[i].rep_count;
			int64		lo = Max(pos, start);
			int64		hi = Min(pos + cnt, end);
			int64		r;
			Size		jlen = strlen(rows[i].json);

			for (r = lo; r < hi; r++)
			{
				if (kyber_max_result_bytes > 0 && row_bytes + jlen > (Size) kyber_max_result_bytes)
				{
					MemoryContextDelete(mat_cxt);
					ereport(ERROR,
							(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							 errmsg("the live query's result has more than %d bytes of rows, the most kyber.max_result_bytes allows", kyber_max_result_bytes)));
				}
				if (emitted > 0)
					appendStringInfoChar(out, ',');
				appendBinaryStringInfo(out, rows[i].json, (int) jlen);
				row_bytes += jlen;
				emitted++;
			}
			pos += cnt;
		}
	}
	appendStringInfo(out, "],\"csn\":" UINT64_FORMAT, v->csn);
	if (v->nunseen > 0)
	{
		appendStringInfo(out, ",\"settle\":{\"until\":" UINT64_FORMAT ",\"xmax\":" UINT64_FORMAT ",\"xip\":[",
						 v->watched_from, v->watched_from);
		for (i = 0; i < v->nunseen; i++)
			appendStringInfo(out, "%s" UINT64_FORMAT, i > 0 ? "," : "", v->unseen[i]);
		appendStringInfoString(out, "]}");
	}
	MemoryContextDelete(mat_cxt);
}

/* =========================================================================
 * Commit Ring Horizon & Settle Helpers (matching ivm.c / reylosql/kyber#9)
 * =========================================================================
 */

#if HAVE_KYBER_CORE
static inline TransactionId
ivm_sql_top_xid(TransactionId xid)
{
	if (TransactionIdIsNormal(xid) && TransactionIdIsValid(TransactionXmin) &&
		TransactionIdFollowsOrEquals(xid, TransactionXmin))
		return SubTransGetTopmostTransaction(xid);
	return xid;
}

static bool
ivm_sql_scan_showed(IvmSqlView *v, TransactionId xid)
{
	uint64		fx;
	int			i;

	if (!TransactionIdIsNormal(xid))
		return false;
	xid = ivm_sql_top_xid(xid);
	fx = kyber_full_xid_near(xid, v->horizon_xmax);
	if (fx >= v->horizon_xmax)
		return false;
	for (i = 0; i < v->horizon_nxip; i++)
		if (v->horizon_xip[i] == fx)
			return false;
	return true;
}

static bool
ivm_sql_note_unseen(IvmSqlView *v, uint64 fx)
{
	TransactionId x = (TransactionId) fx;

	if (fx >= v->watched_from || !TransactionIdIsNormal(x))
		return false;
	if (TransactionIdIsInProgress(x))
	{
		v->unseen[v->nunseen++] = fx;
		return false;
	}
	return TransactionIdDidCommit(x);
}

static bool
ivm_sql_is_unseen(IvmSqlView *v, TransactionId xid)
{
	int			i;

	if (!TransactionIdIsNormal(xid))
		return false;
	xid = ivm_sql_top_xid(xid);
	for (i = 0; i < v->nunseen; i++)
		if ((TransactionId) v->unseen[i] == xid)
			return true;
	return false;
}

/* Walks a Query AST to reject system columns / whole-row Vars (varattno <= 0) and non-built-in or unsafe STABLE functions. */
typedef struct IvmSafetyCtx
{
	const char *reason;
} IvmSafetyCtx;

static bool
ivm_fn_is_safe(Oid fnoid)
{
	HeapTuple	tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(fnoid));
	Form_pg_proc p;
	bool		ok = false;

	if (!HeapTupleIsValid(tp))
		return false;
	p = (Form_pg_proc) GETSTRUCT(tp);
	if (p->provolatile == PROVOLATILE_VOLATILE)
		ok = false;
	else if (p->prolang == INTERNALlanguageId)
	{
		if (p->provolatile == PROVOLATILE_IMMUTABLE)
			ok = true;
		else
		{
			const char *name = NameStr(p->proname);

			/* Allow standard STABLE built-ins (RLS current_setting/current_user, date/tz ops) while rejecting pg_, txid_, has_ system-info calls. */
			if (strncmp(name, "pg_", 3) != 0 &&
				strncmp(name, "txid_", 5) != 0 &&
				strncmp(name, "has_", 4) != 0 &&
				strcmp(name, "version") != 0)
				ok = true;
		}
	}
	ReleaseSysCache(tp);
	return ok;
}

static bool
ivm_safety_walker(Node *node, void *ctx)
{
	IvmSafetyCtx *sc = (IvmSafetyCtx *) ctx;

	if (node == NULL || sc->reason != NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varattno <= 0)
		{
			sc->reason = "system column or whole-row reference";
			return true;
		}
		return false;
	}
	if (IsA(node, FuncExpr))
	{
		if (!ivm_fn_is_safe(((FuncExpr *) node)->funcid))
		{
			sc->reason = "non-builtin or unsafe STABLE/VOLATILE function";
			return true;
		}
	}
	else if (IsA(node, OpExpr))
	{
		Oid			opfn = ((OpExpr *) node)->opfuncid;

		if (!OidIsValid(opfn))
			opfn = get_opcode(((OpExpr *) node)->opno);
		if (OidIsValid(opfn) && !ivm_fn_is_safe(opfn))
		{
			sc->reason = "unsafe operator function";
			return true;
		}
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, ivm_safety_walker, ctx, 0);
	return expression_tree_walker(node, ivm_safety_walker, ctx);
}

/* Acquire AccessShareLock on all watched relations & partitions and verify relNumber + TupleDesc + partition set still match. */
static bool
ivm_sql_lock_and_verify_rels(IvmSqlView *v)
{
	int			i,
				p;

	for (i = 0; i < v->nrels; i++)
	{
		IvmWatchedRel *wr = &v->rels[i];
		Relation	root = try_relation_open(wr->root_relid, AccessShareLock);

		if (root == NULL)
			return false;
		if (root->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
			!tupdesc_layout_compatible(wr->tupdesc, RelationGetDescr(root)))
		{
			relation_close(root, NoLock);
			return false;
		}
		if (root->rd_rel->relkind == RELKIND_PARTITIONED_TABLE)
		{
			List	   *all = find_all_inheritors(wr->root_relid, AccessShareLock, NULL);
			ListCell   *lc;
			int			leaf_count = 0;

			foreach(lc, all)
			{
				Oid			poid = lfirst_oid(lc);
				Relation	prel;
				bool		found = false;

				if (poid == wr->root_relid)
					continue;
				prel = try_relation_open(poid, AccessShareLock);
				if (prel == NULL)
				{
					list_free(all);
					relation_close(root, NoLock);
					return false;
				}
				if (prel->rd_rel->relkind == RELKIND_RELATION)
				{
					leaf_count++;
					for (p = 0; p < wr->nparts; p++)
					{
						if (wr->relids[p] == poid)
						{
							if (
#if PG_VERSION_NUM >= 160000
								prel->rd_locator.relNumber != wr->relnumbers[p]
#else
								prel->rd_node.relNode != wr->relnumbers[p]
#endif
								|| !tupdesc_layout_compatible(wr->tupdesc, RelationGetDescr(prel)))
							{
								relation_close(prel, NoLock);
								list_free(all);
								relation_close(root, NoLock);
								return false;
							}
							found = true;
							break;
						}
					}
					if (!found)
					{
						relation_close(prel, NoLock);
						list_free(all);
						relation_close(root, NoLock);
						return false;
					}
				}
				else if (prel->rd_rel->relkind != RELKIND_PARTITIONED_TABLE)
				{
					relation_close(prel, NoLock);
					list_free(all);
					relation_close(root, NoLock);
					return false;
				}
				relation_close(prel, NoLock);
			}
			list_free(all);
			if (leaf_count != wr->nparts)
			{
				relation_close(root, NoLock);
				return false;
			}
		}
		else if (root->rd_rel->relkind == RELKIND_RELATION)
		{
			if (wr->nparts != 1 || wr->relids[0] != wr->root_relid ||
#if PG_VERSION_NUM >= 160000
				root->rd_locator.relNumber != wr->relnumbers[0]
#else
				root->rd_node.relNode != wr->relnumbers[0]
#endif
				)
			{
				relation_close(root, NoLock);
				return false;
			}
		}
		else
		{
			relation_close(root, NoLock);
			return false;
		}
		/* Keep AccessShareLock until transaction end (NoLock on close) so TRUNCATE/ALTER cannot race with snapshot/sync! */
		relation_close(root, NoLock);
	}
	return true;
}
#endif

static void
ivm_sql_reset_state(IvmSqlView *v)
{
	HASHCTL		ctl;
	MemoryContext oldc;

	if (v->groups != NULL)
	{
		HASH_SEQ_STATUS st;
		IvmSqlGroup *g;

		hash_seq_init(&st, v->groups);
		while ((g = (IvmSqlGroup *) hash_seq_search(&st)) != NULL)
			ivm_sql_free_group_contents(v, g);
		hash_destroy(v->groups);
		v->groups = NULL;
	}
	if (v->list_rows != NULL)
	{
		HASH_SEQ_STATUS st;
		IvmSqlListRow *lr;

		hash_seq_init(&st, v->list_rows);
		while ((lr = (IvmSqlListRow *) hash_seq_search(&st)) != NULL)
		{
			int			i;

			if (lr->key.data)
				pfree((char *) lr->key.data);
			for (i = 0; i < v->ncols; i++)
				if (!lr->nulls[i])
					ivm_free_datum(lr->vals[i], v->col_byvals[i]);
			for (i = 0; i < v->nsort; i++)
				if (!lr->nulls[v->ncols + i])
					ivm_free_datum(lr->vals[v->ncols + i], v->sort_byvals[i]);
			pfree(lr->vals);
			pfree(lr->nulls);
		}
		hash_destroy(v->list_rows);
		v->list_rows = NULL;
	}
	v->live_entries = 0;

	oldc = MemoryContextSwitchTo(v->cxt);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(IvmBinKey);
	ctl.hash = ivm_binkey_hash;
	ctl.match = ivm_binkey_match;
	ctl.hcxt = v->cxt;
	if (v->mode == IVM_SQL_JOIN_LIST)
	{
		ctl.entrysize = sizeof(IvmSqlListRow);
		v->list_rows = hash_create("kyber ivm_sql rows", 64, &ctl,
								   HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
	}
	else
	{
		ctl.entrysize = sizeof(IvmSqlGroup);
		v->groups = hash_create("kyber ivm_sql groups", 64, &ctl,
								HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
	}
	MemoryContextSwitchTo(oldc);
}

/* =========================================================================
 * kyber.ivm_sql_register(view_id, sql, params, settings, as_role) -> JSON
 * =========================================================================
 */

static text *
unsupported_json(const char *reason)
{
	StringInfoData out;

	initStringInfo(&out);
	appendStringInfoString(&out, "{\"supported\":false,\"reason\":");
	escape_json(&out, reason ? reason : "unsupported query");
	appendStringInfoChar(&out, '}');
	return cstring_to_text_with_len(out.data, out.len);
}

PG_FUNCTION_INFO_V1(kyber_ivm_sql_register);
Datum
kyber_ivm_sql_register(PG_FUNCTION_ARGS)
{
	int64		view_id;
	char	   *sql;
	char	  **params_str = NULL;
	bool	   *pnulls = NULL;
	int			nparams = 0;
	char	  **settings = NULL;
	int			nsettings = 0;
	Oid			as_role = InvalidOid;
	MemoryContext outer_cxt = CurrentMemoryContext;
	KyberSessionRun run;
	IvmSqlView *volatile v = NULL;
	MemoryContext volatile vcxt = NULL;
	const char *volatile unsup_reason = NULL;
	StringInfoData out;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("kyber.ivm_sql_register requires view_id and sql")));

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("kyber.ivm_sql_register: view_id and sql must not be NULL")));
	view_id = PG_GETARG_INT64(0);
	sql = text_to_cstring(PG_GETARG_TEXT_PP(1));
	if (PG_NARGS() > 2 && !PG_ARGISNULL(2))
		params_str = sql_unpack_text_array(PG_GETARG_ARRAYTYPE_P(2), &nparams, &pnulls);
	if (PG_NARGS() > 3 && !PG_ARGISNULL(3))
	{
		settings = sql_unpack_text_array(PG_GETARG_ARRAYTYPE_P(3), &nsettings, NULL);
		if (nsettings % 2 != 0)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("settings must be alternating name, value pairs")));
	}
	if (PG_NARGS() > 4 && !PG_ARGISNULL(4))
	{
		as_role = PG_GETARG_OID(4);
		if (!OidIsValid(as_role) || !SearchSysCacheExists1(AUTHOID, ObjectIdGetDatum(as_role)))
			ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT),
							errmsg("role %u does not exist", as_role)));
		if (!has_privs_of_role(GetUserId(), as_role))
			ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
							errmsg("permission denied to watch as role %u", as_role)));
	}
	else
		as_role = GetUserId();

	if (RecoveryInProgress())
		PG_RETURN_TEXT_P(unsupported_json("physical standby is not supported by IVM SQL engine"));
	if (!ivm_check_settings_bound(nsettings, settings))
		PG_RETURN_TEXT_P(unsupported_json("too many distinct session settings for IVM"));
	if (IsolationUsesXactSnapshot())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_sql_register runs at READ COMMITTED")));
	if (TransactionIdIsValid(GetTopTransactionIdIfAny()))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_sql_register runs in a transaction that has written nothing")));

	ensure_ivm_sql_registry();

	/* Allocate vcxt under outer_cxt until registration succeeds, then reparent to ivm_sql_top_cxt. */
	vcxt = AllocSetContextCreate(outer_cxt, "kyber ivm_sql view", ALLOCSET_DEFAULT_SIZES);

	kyber_session_run_begin(&run, as_role);
	PG_TRY();
	{
		List	   *parsetree_list;
		RawStmt    *raw;
		IvmVarParams vp;
		Query	   *query;
		List	   *rewritten;
		PlannedStmt *check_plan;
		const char *refused;
		bool		emits = false;
		char	   *unobs = NULL;
		char	   *clock_lit;
		ParamListInfo paramLI = NULL;
		ListCell   *lc;
		int			i;
		int			rtA = 0,
					rtB = 0;
		bool		is_join = false;
		bool		is_distinct = false;
		bool		is_agg = false;
		CollectAggsCtx actx;
		MemoryContext oldc;
		int			round;

		ivm_apply_settings(nsettings, settings);

		/* 1. Parse, analyze with varparams, rewrite (expands views & RLS securityQuals!) */
		parsetree_list = raw_parser(sql, RAW_PARSE_DEFAULT);
		if (list_length(parsetree_list) != 1)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("A live query must be a single SELECT statement")));
		raw = linitial_node(RawStmt, parsetree_list);

		vp.types = nparams > 0 ? (Oid *) palloc0(sizeof(Oid) * nparams) : NULL;
		vp.nparams = nparams;
		query = parse_analyze_withcb(raw, sql, ivm_var_param_setup, &vp, NULL);
		if (query->commandType != CMD_SELECT)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("A live query must be a SELECT statement")));
		if (vp.nparams != nparams)
			ereport(ERROR, (errmsg("the query takes %d parameters, and %d were given", vp.nparams, nparams)));

		clock_lit = kyber_clock_literal(query, sql);
		if (clock_lit != NULL)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("The query contains a clock literal (%s), which changes with no write", clock_lit)));

		/* Bind parameters in vcxt so they outlive registration */
		if (vp.nparams > 0)
		{
			oldc = MemoryContextSwitchTo(vcxt);
			paramLI = makeParamList(vp.nparams);
			MemoryContextSwitchTo(oldc);
			for (i = 0; i < vp.nparams; i++)
			{
				ParamExternData *prm = &paramLI->params[i];
				Oid			inferred = vp.types[i];

				if (!OidIsValid(inferred) || inferred == UNKNOWNOID)
					inferred = TEXTOID;
				prm->ptype = inferred;
				prm->pflags = PARAM_FLAG_CONST;
				if (pnulls[i] || params_str[i] == NULL)
				{
					prm->isnull = true;
					prm->value = (Datum) 0;
				}
				else
				{
					Oid			typinput,
								typioparam;
					int16		tlen;
					bool		tbyval;
					Datum		d;

					if (kyber_value_reads_clock(inferred, params_str[i]))
						ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
										errmsg("A live query parameter reads the clock (%s), which changes with no write", params_str[i])));
					getTypeInputInfo(inferred, &typinput, &typioparam);
					get_typlenbyval(inferred, &tlen, &tbyval);
					d = OidInputFunctionCall(typinput, params_str[i], typioparam, -1);
					oldc = MemoryContextSwitchTo(vcxt);
					prm->isnull = false;
					prm->value = ivm_copy_datum(d, tbyval, tlen);
					MemoryContextSwitchTo(oldc);
				}
			}
		}

		rewritten = QueryRewrite(query);
		if (list_length(rewritten) != 1)
		{
			unsup_reason = "rewritten to multiple queries";
			goto done_classify;
		}
		query = linitial_node(Query, rewritten);
		if (query->commandType != CMD_SELECT)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("A live query must be a SELECT statement")));

		/* Check permissions & observer refusal parity via a dry plan */
		(void) query_tree_walker(query, lock_rels_walker, NULL, QTW_EXAMINE_RTES_BEFORE);
		check_plan = ivm_plan_query(copyObject(query), sql, paramLI);
		refused = kyber_plan_refused_call(check_plan, &emits, &unobs);
		if (refused != NULL)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("The query calls %s, which cannot be made live", refused)));
		if (emits)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("The query calls pg_logical_emit_message, which cannot be made live")));
		if (unobs != NULL)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("%s", unobs)));
		/* Enforce Postgres table/column/view permissions (respecting column grants & security-definer views). */
#if PG_VERSION_NUM >= 160000
		ExecCheckPermissions(query->rtable, query->rteperminfos, true);
#else
		ExecCheckRTPerms(query->rtable, true);
#endif
		if (contain_volatile_functions((Node *) query))
		{
			unsup_reason = "volatile function";
			goto done_classify;
		}
		{
			IvmSafetyCtx sctx = {NULL};

			(void) query_tree_walker(query, ivm_safety_walker, &sctx, 0);
			if (sctx.reason != NULL)
			{
				unsup_reason = sctx.reason;
				goto done_classify;
			}
		}

		/* 2. Check general structural eligibility for IVM */
		if (query->hasWindowFuncs || query->hasTargetSRFs || query->hasSubLinks ||
			query->hasDistinctOn || query->hasModifyingCTE || query->hasForUpdate ||
			query->hasRecursive || query->cteList != NIL || query->groupingSets != NIL ||
			query->setOperations != NULL || query->rowMarks != NIL ||
			query->limitOption == LIMIT_OPTION_WITH_TIES || query->jointree == NULL)
		{
			unsup_reason = "unsupported SQL clause (window/CTE/subquery/grouping sets/setop)";
			goto done_classify;
		}

		/* 3. Classify FROM clause: single table OR 2-table INNER JOIN */
		{
			List	   *fl = query->jointree->fromlist;

			if (list_length(fl) == 1)
			{
				Node	   *n = linitial(fl);

				if (IsA(n, RangeTblRef))
				{
					rtA = ((RangeTblRef *) n)->rtindex;
					is_join = false;
				}
				else if (IsA(n, JoinExpr))
				{
					JoinExpr   *j = (JoinExpr *) n;

					if (j->jointype == JOIN_INNER && IsA(j->larg, RangeTblRef) && IsA(j->rarg, RangeTblRef))
					{
						rtA = ((RangeTblRef *) j->larg)->rtindex;
						rtB = ((RangeTblRef *) j->rarg)->rtindex;
						is_join = true;
					}
					else
					{
						unsup_reason = "only 2-table INNER JOIN is supported";
						goto done_classify;
					}
				}
				else
				{
					unsup_reason = "complex FROM tree";
					goto done_classify;
				}
			}
			else if (list_length(fl) == 2 && IsA(linitial(fl), RangeTblRef) && IsA(lsecond(fl), RangeTblRef))
			{
				rtA = ((RangeTblRef *) linitial(fl))->rtindex;
				rtB = ((RangeTblRef *) lsecond(fl))->rtindex;
				is_join = true;
			}
			else
			{
				unsup_reason = "3+ tables or complex FROM list";
				goto done_classify;
			}
		}

		is_distinct = (query->distinctClause != NIL);
		is_agg = (query->hasAggs || query->groupClause != NIL || query->havingQual != NULL || is_distinct);

		/* Single-table plain SELECT lists belong on watch_exec / delta.c, not IVM */
		if (!is_join && !is_agg)
		{
			unsup_reason = "single-table non-aggregate query";
			goto done_classify;
		}

		/* Verify base RTEs */
		{
			RangeTblEntry *rA = rt_fetch(rtA, query->rtable);

			if (rA->rtekind != RTE_RELATION || rA->tablesample != NULL)
			{
				unsup_reason = "FROM entry is not a base table";
				goto done_classify;
			}
			if (rA->securityQuals != NIL &&
				(contain_subplans((Node *) rA->securityQuals) || contain_volatile_functions((Node *) rA->securityQuals)))
			{
				unsup_reason = "RLS policy contains subquery or volatile function";
				goto done_classify;
			}
			if (is_join)
			{
				RangeTblEntry *rB = rt_fetch(rtB, query->rtable);

				if (rB->rtekind != RTE_RELATION || rB->tablesample != NULL || rB->relid == rA->relid)
				{
					unsup_reason = "join target not a distinct base table";
					goto done_classify;
				}
				if (rB->securityQuals != NIL &&
					(contain_subplans((Node *) rB->securityQuals) || contain_volatile_functions((Node *) rB->securityQuals)))
				{
					unsup_reason = "RLS policy on joined table contains subquery or volatile function";
					goto done_classify;
				}
			}
		}

		/* Allocate IvmSqlView in vcxt */
		oldc = MemoryContextSwitchTo(vcxt);
		v = (IvmSqlView *) palloc0(sizeof(IvmSqlView));
		v->view_id = view_id;
		v->cxt = vcxt;
		v->mode = !is_join ? IVM_SQL_SINGLE_AGG : (is_agg ? IVM_SQL_JOIN_AGG : IVM_SQL_JOIN_LIST);
		v->sql = pstrdup(sql);
		v->as_role = as_role;
		v->nsettings = nsettings;
		if (nsettings > 0)
		{
			v->settings = (char **) palloc0(sizeof(char *) * nsettings);
			for (i = 0; i < nsettings; i++)
				if (settings[i])
					v->settings[i] = pstrdup(settings[i]);
		}
		v->nparams = nparams;
		v->params = paramLI;
		v->rtA = rtA;
		v->rtB = rtB;
		v->nrels = is_join ? 2 : 1;
		v->limit_count = -1;
		MemoryContextSwitchTo(oldc);

		/* Initialize watched relation(s) + leaf partitions */
		{
			const char *wreason = NULL;
			RangeTblEntry *rA = rt_fetch(rtA, query->rtable);

			if (!init_watched_rel(&v->rels[0], rA->relid, rA->inh, vcxt, &wreason))
			{
				unsup_reason = wreason;
				goto done_classify;
			}
			if (is_join)
			{
				RangeTblEntry *rB = rt_fetch(rtB, query->rtable);

				if (!init_watched_rel(&v->rels[1], rB->relid, rB->inh, vcxt, &wreason))
				{
					unsup_reason = wreason;
					goto done_classify;
				}
				/* Reject joining a partitioned table with one of its own partitions (overlapping leaves). */
				{
					int			p1,
								p2;

					for (p1 = 0; p1 < v->rels[0].nparts; p1++)
						for (p2 = 0; p2 < v->rels[1].nparts; p2++)
							if (v->rels[0].relids[p1] == v->rels[1].relids[p2])
							{
								unsup_reason = "join sides share a leaf partition";
								goto done_classify;
							}
				}
			}
			/* Ensure check_plan reads no table outside v->rels (catches inlined SQL functions or rules reading extra tables). */
			foreach(lc, check_plan->relationOids)
			{
				Oid			roid = lfirst_oid(lc);
				char		rk = get_rel_relkind(roid);
				bool		ok_rel = (rk == RELKIND_VIEW || rk == RELKIND_PARTITIONED_TABLE);
				int			ri,
							pi;

				for (ri = 0; !ok_rel && ri < v->nrels; ri++)
				{
					if (v->rels[ri].root_relid == roid)
						ok_rel = true;
					for (pi = 0; !ok_rel && pi < v->rels[ri].nparts; pi++)
						if (v->rels[ri].relids[pi] == roid)
							ok_rel = true;
				}
				if (!ok_rel)
				{
					unsup_reason = "plan reads an untracked relation";
					goto done_classify;
				}
			}
		}

		/* LIMIT / OFFSET evaluation */
		if (query->limitCount != NULL)
		{
			if (!eval_limit_expr((Expr *) query->limitCount, paramLI, &v->limit_count))
			{
				unsup_reason = "non-constant LIMIT expression";
				goto done_classify;
			}
			v->has_limit = true;
		}
		if (query->limitOffset != NULL)
		{
			if (!eval_limit_expr((Expr *) query->limitOffset, paramLI, &v->limit_offset))
			{
				unsup_reason = "non-constant OFFSET expression";
				goto done_classify;
			}
			if (v->limit_offset < 0)
				v->limit_offset = 0;
		}

		/* Count & record visible SELECT columns */
		{
			int			nc = 0;

			foreach(lc, query->targetList)
				if (!lfirst_node(TargetEntry, lc)->resjunk)
					nc++;
			if (nc == 0)
			{
				unsup_reason = "empty SELECT list";
				goto done_classify;
			}
			oldc = MemoryContextSwitchTo(vcxt);
			v->ncols = nc;
			v->col_names = palloc(sizeof(char *) * nc);
			v->col_types = palloc(sizeof(Oid) * nc);
			v->col_orig_types = palloc(sizeof(Oid) * nc);
			v->col_lens = palloc(sizeof(int16) * nc);
			v->col_byvals = palloc(sizeof(bool) * nc);
			v->col_outfns = palloc(sizeof(FmgrInfo) * nc);
			MemoryContextSwitchTo(oldc);

			i = 0;
			foreach(lc, query->targetList)
			{
				TargetEntry *tle = lfirst_node(TargetEntry, lc);
				Oid			typid,
							outfn;
				bool		varlena;

				if (tle->resjunk)
					continue;
				typid = exprType((Node *) tle->expr);
				if (v->mode == IVM_SQL_JOIN_LIST && !ivm_type_has_canonical_text(typid, exprCollation((Node *) tle->expr)))
				{
					unsup_reason = "SELECT column type or collation has non-canonical text equality";
					goto done_classify;
				}
				get_typlenbyval(typid, &v->col_lens[i], &v->col_byvals[i]);
				getTypeOutputInfo(typid, &outfn, &varlena);
				oldc = MemoryContextSwitchTo(vcxt);
				v->col_names[i] = pstrdup(tle->resname ? tle->resname : "?column?");
				v->col_orig_types[i] = typid;
				v->col_types[i] = getBaseType(typid);
				fmgr_info_cxt(outfn, &v->col_outfns[i], vcxt);
				MemoryContextSwitchTo(oldc);
				i++;
			}
		}

		/* Prepare ORDER BY SortSupport comparators */
		if (query->sortClause != NIL)
		{
			int			ns = list_length(query->sortClause);

			oldc = MemoryContextSwitchTo(vcxt);
			v->nsort = ns;
			v->sort_types = palloc(sizeof(Oid) * ns);
			v->sort_lens = palloc(sizeof(int16) * ns);
			v->sort_byvals = palloc(sizeof(bool) * ns);
			v->sort_outfns = palloc(sizeof(FmgrInfo) * ns);
			v->sort_ss = palloc0(sizeof(SortSupportData) * ns);
			MemoryContextSwitchTo(oldc);

			i = 0;
			foreach(lc, query->sortClause)
			{
				SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
				TargetEntry *tle = get_sortgroupclause_tle(sc, query->targetList);
				Oid			styp = exprType((Node *) tle->expr);
				Oid			scoll = exprCollation((Node *) tle->expr);
				Oid			soutfn;
				bool		svarlena;

				if (v->mode == IVM_SQL_JOIN_LIST && !ivm_type_has_canonical_text(styp, scoll))
				{
					unsup_reason = "ORDER BY column type or collation has non-canonical text equality";
					goto done_classify;
				}
				v->sort_types[i] = styp;
				get_typlenbyval(styp, &v->sort_lens[i], &v->sort_byvals[i]);
				getTypeOutputInfo(styp, &soutfn, &svarlena);
				oldc = MemoryContextSwitchTo(vcxt);
				fmgr_info_cxt(soutfn, &v->sort_outfns[i], vcxt);
				v->sort_ss[i].ssup_cxt = vcxt;
				v->sort_ss[i].ssup_collation = scoll;
				v->sort_ss[i].ssup_nulls_first = sc->nulls_first;
				PrepareSortSupportFromOrderingOp(sc->sortop, &v->sort_ss[i]);
				MemoryContextSwitchTo(oldc);
				i++;
			}
		}

		/* =================================================================
		 * Mode-specific compilation
		 * =================================================================
		 */
		if (v->mode == IVM_SQL_JOIN_LIST)
		{
			/* Compile RLS securityQuals for both ENR sides and build join_base_query */
			RangeTblEntry *rA = rt_fetch(rtA, query->rtable);
			RangeTblEntry *rB = rt_fetch(rtB, query->rtable);
			Query	   *bq;
			List	   *btl = NIL;
			AttrNumber	resno = 1;

			for (i = 0; i < 2; i++)
			{
				RangeTblEntry *r = (i == 0) ? rA : rB;
				int			ridx = (i == 0) ? rtA : rtB;

				if (r->securityQuals != NIL)
				{
					RemapVarnoCtx rctx = {ridx, 1, false};
					List	   *qlist = flatten_security_quals(r->securityQuals, &rctx);

					if (rctx.foreign_var)
					{
						unsup_reason = "RLS policy references another table";
						goto done_classify;
					}
					if (qlist != NIL)
					{
						oldc = MemoryContextSwitchTo(vcxt);
						v->rels[i].rls_state = ExecInitQual(copyObject(qlist), NULL);
						MemoryContextSwitchTo(oldc);
					}
				}
			}

			bq = copyObject(query);
			bq->sortClause = NIL;
			bq->limitCount = NULL;
			bq->limitOffset = NULL;
			bq->distinctClause = NIL;
			foreach(lc, query->targetList)
			{
				TargetEntry *tle = lfirst_node(TargetEntry, lc);

				if (!tle->resjunk)
					btl = lappend(btl, makeTargetEntry((Expr *) copyObject(tle->expr), resno++, NULL, false));
			}
			foreach(lc, query->sortClause)
			{
				SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
				TargetEntry *tle = get_sortgroupclause_tle(sc, query->targetList);

				btl = lappend(btl, makeTargetEntry((Expr *) copyObject(tle->expr), resno++, NULL, false));
			}
			bq->targetList = btl;
			oldc = MemoryContextSwitchTo(vcxt);
			v->join_base_query = copyObject(bq);
			MemoryContextSwitchTo(oldc);
		}
		else
		{
			/* SINGLE_AGG or JOIN_AGG */
			List	   *glist = NIL;
			int			gidx = 0;

			/* Expand any PG 18+ RTE_GROUP Vars back to base-table expressions before collecting group_exprs & aggs */
#if PG_VERSION_NUM >= 180000
			if (query->hasGroupRTE)
			{
				query = copyObject(query);
				query->targetList = (List *) flatten_group_vars_mutator((Node *) query->targetList, query->rtable);
				if (query->havingQual != NULL)
					query->havingQual = flatten_group_vars_mutator(query->havingQual, query->rtable);
				query->hasGroupRTE = false;
			}
#endif

			/* Collect GROUP BY expressions (or SELECT DISTINCT expressions when groupClause == NIL) */
			if (query->groupClause != NIL)
			{
				if (is_distinct)
				{
					unsup_reason = "SELECT DISTINCT combined with GROUP BY";
					goto done_classify;
				}
				foreach(lc, query->groupClause)
				{
					SortGroupClause *gc = lfirst_node(SortGroupClause, lc);
					TargetEntry *tle = get_sortgroupclause_tle(gc, query->targetList);

					glist = lappend(glist, tle->expr);
				}
			}
			else if (is_distinct)
			{
				if (query->hasAggs || query->havingQual != NULL)
				{
					unsup_reason = "SELECT DISTINCT with aggregates";
					goto done_classify;
				}
				foreach(lc, query->distinctClause)
				{
					SortGroupClause *dc = lfirst_node(SortGroupClause, lc);
					TargetEntry *tle = get_sortgroupclause_tle(dc, query->targetList);

					glist = lappend(glist, tle->expr);
				}
			}

			/* Collect all Aggrefs across targetList, havingQual, and sortClause */
			memset(&actx, 0, sizeof(actx));
			(void) collect_aggs_walker((Node *) query->targetList, &actx);
			if (!actx.unsupported && query->havingQual != NULL)
				(void) collect_aggs_walker(query->havingQual, &actx);
			if (actx.unsupported)
			{
				unsup_reason = actx.reason;
				goto done_classify;
			}

			/* Populate group metadata */
			oldc = MemoryContextSwitchTo(vcxt);
			v->ngroups = list_length(glist);
			if (v->ngroups > 0)
			{
				v->group_exprs = palloc(sizeof(Expr *) * v->ngroups);
				v->group_types = palloc(sizeof(Oid) * v->ngroups);
				v->group_typmods = palloc(sizeof(int32) * v->ngroups);
				v->group_colls = palloc(sizeof(Oid) * v->ngroups);
				v->group_lens = palloc(sizeof(int16) * v->ngroups);
				v->group_byvals = palloc(sizeof(bool) * v->ngroups);
				v->group_outfns = palloc(sizeof(FmgrInfo) * v->ngroups);
			}
			MemoryContextSwitchTo(oldc);

			gidx = 0;
			foreach(lc, glist)
			{
				Expr	   *ge = (Expr *) lfirst(lc);
				Oid			gtyp = exprType((Node *) ge);
				Oid			gcoll = exprCollation((Node *) ge);
				Oid			outfn;
				bool		varlena;

				if (!ivm_type_has_canonical_text(gtyp, gcoll))
				{
					unsup_reason = "GROUP BY / DISTINCT type or collation has non-canonical text equality";
					goto done_classify;
				}
				get_typlenbyval(gtyp, &v->group_lens[gidx], &v->group_byvals[gidx]);
				getTypeOutputInfo(gtyp, &outfn, &varlena);
				oldc = MemoryContextSwitchTo(vcxt);
				v->group_exprs[gidx] = copyObject(ge);
				v->group_types[gidx] = gtyp;
				v->group_typmods[gidx] = exprTypmod((Node *) ge);
				v->group_colls[gidx] = gcoll;
				fmgr_info_cxt(outfn, &v->group_outfns[gidx], vcxt);
				MemoryContextSwitchTo(oldc);
				gidx++;
			}

			/* Populate aggregate metadata */
			oldc = MemoryContextSwitchTo(vcxt);
			v->naggs = list_length(actx.aggs);
			if (v->naggs > 0)
				v->aggs = palloc0(sizeof(IvmSqlAggMeta) * v->naggs);
			MemoryContextSwitchTo(oldc);

			i = 0;
			foreach(lc, actx.aggs)
			{
				Aggref	   *a = lfirst_node(Aggref, lc);
				const char *areason = NULL;

				if (!classify_aggref(a, &v->aggs[i], vcxt, &areason))
				{
					unsup_reason = areason;
					goto done_classify;
				}
				if (v->aggs[i].kind == IVM_SAGG_COUNT_DISTINCT &&
					!ivm_type_has_canonical_text(v->aggs[i].arg_type, v->aggs[i].arg_coll))
				{
					unsup_reason = "COUNT(DISTINCT) type or collation has non-canonical text equality";
					goto done_classify;
				}
				i++;
			}

			/* Build synthetic output-input TupleDesc: [groups..., aggs...] */
			{
				int			natts = v->ngroups + v->naggs;
				TupleDesc	td;

				oldc = MemoryContextSwitchTo(vcxt);
				td = CreateTemplateTupleDesc(natts);
				for (i = 0; i < v->ngroups; i++)
				{
					TupleDescInitEntry(td, (AttrNumber) (i + 1), NULL, v->group_types[i], v->group_typmods[i], 0);
					TupleDescAttr(td, i)->attcollation = v->group_colls[i];
				}
				for (i = 0; i < v->naggs; i++)
				{
					TupleDescInitEntry(td, (AttrNumber) (v->ngroups + i + 1), NULL, v->aggs[i].agg_type, -1, 0);
					TupleDescAttr(td, v->ngroups + i)->attcollation = v->aggs[i].agg_coll;
				}
#if PG_VERSION_NUM >= 190000
				TupleDescFinalize(td);
#endif
				v->out_in_desc = td;
				v->out_in_slot = MakeSingleTupleTableSlot(td, &TTSOpsVirtual);
				v->out_econtext = CreateStandaloneExprContext();
				v->proj_states = palloc(sizeof(ExprState *) * v->ncols);
				if (v->nsort > 0)
					v->sort_states = palloc(sizeof(ExprState *) * v->nsort);
				MemoryContextSwitchTo(oldc);
			}

			/* Rewrite & compile SELECT projections, HAVING, and ORDER BY against out_in_slot */
			{
				RewriteOutCtx rctx = {v, false};
				int			c = 0;

				foreach(lc, query->targetList)
				{
					TargetEntry *tle = lfirst_node(TargetEntry, lc);
					Expr	   *rew;

					if (tle->resjunk)
						continue;
					rew = (Expr *) rewrite_out_mutator((Node *) tle->expr, &rctx);
					if (rctx.failed)
					{
						unsup_reason = "SELECT expression references ungrouped column";
						goto done_classify;
					}
					rew = (Expr *) expression_planner((Expr *) copyObject(rew));
					oldc = MemoryContextSwitchTo(vcxt);
					v->proj_states[c++] = ExecInitExpr(copyObject(rew), NULL);
					MemoryContextSwitchTo(oldc);
				}

				if (query->havingQual != NULL)
				{
					Expr	   *hrew = (Expr *) rewrite_out_mutator(query->havingQual, &rctx);
					List	   *hq;

					if (rctx.failed)
					{
						unsup_reason = "HAVING expression references ungrouped column";
						goto done_classify;
					}
					hq = make_ands_implicit((Expr *) expression_planner((Expr *) copyObject(hrew)));
					oldc = MemoryContextSwitchTo(vcxt);
					v->having_state = ExecInitQual(copyObject(hq), NULL);
					MemoryContextSwitchTo(oldc);
				}

				i = 0;
				foreach(lc, query->sortClause)
				{
					SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
					TargetEntry *tle = get_sortgroupclause_tle(sc, query->targetList);
					Expr	   *srew = (Expr *) rewrite_out_mutator((Node *) tle->expr, &rctx);

					if (rctx.failed)
					{
						unsup_reason = "ORDER BY expression references ungrouped column";
						goto done_classify;
					}
					srew = (Expr *) expression_planner((Expr *) copyObject(srew));
					oldc = MemoryContextSwitchTo(vcxt);
					v->sort_states[i++] = ExecInitExpr(copyObject(srew), NULL);
					MemoryContextSwitchTo(oldc);
				}
			}

			/* Compile row-level evaluation: scan_slot (SINGLE_AGG) vs join_base_query (JOIN_AGG) */
			if (v->mode == IVM_SQL_SINGLE_AGG)
			{
				RangeTblEntry *rA = rt_fetch(rtA, query->rtable);
				RemapVarnoCtx mctx = {rtA, 1, false};
				List	   *wquals = NIL;

				oldc = MemoryContextSwitchTo(vcxt);
				v->scan_slot = MakeSingleTupleTableSlot(v->rels[0].tupdesc, &TTSOpsHeapTuple);
				v->scan_econtext = CreateStandaloneExprContext();
				if (v->ngroups > 0)
					v->group_states = palloc(sizeof(ExprState *) * v->ngroups);
				MemoryContextSwitchTo(oldc);

				/* RLS securityQuals MUST evaluate BEFORE untrusted user WHERE quals (security barrier). */
				if (rA->securityQuals != NIL)
				{
					List	   *squals = flatten_security_quals(rA->securityQuals, &mctx);

					if (mctx.foreign_var)
					{
						unsup_reason = "RLS securityQuals reference non-target RTE";
						goto done_classify;
					}
					wquals = list_concat(wquals, squals);
				}
				if (query->jointree->quals != NULL)
				{
					Node	   *qnode = remap_varno_mutator(copyObject(query->jointree->quals), &mctx);

					if (mctx.foreign_var)
					{
						unsup_reason = "WHERE references non-target RTE";
						goto done_classify;
					}
					wquals = list_concat(wquals, make_ands_implicit((Expr *) expression_planner((Expr *) qnode)));
				}
				if (wquals != NIL)
				{
					oldc = MemoryContextSwitchTo(vcxt);
					v->where_state = ExecInitQual(copyObject(wquals), NULL);
					MemoryContextSwitchTo(oldc);
				}

				for (i = 0; i < v->ngroups; i++)
				{
					Node	   *gn = remap_varno_mutator((Node *) copyObject(v->group_exprs[i]), &mctx);
					Expr	   *gp;

					if (mctx.foreign_var)
					{
						unsup_reason = "GROUP BY references non-target RTE";
						goto done_classify;
					}
					gp = (Expr *) expression_planner((Expr *) gn);
					oldc = MemoryContextSwitchTo(vcxt);
					v->group_states[i] = ExecInitExpr(copyObject(gp), NULL);
					MemoryContextSwitchTo(oldc);
				}

				for (i = 0; i < v->naggs; i++)
				{
					IvmSqlAggMeta *am = &v->aggs[i];

					if (am->arg_expr != NULL)
					{
						Node	   *an = remap_varno_mutator((Node *) copyObject(am->arg_expr), &mctx);
						Expr	   *ap;

						if (mctx.foreign_var)
						{
							unsup_reason = "aggregate arg references non-target RTE";
							goto done_classify;
						}
						ap = (Expr *) expression_planner((Expr *) an);
						oldc = MemoryContextSwitchTo(vcxt);
						am->arg_state = ExecInitExpr(copyObject(ap), NULL);
						MemoryContextSwitchTo(oldc);
					}
					if (am->filter_expr != NULL)
					{
						Node	   *fn = remap_varno_mutator((Node *) copyObject(am->filter_expr), &mctx);
						List	   *fq;

						if (mctx.foreign_var)
						{
							unsup_reason = "FILTER references non-target RTE";
							goto done_classify;
						}
						fq = make_ands_implicit((Expr *) expression_planner((Expr *) fn));
						oldc = MemoryContextSwitchTo(vcxt);
						am->filter_state = ExecInitQual(copyObject(fq), NULL);
						MemoryContextSwitchTo(oldc);
					}
				}
			}
			else
			{
				/* IVM_SQL_JOIN_AGG: build join_base_query projecting [groups..., agg_args & filters...] */
				RangeTblEntry *rA = rt_fetch(rtA, query->rtable);
				RangeTblEntry *rB = rt_fetch(rtB, query->rtable);
				Query	   *bq;
				List	   *btl = NIL;
				AttrNumber	resno = 1;

				for (i = 0; i < 2; i++)
				{
					RangeTblEntry *r = (i == 0) ? rA : rB;
					int			ridx = (i == 0) ? rtA : rtB;

					if (r->securityQuals != NIL)
					{
						RemapVarnoCtx rctx = {ridx, 1, false};
						List	   *qlist = flatten_security_quals(r->securityQuals, &rctx);

						if (rctx.foreign_var)
						{
							unsup_reason = "RLS policy references another table";
							goto done_classify;
						}
						if (qlist != NIL)
						{
							oldc = MemoryContextSwitchTo(vcxt);
							v->rels[i].rls_state = ExecInitQual(copyObject(qlist), NULL);
							MemoryContextSwitchTo(oldc);
						}
					}
				}

				bq = copyObject(query);
				bq->hasAggs = false;
				bq->groupClause = NIL;
				bq->havingQual = NULL;
				bq->sortClause = NIL;
				bq->limitCount = NULL;
				bq->limitOffset = NULL;
				bq->distinctClause = NIL;
#if PG_VERSION_NUM >= 180000
				bq->hasGroupRTE = false;
				foreach(lc, bq->rtable)
				{
					RangeTblEntry *grte = lfirst_node(RangeTblEntry, lc);

					if (grte->rtekind == RTE_GROUP)
					{
						grte->rtekind = RTE_RESULT;
						grte->groupexprs = NIL;
					}
				}
#endif
				for (i = 0; i < v->ngroups; i++)
					btl = lappend(btl, makeTargetEntry((Expr *) copyObject(v->group_exprs[i]), resno++, NULL, false));
				for (i = 0; i < v->naggs; i++)
				{
					IvmSqlAggMeta *am = &v->aggs[i];

					if (am->arg_expr != NULL)
					{
						am->join_arg_col = resno;
						btl = lappend(btl, makeTargetEntry((Expr *) copyObject(am->arg_expr), resno++, NULL, false));
					}
					if (am->filter_expr != NULL)
					{
						am->join_filter_col = resno;
						btl = lappend(btl, makeTargetEntry((Expr *) copyObject(am->filter_expr), resno++, NULL, false));
					}
				}
				bq->targetList = btl;
				oldc = MemoryContextSwitchTo(vcxt);
				v->join_base_query = copyObject(bq);
				MemoryContextSwitchTo(oldc);
			}
		}

		/* =================================================================
		 * 4. Watch all leaf relations in KyberRingShmem BEFORE hydration!
		 * =================================================================
		 */
		KyberRingSetEnabled(MyDatabaseId, true);
		for (i = 0; i < v->nrels; i++)
		{
			int			p;

			for (p = 0; p < v->rels[i].nparts; p++)
				KyberRingWatchRel(MyDatabaseId, v->rels[i].relids[p], v->rels[i].relnumbers[p]);
		}
		pg_memory_barrier();
		v->watched_from = U64FromFullTransactionId(ReadNextFullTransactionId());
		KyberRingNoteSettleXid(v->watched_from);

		/* =================================================================
		 * 5. Hydrate initial Z-Set state (2-round settle logic from #9)
		 * =================================================================
		 */
		for (round = 0; round < 2; round++)
		{
			bool		stale = false;
			bool		cap_exceeded = false;
			Snapshot	snap;

			ivm_sql_reset_state(v);
			pg_memory_barrier();
			v->csn = KyberRingLatestCSN();
			pg_memory_barrier();
			v->ring_pos = KyberRingWritePos();
			pg_memory_barrier();

			snap = GetTransactionSnapshot();
			PushActiveSnapshot(snap);
			snap = GetActiveSnapshot();

			if (v->mode == IVM_SQL_SINGLE_AGG)
			{
				int			p;

				for (p = 0; p < v->rels[0].nparts && !cap_exceeded; p++)
				{
					Relation	prel = table_open(v->rels[0].relids[p], AccessShareLock);
					TupleTableSlot *scan_slot = table_slot_create(prel, NULL);
					TableScanDesc scan;

#if PG_VERSION_NUM >= 190000
					scan = table_beginscan(prel, snap, 0, NULL, 0);
#else
					scan = table_beginscan(prel, snap, 0, NULL);
#endif
					while (table_scan_getnextslot(scan, ForwardScanDirection, scan_slot))
					{
						bool		shouldFree = false;
						HeapTuple	ht = ExecFetchSlotHeapTuple(scan_slot, false, &shouldFree);

						if (!ivm_sql_apply_single_tuple(v, ht, +1, NULL))
						{
							if (shouldFree)
								heap_freetuple(ht);
							cap_exceeded = true;
							break;
						}
						if (shouldFree)
							heap_freetuple(ht);
					}
					table_endscan(scan);
					ExecDropSingleTupleTableSlot(scan_slot);
					table_close(prel, AccessShareLock);
				}
			}
			else
			{
				/* Hydrate 2-table INNER JOIN via join_base_query at snap */
				Query	   *hq = copyObject(v->join_base_query);

				if (!run_join_query(v, hq, NULL, snap, 0, false, NULL))
					cap_exceeded = true;
			}
			if (!cap_exceeded && !ivm_sql_finalize_batch(v))
				cap_exceeded = true;

			if (!cap_exceeded)
			{
				const TransactionId *xip = snap->takenDuringRecovery ? snap->subxip : snap->xip;
				int			nxip = snap->takenDuringRecovery ? snap->subxcnt : snap->xcnt;
				uint64		next = U64FromFullTransactionId(ReadNextFullTransactionId());
				uint64		fx;

				oldc = MemoryContextSwitchTo(vcxt);
				v->horizon = true;
				v->horizon_xmax = kyber_full_xid_near(snap->xmax, next);
				v->horizon_nxip = nxip;
				v->horizon_xip = palloc(sizeof(uint64) * Max(nxip, 1));
				for (i = 0; i < nxip; i++)
					v->horizon_xip[i] = kyber_full_xid_near(xip[i], next);
				v->nunseen = 0;
				if (v->watched_from > v->horizon_xmax && v->watched_from - v->horizon_xmax > 1024)
					stale = true;
				else
				{
					v->unseen = palloc(sizeof(uint64) * (nxip + (v->watched_from > v->horizon_xmax ? v->watched_from - v->horizon_xmax : 0) + 1));
					for (i = 0; i < nxip; i++)
						stale |= ivm_sql_note_unseen(v, v->horizon_xip[i]);
					for (fx = v->horizon_xmax; fx < v->watched_from; fx++)
						stale |= ivm_sql_note_unseen(v, fx);
				}
				MemoryContextSwitchTo(oldc);
			}
			PopActiveSnapshot();

			if (cap_exceeded)
			{
				unsup_reason = "result exceeded IVM memory cap";
				goto done_classify;
			}
			if (round == 0 && (stale || v->nunseen > 0))
			{
				TimestampTz deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), 250);
				int			u;

				for (u = 0; u < v->nunseen; u++)
					while (TransactionIdIsInProgress((TransactionId) v->unseen[u]) && GetCurrentTimestamp() < deadline)
					{
						CHECK_FOR_INTERRUPTS();
						pg_usleep(1000);
					}
				continue;
			}
			if (stale)
				ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
								errmsg("kyber.ivm_sql_register: concurrent pre-watch commit raced with hydration scan")));
			break;
		}

		v->deltas_applied = 0;

		/* Materialize initial JSON result inside the same role/settings subtransaction! */
		oldc = MemoryContextSwitchTo(outer_cxt);
		initStringInfo(&out);
		appendStringInfo(&out, "{\"supported\":true,\"mode\":\"ivm\",\"view_id\":" INT64_FORMAT ",\"rel_oids\":[", view_id);
		{
			bool		first_oid = true;
			int			p;

			for (i = 0; i < v->nrels; i++)
				for (p = 0; p < v->rels[i].nparts; p++)
				{
					appendStringInfo(&out, "%s%u", first_oid ? "" : ",", v->rels[i].relids[p]);
					first_oid = false;
				}
		}
		appendStringInfoString(&out, "],");
		ivm_sql_append_result(&out, v);
		appendStringInfoChar(&out, '}');
		MemoryContextSwitchTo(oldc);

done_classify:
		;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(outer_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		kyber_session_run_end(&run);
		if (vcxt != NULL)
			MemoryContextDelete(vcxt);
		ReThrowError(edata);
	}
	PG_END_TRY();
	kyber_session_run_end(&run);

	if (unsup_reason != NULL)
	{
		if (vcxt != NULL)
			MemoryContextDelete(vcxt);
		PG_RETURN_TEXT_P(unsupported_json(unsup_reason));
	}

	/* Commit the view into the session-persistent ivm_sql_views registry */
	{
		IvmSqlSlot *slot;
		bool		found;

		slot = (IvmSqlSlot *) hash_search(ivm_sql_views, &view_id, HASH_FIND, NULL);
		if (slot != NULL)
		{
			if (slot->view && slot->view->cxt)
				MemoryContextDelete(slot->view->cxt);
			hash_search(ivm_sql_views, &view_id, HASH_REMOVE, NULL);
		}
		MemoryContextSetParent(vcxt, ivm_sql_top_cxt);
		slot = (IvmSqlSlot *) hash_search(ivm_sql_views, &view_id, HASH_ENTER, &found);
		slot->view = v;
	}

	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

/* =========================================================================
 * kyber.ivm_sql_sync(view_id bigint) -> JSON
 * =========================================================================
 */

PG_FUNCTION_INFO_V1(kyber_ivm_sql_sync);
Datum
kyber_ivm_sql_sync(PG_FUNCTION_ARGS)
{
	int64		view_id;
	IvmSqlSlot *slot;
	IvmSqlView *v;
	MemoryContext outer_cxt = CurrentMemoryContext;
	KyberSessionRun run;
	StringInfoData out;
	int			txns_applied = 0;
	int			rows_applied = 0;
	bool		overrun = false;

	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("kyber.ivm_sql_sync: view_id must not be NULL")));
	if (IsolationUsesXactSnapshot())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_sql_sync runs at READ COMMITTED")));
	view_id = PG_GETARG_INT64(0);

	ensure_ivm_sql_registry();
	slot = (IvmSqlSlot *) hash_search(ivm_sql_views, &view_id, HASH_FIND, NULL);
	if (slot == NULL || slot->view == NULL)
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT),
						errmsg("kyber IVM SQL view %lld not found", (long long) view_id)));
	v = slot->view;

	initStringInfo(&out);

	kyber_session_run_begin(&run, v->as_role);
	PG_TRY();
	{
		uint64		next = U64FromFullTransactionId(ReadNextFullTransactionId());
		uint64		clear_at = 0;
		int			u;
		char	   *readbuf;
		Size		got = 0;
		Size		off = 0;
		MemoryContext oldc;

		ivm_apply_settings(v->nsettings, v->settings);

		if (v->poisoned || RecoveryInProgress() || !ivm_sql_lock_and_verify_rels(v))
			overrun = true;

		if (!overrun && v->horizon && next - v->horizon_xmax > (UINT64CONST(1) << 30))
			v->horizon = false;
		else if (!overrun && v->horizon && KyberRingCommitting() == 0)
		{
			pg_memory_barrier();
			clear_at = KyberRingWritePos();
		}
		for (u = 0; !overrun && u < v->nunseen;)
		{
			TransactionId x = (TransactionId) v->unseen[u];

			if (TransactionIdIsInProgress(x))
				u++;
			else if (TransactionIdDidCommit(x))
			{
				overrun = true;
				break;
			}
			else
				v->unseen[u] = v->unseen[--v->nunseen];
		}

		if (!overrun && v->mode == IVM_SQL_SINGLE_AGG)
		{
			uint64		try_pos = v->ring_pos;
			uint64		target_pos = KyberRingWritePos();
			uint64		new_csn = v->csn;

			readbuf = (char *) palloc(2 * 1024 * 1024);
			got = KyberRingRead(&try_pos, readbuf, 2 * 1024 * 1024, &overrun);
			/* If more than 2MB of ring data is unread, bail to overrun so we never miss a later DDL/TRUNCATE frame. */
			if (!overrun && try_pos < target_pos)
				overrun = true;
			/* Pass 1: pre-scan ALL frames for DDL / OVERFLOW / COARSE / unseen before evaluating or detoasting any tuple! */
			off = 0;
			while (!overrun && off + sizeof(KyberRingTxnHeader) <= got)
			{
				KyberRingTxnHeader hdr;
				const char *p;
				uint32		i;

				memcpy(&hdr, readbuf + off, sizeof(hdr));
				if (hdr.magic != KYBER_RING_MAGIC || hdr.total_len == 0 || off + hdr.total_len > got)
					break;
				if (hdr.flags & (KYBER_TXN_FLAG_DDL | KYBER_TXN_FLAG_OVERFLOW))
				{
					overrun = true;
					break;
				}
				if (hdr.dboid == MyDatabaseId && ivm_sql_is_unseen(v, hdr.xid))
				{
					overrun = true;
					break;
				}
				if (hdr.dboid == MyDatabaseId && hdr.nchanges > 0 && !(v->horizon && ivm_sql_scan_showed(v, hdr.xid)))
				{
					p = readbuf + off + MAXALIGN(sizeof(KyberRingTxnHeader)) +
						MAXALIGN((Size) hdr.nhits * sizeof(uint64));
					for (i = 0; i < hdr.nchanges; i++)
					{
						KyberRingChangeHeader ch;

						memcpy(&ch, p, sizeof(ch));
						p += MAXALIGN(sizeof(KyberRingChangeHeader)) + MAXALIGN(ch.old_len) + MAXALIGN(ch.new_len);
						if (watched_rel_matches(&v->rels[0], ch.relid, ch.relnumber) && ch.op == KYBER_OP_COARSE)
						{
							overrun = true;
							break;
						}
					}
				}
				off += hdr.total_len;
			}
			/* Pass 2: apply clean frames */
			off = 0;
			while (!overrun && off + sizeof(KyberRingTxnHeader) <= got)
			{
				KyberRingTxnHeader hdr;
				const char *p;
				uint32		i;

				memcpy(&hdr, readbuf + off, sizeof(hdr));
				if (hdr.magic != KYBER_RING_MAGIC || hdr.total_len == 0 || off + hdr.total_len > got)
					break;
				new_csn = hdr.csn;
				if (hdr.dboid == MyDatabaseId && hdr.nchanges > 0 && !(v->horizon && ivm_sql_scan_showed(v, hdr.xid)))
				{
					txns_applied++;
					p = readbuf + off + MAXALIGN(sizeof(KyberRingTxnHeader)) +
						MAXALIGN((Size) hdr.nhits * sizeof(uint64));
					for (i = 0; i < hdr.nchanges; i++)
					{
						KyberRingChangeHeader ch;
						const char *old_ptr;
						const char *new_ptr;

						memcpy(&ch, p, sizeof(ch));
						p += MAXALIGN(sizeof(KyberRingChangeHeader));
						old_ptr = p;
						p += MAXALIGN(ch.old_len);
						new_ptr = p;
						p += MAXALIGN(ch.new_len);

						if (!watched_rel_matches(&v->rels[0], ch.relid, ch.relnumber))
							continue;
						if (ch.old_len >= SizeofHeapTupleHeader)
						{
							HeapTupleData ht;
							bool		matched = false;

							memset(&ht, 0, sizeof(ht));
							ht.t_len = ch.old_len;
							ht.t_data = (HeapTupleHeader) old_ptr;
							if (!ivm_sql_apply_single_tuple(v, &ht, -1, &matched))
							{
								overrun = true;
								break;
							}
							if (matched)
								rows_applied++;
						}
						if (ch.new_len >= SizeofHeapTupleHeader)
						{
							HeapTupleData ht;
							bool		matched = false;

							memset(&ht, 0, sizeof(ht));
							ht.t_len = ch.new_len;
							ht.t_data = (HeapTupleHeader) new_ptr;
							if (!ivm_sql_apply_single_tuple(v, &ht, +1, &matched))
							{
								overrun = true;
								break;
							}
							if (matched)
								rows_applied++;
						}
					}
				}
				off += hdr.total_len;
			}
			pfree(readbuf);
			if (!overrun && !ivm_sql_finalize_batch(v))
				overrun = true;
			if (!overrun)
			{
				v->ring_pos = try_pos;
				v->csn = new_csn;
				if (clear_at > 0 && v->ring_pos >= clear_at)
					v->horizon = false;
			}
			else
				v->poisoned = true;
		}
		else if (!overrun)
		{
			/*
			 * 2-table INNER JOIN ENR bilinear delta sync:
			 * Establish an exact (ring_delta, snap) cut where every frame in
			 * [start_pos, new_pos) is visible in snap and every commit visible
			 * in snap has already published its frame to the ring.
			 */
			int			attempt;
			bool		synced = false;

			readbuf = (char *) palloc(2 * 1024 * 1024);
			for (attempt = 0; attempt < 3 && !overrun && !synced; attempt++)
			{
				uint64		try_pos = v->ring_pos;
				Snapshot	snap;
				int			spins = 0;
				bool		interleaved = false;
				bool		try_overrun = false;
				int			da_cap = 32,
							db_cap = 32;
				int			nda = 0,
							ndb = 0;
				DeltaTup   *da = palloc(sizeof(DeltaTup) * da_cap);
				DeltaTup   *db = palloc(sizeof(DeltaTup) * db_cap);
				uint64		new_csn = v->csn;
				int			try_txns = 0;

				snap = GetTransactionSnapshot();
				/* Wait for every tx already committed before `snap` to finish AtCommit_KyberRing(). */
				while (KyberRingCommitting() > 0 && spins < 500)
				{
					CHECK_FOR_INTERRUPTS();
					pg_usleep(100);
					spins++;
				}
				if (KyberRingCommitting() > 0)
				{
					pfree(da);
					pfree(db);
					continue;
				}
				pg_memory_barrier();
				{
					uint64		target_pos = KyberRingWritePos();

					got = KyberRingRead(&try_pos, readbuf, 2 * 1024 * 1024, &try_overrun);
					/* Never apply a truncated ring prefix against a newer snapshot — force overrun if >2MB unread! */
					if (try_overrun || try_pos < target_pos)
					{
						overrun = true;
						pfree(da);
						pfree(db);
						break;
					}
				}

				off = 0;
				while (off + sizeof(KyberRingTxnHeader) <= got)
				{
					KyberRingTxnHeader hdr;
					const char *p;
					uint32		i;

					memcpy(&hdr, readbuf + off, sizeof(hdr));
					if (hdr.magic != KYBER_RING_MAGIC || hdr.total_len == 0 || off + hdr.total_len > got)
						break;
					if (hdr.flags & (KYBER_TXN_FLAG_DDL | KYBER_TXN_FLAG_OVERFLOW))
					{
						overrun = true;
						break;
					}
					/* If a frame committed AFTER `snap`, retry with a newer snapshot so ring & snap align! */
					if (TransactionIdIsNormal(hdr.xid) && XidInMVCCSnapshot(hdr.xid, snap))
					{
						interleaved = true;
						break;
					}
					new_csn = hdr.csn;
					if (hdr.dboid == MyDatabaseId && ivm_sql_is_unseen(v, hdr.xid))
					{
						overrun = true;
						break;
					}
					if (hdr.dboid == MyDatabaseId && hdr.nchanges > 0 && !(v->horizon && ivm_sql_scan_showed(v, hdr.xid)))
					{
						try_txns++;
						p = readbuf + off + MAXALIGN(sizeof(KyberRingTxnHeader)) +
							MAXALIGN((Size) hdr.nhits * sizeof(uint64));
						for (i = 0; i < hdr.nchanges; i++)
						{
							KyberRingChangeHeader ch;
							const char *old_ptr;
							const char *new_ptr;
							bool		is_a,
										is_b;

							memcpy(&ch, p, sizeof(ch));
							p += MAXALIGN(sizeof(KyberRingChangeHeader));
							old_ptr = p;
							p += MAXALIGN(ch.old_len);
							new_ptr = p;
							p += MAXALIGN(ch.new_len);

							is_a = watched_rel_matches(&v->rels[0], ch.relid, ch.relnumber);
							is_b = !is_a && watched_rel_matches(&v->rels[1], ch.relid, ch.relnumber);
							if (!is_a && !is_b)
								continue;
							if (ch.op == KYBER_OP_COARSE)
							{
								overrun = true;
								break;
							}
							if (ch.old_len >= SizeofHeapTupleHeader)
							{
								HeapTupleData ht;
								HeapTuple	cp;

								memset(&ht, 0, sizeof(ht));
								ht.t_len = ch.old_len;
								ht.t_data = (HeapTupleHeader) old_ptr;
								cp = heap_copytuple(&ht);
								if (is_a)
								{
									if (nda >= IVM_SQL_MAX_DELTA_TUPS)
									{
										overrun = true;
										break;
									}
									if (nda >= da_cap)
									{
										da_cap *= 2;
										da = repalloc(da, sizeof(DeltaTup) * da_cap);
									}
									da[nda].tup = cp;
									da[nda].weight = -1;
									nda++;
								}
								else
								{
									if (ndb >= IVM_SQL_MAX_DELTA_TUPS)
									{
										overrun = true;
										break;
									}
									if (ndb >= db_cap)
									{
										db_cap *= 2;
										db = repalloc(db, sizeof(DeltaTup) * db_cap);
									}
									db[ndb].tup = cp;
									db[ndb].weight = -1;
									ndb++;
								}
							}
							if (ch.new_len >= SizeofHeapTupleHeader)
							{
								HeapTupleData ht;
								HeapTuple	cp;

								memset(&ht, 0, sizeof(ht));
								ht.t_len = ch.new_len;
								ht.t_data = (HeapTupleHeader) new_ptr;
								cp = heap_copytuple(&ht);
								if (is_a)
								{
									if (nda >= IVM_SQL_MAX_DELTA_TUPS)
									{
										overrun = true;
										break;
									}
									if (nda >= da_cap)
									{
										da_cap *= 2;
										da = repalloc(da, sizeof(DeltaTup) * da_cap);
									}
									da[nda].tup = cp;
									da[nda].weight = +1;
									nda++;
								}
								else
								{
									if (ndb >= IVM_SQL_MAX_DELTA_TUPS)
									{
										overrun = true;
										break;
									}
									if (ndb >= db_cap)
									{
										db_cap *= 2;
										db = repalloc(db, sizeof(DeltaTup) * db_cap);
									}
									db[ndb].tup = cp;
									db[ndb].weight = +1;
									ndb++;
								}
							}
						}
					}
					if (overrun)
						break;
					off += hdr.total_len;
				}

				if (!overrun && !interleaved)
				{
					/* Exact consistent cut! Execute bilinear ENR join at `snap`. */
					PushActiveSnapshot(snap);
					if (!ivm_sql_apply_join_deltas(v, da, nda, db, ndb, GetActiveSnapshot(), &rows_applied))
						overrun = true;
					PopActiveSnapshot();
					if (!overrun)
					{
						v->ring_pos = try_pos;
						v->csn = new_csn;
						txns_applied = try_txns;
						if (clear_at > 0 && v->ring_pos >= clear_at)
							v->horizon = false;
						synced = true;
					}
				}
				{
					int			k;

					for (k = 0; k < nda; k++)
						heap_freetuple(da[k].tup);
					for (k = 0; k < ndb; k++)
						heap_freetuple(db[k].tup);
					pfree(da);
					pfree(db);
				}
			}
			pfree(readbuf);
			if (!synced && !overrun)
				overrun = true;
			if (overrun)
				v->poisoned = true;
		}

		/* Format result JSON inside the role/settings context (output functions respect TimeZone, DateStyle, etc.) */
		oldc = MemoryContextSwitchTo(outer_cxt);
		appendStringInfo(&out,
						 "{\"view_id\":" INT64_FORMAT
						 ",\"mode\":\"ivm\",\"txns\":%d,\"rows_applied\":%d,\"overrun\":%s,\"total_deltas\":" UINT64_FORMAT ",",
						 view_id, txns_applied, rows_applied,
						 overrun ? "true" : "false", v->deltas_applied);
		if (overrun)
			appendStringInfo(&out, "\"cols\":[],\"rows\":[],\"csn\":" UINT64_FORMAT "}", v->csn);
		else
		{
			ivm_sql_append_result(&out, v);
			appendStringInfoChar(&out, '}');
		}
		MemoryContextSwitchTo(oldc);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		v->poisoned = true;
		MemoryContextSwitchTo(outer_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		kyber_session_run_end(&run);
		ReThrowError(edata);
	}
	PG_END_TRY();
	kyber_session_run_end(&run);

	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

PG_FUNCTION_INFO_V1(kyber_ivm_sql_unregister);
Datum
kyber_ivm_sql_unregister(PG_FUNCTION_ARGS)
{
	int64		view_id;
	IvmSqlSlot *slot;

	if (PG_ARGISNULL(0))
		PG_RETURN_VOID();
	view_id = PG_GETARG_INT64(0);

	if (ivm_sql_views == NULL)
		PG_RETURN_VOID();
	slot = (IvmSqlSlot *) hash_search(ivm_sql_views, &view_id, HASH_FIND, NULL);
	if (slot != NULL)
	{
		if (slot->view && slot->view->cxt)
			MemoryContextDelete(slot->view->cxt);
		hash_search(ivm_sql_views, &view_id, HASH_REMOVE, NULL);
	}
	PG_RETURN_VOID();
}

#else							/* !HAVE_KYBER_CORE */

PG_FUNCTION_INFO_V1(kyber_ivm_sql_register);
Datum
kyber_ivm_sql_register(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text("{\"supported\":false,\"reason\":\"Gear 2 Commit Ring not available\"}"));
}

PG_FUNCTION_INFO_V1(kyber_ivm_sql_sync);
Datum
kyber_ivm_sql_sync(PG_FUNCTION_ARGS)
{
	int64		view_id = PG_GETARG_INT64(0);
	StringInfoData out;

	initStringInfo(&out);
	appendStringInfo(&out, "{\"view_id\":" INT64_FORMAT ",\"mode\":\"ivm\",\"overrun\":true,\"cols\":[],\"rows\":[],\"csn\":0}", view_id);
	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

PG_FUNCTION_INFO_V1(kyber_ivm_sql_unregister);
Datum
kyber_ivm_sql_unregister(PG_FUNCTION_ARGS)
{
	PG_RETURN_VOID();
}

#endif							/* HAVE_KYBER_CORE */
