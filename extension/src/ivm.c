/*
 * ivm.c: Template-Centric Parameter Inversion (SUBS ENR + Delta Join) and
 * Postgres-Native Z-Set Algebraic IVM (COUNT / SUM / AVG / GROUP BY).
 *
 * Works on BOTH Gear 1 (vanilla Postgres 14-19) and Gear 2 (patched PG 18.7,
 * reading old/new HeapTuples straight from KyberRingShmem in O(|delta|)!).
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
#include "access/table.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "optimizer/optimizer.h"
#include "parser/analyze.h"
#include "parser/parser.h"
#include "port/atomics.h"
#include "storage/procarray.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/queryenvironment.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

#include "kyber.h"

/* =========================================================================
 * PART 1: Template-Centric Parameter Inversion (SUBS ENR + Delta Join)
 *
 * kyber.ivm_delta_join(delta_sql text, sub_ids bigint[], sub_params text[],
 *                      delta_keys text[])
 *   -> TABLE(sub_id bigint, row_json text)
 *
 * Registers two Postgres Ephemeral Named Relations (ENRs):
 *   _kyber_subs(sub_id bigint, param text)
 *   _kyber_delta(key text)
 * and executes delta_sql ONCE via Postgres's own planner & executor.
 * Turns 100,000 individual RLS/parameterized reruns into 1 hash/index join!
 * =========================================================================
 */

static EphemeralNamedRelation
make_subs_enr(ArrayType *sub_ids_arr, ArrayType *sub_params_arr)
{
	Datum	   *id_elems;
	bool	   *id_nulls;
	int			nids;
	Datum	   *p_elems;
	bool	   *p_nulls;
	int			nparams;
	TupleDesc	td;
	Tuplestorestate *ts;
	EphemeralNamedRelation enr;
	int			i;

	deconstruct_array(sub_ids_arr, INT8OID, sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE, &id_elems, &id_nulls, &nids);
	deconstruct_array_builtin(sub_params_arr, TEXTOID, &p_elems, &p_nulls, &nparams);
	if (nids != nparams)
		ereport(ERROR, (errcode(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
						errmsg("sub_ids (%d) and sub_params (%d) must have the same length",
							   nids, nparams)));

	td = CreateTemplateTupleDesc(2);
	TupleDescInitEntry(td, (AttrNumber) 1, "sub_id", INT8OID, -1, 0);
	TupleDescInitEntry(td, (AttrNumber) 2, "param", TEXTOID, -1, 0);
#if PG_VERSION_NUM >= 190000
	TupleDescFinalize(td);
#endif
	BlessTupleDesc(td);

	ts = tuplestore_begin_heap(false, false, work_mem);
	for (i = 0; i < nids; i++)
	{
		Datum		vals[2] = {id_elems[i], p_elems[i]};
		bool		nulls[2] = {id_nulls[i], p_nulls[i]};

		tuplestore_putvalues(ts, td, vals, nulls);
	}

	enr = (EphemeralNamedRelation) palloc0(sizeof(EphemeralNamedRelationData));
	enr->md.name = pstrdup("_kyber_subs");
	enr->md.reliddesc = InvalidOid;
	enr->md.tupdesc = td;
	enr->md.enrtype = ENR_NAMED_TUPLESTORE;
	enr->md.enrtuples = (double) nids;
	enr->reldata = ts;
	return enr;
}

static EphemeralNamedRelation
make_delta_enr(ArrayType *delta_keys_arr)
{
	Datum	   *k_elems;
	bool	   *k_nulls;
	int			nkeys;
	TupleDesc	td;
	Tuplestorestate *ts;
	EphemeralNamedRelation enr;
	int			i;

	deconstruct_array_builtin(delta_keys_arr, TEXTOID, &k_elems, &k_nulls, &nkeys);

	td = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(td, (AttrNumber) 1, "key", TEXTOID, -1, 0);
#if PG_VERSION_NUM >= 190000
	TupleDescFinalize(td);
#endif
	BlessTupleDesc(td);

	ts = tuplestore_begin_heap(false, false, work_mem);
	for (i = 0; i < nkeys; i++)
	{
		Datum		vals[1] = {k_elems[i]};
		bool		nulls[1] = {k_nulls[i]};

		tuplestore_putvalues(ts, td, vals, nulls);
	}

	enr = (EphemeralNamedRelation) palloc0(sizeof(EphemeralNamedRelationData));
	enr->md.name = pstrdup("_kyber_delta");
	enr->md.reliddesc = InvalidOid;
	enr->md.tupdesc = td;
	enr->md.enrtype = ENR_NAMED_TUPLESTORE;
	enr->md.enrtuples = (double) nkeys;
	enr->reldata = ts;
	return enr;
}

PG_FUNCTION_INFO_V1(kyber_ivm_delta_join);
Datum
kyber_ivm_delta_join(PG_FUNCTION_ARGS)
{
	char	   *delta_sql;
	ArrayType  *sub_ids_arr;
	ArrayType  *sub_params_arr;
	ArrayType  *delta_keys_arr;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	out_desc;
	Tuplestorestate *out_store;
	MemoryContext oldcxt;
	EphemeralNamedRelation subs_enr;
	EphemeralNamedRelation delta_enr;
	int			rc;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_ARGISNULL(2) || PG_ARGISNULL(3))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("kyber.ivm_delta_join requires non-null arguments")));

	delta_sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
	sub_ids_arr = PG_GETARG_ARRAYTYPE_P(1);
	sub_params_arr = PG_GETARG_ARRAYTYPE_P(2);
	delta_keys_arr = PG_GETARG_ARRAYTYPE_P(3);

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) || !(rsinfo->allowedModes & SFRM_Materialize))
		elog(ERROR, "kyber.ivm_delta_join must be called in FROM");
	if (get_call_result_type(fcinfo, NULL, &out_desc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "kyber.ivm_delta_join must return records");

	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	out_desc = CreateTupleDescCopy(out_desc);
	out_store = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = out_store;
	rsinfo->setDesc = out_desc;
	MemoryContextSwitchTo(oldcxt);

	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "kyber.ivm_delta_join: SPI_connect failed");

	subs_enr = make_subs_enr(sub_ids_arr, sub_params_arr);
	delta_enr = make_delta_enr(delta_keys_arr);

	if (SPI_register_relation(subs_enr) != SPI_OK_REL_REGISTER)
		elog(ERROR, "kyber.ivm_delta_join: failed to register _kyber_subs ENR");
	if (SPI_register_relation(delta_enr) != SPI_OK_REL_REGISTER)
		elog(ERROR, "kyber.ivm_delta_join: failed to register _kyber_delta ENR");

	rc = SPI_execute(delta_sql, true, 0);
	if (rc != SPI_OK_SELECT)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("delta_sql must be a SELECT returning (sub_id, ...)")));

	if (SPI_tuptable != NULL && SPI_processed > 0)
	{
		TupleDesc	td = SPI_tuptable->tupdesc;
		int			natts = td->natts;
		Oid		   *outfns;
		StringInfoData rowbuf;
		uint64		r;
		int			c;

		if (natts < 1)
			ereport(ERROR, (errmsg("delta_sql must return at least sub_id as column 1")));

		outfns = (Oid *) palloc(sizeof(Oid) * natts);
		for (c = 0; c < natts; c++)
		{
			bool		varlena;

			getTypeOutputInfo(TupleDescAttr(td, c)->atttypid, &outfns[c], &varlena);
		}
		initStringInfo(&rowbuf);

		for (r = 0; r < SPI_processed; r++)
		{
			HeapTuple	tup = SPI_tuptable->vals[r];
			bool		sub_null;
			Datum		sub_val = heap_getattr(tup, 1, td, &sub_null);
			int64		sub_id = 0;
			Datum		ovals[2];
			bool		onulls[2] = {false, false};

			if (sub_null)
				continue;
			if (TupleDescAttr(td, 0)->atttypid == INT8OID)
				sub_id = DatumGetInt64(sub_val);
			else if (TupleDescAttr(td, 0)->atttypid == INT4OID)
				sub_id = (int64) DatumGetInt32(sub_val);
			else
			{
				char	   *s = OidOutputFunctionCall(outfns[0], sub_val);

				sub_id = (int64) strtoll(s, NULL, 10);
				pfree(s);
			}

			resetStringInfo(&rowbuf);
			appendStringInfoChar(&rowbuf, '[');
			for (c = 1; c < natts; c++)
			{
				bool		isnull;
				Datum		v = heap_getattr(tup, c + 1, td, &isnull);

				if (c > 1)
					appendStringInfoChar(&rowbuf, ',');
				if (isnull)
					appendStringInfoString(&rowbuf, "null");
				else
				{
					char	   *s = OidOutputFunctionCall(outfns[c], v);

					escape_json(&rowbuf, s);
					pfree(s);
				}
			}
			appendStringInfoChar(&rowbuf, ']');

			ovals[0] = Int64GetDatum(sub_id);
			ovals[1] = CStringGetTextDatum(rowbuf.data);
			tuplestore_putvalues(out_store, out_desc, ovals, onulls);
		}
	}

	SPI_finish();
	PG_RETURN_DATUM((Datum) 0);
}

/* =========================================================================
 * PART 2: Postgres-Native Z-Set Algebraic IVM for COUNT / SUM / AVG / GROUP BY
 *
 * Compiles the WHERE clause using Postgres's own parser/planner/ExecInitQual
 * and evaluates every incoming old_tuple (-1) and new_tuple (+1) using
 * Postgres's own ExecQual — 100% exact Postgres semantics in O(|delta|)!
 * =========================================================================
 */

#define IVM_GROUP_KEY_MAX	256

typedef enum IvmAggKind
{
	IVM_AGG_COUNT = 0,
	IVM_AGG_SUM = 1,
	IVM_AGG_AVG = 2
} IvmAggKind;

typedef struct IvmGroupEntry
{
	char		key[IVM_GROUP_KEY_MAX]; /* NULL-terminated text group key ("" for ungrouped) */
	int64		count;					/* total matching rows in group */
	int64		nonnull_count;			/* matching rows with non-null agg_col */
	double		sum;					/* running sum */
} IvmGroupEntry;

typedef struct IvmAggView
{
	int64		view_id;
	MemoryContext cxt;
	Oid			relid;
#if PG_VERSION_NUM >= 160000
	RelFileNumber relnumber;
#else
	Oid			relnumber;
#endif
	IvmAggKind	kind;
	AttrNumber	group_att;		/* InvalidAttrNumber if no GROUP BY */
	Oid			group_outfn;
	AttrNumber	val_att;		/* InvalidAttrNumber for COUNT(*) */
	Oid			val_type;
	Oid			val_outfn;
	TupleDesc	tupdesc;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *qual_state;		/* NULL if no WHERE clause */
	TupleTableSlot *slot;
	HTAB	   *groups;			/* IvmGroupEntry keyed by key[] */
	uint64		ring_pos;		/* cursor in KyberRingShmem */
	uint64		csn;			/* every commit at or below it is in the groups */

	/*
	 * The hydration scan's snapshot, while the ring may still hold a commit it showed: a commit is visible before its
	 * frame is published, so such a frame can come after ring_pos, and applying it would count its rows twice.
	 */
	bool		horizon;
	uint64		horizon_xmax;	/* full xids */
	int			horizon_nxip;
	uint64	   *horizon_xip;

	/*
	 * The transactions that may have written to the table before it was watched, which the ring never saw, and were
	 * still running at the scan, which did not show them either. One that commits leaves the groups short.
	 */
	uint64		watched_from;	/* the first xid every write of which the ring sees */
	int			nunseen;
	uint64	   *unseen;
	uint64		deltas_applied;
} IvmAggView;

typedef struct IvmViewSlot
{
	int64		view_id;
	IvmAggView *view;
} IvmViewSlot;

static MemoryContext ivm_top_cxt = NULL;
static HTAB *ivm_views = NULL;

static void
ensure_ivm_registry(void)
{
	HASHCTL		ctl;

	if (ivm_views != NULL)
		return;
	ivm_top_cxt = AllocSetContextCreate(TopMemoryContext,
										"kyber ivm views",
										ALLOCSET_DEFAULT_SIZES);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(IvmViewSlot);
	ctl.hcxt = ivm_top_cxt;
	ivm_views = hash_create("kyber ivm views", 32, &ctl,
							HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

#if HAVE_KYBER_CORE
/* Whether the hydration scan's snapshot showed the commit of `xid`, a 32-bit xid as the ring reports it. */
static bool
ivm_scan_showed(IvmAggView *v, TransactionId xid)
{
	uint64		fx = kyber_full_xid_near(xid, v->horizon_xmax);
	int			i;

	if (fx >= v->horizon_xmax)
		return false;
	for (i = 0; i < v->horizon_nxip; i++)
		if (v->horizon_xip[i] == fx)
			return false;
	return true;
}

/*
 * A transaction the hydration scan did not show, which may have written before the table was watched: whether it has
 * committed, leaving the groups short of those writes. One still running is kept, for its commit to be caught.
 */
static bool
ivm_note_unseen(IvmAggView *v, uint64 fx)
{
	TransactionId x = (TransactionId) fx;

	if (fx >= v->watched_from || !TransactionIdIsNormal(x))
		return false;
	/* In progress first: a transaction is committed in pg_xact before it leaves the proc array. */
	if (TransactionIdIsInProgress(x))
	{
		v->unseen[v->nunseen++] = fx;
		return false;
	}
	return TransactionIdDidCommit(x);
}

static bool
ivm_unseen(IvmAggView *v, TransactionId xid)
{
	int			i;

	for (i = 0; i < v->nunseen; i++)
		if ((TransactionId) v->unseen[i] == xid)
			return true;
	return false;
}
#endif

/* The groups as JSON, and the position they are at: the CSN, and the transactions whose commit leaves them stale. */
static void
ivm_append_state(StringInfo out, IvmAggView *v)
{
	HASH_SEQ_STATUS status;
	IvmGroupEntry *ge;
	bool		first = true;
	int			i;

	appendStringInfoString(out, "\"groups\":{");
	hash_seq_init(&status, v->groups);
	while ((ge = (IvmGroupEntry *) hash_seq_search(&status)) != NULL)
	{
		if (!first)
			appendStringInfoChar(out, ',');
		first = false;
		escape_json(out, ge->key);
		if (v->kind == IVM_AGG_COUNT)
			appendStringInfo(out, ":" INT64_FORMAT,
							 AttributeNumberIsValid(v->val_att) ? ge->nonnull_count : ge->count);
		else if (v->kind == IVM_AGG_SUM)
			appendStringInfo(out, ":%.15g", ge->sum);
		else
			appendStringInfo(out, ":%.15g", ge->nonnull_count > 0 ? ge->sum / (double) ge->nonnull_count : 0.0);
	}
	appendStringInfo(out, "},\"csn\":" UINT64_FORMAT, v->csn);
	if (v->nunseen > 0)
	{
		appendStringInfo(out, ",\"settle\":{\"until\":" UINT64_FORMAT ",\"xmax\":" UINT64_FORMAT ",\"xip\":[",
						 v->watched_from, v->watched_from);
		for (i = 0; i < v->nunseen; i++)
			appendStringInfo(out, "%s" UINT64_FORMAT, i > 0 ? "," : "", v->unseen[i]);
		appendStringInfoString(out, "]}");
	}
}

static bool
extract_numeric_double(Datum d, Oid type, Oid outfn, double *out)
{
	switch (type)
	{
		case INT2OID:
			*out = (double) DatumGetInt16(d);
			return true;
		case INT4OID:
			*out = (double) DatumGetInt32(d);
			return true;
		case INT8OID:
			*out = (double) DatumGetInt64(d);
			return true;
		case FLOAT4OID:
			*out = (double) DatumGetFloat4(d);
			return true;
		case FLOAT8OID:
			*out = DatumGetFloat8(d);
			return true;
		default:
			{
				char	   *s = OidOutputFunctionCall(outfn, d);
				char	   *end = NULL;

				*out = strtod(s, &end);
				pfree(s);
				return end != s;
			}
	}
}

/* Apply one tuple with Z-set weight (+1 insert/new, -1 delete/old) using ExecQual! */
static bool
ivm_apply_tuple(IvmAggView *v, HeapTuple tup, int weight,
				char *dirty_key_out, Size dirty_key_sz)
{
	char		gkey[IVM_GROUP_KEY_MAX];
	IvmGroupEntry *ge;
	bool		found;
	bool		val_null = true;
	double		val_num = 0.0;

	if (tup == NULL)
		return false;

	ExecStoreHeapTuple(tup, v->slot, false);
	ResetExprContext(v->econtext);
	v->econtext->ecxt_scantuple = v->slot;

	if (v->qual_state != NULL && !ExecQual(v->qual_state, v->econtext))
		return false;

	/* Extract group key */
	if (AttributeNumberIsValid(v->group_att))
	{
		bool		gnull;
		Datum		gd = slot_getattr(v->slot, v->group_att, &gnull);

		if (gnull)
			strlcpy(gkey, "\x01NULL", sizeof(gkey));
		else
		{
			char	   *gs = OidOutputFunctionCall(v->group_outfn, gd);

			strlcpy(gkey, gs, sizeof(gkey));
			pfree(gs);
		}
	}
	else
		gkey[0] = '\0';

	/* Extract aggregate value if needed */
	if (AttributeNumberIsValid(v->val_att))
	{
		Datum		vd = slot_getattr(v->slot, v->val_att, &val_null);

		if (!val_null)
			(void) extract_numeric_double(vd, v->val_type, v->val_outfn, &val_num);
	}

	ge = (IvmGroupEntry *) hash_search(v->groups, gkey, HASH_ENTER, &found);
	if (!found)
	{
		ge->count = 0;
		ge->nonnull_count = 0;
		ge->sum = 0.0;
	}
	ge->count += weight;
	if (!val_null)
	{
		ge->nonnull_count += weight;
		ge->sum += (double) weight * val_num;
	}
	if (ge->count <= 0)
		hash_search(v->groups, gkey, HASH_REMOVE, NULL);

	v->deltas_applied++;
	if (dirty_key_out && dirty_key_sz > 0)
		strlcpy(dirty_key_out, gkey, dirty_key_sz);
	return true;
}

/* Compile a SQL WHERE expression string against rel into a Postgres ExprState */
static ExprState *
compile_where_expr(Relation rel, const char *where_sql, EState *estate, MemoryContext cxt)
{
	StringInfoData sql;
	List	   *parsetree_list;
	RawStmt    *raw;
	Query	   *query;
	PlannedStmt *plan;
	MemoryContext oldcxt;
	ExprState  *es = NULL;
	char	   *qual_name;

	if (where_sql == NULL || where_sql[0] == '\0')
		return NULL;

	qual_name = quote_qualified_identifier(get_namespace_name(RelationGetNamespace(rel)),
										   RelationGetRelationName(rel));
	initStringInfo(&sql);
	appendStringInfo(&sql, "SELECT 1 FROM %s WHERE %s", qual_name, where_sql);

	parsetree_list = raw_parser(sql.data, RAW_PARSE_DEFAULT);
	if (list_length(parsetree_list) != 1)
		ereport(ERROR, (errmsg("kyber.ivm_agg_register: invalid WHERE clause")));
	raw = linitial_node(RawStmt, parsetree_list);
#if PG_VERSION_NUM >= 150000
	query = parse_analyze_fixedparams(raw, sql.data, NULL, 0, NULL);
#else
	query = parse_analyze(raw, sql.data, NULL, 0, NULL);
#endif
#if PG_VERSION_NUM >= 190000
	plan = planner(query, sql.data, CURSOR_OPT_PARALLEL_OK, NULL, NULL);
#else
	plan = planner(query, sql.data, CURSOR_OPT_PARALLEL_OK, NULL);
#endif

	/* Extract the scan node's qual list (or top plan's qual list) and compile via ExecInitQual */
	oldcxt = MemoryContextSwitchTo(cxt);
	{
		List	   *quals = copyObject(plan->planTree->qual);

		if (quals != NIL)
			es = ExecInitQual(quals, NULL);
	}
	MemoryContextSwitchTo(oldcxt);
	return es;
}

/*
 * kyber.ivm_agg_register(view_id bigint, tbl regclass, agg_kind text,
 *                        agg_col text DEFAULT NULL, group_col text DEFAULT NULL,
 *                        where_sql text DEFAULT NULL) -> text (initial JSON state)
 */
PG_FUNCTION_INFO_V1(kyber_ivm_agg_register);
Datum
kyber_ivm_agg_register(PG_FUNCTION_ARGS)
{
	int64		view_id = PG_GETARG_INT64(0);
	Oid			relid = PG_GETARG_OID(1);
	char	   *agg_kind_str = text_to_cstring(PG_GETARG_TEXT_PP(2));
	char	   *agg_col = (PG_NARGS() > 3 && !PG_ARGISNULL(3)) ? text_to_cstring(PG_GETARG_TEXT_PP(3)) : NULL;
	char	   *group_col = (PG_NARGS() > 4 && !PG_ARGISNULL(4)) ? text_to_cstring(PG_GETARG_TEXT_PP(4)) : NULL;
	char	   *where_sql = (PG_NARGS() > 5 && !PG_ARGISNULL(5)) ? text_to_cstring(PG_GETARG_TEXT_PP(5)) : NULL;
	IvmAggKind	kind;
	Relation	rel;
	MemoryContext vcxt;
	MemoryContext oldcxt;
	IvmAggView *v;
	IvmViewSlot *slot;
	bool		found;
	HASHCTL		ctl;
	TableScanDesc scan;
	TupleTableSlot *scan_slot;
	StringInfoData out;
	int			round;

	if (pg_strcasecmp(agg_kind_str, "count") == 0)
		kind = IVM_AGG_COUNT;
	else if (pg_strcasecmp(agg_kind_str, "sum") == 0)
		kind = IVM_AGG_SUM;
	else if (pg_strcasecmp(agg_kind_str, "avg") == 0)
		kind = IVM_AGG_AVG;
	else
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("agg_kind must be count, sum, or avg")));

	ensure_ivm_registry();

	/* Drop any existing view with the same id */
	slot = (IvmViewSlot *) hash_search(ivm_views, &view_id, HASH_FIND, NULL);
	if (slot != NULL)
	{
		if (slot->view && slot->view->cxt)
			MemoryContextDelete(slot->view->cxt);
		hash_search(ivm_views, &view_id, HASH_REMOVE, NULL);
	}

	rel = table_open(relid, AccessShareLock);
	vcxt = AllocSetContextCreate(ivm_top_cxt, "kyber ivm view", ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(vcxt);

	v = (IvmAggView *) palloc0(sizeof(IvmAggView));
	v->view_id = view_id;
	v->cxt = vcxt;
	v->relid = relid;
#if PG_VERSION_NUM >= 160000
	v->relnumber = rel->rd_locator.relNumber;
#else
	v->relnumber = rel->rd_node.relNode;
#endif
	v->kind = kind;
	v->tupdesc = CreateTupleDescCopy(RelationGetDescr(rel));
	v->group_att = InvalidAttrNumber;
	v->val_att = InvalidAttrNumber;

	if (group_col != NULL && group_col[0] != '\0')
	{
		int			attnum = get_attnum(relid, group_col);
		bool		varlena;

		if (attnum <= 0)
			ereport(ERROR, (errmsg("column \"%s\" not found", group_col)));
		v->group_att = (AttrNumber) attnum;
		getTypeOutputInfo(TupleDescAttr(v->tupdesc, attnum - 1)->atttypid,
						  &v->group_outfn, &varlena);
	}
	if (agg_col != NULL && agg_col[0] != '\0')
	{
		int			attnum = get_attnum(relid, agg_col);
		bool		varlena;

		if (attnum <= 0)
			ereport(ERROR, (errmsg("column \"%s\" not found", agg_col)));
		v->val_att = (AttrNumber) attnum;
		v->val_type = TupleDescAttr(v->tupdesc, attnum - 1)->atttypid;
		getTypeOutputInfo(v->val_type, &v->val_outfn, &varlena);
	}
	else if (kind != IVM_AGG_COUNT)
		ereport(ERROR, (errmsg("sum/avg requires agg_col")));

	v->estate = CreateExecutorState();
	v->econtext = CreateStandaloneExprContext();
	v->slot = MakeSingleTupleTableSlot(v->tupdesc, &TTSOpsHeapTuple);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = IVM_GROUP_KEY_MAX;
	ctl.entrysize = sizeof(IvmGroupEntry);
	ctl.hcxt = vcxt;
	v->groups = hash_create("kyber ivm groups", 64, &ctl,
							HASH_ELEM | HASH_STRINGS | HASH_CONTEXT);

	MemoryContextSwitchTo(oldcxt);

	/* Compile WHERE expression into Postgres ExprState */
	v->qual_state = compile_where_expr(rel, where_sql, v->estate, vcxt);

#if HAVE_KYBER_CORE
	if (IsolationUsesXactSnapshot())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register runs at READ COMMITTED, where its scan takes a snapshot of its own")));
	/* Its own writes would be in the scan and, from a table already watched, in its commit's frame too. */
	if (TransactionIdIsValid(GetTopTransactionIdIfAny()))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register runs in a transaction that has written nothing")));

	/* The table watched first, so that every write from here on reaches the ring. */
	KyberRingSetEnabled(MyDatabaseId, true);
	KyberRingWatchRel(MyDatabaseId, relid, rel->rd_locator.relNumber);
	pg_memory_barrier();
	v->watched_from = U64FromFullTransactionId(ReadNextFullTransactionId());
	/* A transaction older than that may have written before the table was watched: its commit publishes a frame, flagged settle, whatever it staged. */
	KyberRingNoteSettleXid(v->watched_from);
#endif

	/*
	 * The scan, once more if a transaction it did not show may have written before the watch: after a short wait for
	 * such transactions to end, a second snapshot shows those that committed.
	 */
	for (round = 0; round < 2; round++)
	{
		bool		stale = false;

#if HAVE_KYBER_CORE
		/*
		 * The CSN, the position and, last, the scan's own snapshot. A commit is visible before its frame is published,
		 * and published in CSN order, so every commit at or below the CSN and every frame before the position is one
		 * the snapshot shows. A frame after the position whose commit the snapshot also shows is skipped by its xid
		 * (ivm_scan_showed).
		 */
		pg_memory_barrier();
		v->csn = KyberRingLatestCSN();
		pg_memory_barrier();
		v->ring_pos = KyberRingWritePos();
		pg_memory_barrier();
#endif
		PushActiveSnapshot(GetTransactionSnapshot());
		scan_slot = table_slot_create(rel, NULL);
#if PG_VERSION_NUM >= 190000
		scan = table_beginscan(rel, GetActiveSnapshot(), 0, NULL, 0);
#else
		scan = table_beginscan(rel, GetActiveSnapshot(), 0, NULL);
#endif
		while (table_scan_getnextslot(scan, ForwardScanDirection, scan_slot))
		{
			bool		shouldFree = false;
			HeapTuple	ht = ExecFetchSlotHeapTuple(scan_slot, false, &shouldFree);

			ivm_apply_tuple(v, ht, +1, NULL, 0);
			if (shouldFree)
				heap_freetuple(ht);
		}
		table_endscan(scan);
		ExecDropSingleTupleTableSlot(scan_slot);

#if HAVE_KYBER_CORE
		{
			Snapshot	snap = GetActiveSnapshot();
			const TransactionId *xip = snap->takenDuringRecovery ? snap->subxip : snap->xip;
			int			nxip = snap->takenDuringRecovery ? snap->subxcnt : snap->xcnt;
			uint64		next = U64FromFullTransactionId(ReadNextFullTransactionId());
			uint64		fx;
			int			i;

			/*
			 * What the scan did not show and the ring may not have seen all of: a transaction older than the table's
			 * watch that had not ended at the snapshot, in xip or from xmax, which is one past the latest to end, not
			 * the next xid. One that has committed since leaves the groups short; one still running is kept, for its
			 * commit to be caught.
			 */
			oldcxt = MemoryContextSwitchTo(vcxt);
			v->horizon = true;
			v->horizon_xmax = kyber_full_xid_near(snap->xmax, next);
			v->horizon_nxip = nxip;
			v->horizon_xip = palloc(sizeof(uint64) * Max(nxip, 1));
			for (i = 0; i < nxip; i++)
				v->horizon_xip[i] = kyber_full_xid_near(xip[i], next);
			v->nunseen = 0;
			if (v->watched_from > v->horizon_xmax && v->watched_from - v->horizon_xmax > 1024)
				stale = true;	/* too many begun meanwhile to look at each */
			else
			{
				v->unseen = palloc(sizeof(uint64) * (nxip + (v->watched_from > v->horizon_xmax ? v->watched_from - v->horizon_xmax : 0) + 1));
				/* Each one, so that a first round waits for every one still running. */
				for (i = 0; i < nxip; i++)
					stale |= ivm_note_unseen(v, v->horizon_xip[i]);
				for (fx = v->horizon_xmax; fx < v->watched_from; fx++)
					stale |= ivm_note_unseen(v, fx);
			}
			MemoryContextSwitchTo(oldcxt);
		}
#endif
		PopActiveSnapshot();
#if HAVE_KYBER_CORE
		if (round == 0 && (stale || v->nunseen > 0))
		{
			TimestampTz deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), 250);
			int			u;

			/* A wait of at most 250ms, which a cancel ends, holding the calling statement's snapshot and the table's AccessShareLock. */
			for (u = 0; u < v->nunseen; u++)
				while (TransactionIdIsInProgress((TransactionId) v->unseen[u]) && GetCurrentTimestamp() < deadline)
				{
					CHECK_FOR_INTERRUPTS();
					pg_usleep(1000);
				}
			hash_destroy(v->groups);
			oldcxt = MemoryContextSwitchTo(vcxt);
			v->groups = hash_create("kyber ivm groups", 64, &ctl, HASH_ELEM | HASH_STRINGS | HASH_CONTEXT);
			MemoryContextSwitchTo(oldcxt);
			continue;
		}
#endif
		if (stale)
		{
			table_close(rel, AccessShareLock);
			MemoryContextDelete(vcxt);
			ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
							errmsg("kyber.ivm_agg_register cannot tell that its scan holds every write: a transaction that may have written to the table before it was watched committed after the scan, or too many began meanwhile to check each")));
		}
		break;
	}
	table_close(rel, AccessShareLock);

	/* Reset deltas_applied to 0 after initial hydration */
	v->deltas_applied = 0;

	slot = (IvmViewSlot *) hash_search(ivm_views, &view_id, HASH_ENTER, &found);
	slot->view = v;

	initStringInfo(&out);
	appendStringInfo(&out, "{\"view_id\":" INT64_FORMAT ",", view_id);
	ivm_append_state(&out, v);
	appendStringInfo(&out, ",\"ring_pos\":" UINT64_FORMAT "}", v->ring_pos);

	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

#if HAVE_KYBER_CORE
/*
 * Applies every commit since the view's position: its changes to the table, each with its Z-set weight, but those the
 * hydration scan already showed. A commit of a transaction the ring never saw all of, or one no delta can apply (DDL,
 * an overflow, a TRUNCATE), sets *overrun, and the view is then stale.
 */
static void
ivm_sync_ring(IvmAggView *v, int *txns_applied, int *rows_applied, bool *overrun)
{
	uint64		next = U64FromFullTransactionId(ReadNextFullTransactionId());
	uint64		clear_at = 0;
	int			u;
	char	   *readbuf;
	Size		got;
	Size		off = 0;

	/*
	 * Once no commit is between its visibility and its frame, every commit the scan showed has a frame before the
	 * position read now, and the snapshot is needed only until the ring is read that far. A commit far older than
	 * the next xid has long had its frame, and its 32-bit xid would no longer be told apart.
	 */
	if (v->horizon && next - v->horizon_xmax > (UINT64CONST(1) << 30))
		v->horizon = false;
	else if (v->horizon && KyberRingCommitting() == 0)
	{
		pg_memory_barrier();
		clear_at = KyberRingWritePos();
	}
	for (u = 0; u < v->nunseen;)
	{
		TransactionId x = (TransactionId) v->unseen[u];

		if (TransactionIdIsInProgress(x))
			u++;
		else if (TransactionIdDidCommit(x))
		{
			*overrun = true;
			break;
		}
		else
			v->unseen[u] = v->unseen[--v->nunseen];
	}
	if (*overrun)
		return;

	readbuf = (char *) palloc(2 * 1024 * 1024);
	got = KyberRingRead(&v->ring_pos, readbuf, 2 * 1024 * 1024, overrun);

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
			*overrun = true;
			break;
		}
		v->csn = hdr.csn;
		if (hdr.dboid == MyDatabaseId && ivm_unseen(v, hdr.xid))
		{
			*overrun = true;
			break;
		}
		if (hdr.dboid == MyDatabaseId && hdr.nchanges > 0 && !(v->horizon && ivm_scan_showed(v, hdr.xid)))
		{
			(*txns_applied)++;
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

				if (ch.relid != v->relid && ch.relnumber != v->relnumber)
					continue;

				if (ch.op == KYBER_OP_COARSE)
				{
					*overrun = true;
					break;
				}
				if (ch.old_len >= SizeofHeapTupleHeader)
				{
					HeapTupleData ht;

					memset(&ht, 0, sizeof(ht));
					ht.t_len = ch.old_len;
					ht.t_data = (HeapTupleHeader) old_ptr;
					if (ivm_apply_tuple(v, &ht, -1, NULL, 0))
						(*rows_applied)++;
				}
				if (ch.new_len >= SizeofHeapTupleHeader)
				{
					HeapTupleData ht;

					memset(&ht, 0, sizeof(ht));
					ht.t_len = ch.new_len;
					ht.t_data = (HeapTupleHeader) new_ptr;
					if (ivm_apply_tuple(v, &ht, +1, NULL, 0))
						(*rows_applied)++;
				}
			}
		}
		off += hdr.total_len;
	}
	pfree(readbuf);
	if (clear_at > 0 && !*overrun && v->ring_pos >= clear_at)
		v->horizon = false;
}
#endif

/*
 * kyber.ivm_agg_sync(view_id bigint) -> text (JSON)
 *
 * Incrementally applies all committed HeapTuple deltas for view_id straight
 * from KyberRingShmem in O(|delta|) using Postgres's ExecQual — zero table scan!
 */
PG_FUNCTION_INFO_V1(kyber_ivm_agg_sync);
Datum
kyber_ivm_agg_sync(PG_FUNCTION_ARGS)
{
	int64		view_id = PG_GETARG_INT64(0);
	IvmViewSlot *slot;
	IvmAggView *v;
	StringInfoData out;
	int			txns_applied = 0;
	int			rows_applied = 0;
	bool		overrun = false;

	ensure_ivm_registry();
	slot = (IvmViewSlot *) hash_search(ivm_views, &view_id, HASH_FIND, NULL);
	if (slot == NULL || slot->view == NULL)
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT),
						errmsg("kyber IVM view %lld not found", (long long) view_id)));
	v = slot->view;

#if HAVE_KYBER_CORE
	ivm_sync_ring(v, &txns_applied, &rows_applied, &overrun);
#endif

	initStringInfo(&out);
	appendStringInfo(&out,
					 "{\"view_id\":" INT64_FORMAT
					 ",\"txns\":%d,\"rows\":%d,\"overrun\":%s,\"total_deltas\":" UINT64_FORMAT ",",
					 view_id, txns_applied, rows_applied,
					 overrun ? "true" : "false", v->deltas_applied);
	ivm_append_state(&out, v);
	appendStringInfoChar(&out, '}');
	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

PG_FUNCTION_INFO_V1(kyber_ivm_agg_unregister);
Datum
kyber_ivm_agg_unregister(PG_FUNCTION_ARGS)
{
	int64		view_id = PG_GETARG_INT64(0);
	IvmViewSlot *slot;

	if (ivm_views == NULL)
		PG_RETURN_VOID();
	slot = (IvmViewSlot *) hash_search(ivm_views, &view_id, HASH_FIND, NULL);
	if (slot != NULL)
	{
		if (slot->view && slot->view->cxt)
			MemoryContextDelete(slot->view->cxt);
		hash_search(ivm_views, &view_id, HASH_REMOVE, NULL);
	}
	PG_RETURN_VOID();
}
