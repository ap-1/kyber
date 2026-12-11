/*
 * ivm.c: Template-Centric Parameter Inversion (SUBS ENR + Delta Join) and
 * Postgres-Native Z-Set Algebraic IVM (COUNT / SUM / AVG / GROUP BY).
 *
 * Works on BOTH Gear 1 (vanilla Postgres 14-19) and Gear 2 (patched PG 18.7,
 * reading old/new HeapTuples straight from KyberRingShmem in O(|delta|)!).
 */
#include "postgres.h"

#include <math.h>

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
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "port/atomics.h"
#include "rewrite/rewriteHandler.h"
#include "storage/procarray.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgrprotos.h"
#include "utils/queryenvironment.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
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

typedef enum IvmAggKind
{
	IVM_AGG_COUNT = 0,
	IVM_AGG_SUM = 1,
	IVM_AGG_AVG = 2
} IvmAggKind;

typedef enum IvmValStorage
{
	IVM_STORE_NONE = 0,
	IVM_STORE_INT128 = 1,		/* exact 128-bit integer for int2/int4/int8 */
	IVM_STORE_NUMERIC = 2,		/* exact Postgres Numeric for numeric */
	IVM_STORE_FLOAT = 3			/* IEEE-754 double for float4/float8 */
} IvmValStorage;

/* Unbounded text key for ivm_agg_* HTAB (no 256-byte truncation/collision; SQL NULL tracked explicitly). */
typedef struct IvmVarKey
{
	const char *data;
	uint32		len;
	bool		is_null;
} IvmVarKey;

typedef struct IvmGroupEntry
{
	IvmVarKey	key;			/* key.data owned by view->cxt */
	int64		count;			/* total matching rows in group */
	int64		nonnull_count;	/* matching rows with non-null agg_col */
	__int128	sum_i128;		/* exact running sum for integer types */
	Datum		sum_num;		/* exact Postgres Numeric in view->cxt (0 when unset) */
	bool		sum_num_set;
	double		sum_f64;		/* running sum for float4/float8 */
} IvmGroupEntry;

static uint32
ivm_varkey_hash(const void *key, Size keysize)
{
	const IvmVarKey *k = (const IvmVarKey *) key;

	(void) keysize;
	if (k->is_null)
		return 0x9e3779b9U;
	return DatumGetUInt32(hash_any((const unsigned char *) k->data, (int) k->len)) ^ 1U;
}

static int
ivm_varkey_match(const void *key1, const void *key2, Size keysize)
{
	const IvmVarKey *a = (const IvmVarKey *) key1;
	const IvmVarKey *b = (const IvmVarKey *) key2;

	(void) keysize;
	if (a->is_null != b->is_null)
		return 1;
	if (a->is_null)
		return 0;
	if (a->len != b->len)
		return 1;
	return memcmp(a->data, b->data, a->len);
}

static void
append_int128(StringInfo out, __int128 v)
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
	IvmValStorage store;
	AttrNumber	group_att;		/* InvalidAttrNumber if no GROUP BY */
	Oid			group_type;
	Oid			group_outfn;
	AttrNumber	val_att;		/* InvalidAttrNumber for COUNT(*) */
	Oid			val_type;
	Oid			val_outfn;
	TupleDesc	tupdesc;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *qual_state;		/* NULL if no WHERE clause */
	TupleTableSlot *slot;
	HTAB	   *groups;			/* IvmGroupEntry keyed by IvmVarKey */
	bool		poisoned;		/* set on overrun or sync error so subsequent syncs never return stale state */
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
/* Map a committed/in-progress xid to its top-level xid only when safe for pg_subtrans (xid >= TransactionXmin). */
static inline TransactionId
ivm_top_xid(TransactionId xid)
{
	if (TransactionIdIsNormal(xid) && TransactionIdIsValid(TransactionXmin) &&
		TransactionIdFollowsOrEquals(xid, TransactionXmin))
		return SubTransGetTopmostTransaction(xid);
	return xid;
}

/* Whether the hydration scan's snapshot showed the commit of `xid` (mapping subxids to their top-level xid when >= TransactionXmin). */
static bool
ivm_scan_showed(IvmAggView *v, TransactionId xid)
{
	uint64		fx;
	int			i;

	if (!TransactionIdIsNormal(xid))
		return false;
	xid = ivm_top_xid(xid);
	fx = kyber_full_xid_near(xid, v->horizon_xmax);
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

	if (!TransactionIdIsNormal(xid))
		return false;
	xid = ivm_top_xid(xid);
	for (i = 0; i < v->nunseen; i++)
		if ((TransactionId) v->unseen[i] == xid)
			return true;
	return false;
}
#endif

static void
ivm_append_group_value(StringInfo out, IvmAggView *v, const IvmGroupEntry *ge)
{
	if (v->kind == IVM_AGG_COUNT)
	{
		appendStringInfo(out, INT64_FORMAT,
						 AttributeNumberIsValid(v->val_att) ? ge->nonnull_count : ge->count);
	}
	else if (ge->nonnull_count <= 0)
	{
		appendStringInfoString(out, "null");
	}
	else if (v->kind == IVM_AGG_SUM)
	{
		if (v->store == IVM_STORE_INT128)
			append_int128(out, ge->sum_i128);
		else if (v->store == IVM_STORE_NUMERIC)
		{
			char	   *ns = DatumGetCString(DirectFunctionCall1(numeric_out, ge->sum_num));

			if (pg_strcasecmp(ns, "NaN") == 0 || pg_strcasecmp(ns, "Infinity") == 0 || pg_strcasecmp(ns, "-Infinity") == 0)
				escape_json(out, ns);
			else
				appendStringInfoString(out, ns);
			pfree(ns);
		}
		else if (isnan(ge->sum_f64) || isinf(ge->sum_f64))
			appendStringInfoString(out, isnan(ge->sum_f64) ? "\"NaN\"" : (ge->sum_f64 > 0 ? "\"Infinity\"" : "\"-Infinity\""));
		else
			appendStringInfo(out, "%.17g", ge->sum_f64);
	}
	else
	{
		/* AVG */
		if (v->store == IVM_STORE_INT128)
		{
			StringInfoData sbuf;
			Datum		num_sum;
			Datum		num_cnt;
			Datum		avg_num;
			char	   *ns;

			initStringInfo(&sbuf);
			append_int128(&sbuf, ge->sum_i128);
			num_sum = DirectFunctionCall3(numeric_in, CStringGetDatum(sbuf.data), ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
			num_cnt = DirectFunctionCall1(int8_numeric, Int64GetDatum(ge->nonnull_count));
			avg_num = DirectFunctionCall2(numeric_div, num_sum, num_cnt);
			ns = DatumGetCString(DirectFunctionCall1(numeric_out, avg_num));
			appendStringInfoString(out, ns);
			pfree(ns);
			pfree(sbuf.data);
		}
		else if (v->store == IVM_STORE_NUMERIC)
		{
			Datum		num_cnt = DirectFunctionCall1(int8_numeric, Int64GetDatum(ge->nonnull_count));
			Datum		avg_num = DirectFunctionCall2(numeric_div, ge->sum_num, num_cnt);
			char	   *ns = DatumGetCString(DirectFunctionCall1(numeric_out, avg_num));

			if (pg_strcasecmp(ns, "NaN") == 0 || pg_strcasecmp(ns, "Infinity") == 0 || pg_strcasecmp(ns, "-Infinity") == 0)
				escape_json(out, ns);
			else
				appendStringInfoString(out, ns);
			pfree(ns);
		}
		else
		{
			double		avg = ge->sum_f64 / (double) ge->nonnull_count;

			if (isnan(avg) || isinf(avg))
				appendStringInfoString(out, isnan(avg) ? "\"NaN\"" : (avg > 0 ? "\"Infinity\"" : "\"-Infinity\""));
			else
				appendStringInfo(out, "%.17g", avg);
		}
	}
}

/* The groups as JSON, and the position they are at: the CSN, and the transactions whose commit leaves them stale. */
static void
ivm_append_state(StringInfo out, IvmAggView *v)
{
	HASH_SEQ_STATUS status;
	IvmGroupEntry *ge;
	IvmGroupEntry *null_ge = NULL;
	bool		first = true;
	int			i;

	appendStringInfoString(out, "\"groups\":{");
	hash_seq_init(&status, v->groups);
	while ((ge = (IvmGroupEntry *) hash_seq_search(&status)) != NULL)
	{
		if (ge->key.is_null)
		{
			null_ge = ge;
			continue;
		}
		if (!first)
			appendStringInfoChar(out, ',');
		first = false;
		escape_json(out, ge->key.data);
		appendStringInfoChar(out, ':');
		ivm_append_group_value(out, v, ge);
	}
	appendStringInfoChar(out, '}');
	if (null_ge != NULL)
	{
		appendStringInfoString(out, ",\"null_group\":");
		ivm_append_group_value(out, v, null_ge);
	}
	appendStringInfo(out, ",\"csn\":" UINT64_FORMAT, v->csn);
	if (v->nunseen > 0)
	{
		appendStringInfo(out, ",\"settle\":{\"until\":" UINT64_FORMAT ",\"xmax\":" UINT64_FORMAT ",\"xip\":[",
						 v->watched_from, v->watched_from);
		for (i = 0; i < v->nunseen; i++)
			appendStringInfo(out, "%s" UINT64_FORMAT, i > 0 ? "," : "", v->unseen[i]);
		appendStringInfoString(out, "]}");
	}
}

/*
 * Apply one tuple with Z-set weight (+1 insert/new, -1 delete/old) using ExecQual.
 * Returns true if the tuple passed WHERE and was applied. Sets *overrun_out = true
 * and leaves group state untouched if the delta cannot be applied incrementally.
 */
static bool
ivm_apply_tuple(IvmAggView *v, HeapTuple tup, int weight, bool *overrun_out)
{
	IvmVarKey	lookup;
	char	   *gkey_alloc = NULL;
	IvmGroupEntry *ge;
	bool		found;
	bool		val_null = true;
	Datum		val_datum = (Datum) 0;
	char	   *tmp_s = NULL;
	Datum		nv = (Datum) 0;
	double		fv = 0.0;

	if (tup == NULL)
		return false;

	ExecStoreHeapTuple(tup, v->slot, false);
	ResetExprContext(v->econtext);
	v->econtext->ecxt_scantuple = v->slot;

	if (v->qual_state != NULL && !ExecQual(v->qual_state, v->econtext))
		return false;

	/* Extract unbounded group key with canonical numeric/float normalization and explicit NULL flag. */
	if (AttributeNumberIsValid(v->group_att))
	{
		bool		gnull;
		Datum		gd = slot_getattr(v->slot, v->group_att, &gnull);

		if (gnull)
		{
			lookup.data = "";
			lookup.len = 0;
			lookup.is_null = true;
		}
		else
		{
			Oid			base = getBaseType(v->group_type);
			Datum		norm = gd;
			bool		free_norm = false;

			if (base == FLOAT4OID)
			{
				if (DatumGetFloat4(gd) == 0.0f)
					norm = Float4GetDatum(0.0f);
			}
			else if (base == FLOAT8OID)
			{
				if (DatumGetFloat8(gd) == 0.0)
					norm = Float8GetDatum(0.0);
			}
			else if (base == NUMERICOID)
			{
				norm = DirectFunctionCall1(numeric_trim_scale, gd);
				free_norm = (DatumGetPointer(norm) != DatumGetPointer(gd));
			}
			gkey_alloc = OidOutputFunctionCall(v->group_outfn, norm);
			if (free_norm)
				pfree(DatumGetPointer(norm));
			lookup.data = gkey_alloc;
			lookup.len = (uint32) strlen(gkey_alloc);
			lookup.is_null = false;
		}
	}
	else
	{
		lookup.data = "";
		lookup.len = 0;
		lookup.is_null = false;
	}

	/* Extract aggregate value if needed */
	if (AttributeNumberIsValid(v->val_att))
		val_datum = slot_getattr(v->slot, v->val_att, &val_null);

	/* Pre-check non-invertible deltas BEFORE mutating group counts or creating entries. */
	ge = (IvmGroupEntry *) hash_search(v->groups, &lookup, HASH_FIND, &found);
	if (!val_null)
	{
		if (v->store == IVM_STORE_NUMERIC)
		{
			if (v->val_type == NUMERICOID)
				nv = val_datum;
			else
			{
				tmp_s = OidOutputFunctionCall(v->val_outfn, val_datum);
				nv = DirectFunctionCall3(numeric_in, CStringGetDatum(tmp_s), ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
			}
			if (weight < 0 &&
				(numeric_is_nan(DatumGetNumeric(nv)) || numeric_is_inf(DatumGetNumeric(nv)) ||
				 (found && ge->sum_num_set &&
				  (numeric_is_nan(DatumGetNumeric(ge->sum_num)) || numeric_is_inf(DatumGetNumeric(ge->sum_num))))))
			{
				if (tmp_s)
				{
					pfree(DatumGetPointer(nv));
					pfree(tmp_s);
				}
				if (gkey_alloc)
					pfree(gkey_alloc);
				if (overrun_out)
					*overrun_out = true;
				return false;
			}
		}
		else if (v->store == IVM_STORE_FLOAT)
		{
			fv = (v->val_type == FLOAT4OID) ? (double) DatumGetFloat4(val_datum) : DatumGetFloat8(val_datum);
			if (weight < 0)
			{
				/* Float subtraction is non-invertible (catastrophic cancellation, NaN/Inf, -0.0). */
				if (gkey_alloc)
					pfree(gkey_alloc);
				if (overrun_out)
					*overrun_out = true;
				return false;
			}
		}
	}

	if (!found)
	{
		char	   *copy;

		ge = (IvmGroupEntry *) hash_search(v->groups, &lookup, HASH_ENTER, &found);
		copy = MemoryContextAlloc(v->cxt, lookup.len + 1);
		if (lookup.len > 0)
			memcpy(copy, lookup.data, lookup.len);
		copy[lookup.len] = '\0';
		ge->key.data = copy;
		ge->key.len = lookup.len;
		ge->key.is_null = lookup.is_null;
		ge->count = 0;
		ge->nonnull_count = 0;
		ge->sum_i128 = 0;
		ge->sum_num = (Datum) 0;
		ge->sum_num_set = false;
		ge->sum_f64 = 0.0;
	}
	ge->count += weight;
	if (!val_null)
	{
		ge->nonnull_count += weight;
		if (v->store == IVM_STORE_INT128)
		{
			int64		iv = 0;

			if (v->val_type == INT2OID)
				iv = (int64) DatumGetInt16(val_datum);
			else if (v->val_type == INT4OID)
				iv = (int64) DatumGetInt32(val_datum);
			else
				iv = DatumGetInt64(val_datum);
			ge->sum_i128 += (__int128) weight * (__int128) iv;
		}
		else if (v->store == IVM_STORE_NUMERIC)
		{
			/* Compute in caller's temp context so detoasted/intermediate Numeric values never leak into v->cxt. */
			Datum		tmp_next;
			Datum		copied;
			MemoryContext oldc;

			if (!ge->sum_num_set)
			{
				tmp_next = (weight > 0) ? nv : DirectFunctionCall1(numeric_uminus, nv);
				oldc = MemoryContextSwitchTo(v->cxt);
				copied = datumCopy(PointerGetDatum(PG_DETOAST_DATUM_PACKED(tmp_next)), false, -1);
				MemoryContextSwitchTo(oldc);
				ge->sum_num = copied;
				ge->sum_num_set = true;
			}
			else
			{
				Datum		prev = ge->sum_num;

				tmp_next = (weight > 0) ? DirectFunctionCall2(numeric_add, prev, nv) : DirectFunctionCall2(numeric_sub, prev, nv);
				oldc = MemoryContextSwitchTo(v->cxt);
				copied = datumCopy(tmp_next, false, -1);
				MemoryContextSwitchTo(oldc);
				ge->sum_num = copied;
				pfree(DatumGetPointer(prev));
				pfree(DatumGetPointer(tmp_next));
			}
			if (tmp_s)
			{
				pfree(DatumGetPointer(nv));
				pfree(tmp_s);
			}
		}
		else if (v->store == IVM_STORE_FLOAT)
		{
			if (v->kind == IVM_AGG_SUM && v->val_type == FLOAT4OID)
			{
				float4		f4 = DatumGetFloat4(val_datum);

				if (ge->nonnull_count == 1)
					ge->sum_f64 = (double) f4;
				else
				{
					float4		cur = (float4) ge->sum_f64;
					float4		next = cur + f4;

					if (unlikely(isinf(next)) && !isinf(cur) && !isinf(f4))
						ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
										errmsg("value out of range: overflow")));
					ge->sum_f64 = (double) next;
				}
			}
			else
			{
				if (ge->nonnull_count == 1)
					ge->sum_f64 = fv;
				else
				{
					double		next = ge->sum_f64 + fv;

					if (unlikely(isinf(next)) && !isinf(ge->sum_f64) && !isinf(fv))
						ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
										errmsg("value out of range: overflow")));
					ge->sum_f64 = next;
				}
			}
		}
	}
	if (ge->count <= 0)
	{
		char	   *oldkey = (char *) ge->key.data;
		Datum		oldnum = ge->sum_num;
		bool		hadnum = ge->sum_num_set;

		hash_search(v->groups, &lookup, HASH_REMOVE, NULL);
		if (oldkey)
			pfree(oldkey);
		if (hadnum && DatumGetPointer(oldnum) != NULL)
			pfree(DatumGetPointer(oldnum));
	}

	v->deltas_applied++;
	if (gkey_alloc)
		pfree(gkey_alloc);
	return true;
}

/*
 * Compile a SQL WHERE expression string against rel into a Postgres ExprState.
 * Compiles query->jointree->quals (plus any RLS rte->securityQuals) via
 * expression_planner + make_ands_implicit instead of plan->planTree->qual so
 * indexed predicates are never dropped into indexqual.
 */
static ExprState *
compile_where_expr(Relation rel, const char *where_sql, EState *estate, MemoryContext cxt)
{
	StringInfoData sql;
	List	   *parsetree_list;
	RawStmt    *raw;
	Query	   *query;
	List	   *rewritten;
	PlannedStmt *plan;
	RangeTblEntry *rte;
	List	   *quals = NIL;
	MemoryContext oldcxt;
	ExprState  *es = NULL;
	char	   *qual_name;
	char	   *clock_lit;
	const char *refused;
	bool		emits = false;
	char	   *unobs = NULL;

	(void) estate;
	qual_name = quote_qualified_identifier(get_namespace_name(RelationGetNamespace(rel)),
										   RelationGetRelationName(rel));
	initStringInfo(&sql);
	if (where_sql != NULL && where_sql[0] != '\0')
		appendStringInfo(&sql, "SELECT 1 FROM %s WHERE %s", qual_name, where_sql);
	else
		appendStringInfo(&sql, "SELECT 1 FROM %s", qual_name);

	parsetree_list = raw_parser(sql.data, RAW_PARSE_DEFAULT);
	if (list_length(parsetree_list) != 1)
		ereport(ERROR, (errmsg("kyber.ivm_agg_register: invalid WHERE clause")));
	raw = linitial_node(RawStmt, parsetree_list);
#if PG_VERSION_NUM >= 150000
	query = parse_analyze_fixedparams(raw, sql.data, NULL, 0, NULL);
#else
	query = parse_analyze(raw, sql.data, NULL, 0, NULL);
#endif
	rewritten = QueryRewrite(query);
	if (list_length(rewritten) != 1)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register: table rules are not supported")));
	query = linitial_node(Query, rewritten);
	if (query->hasSubLinks || contain_volatile_functions((Node *) query))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register: WHERE clause contains a subquery or volatile function")));
	clock_lit = kyber_clock_literal(query, sql.data);
	if (clock_lit != NULL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register: WHERE clause reads the clock (%s)", clock_lit)));
	/* Plan a copy solely to run observer.c's refusal checks (clock/volatile/unobserved calls). */
#if PG_VERSION_NUM >= 190000
	plan = planner(copyObject(query), sql.data, 0, NULL, NULL);
#else
	plan = planner(copyObject(query), sql.data, 0, NULL);
#endif
	refused = kyber_plan_refused_call(plan, &emits, &unobs);
	if (refused != NULL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register: refused function %s in WHERE clause", refused)));
	if (emits)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register: WHERE clause calls pg_logical_emit_message")));
	if (unobs != NULL)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.ivm_agg_register: %s", unobs)));

	/* Collect RLS securityQuals FIRST (security barrier) before user WHERE quals so untrusted predicates cannot probe forbidden rows. */
	if (list_length(query->rtable) >= 1)
	{
		rte = rt_fetch(1, query->rtable);
		if (rte->securityQuals != NIL)
		{
			ListCell   *slc;

			if (contain_subplans((Node *) rte->securityQuals))
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("kyber.ivm_agg_register: RLS policy with subquery is not supported")));
			foreach(slc, rte->securityQuals)
			{
				Node	   *level = (Node *) lfirst(slc);

				if (IsA(level, List))
				{
					ListCell   *ilc;

					foreach(ilc, (List *) level)
						quals = list_concat(quals, make_ands_implicit((Expr *) expression_planner((Expr *) copyObject(lfirst(ilc)))));
				}
				else
					quals = list_concat(quals, make_ands_implicit((Expr *) expression_planner((Expr *) copyObject(level))));
			}
		}
	}
	if (query->jointree && query->jointree->quals != NULL)
		quals = list_concat(quals, make_ands_implicit((Expr *) expression_planner((Expr *) copyObject(query->jointree->quals))));

	if (quals != NIL)
	{
		oldcxt = MemoryContextSwitchTo(cxt);
		es = ExecInitQual(copyObject(quals), NULL);
		MemoryContextSwitchTo(oldcxt);
	}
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
	int64		view_id;
	Oid			relid;
	char	   *agg_kind_str;
	char	   *agg_col;
	char	   *group_col;
	char	   *where_sql;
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

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_ARGISNULL(2))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("kyber.ivm_agg_register: view_id, tbl, and agg_kind must not be NULL")));
	view_id = PG_GETARG_INT64(0);
	relid = PG_GETARG_OID(1);
	if (!OidIsValid(relid))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("kyber.ivm_agg_register: invalid table OID")));
	agg_kind_str = text_to_cstring(PG_GETARG_TEXT_PP(2));
	agg_col = (PG_NARGS() > 3 && !PG_ARGISNULL(3)) ? text_to_cstring(PG_GETARG_TEXT_PP(3)) : NULL;
	group_col = (PG_NARGS() > 4 && !PG_ARGISNULL(4)) ? text_to_cstring(PG_GETARG_TEXT_PP(4)) : NULL;
	where_sql = (PG_NARGS() > 5 && !PG_ARGISNULL(5)) ? text_to_cstring(PG_GETARG_TEXT_PP(5)) : NULL;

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
	/* Keep vcxt under CurrentMemoryContext until registration succeeds so errors never leak into TopMemoryContext. */
	vcxt = AllocSetContextCreate(CurrentMemoryContext, "kyber ivm view", ALLOCSET_DEFAULT_SIZES);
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
	v->tupdesc = CreateTupleDescCopyConstr(RelationGetDescr(rel));
	v->group_att = InvalidAttrNumber;
	v->val_att = InvalidAttrNumber;

	if (group_col != NULL && group_col[0] != '\0')
	{
		int			attnum = get_attnum(relid, group_col);
		bool		varlena;

		if (attnum <= 0)
			ereport(ERROR, (errmsg("column \"%s\" not found", group_col)));
		v->group_att = (AttrNumber) attnum;
		v->group_type = TupleDescAttr(v->tupdesc, attnum - 1)->atttypid;
		getTypeOutputInfo(v->group_type, &v->group_outfn, &varlena);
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
		if (kind != IVM_AGG_COUNT)
		{
			if (v->val_type == INT2OID || v->val_type == INT4OID || v->val_type == INT8OID)
				v->store = IVM_STORE_INT128;
			else if (v->val_type == FLOAT4OID || v->val_type == FLOAT8OID)
				v->store = IVM_STORE_FLOAT;
			else
				v->store = IVM_STORE_NUMERIC;
		}
	}
	else if (kind != IVM_AGG_COUNT)
		ereport(ERROR, (errmsg("sum/avg requires agg_col")));

	v->estate = CreateExecutorState();
	v->econtext = CreateStandaloneExprContext();
	v->slot = MakeSingleTupleTableSlot(v->tupdesc, &TTSOpsHeapTuple);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(IvmVarKey);
	ctl.entrysize = sizeof(IvmGroupEntry);
	ctl.hash = ivm_varkey_hash;
	ctl.match = ivm_varkey_match;
	ctl.hcxt = vcxt;
	v->groups = hash_create("kyber ivm groups", 64, &ctl,
							HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);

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

			ivm_apply_tuple(v, ht, +1, NULL);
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
			v->groups = hash_create("kyber ivm groups", 64, &ctl, HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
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

	/* Reset deltas_applied to 0 after initial hydration and promote vcxt into session-persistent ivm_top_cxt */
	v->deltas_applied = 0;

	MemoryContextSetParent(vcxt, ivm_top_cxt);
	slot = (IvmViewSlot *) hash_search(ivm_views, &view_id, HASH_ENTER, &found);
	slot->view = v;

	initStringInfo(&out);
	appendStringInfo(&out, "{\"view_id\":" INT64_FORMAT ",", view_id);
	ivm_append_state(&out, v);
	appendStringInfo(&out, ",\"ring_pos\":" UINT64_FORMAT "}", v->ring_pos);

	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

#if HAVE_KYBER_CORE
static bool
ivm_tupdesc_compatible(TupleDesc a, TupleDesc b)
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

#define IVM_MAX_SYNC_CHUNKS 32
#define IVM_SYNC_CHUNK_BYTES (2 * 1024 * 1024)

/*
 * Applies every commit since the view's position: its changes to the table, each with its Z-set weight, but those the
 * hydration scan already showed. A commit of a transaction the ring never saw all of, or one no delta can apply (DDL,
 * an overflow, a TRUNCATE, non-invertible float/NaN delete), sets *overrun and poisons the view.
 */
static void
ivm_sync_ring(IvmAggView *v, int *txns_applied, int *rows_applied, bool *overrun)
{
	uint64		next = U64FromFullTransactionId(ReadNextFullTransactionId());
	uint64		clear_at = 0;
	int			u;
	Relation	rel;
	uint64		try_pos;
	uint64		target_pos;
	uint64		new_csn;
	char	   *chunks[IVM_MAX_SYNC_CHUNKS];
	Size		chunk_lens[IVM_MAX_SYNC_CHUNKS];
	int			nchunks = 0;
	int			c;

	if (v->poisoned)
	{
		*overrun = true;
		return;
	}

	rel = try_relation_open(v->relid, AccessShareLock);
	if (rel == NULL)
	{
		v->poisoned = true;
		*overrun = true;
		return;
	}
	{
		bool		changed = !ivm_tupdesc_compatible(v->tupdesc, RelationGetDescr(rel));
#if PG_VERSION_NUM >= 160000
		if (rel->rd_locator.relNumber != v->relnumber)
			changed = true;
#else
		if (rel->rd_node.relNode != v->relnumber)
			changed = true;
#endif
		if (changed)
		{
			table_close(rel, AccessShareLock);
			v->poisoned = true;
			*overrun = true;
			return;
		}
	}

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
	{
		v->poisoned = true;
		table_close(rel, AccessShareLock);
		return;
	}

	try_pos = v->ring_pos;
	new_csn = v->csn;
	pg_memory_barrier();
	target_pos = KyberRingWritePos();

	/* Drain all unread frames up to target_pos in 2 MB chunks (handles >2 MB bursts without truncation). */
	while (!*overrun && try_pos < target_pos)
	{
		char	   *buf;
		Size		got;

		if (nchunks >= IVM_MAX_SYNC_CHUNKS)
		{
			*overrun = true;
			break;
		}
		buf = (char *) palloc(IVM_SYNC_CHUNK_BYTES);
		got = KyberRingRead(&try_pos, buf, IVM_SYNC_CHUNK_BYTES, overrun);
		if (*overrun || got == 0)
		{
			pfree(buf);
			if (!*overrun && try_pos < target_pos)
				*overrun = true;
			break;
		}
		chunks[nchunks] = buf;
		chunk_lens[nchunks] = got;
		nchunks++;
	}

	PG_TRY();
	{
		/* Pass 1: pre-scan ALL chunks for DDL / OVERFLOW / COARSE / unseen BEFORE detoasting any tuple! */
		for (c = 0; !*overrun && c < nchunks; c++)
		{
			const char *readbuf = chunks[c];
			Size		got = chunk_lens[c];
			Size		off = 0;

			while (!*overrun && off + sizeof(KyberRingTxnHeader) <= got)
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
				if (hdr.dboid == MyDatabaseId && ivm_unseen(v, hdr.xid))
				{
					*overrun = true;
					break;
				}
				if (hdr.dboid == MyDatabaseId && hdr.nchanges > 0 && !(v->horizon && ivm_scan_showed(v, hdr.xid)))
				{
					p = readbuf + off + MAXALIGN(sizeof(KyberRingTxnHeader)) +
						MAXALIGN((Size) hdr.nhits * sizeof(uint64));
					for (i = 0; i < hdr.nchanges; i++)
					{
						KyberRingChangeHeader ch;

						memcpy(&ch, p, sizeof(ch));
						p += MAXALIGN(sizeof(KyberRingChangeHeader)) + MAXALIGN(ch.old_len) + MAXALIGN(ch.new_len);
						if ((ch.relid == v->relid || ch.relnumber == v->relnumber) && ch.op == KYBER_OP_COARSE)
						{
							*overrun = true;
							break;
						}
					}
				}
				off += hdr.total_len;
			}
		}

		/* Pass 2: apply tuples from all clean chunks. */
		for (c = 0; !*overrun && c < nchunks; c++)
		{
			const char *readbuf = chunks[c];
			Size		got = chunk_lens[c];
			Size		off = 0;

			while (!*overrun && off + sizeof(KyberRingTxnHeader) <= got)
			{
				KyberRingTxnHeader hdr;
				const char *p;
				uint32		i;

				memcpy(&hdr, readbuf + off, sizeof(hdr));
				if (hdr.magic != KYBER_RING_MAGIC || hdr.total_len == 0 || off + hdr.total_len > got)
					break;
				new_csn = hdr.csn;
				if (hdr.dboid == MyDatabaseId && hdr.nchanges > 0 && !(v->horizon && ivm_scan_showed(v, hdr.xid)))
				{
					(*txns_applied)++;
					p = readbuf + off + MAXALIGN(sizeof(KyberRingTxnHeader)) +
						MAXALIGN((Size) hdr.nhits * sizeof(uint64));
					for (i = 0; !*overrun && i < hdr.nchanges; i++)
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

						if (ch.old_len >= SizeofHeapTupleHeader)
						{
							HeapTupleData ht;

							memset(&ht, 0, sizeof(ht));
							ht.t_len = ch.old_len;
							ht.t_data = (HeapTupleHeader) old_ptr;
							if (ivm_apply_tuple(v, &ht, -1, overrun))
								(*rows_applied)++;
							if (*overrun)
								break;
						}
						if (ch.new_len >= SizeofHeapTupleHeader)
						{
							HeapTupleData ht;

							memset(&ht, 0, sizeof(ht));
							ht.t_len = ch.new_len;
							ht.t_data = (HeapTupleHeader) new_ptr;
							if (ivm_apply_tuple(v, &ht, +1, overrun))
								(*rows_applied)++;
							if (*overrun)
								break;
						}
					}
				}
				off += hdr.total_len;
			}
		}
	}
	PG_CATCH();
	{
		v->poisoned = true;
		table_close(rel, AccessShareLock);
		PG_RE_THROW();
	}
	PG_END_TRY();

	for (c = 0; c < nchunks; c++)
		pfree(chunks[c]);
	table_close(rel, AccessShareLock);

	if (!*overrun)
	{
		v->ring_pos = try_pos;
		v->csn = new_csn;
		if (clear_at > 0 && v->ring_pos >= clear_at)
			v->horizon = false;
	}
	else
		v->poisoned = true;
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
