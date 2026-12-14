/*
 * ivm.c: Template-Centric Parameter Inversion (SUBS ENR + Delta Join).
 *
 * Works on BOTH Gear 1 (vanilla Postgres 14-19) and Gear 2 (patched PG 18.7).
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
