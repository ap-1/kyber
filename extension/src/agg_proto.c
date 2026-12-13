/*
 * agg_proto.c: a prototype, for measuring. Three ways to keep one table's aggregate statement current from the commit ring, behind one interface, so that the same harness (kybersql/bench/agg-bench.ts) can hold each against a fresh run and against the Z-set engine in ivm_sql.c:
 *
 *   moving    each group holds Postgres's own transition state for each aggregate that has an inverse transition function (pg_aggregate.aggminvtransfn, what a moving window frame uses) or is a min or max (aggsortop). A change adds the new row's contribution with the transition function and takes the old row's away with the inverse. Where the inverse declines (it returns NULL), an extremum is removed, or an aggregate has neither, the group is probed.
 *   probe     nothing but each group's output row is held. A change names its old and new group, and the statement runs for each, restricted to it.
 *   remember  moving, but the old row's contribution comes from a map of every row's contribution by primary key instead of from the change's old tuple, as it would have to under REPLICA IDENTITY DEFAULT.
 *
 * A row of the result is the executor's wherever it came from a run or a group probe, and otherwise the statement's own target expressions over the aggregates' final functions. Order is the statement's sort operators over those values; two rows they cannot tell apart, or a LIMIT with no ORDER BY, send the view to a run.
 *
 * Not for release: one ordinary table, no joins, no policies, no plan invalidation, and a registration that assumes no writer is committing while it reads.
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

#include "fmgr.h"
#include "utils/builtins.h"

#if HAVE_KYBER_CORE && PG_VERSION_NUM >= 180000

#include "access/htup_details.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_index.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "executor/executor.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/analyze.h"
#include "parser/parse_agg.h"
#include "parser/parse_oper.h"
#include "parser/parser.h"
#include "parser/parsetree.h"
#include "port/atomics.h"
#include "rewrite/rewriteHandler.h"
#include "storage/lmgr.h"
#include "tcop/tcopprot.h"
#include "utils/array.h"
#include "utils/datum.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/sortsupport.h"
#include "utils/syscache.h"

#include "kyber.h"

#define AGG_MAX_ARGS 4
#define AGG_MAX_GROUPCOLS 8
#define AGG_MAX_PK 4
#define AGG_RING_BUF (2 * 1024 * 1024)

typedef enum
{
	MODE_MOVING, MODE_PROBE, MODE_REMEMBER
}			AggMode;

typedef struct AggMeta
{
	Aggref	   *ref;
	bool		maintained;		/* a state is held and advanced */
	bool		extremum;		/* min or max: no inverse, and removing the extremum declines */
	Oid			finalfn_oid;
	FmgrInfo	transfn;
	FmgrInfo	invfn;
	FmgrInfo	finalfn;
	int			final_nargs;
	Oid			transtype;
	int16		translen;
	bool		transbyval;
	bool		init_null;
	char	   *init_text;
	Oid			collid;
	int			nargs;
	ExprState  *args[AGG_MAX_ARGS];
	int16		arglen[AGG_MAX_ARGS];
	bool		argbyval[AGG_MAX_ARGS];
	ExprState  *filter;
	SortSupportData cmp;		/* an extremum's order */
	Oid			restype;
	Oid			rescoll;
	int			in_argcol;		/* its first argument's column in the input statement */
	int			in_filtercol;	/* its FILTER's, or -1 */
	int			val0;			/* its first argument's place in a remembered row */
}			AggMeta;

typedef struct AggVal
{
	Datum		v;
	bool		isnull;
	int64		n;				/* inputs it holds */
}			AggVal;

typedef struct GKey
{
	uint32		hash;
	Datum	   *vals;
	bool	   *nulls;
}			GKey;

typedef struct AggGroup
{
	GKey		key;
	int64		rows;			/* contributions it holds (moving, remember) */
	AggVal	   *vals;
	bool		touched;
	bool		dirty;			/* its row has to come from the executor */
	bool		stale;			/* its states have to be folded again */
	bool		rep_mixed;		/* two of its rows spell a key differently: which one shows is the scan's choice */
	bool		has_out;
	char	   *out;			/* its row, as a JSON array of texts */
	Datum	   *sort;
	bool	   *sortnull;
}			AggGroup;

typedef struct PKey
{
	int64		k[AGG_MAX_PK];
}			PKey;

typedef struct Remembered
{
	PKey		key;
	AggGroup	   *group;
	uint32		pass;			/* which aggregates' FILTERs it passed */
	Datum	   *vals;
	bool	   *nulls;
}			Remembered;

typedef struct View
{
	int64		id;
	MemoryContext cxt;
	MemoryContext statecxt;
	AggMode		mode;
	char	   *sql;
	int			nparams;
	ParamListInfo params;
	Oid			relid;
	int			rtindex;
	/* A row's contribution, worked out from its tuple */
	TupleTableSlot *scan;
	ExprContext *econtext;
	ExprState  *where;
	int			ngroups;
	ExprState  *gexpr[AGG_MAX_GROUPCOLS];
	Node	   *gnode[AGG_MAX_GROUPCOLS];	/* over the table's columns */
	Oid			gtype[AGG_MAX_GROUPCOLS];
	int32		gtypmod[AGG_MAX_GROUPCOLS];
	Oid			gcoll[AGG_MAX_GROUPCOLS];
	int16		glen[AGG_MAX_GROUPCOLS];
	bool		gbyval[AGG_MAX_GROUPCOLS];
	Oid			geqop[AGG_MAX_GROUPCOLS];
	FmgrInfo	ghash[AGG_MAX_GROUPCOLS];
	FmgrInfo	geq[AGG_MAX_GROUPCOLS];
	int			naggs;
	AggMeta    *aggs;
	bool		any_unmaintained;
	int			nvals;			/* arguments of maintained aggregates, in all */
	WindowAggState *winctx;
	/* A group's row, worked out from its states */
	TupleTableSlot *outslot;
	ExprContext *outecxt;
	ExprState  *having;
	int			nvis;
	char	  **colname;
	Oid		   *coltype;
	FmgrInfo   *colout;
	ExprState **proj;
	int		   *viscol;			/* each visible column's in a seed or probe row */
	int			nsort;
	ExprState **sortexpr;
	SortSupportData *ssup;
	int		   *sortcol;
	int16	   *sortlen;
	bool	   *sortbyval;
	bool		has_limit;
	int64		limit;			/* -1 for none */
	int64		offset;
	/* Statements */
	Query	   *seedq;			/* the statement, its hidden sort columns shown and its group columns appended */
	int			seed_gcol0;
	PlannedStmt *seed;
	PlannedStmt *probe[1 << AGG_MAX_GROUPCOLS]; /* by which keys are null */
	Query	   *inputq;			/* each row's group columns and aggregate arguments */
	PlannedStmt *input;
	PlannedStmt *input_group[1 << AGG_MAX_GROUPCOLS];
	int			in_pkcol0;
	/* remember */
	int			npk;
	AttrNumber	pkatt[AGG_MAX_PK];
	HTAB	   *remembered;
	HTAB	   *groups;
	uint64		ring_pos;
	/* the last run's rows, when order had to come from one */
	List	   *touched;
	bool		need_run;
	uint64		n_maintained;
	uint64		n_group_probes;
	uint64		n_refolds;
	uint64		n_runs;
}			View;

typedef struct ViewSlot
{
	int64		id;
	View	   *view;
}			ViewSlot;

static HTAB *views = NULL;
static MemoryContext views_cxt = NULL;
static View *cmp_view = NULL;

/* ---------------------------------------------------------------------------------------------
 * Groups
 */

static uint32
gkey_hash(const void *key, Size keysize)
{
	return ((const GKey *) key)->hash;
}

static int
gkey_match(const void *a, const void *b, Size keysize)
{
	const GKey *ka = a;
	const GKey *kb = b;
	View	   *v = cmp_view;
	int			i;

	if (ka->hash != kb->hash)
		return 1;
	for (i = 0; i < v->ngroups; i++)
	{
		if (ka->nulls[i] != kb->nulls[i])
			return 1;
		if (!ka->nulls[i] && !DatumGetBool(FunctionCall2Coll(&v->geq[i], v->gcoll[i], ka->vals[i], kb->vals[i])))
			return 1;
	}
	return 0;
}

static uint32
hash_key(View *v, Datum *vals, bool *nulls)
{
	uint32		h = 0;
	int			i;

	for (i = 0; i < v->ngroups; i++)
		h = hash_combine(h, nulls[i] ? 0 : DatumGetUInt32(FunctionCall1Coll(&v->ghash[i], v->gcoll[i], vals[i])));
	return h;
}

static void
init_state(View *v, AggMeta *am, AggVal *st)
{
	st->n = 0;
	st->isnull = am->init_null;
	st->v = (Datum) 0;
	if (!am->init_null)
	{
		MemoryContext old = MemoryContextSwitchTo(v->statecxt);
		Oid			in,
					ioparam;

		getTypeInputInfo(am->transtype, &in, &ioparam);
		st->v = OidInputFunctionCall(in, am->init_text, ioparam, -1);
		MemoryContextSwitchTo(old);
	}
}

static AggGroup *
find_group(View *v, Datum *vals, bool *nulls, bool create, bool *created)
{
	GKey		k;
	AggGroup	   *g;
	bool		found;
	int			i;

	k.hash = hash_key(v, vals, nulls);
	k.vals = vals;
	k.nulls = nulls;
	cmp_view = v;
	g = hash_search(v->groups, &k, create ? HASH_ENTER : HASH_FIND, &found);
	if (created)
		*created = (g != NULL && !found);
	if (g != NULL && !found)
	{
		MemoryContext old = MemoryContextSwitchTo(v->cxt);

		g->key.vals = palloc(sizeof(Datum) * Max(v->ngroups, 1));
		g->key.nulls = palloc(sizeof(bool) * Max(v->ngroups, 1));
		for (i = 0; i < v->ngroups; i++)
		{
			g->key.nulls[i] = nulls[i];
			g->key.vals[i] = nulls[i] ? (Datum) 0 : datumCopy(vals[i], v->gbyval[i], v->glen[i]);
		}
		g->rows = 0;
		g->vals = palloc0(sizeof(AggVal) * Max(v->naggs, 1));
		g->touched = g->dirty = g->stale = g->rep_mixed = g->has_out = false;
		g->out = NULL;
		g->sort = v->nsort > 0 ? palloc0(sizeof(Datum) * v->nsort) : NULL;
		g->sortnull = v->nsort > 0 ? palloc0(sizeof(bool) * v->nsort) : NULL;
		MemoryContextSwitchTo(old);
		for (i = 0; i < v->naggs; i++)
			if (v->aggs[i].maintained)
				init_state(v, &v->aggs[i], &g->vals[i]);
	}
	return g;
}

static void
clear_out(View *v, AggGroup *g)
{
	int			i;

	if (g->out)
		pfree(g->out);
	g->out = NULL;
	for (i = 0; i < v->nsort; i++)
	{
		if (g->has_out && !g->sortnull[i] && !v->sortbyval[i])
			pfree(DatumGetPointer(g->sort[i]));
		g->sort[i] = (Datum) 0;
		g->sortnull[i] = true;
	}
	g->has_out = false;
}

static void
drop_group(View *v, AggGroup *g)
{
	int			i;

	clear_out(v, g);
	for (i = 0; i < v->ngroups; i++)
		if (!g->key.nulls[i] && !v->gbyval[i])
			pfree(DatumGetPointer(g->key.vals[i]));
	pfree(g->key.vals);
	pfree(g->key.nulls);
	pfree(g->vals);
	if (g->sort)
		pfree(g->sort);
	if (g->sortnull)
		pfree(g->sortnull);
	cmp_view = v;
	hash_search(v->groups, &g->key, HASH_REMOVE, NULL);
}

static void
touch(View *v, AggGroup *g)
{
	if (!g->touched)
	{
		MemoryContext old = MemoryContextSwitchTo(v->cxt);

		g->touched = true;
		v->touched = lappend(v->touched, g);
		MemoryContextSwitchTo(old);
	}
}

/* ---------------------------------------------------------------------------------------------
 * Postgres's transition functions, called as a window aggregate calls them (nodeWindowAgg.c)
 */

static void
take_result(View *v, AggMeta *am, AggVal *st, Datum result, bool isnull)
{
	if (!am->transbyval && !isnull && (st->isnull || DatumGetPointer(result) != DatumGetPointer(st->v)))
	{
		MemoryContext old = MemoryContextSwitchTo(v->statecxt);

		result = datumCopy(result, am->transbyval, am->translen);
		MemoryContextSwitchTo(old);
		if (!st->isnull)
			pfree(DatumGetPointer(st->v));
	}
	else if (!am->transbyval && isnull && !st->isnull)
		pfree(DatumGetPointer(st->v));
	st->v = isnull ? (Datum) 0 : result;
	st->isnull = isnull;
}

static void
advance(View *v, AggMeta *am, AggVal *st, Datum *args, bool *nulls)
{
	LOCAL_FCINFO(fcinfo, AGG_MAX_ARGS + 1);
	Datum		result;
	int			i;

	if (am->transfn.fn_strict)
	{
		for (i = 0; i < am->nargs; i++)
			if (nulls[i])
				return;
		if (st->n == 0 && st->isnull && am->init_null)
		{
			MemoryContext old = MemoryContextSwitchTo(v->statecxt);

			st->v = datumCopy(args[0], am->transbyval, am->translen);
			st->isnull = false;
			st->n = 1;
			MemoryContextSwitchTo(old);
			return;
		}
		if (st->isnull)
			return;
	}
	InitFunctionCallInfoData(*fcinfo, &am->transfn, am->nargs + 1, am->collid, (Node *) v->winctx, NULL);
	v->winctx->curaggcontext = v->statecxt;
	fcinfo->args[0].value = st->v;
	fcinfo->args[0].isnull = st->isnull;
	for (i = 0; i < am->nargs; i++)
	{
		fcinfo->args[i + 1].value = args[i];
		fcinfo->args[i + 1].isnull = nulls[i];
	}
	result = FunctionCallInvoke(fcinfo);
	st->n++;
	take_result(v, am, st, result, fcinfo->isnull);
}

/* Takes an input out of a state; false where the state cannot say what is left. */
static bool
retreat(View *v, AggMeta *am, AggVal *st, Datum *args, bool *nulls)
{
	LOCAL_FCINFO(fcinfo, AGG_MAX_ARGS + 1);
	Datum		result;
	int			i;

	if (am->extremum ? am->transfn.fn_strict : am->invfn.fn_strict)
		for (i = 0; i < am->nargs; i++)
			if (nulls[i])
				return true;
	if (st->n <= 0)
		return false;
	/* The last input out leaves the initial state, which an inverse does not give back. */
	if (st->n == 1)
	{
		if (!st->isnull && !am->transbyval)
			pfree(DatumGetPointer(st->v));
		init_state(v, am, st);
		return true;
	}
	if (st->isnull)
		return false;
	if (am->extremum)
	{
		if (nulls[0] || ApplySortComparator(args[0], false, st->v, false, &am->cmp) == 0)
			return false;
		st->n--;
		return true;
	}
	InitFunctionCallInfoData(*fcinfo, &am->invfn, am->nargs + 1, am->collid, (Node *) v->winctx, NULL);
	v->winctx->curaggcontext = v->statecxt;
	fcinfo->args[0].value = st->v;
	fcinfo->args[0].isnull = false;
	for (i = 0; i < am->nargs; i++)
	{
		fcinfo->args[i + 1].value = args[i];
		fcinfo->args[i + 1].isnull = nulls[i];
	}
	result = FunctionCallInvoke(fcinfo);
	if (fcinfo->isnull)
		return false;
	st->n--;
	take_result(v, am, st, result, false);
	return true;
}

static Datum
finalize(View *v, AggMeta *am, AggVal *st, bool *isnull)
{
	LOCAL_FCINFO(fcinfo, FUNC_MAX_ARGS);
	Datum		result;
	int			i;

	if (!OidIsValid(am->finalfn_oid))
	{
		*isnull = st->isnull;
		return st->v;
	}
	if (am->finalfn.fn_strict && st->isnull)
	{
		*isnull = true;
		return (Datum) 0;
	}
	InitFunctionCallInfoData(*fcinfo, &am->finalfn, am->final_nargs, am->collid, (Node *) v->winctx, NULL);
	v->winctx->curaggcontext = v->statecxt;
	fcinfo->args[0].value = st->v;
	fcinfo->args[0].isnull = st->isnull;
	for (i = 1; i < am->final_nargs; i++)
	{
		fcinfo->args[i].value = (Datum) 0;
		fcinfo->args[i].isnull = true;
	}
	result = FunctionCallInvoke(fcinfo);
	*isnull = fcinfo->isnull;
	return result;
}

/* ---------------------------------------------------------------------------------------------
 * Rows
 */

static char *
row_json(View *v, Datum *vals, bool *nulls)
{
	StringInfoData s;
	int			c;

	initStringInfo(&s);
	appendStringInfoChar(&s, '[');
	for (c = 0; c < v->nvis; c++)
	{
		if (c > 0)
			appendStringInfoChar(&s, ',');
		if (nulls[c])
			appendStringInfoString(&s, "null");
		else
		{
			char	   *t = OutputFunctionCall(&v->colout[c], vals[c]);

			escape_json(&s, t);
			pfree(t);
		}
	}
	appendStringInfoChar(&s, ']');
	return s.data;
}

static void
set_out(View *v, AggGroup *g, char *json, Datum *sort, bool *sortnull)
{
	MemoryContext old;
	int			i;

	clear_out(v, g);
	old = MemoryContextSwitchTo(v->cxt);
	g->out = pstrdup(json);
	for (i = 0; i < v->nsort; i++)
	{
		g->sortnull[i] = sortnull[i];
		g->sort[i] = sortnull[i] ? (Datum) 0 : datumCopy(sort[i], v->sortbyval[i], v->sortlen[i]);
	}
	g->has_out = true;
	MemoryContextSwitchTo(old);
}

/* A group's row from its states: the statement's targets over the final functions' values. */
static void
project(View *v, AggGroup *g)
{
	Datum	   *vals = v->outslot->tts_values;
	bool	   *nulls = v->outslot->tts_isnull;
	Datum		out[64];
	bool		outnull[64];
	Datum		sort[16];
	bool		sortnull[16];
	char	   *json;
	MemoryContext old;
	int			i;

	ResetExprContext(v->outecxt);
	old = MemoryContextSwitchTo(v->outecxt->ecxt_per_tuple_memory);
	ExecClearTuple(v->outslot);
	for (i = 0; i < v->ngroups; i++)
	{
		vals[i] = g->key.vals[i];
		nulls[i] = g->key.nulls[i];
	}
	for (i = 0; i < v->naggs; i++)
		vals[v->ngroups + i] = finalize(v, &v->aggs[i], &g->vals[i], &nulls[v->ngroups + i]);
	ExecStoreVirtualTuple(v->outslot);
	v->outecxt->ecxt_scantuple = v->outslot;
	v->outecxt->ecxt_param_list_info = v->params;
	if (v->having != NULL && !ExecQual(v->having, v->outecxt))
	{
		MemoryContextSwitchTo(old);
		clear_out(v, g);
		return;
	}
	for (i = 0; i < v->nvis; i++)
		out[i] = ExecEvalExpr(v->proj[i], v->outecxt, &outnull[i]);
	for (i = 0; i < v->nsort; i++)
		sort[i] = ExecEvalExpr(v->sortexpr[i], v->outecxt, &sortnull[i]);
	json = row_json(v, out, outnull);
	MemoryContextSwitchTo(old);
	set_out(v, g, json, sort, sortnull);
}

/* ---------------------------------------------------------------------------------------------
 * Running a statement
 */

typedef struct Receiver
{
	DestReceiver pub;
	void		(*row) (View *v, TupleTableSlot *slot, void *arg);
	View	   *view;
	void	   *arg;
	MemoryContext cxt;
}			Receiver;

static bool
receive(TupleTableSlot *slot, DestReceiver *self)
{
	Receiver   *r = (Receiver *) self;

	MemoryContext old = MemoryContextSwitchTo(r->cxt);

	slot_getallattrs(slot);
	r->row(r->view, slot, r->arg);
	MemoryContextSwitchTo(old);
	return true;
}

static void
receiver_startup(DestReceiver *self, int operation, TupleDesc typeinfo)
{
}

static void
receiver_noop(DestReceiver *self)
{
}

static void
execute(View *v, PlannedStmt *stmt, ParamListInfo params, void (*row) (View *, TupleTableSlot *, void *), void *arg)
{
	Receiver	r;
	QueryDesc  *qd;

	memset(&r, 0, sizeof(r));
	r.pub.receiveSlot = receive;
	r.pub.rStartup = receiver_startup;
	r.pub.rShutdown = receiver_noop;
	r.pub.rDestroy = receiver_noop;
	r.pub.mydest = DestNone;
	r.row = row;
	r.view = v;
	r.arg = arg;
	r.cxt = CurrentMemoryContext;
	qd = CreateQueryDesc(stmt, v->sql, GetActiveSnapshot(), InvalidSnapshot, &r.pub, params, NULL, 0);
	ExecutorStart(qd, 0);
	ExecutorRun(qd, ForwardScanDirection, 0);
	ExecutorFinish(qd);
	ExecutorEnd(qd);
	FreeQueryDesc(qd);
}

static PlannedStmt *
plan_in(View *v, Query *q)
{
	MemoryContext scratch = AllocSetContextCreate(CurrentMemoryContext, "kyber agg plan", ALLOCSET_DEFAULT_SIZES);
	MemoryContext old = MemoryContextSwitchTo(scratch);
	PlannedStmt *stmt = pg_plan_query(copyObject(q), v->sql, 0, NULL);

	MemoryContextSwitchTo(v->cxt);
	stmt = copyObject(stmt);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(scratch);
	return stmt;
}

/* The statement's own parameters, and after them a group's key where one is given. */
static ParamListInfo
key_params(View *v, AggGroup *g)
{
	ParamListInfo p = makeParamList(v->nparams + v->ngroups);
	int			i;

	for (i = 0; i < v->nparams; i++)
		p->params[i] = v->params->params[i];
	for (i = 0; i < v->ngroups; i++)
	{
		p->params[v->nparams + i].ptype = v->gtype[i];
		p->params[v->nparams + i].pflags = PARAM_FLAG_CONST;
		p->params[v->nparams + i].isnull = g ? g->key.nulls[i] : true;
		p->params[v->nparams + i].value = g ? g->key.vals[i] : (Datum) 0;
	}
	return p;
}

/* A query restricted to one group: each grouping expression equal to its key by the grouping's own operator, or null. */
static Query *
restrict_to_group(View *v, Query *q, int nullmask)
{
	Query	   *rq = copyObject(q);
	List	   *quals = NIL;
	int			i;

	for (i = 0; i < v->ngroups; i++)
	{
		if (nullmask & (1 << i))
		{
			NullTest   *nt = makeNode(NullTest);

			nt->arg = copyObject((Expr *) v->gnode[i]);
			nt->nulltesttype = IS_NULL;
			nt->argisrow = false;
			nt->location = -1;
			quals = lappend(quals, nt);
		}
		else
		{
			Param	   *param = makeNode(Param);
			OpExpr	   *eq;

			param->paramkind = PARAM_EXTERN;
			param->paramid = v->nparams + i + 1;
			param->paramtype = v->gtype[i];
			param->paramtypmod = -1;
			param->paramcollid = v->gcoll[i];
			param->location = -1;
			eq = (OpExpr *) make_opclause(v->geqop[i], BOOLOID, false, copyObject((Expr *) v->gnode[i]), (Expr *) param, InvalidOid, v->gcoll[i]);
			set_opfuncid(eq);
			quals = lappend(quals, eq);
		}
	}
	if (rq->jointree->quals != NULL)
		quals = lcons(rq->jointree->quals, quals);
	rq->jointree->quals = (Node *) make_ands_explicit(quals);
	return rq;
}

static int
nullmask_of(View *v, AggGroup *g)
{
	int			m = 0;
	int			i;

	for (i = 0; i < v->ngroups; i++)
		if (g->key.nulls[i])
			m |= 1 << i;
	return m;
}

/* A seed or probe row: its visible columns as text, its sort values, and its group. */
typedef struct SeedArg
{
	AggGroup	   *only;			/* a probe's group; NULL for a seed, which finds each row's */
	bool		got;
	List	   *order;			/* a seed's rows, in the run's order */
}			SeedArg;

static void
seed_row(View *v, TupleTableSlot *slot, void *arg)
{
	SeedArg    *sa = arg;
	AggGroup	   *g = sa->only;
	Datum		vis[64];
	bool		visnull[64];
	Datum		sort[16];
	bool		sortnull[16];
	char	   *json;
	int			i;

	if (g == NULL)
		g = find_group(v, &slot->tts_values[v->seed_gcol0], &slot->tts_isnull[v->seed_gcol0], true, NULL);
	for (i = 0; i < v->nvis; i++)
	{
		vis[i] = slot->tts_values[v->viscol[i]];
		visnull[i] = slot->tts_isnull[v->viscol[i]];
	}
	for (i = 0; i < v->nsort; i++)
	{
		sort[i] = slot->tts_values[v->sortcol[i]];
		sortnull[i] = slot->tts_isnull[v->sortcol[i]];
	}
	json = row_json(v, vis, visnull);
	set_out(v, g, json, sort, sortnull);
	sa->got = true;
	sa->order = lappend(sa->order, pstrdup(json));
	pfree(json);
}

/* The statement for one group: its row is the executor's, or it has none. */
static void
probe_group(View *v, AggGroup *g)
{
	int			mask = nullmask_of(v, g);
	SeedArg		sa = {g, false, NIL};

	if (v->probe[mask] == NULL)
		v->probe[mask] = plan_in(v, restrict_to_group(v, v->seedq, mask));
	execute(v, v->probe[mask], key_params(v, g), seed_row, &sa);
	if (!sa.got)
		clear_out(v, g);
	v->n_group_probes++;
}

/* ---------------------------------------------------------------------------------------------
 * Contributions
 */

typedef struct Contribution
{
	bool		pass;
	Datum		gvals[AGG_MAX_GROUPCOLS];
	bool		gnulls[AGG_MAX_GROUPCOLS];
	uint32		fpass;
	Datum	   *vals;			/* [nvals] */
	bool	   *nulls;
}			Contribution;

/* What a tuple of the table gives the statement, by the statement's own expressions. Its values last until the next call. */
static void
contribution(View *v, HeapTuple tuple, Contribution *c, bool keys_only)
{
	int			i,
				a;

	ResetExprContext(v->econtext);
	ExecStoreHeapTuple(tuple, v->scan, false);
	v->econtext->ecxt_scantuple = v->scan;
	v->econtext->ecxt_param_list_info = v->params;
	c->pass = v->where == NULL || ExecQual(v->where, v->econtext);
	c->fpass = 0;
	if (!c->pass)
		return;
	for (i = 0; i < v->ngroups; i++)
		c->gvals[i] = ExecEvalExprSwitchContext(v->gexpr[i], v->econtext, &c->gnulls[i]);
	if (keys_only)
		return;
	for (i = 0; i < v->naggs; i++)
	{
		AggMeta    *am = &v->aggs[i];

		if (!am->maintained)
			continue;
		if (am->filter != NULL && !ExecQual(am->filter, v->econtext))
			continue;
		c->fpass |= 1u << i;
		for (a = 0; a < am->nargs; a++)
			c->vals[am->val0 + a] = ExecEvalExprSwitchContext(am->args[a], v->econtext, &c->nulls[am->val0 + a]);
	}
}

static void
note_rep(View *v, AggGroup *g, Datum *vals, bool *nulls)
{
	int			i;

	for (i = 0; i < v->ngroups && !g->rep_mixed; i++)
		if (!nulls[i] && !g->key.nulls[i] && !datum_image_eq(vals[i], g->key.vals[i], v->gbyval[i], v->glen[i]))
			g->rep_mixed = true;
}

static void
add_to(View *v, AggGroup *g, uint32 fpass, Datum *vals, bool *nulls)
{
	int			i;

	g->rows++;
	for (i = 0; i < v->naggs; i++)
	{
		AggMeta    *am = &v->aggs[i];

		if (am->maintained && (fpass & (1u << i)))
			advance(v, am, &g->vals[i], &vals[am->val0], &nulls[am->val0]);
	}
}

static void
remove_from(View *v, AggGroup *g, uint32 fpass, Datum *vals, bool *nulls)
{
	int			i;

	g->rows--;
	for (i = 0; i < v->naggs; i++)
	{
		AggMeta    *am = &v->aggs[i];

		if (am->maintained && (fpass & (1u << i)) && !g->stale && !retreat(v, am, &g->vals[i], &vals[am->val0], &nulls[am->val0]))
			g->stale = true;
	}
}

static bool
pkey_of(View *v, HeapTuple tuple, PKey *k)
{
	int			i;

	memset(k, 0, sizeof(*k));
	for (i = 0; i < v->npk; i++)
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, v->pkatt[i], v->scan->tts_tupleDescriptor, &isnull);

		if (isnull)
			return false;
		k->k[i] = DatumGetInt64(d);
	}
	return true;
}

static void
remember(View *v, PKey *k, AggGroup *g, uint32 fpass, Datum *vals, bool *nulls)
{
	bool		found;
	Remembered *r = hash_search(v->remembered, k, HASH_ENTER, &found);
	MemoryContext old = MemoryContextSwitchTo(v->cxt);
	int			i,
				a;

	Assert(!found);
	r->group = g;
	r->pass = fpass;
	r->vals = v->nvals > 0 ? palloc0(sizeof(Datum) * v->nvals) : NULL;
	r->nulls = v->nvals > 0 ? palloc0(sizeof(bool) * v->nvals) : NULL;
	for (i = 0; i < v->naggs; i++)
	{
		AggMeta    *am = &v->aggs[i];

		if (!am->maintained || !(fpass & (1u << i)))
			continue;
		for (a = 0; a < am->nargs; a++)
		{
			int			at = am->val0 + a;

			r->nulls[at] = nulls[at];
			r->vals[at] = nulls[at] ? (Datum) 0 : datumCopy(vals[at], am->argbyval[a], am->arglen[a]);
		}
	}
	MemoryContextSwitchTo(old);
}

static void
forget(View *v, Remembered *r)
{
	int			i,
				a;

	for (i = 0; i < v->naggs; i++)
	{
		AggMeta    *am = &v->aggs[i];

		if (!am->maintained || !(r->pass & (1u << i)))
			continue;
		for (a = 0; a < am->nargs; a++)
			if (!r->nulls[am->val0 + a] && !am->argbyval[a])
				pfree(DatumGetPointer(r->vals[am->val0 + a]));
	}
	if (r->vals)
		pfree(r->vals);
	if (r->nulls)
		pfree(r->nulls);
	hash_search(v->remembered, &r->key, HASH_REMOVE, NULL);
}

/* An input statement's row, folded into its group's states. */
typedef struct FoldArg
{
	AggGroup	   *only;
}			FoldArg;

static void
fold_row(View *v, TupleTableSlot *slot, void *arg)
{
	FoldArg    *fa = arg;
	AggGroup	   *g = fa->only;
	Datum	   *vals;
	bool	   *nulls;
	uint32		fpass = 0;
	MemoryContext old;
	int			i,
				a;

	ResetExprContext(v->econtext);
	old = MemoryContextSwitchTo(v->econtext->ecxt_per_tuple_memory);
	vals = palloc(sizeof(Datum) * Max(v->nvals, 1));
	nulls = palloc(sizeof(bool) * Max(v->nvals, 1));

	if (g == NULL)
		g = find_group(v, slot->tts_values, slot->tts_isnull, true, NULL);
	note_rep(v, g, slot->tts_values, slot->tts_isnull);
	for (i = 0; i < v->naggs; i++)
	{
		AggMeta    *am = &v->aggs[i];

		if (!am->maintained)
			continue;
		if (am->in_filtercol >= 0 && (slot->tts_isnull[am->in_filtercol] || !DatumGetBool(slot->tts_values[am->in_filtercol])))
			continue;
		fpass |= 1u << i;
		for (a = 0; a < am->nargs; a++)
		{
			vals[am->val0 + a] = slot->tts_values[am->in_argcol + a];
			nulls[am->val0 + a] = slot->tts_isnull[am->in_argcol + a];
		}
	}
	add_to(v, g, fpass, vals, nulls);
	if (v->mode == MODE_REMEMBER)
	{
		PKey		k;

		memset(&k, 0, sizeof(k));
		for (i = 0; i < v->npk; i++)
			k.k[i] = DatumGetInt64(slot->tts_values[v->in_pkcol0 + i]);
		if (fa->only == NULL)
			remember(v, &k, g, fpass, vals, nulls);
	}
	MemoryContextSwitchTo(old);
}

/* A group's states made again from its rows, as the executor returns them. */
static void
refold_group(View *v, AggGroup *g)
{
	int			mask = nullmask_of(v, g);
	FoldArg		fa = {g};
	int			i;

	for (i = 0; i < v->naggs; i++)
		if (v->aggs[i].maintained)
		{
			if (!g->vals[i].isnull && !v->aggs[i].transbyval)
				pfree(DatumGetPointer(g->vals[i].v));
			init_state(v, &v->aggs[i], &g->vals[i]);
		}
	g->rows = 0;
	if (v->input_group[mask] == NULL)
		v->input_group[mask] = v->ngroups > 0 ? plan_in(v, restrict_to_group(v, v->inputq, mask)) : v->input;
	execute(v, v->input_group[mask], key_params(v, g), fold_row, &fa);
	g->stale = false;
	v->n_refolds++;
}

/* ---------------------------------------------------------------------------------------------
 * A change
 */

static bool
apply_change(View *v, HeapTuple oldt, HeapTuple newt)
{
	Contribution c;
	AggGroup	   *g;

	c.vals = palloc(sizeof(Datum) * Max(v->nvals, 1));
	c.nulls = palloc(sizeof(bool) * Max(v->nvals, 1));
	if (v->mode == MODE_PROBE)
	{
		if (v->ngroups == 0)
		{
			v->need_run = true;
			return true;
		}
		if (oldt != NULL)
		{
			contribution(v, oldt, &c, true);
			if (c.pass)
			{
				g = find_group(v, c.gvals, c.gnulls, true, NULL);
				g->dirty = true;
				touch(v, g);
			}
		}
		if (newt != NULL)
		{
			contribution(v, newt, &c, true);
			if (c.pass)
			{
				g = find_group(v, c.gvals, c.gnulls, true, NULL);
				g->dirty = true;
				touch(v, g);
			}
		}
		return true;
	}
	if (oldt != NULL)
	{
		if (v->mode == MODE_REMEMBER)
		{
			PKey		k;
			Remembered *r;

			if (!pkey_of(v, oldt, &k))
				return false;
			r = hash_search(v->remembered, &k, HASH_FIND, NULL);
			if (r != NULL)
			{
				g = r->group;
				remove_from(v, g, r->pass, r->vals, r->nulls);
				if (v->any_unmaintained)
					g->dirty = true;
				touch(v, g);
				forget(v, r);
			}
		}
		else
		{
			contribution(v, oldt, &c, false);
			if (c.pass)
			{
				g = find_group(v, c.gvals, c.gnulls, false, NULL);
				if (g == NULL || g->rows <= 0)
					return false;
				remove_from(v, g, c.fpass, c.vals, c.nulls);
				if (v->any_unmaintained)
					g->dirty = true;
				touch(v, g);
			}
		}
	}
	if (newt != NULL)
	{
		contribution(v, newt, &c, false);
		if (c.pass)
		{
			bool		created;

			g = find_group(v, c.gvals, c.gnulls, true, &created);
			if (!created)
				note_rep(v, g, c.gvals, c.gnulls);
			if (!g->stale)
				add_to(v, g, c.fpass, c.vals, c.nulls);
			else
				g->rows++;
			if (v->any_unmaintained)
				g->dirty = true;
			touch(v, g);
			if (v->mode == MODE_REMEMBER)
			{
				PKey		k;

				if (!pkey_of(v, newt, &k))
					return false;
				remember(v, &k, g, c.fpass, c.vals, c.nulls);
			}
		}
	}
	v->n_maintained++;
	pfree(c.vals);
	pfree(c.nulls);
	return true;
}

/* Each group a batch touched gets its row: from its states, or from the executor. */
static void
settle(View *v)
{
	ListCell   *lc;

	foreach(lc, v->touched)
	{
		AggGroup	   *g = lfirst(lc);

		g->touched = false;
		if (v->mode == MODE_PROBE)
		{
			probe_group(v, g);
			g->dirty = false;
			if (!g->has_out)
				drop_group(v, g);
			continue;
		}
		if (v->ngroups > 0 && g->rows <= 0)
		{
			drop_group(v, g);
			continue;
		}
		if (g->stale)
			refold_group(v, g);
		if (g->dirty || g->rep_mixed)
		{
			if (v->ngroups == 0)
				v->need_run = true;
			else
				probe_group(v, g);
			g->dirty = false;
		}
		else
			project(v, g);
	}
	list_free(v->touched);
	v->touched = NIL;
}

/* ---------------------------------------------------------------------------------------------
 * The result
 */

typedef struct OutRow
{
	AggGroup	   *g;
}			OutRow;

static int
out_cmp(const void *a, const void *b, void *arg)
{
	View	   *v = arg;
	AggGroup	   *ga = ((const OutRow *) a)->g;
	AggGroup	   *gb = ((const OutRow *) b)->g;
	int			i;

	for (i = 0; i < v->nsort; i++)
	{
		int			c = ApplySortComparator(ga->sort[i], ga->sortnull[i], gb->sort[i], gb->sortnull[i], &v->ssup[i]);

		if (c != 0)
			return c;
	}
	return 0;
}

static void
append_cols(StringInfo out, View *v)
{
	int			i;

	appendStringInfoString(out, "\"cols\":[");
	for (i = 0; i < v->nvis; i++)
	{
		appendStringInfo(out, "%s[", i > 0 ? "," : "");
		escape_json(out, v->colname[i]);
		appendStringInfo(out, ",%u]", v->coltype[i]);
	}
	appendStringInfoChar(out, ']');
}

static void
append_run(StringInfo out, View *v)
{
	SeedArg		sa = {NULL, false, NIL};
	ListCell   *lc;

	execute(v, v->seed, v->params, seed_row, &sa);
	v->n_runs++;
	appendStringInfoString(out, "\"rows\":[");
	foreach(lc, sa.order)
		appendStringInfo(out, "%s%s", foreach_current_index(lc) > 0 ? "," : "", (char *) lfirst(lc));
	appendStringInfoChar(out, ']');
}

static void
append_result(StringInfo out, View *v)
{
	HASH_SEQ_STATUS seq;
	AggGroup	   *g;
	OutRow	   *rows;
	int			n = 0,
				cap = 64,
				i;
	int64		start,
				end;
	bool		tie = false;

	append_cols(out, v);
	appendStringInfoChar(out, ',');
	/* A LIMIT with no ORDER BY shows whichever rows the plan reaches first. */
	if (v->need_run || (v->nsort == 0 && v->ngroups > 0 && (v->has_limit || v->offset > 0)))
	{
		v->need_run = false;
		append_run(out, v);
		return;
	}
	rows = palloc(sizeof(OutRow) * cap);
	hash_seq_init(&seq, v->groups);
	while ((g = hash_seq_search(&seq)) != NULL)
	{
		if (!g->has_out)
			continue;
		if (n >= cap)
			rows = repalloc(rows, sizeof(OutRow) * (cap *= 2));
		rows[n++].g = g;
	}
	if (v->nsort > 0 && n > 1)
	{
		int64		from = Min(v->offset, (int64) n);
		int64		to = v->limit >= 0 ? Min((int64) n, from + Min(v->limit, (int64) n)) : n;

		qsort_arg(rows, n, sizeof(OutRow), out_cmp, v);
		/* A tie matters where it could change which rows show or in what order: inside the window, or across either edge of it. */
		for (i = Max(from, 1); i <= Min(to, (int64) n - 1) && !tie; i++)
			tie = out_cmp(&rows[i - 1], &rows[i], v) == 0;
		/* Two rows the statement's order cannot tell apart: only a run says which comes first. */
		if (tie)
		{
			pfree(rows);
			append_run(out, v);
			appendStringInfoString(out, ",\"tie\":true");
			return;
		}
	}
	start = Min(v->offset, n);
	end = v->limit >= 0 ? Min((int64) n, start + Min(v->limit, (int64) n)) : n;
	appendStringInfoString(out, "\"rows\":[");
	for (i = start; i < end; i++)
		appendStringInfo(out, "%s%s", i > start ? "," : "", rows[i].g->out);
	appendStringInfoChar(out, ']');
	if (v->nsort == 0 && v->ngroups > 0)
		appendStringInfoString(out, ",\"unordered\":true");
	pfree(rows);
}

/* ---------------------------------------------------------------------------------------------
 * Registration
 */

static Node *
flatten_group_vars(Node *node, List *rtable)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varlevelsup == 0 && var->varno >= 1 && var->varno <= list_length(rtable))
		{
			RangeTblEntry *rte = rt_fetch(var->varno, rtable);

			if (rte->rtekind == RTE_GROUP && var->varattno >= 1 && var->varattno <= list_length(rte->groupexprs))
				return flatten_group_vars((Node *) copyObject(list_nth(rte->groupexprs, var->varattno - 1)), rtable);
		}
		return (Node *) copyObject(var);
	}
	return expression_tree_mutator(node, flatten_group_vars, rtable);
}

typedef struct CollectAggs
{
	List	   *aggs;
}			CollectAggs;

static bool
collect_aggs(Node *node, CollectAggs *c)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
	{
		foreach(lc, c->aggs)
			if (equal(lfirst(lc), node))
				return false;
		c->aggs = lappend(c->aggs, node);
		return false;
	}
	return expression_tree_walker(node, collect_aggs, c);
}

typedef struct OutRewrite
{
	View	   *v;
	int			group_rt;
	bool		failed;
}			OutRewrite;

/* A target, HAVING or sort expression over a slot of the group's keys and then its aggregates' values. */
static Node *
out_rewrite(Node *node, OutRewrite *c)
{
	int			i;

	if (node == NULL)
		return NULL;
	if (IsA(node, Aggref))
	{
		for (i = 0; i < c->v->naggs; i++)
			if (equal(node, c->v->aggs[i].ref))
				return (Node *) makeVar(1, c->v->ngroups + i + 1, c->v->aggs[i].restype, -1, c->v->aggs[i].rescoll, 0);
		c->failed = true;
		return node;
	}
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varlevelsup == 0 && (int) var->varno == c->group_rt && var->varattno >= 1 && var->varattno <= c->v->ngroups)
			return (Node *) makeVar(1, var->varattno, c->v->gtype[var->varattno - 1], c->v->gtypmod[var->varattno - 1], c->v->gcoll[var->varattno - 1], 0);
		c->failed = true;
		return node;
	}
	return expression_tree_mutator(node, out_rewrite, c);
}

static const char *
build_agg(View *v, AggMeta *am, Aggref *ref)
{
	HeapTuple	tup = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(ref->aggfnoid));
	Form_pg_aggregate af;
	Oid			inputs[AGG_MAX_ARGS];
	Oid			transfn,
				invfn = InvalidOid;
	Expr	   *te,
			   *ie,
			   *fe;
	Datum		init;
	bool		simple;
	ListCell   *lc;
	int			i = 0;

	if (!HeapTupleIsValid(tup))
		return "an aggregate with no catalog row";
	af = (Form_pg_aggregate) GETSTRUCT(tup);
	am->ref = ref;
	am->restype = ref->aggtype;
	am->rescoll = ref->aggcollid;
	am->collid = ref->inputcollid;
	am->nargs = list_length(ref->args);
	am->in_filtercol = -1;
	simple = af->aggkind == AGGKIND_NORMAL && ref->aggdistinct == NIL && ref->aggorder == NIL && !ref->aggvariadic && am->nargs <= AGG_MAX_ARGS && ref->aggdirectargs == NIL;
	if (simple && OidIsValid(af->aggminvtransfn))
	{
		transfn = af->aggmtransfn;
		invfn = af->aggminvtransfn;
		am->finalfn_oid = af->aggmfinalfn;
		am->transtype = af->aggmtranstype;
		am->final_nargs = 1 + (af->aggmfinalextra ? am->nargs : 0);
		init = SysCacheGetAttr(AGGFNOID, tup, Anum_pg_aggregate_aggminitval, &am->init_null);
		am->maintained = true;
	}
	else if (simple && OidIsValid(af->aggsortop) && am->nargs == 1)
	{
		transfn = af->aggtransfn;
		am->finalfn_oid = af->aggfinalfn;
		am->transtype = af->aggtranstype;
		am->final_nargs = 1 + (af->aggfinalextra ? am->nargs : 0);
		init = SysCacheGetAttr(AGGFNOID, tup, Anum_pg_aggregate_agginitval, &am->init_null);
		am->maintained = true;
		am->extremum = true;
		am->cmp.ssup_cxt = v->cxt;
		am->cmp.ssup_collation = ref->inputcollid;
		am->cmp.ssup_nulls_first = false;
		PrepareSortSupportFromOrderingOp(af->aggsortop, &am->cmp);
	}
	else
	{
		ReleaseSysCache(tup);
		am->maintained = false;
		return NULL;
	}
	foreach(lc, ref->aggargtypes)
		inputs[i++] = lfirst_oid(lc);
	am->transtype = resolve_aggregate_transtype(ref->aggfnoid, am->transtype, inputs, am->nargs);
	get_typlenbyval(am->transtype, &am->translen, &am->transbyval);
	if (!am->init_null)
		am->init_text = MemoryContextStrdup(v->cxt, TextDatumGetCString(init));
	build_aggregate_transfn_expr(inputs, am->nargs, 0, false, am->transtype, ref->inputcollid, transfn, invfn, &te, &ie);
	fmgr_info_cxt(transfn, &am->transfn, v->cxt);
	fmgr_info_set_expr((Node *) te, &am->transfn);
	if (OidIsValid(invfn))
	{
		fmgr_info_cxt(invfn, &am->invfn, v->cxt);
		fmgr_info_set_expr((Node *) ie, &am->invfn);
	}
	if (OidIsValid(am->finalfn_oid))
	{
		build_aggregate_finalfn_expr(inputs, am->final_nargs, am->transtype, ref->aggtype, ref->inputcollid, am->finalfn_oid, &fe);
		fmgr_info_cxt(am->finalfn_oid, &am->finalfn, v->cxt);
		fmgr_info_set_expr((Node *) fe, &am->finalfn);
	}
	/* An extremum's state is its value, compared as one. */
	if (am->extremum && (am->transtype != inputs[0] || OidIsValid(am->finalfn_oid)))
		am->maintained = am->extremum = false;
	ReleaseSysCache(tup);
	return NULL;
}

static bool
lock_rels(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, RangeTblEntry))
	{
		RangeTblEntry *rte = (RangeTblEntry *) node;

		if (rte->rtekind == RTE_RELATION && rte->rellockmode != NoLock)
			LockRelationOid(rte->relid, rte->rellockmode);
		return false;
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, lock_rels, context, QTW_EXAMINE_RTES_BEFORE);
	return expression_tree_walker(node, lock_rels, context);
}

static int64
eval_int8(Node *expr, ParamListInfo params)
{
	EState	   *estate = CreateExecutorState();
	ExprContext *econtext = GetPerTupleExprContext(estate);
	ExprState  *es = ExecInitExpr(expression_planner((Expr *) copyObject(expr)), NULL);
	bool		isnull;
	Datum		d;

	econtext->ecxt_param_list_info = params;
	d = ExecEvalExprSwitchContext(es, econtext, &isnull);
	FreeExecutorState(estate);
	return isnull ? -1 : DatumGetInt64(d);
}

/* Builds the view from the statement; a reason where it cannot. Everything it keeps is made in v->cxt. */
static const char *
build_view(View *v, const char *sql, int nparams, char **params, bool *pnulls)
{
	List	   *raw = raw_parser(sql, RAW_PARSE_DEFAULT);
	Oid		   *ptypes = NULL;
	int			np = 0;
	Query	   *q;
	List	   *rewritten;
	RangeTblEntry *rte;
	Relation	rel;
	CollectAggs ca = {NIL};
	OutRewrite	orw;
	TupleDesc	outdesc;
	ListCell   *lc;
	const char *why;
	int			group_rt = 0;
	int			i,
				a,
				col;
	List	   *intl = NIL;

	if (list_length(raw) != 1)
		return "not one statement";
	q = parse_analyze_varparams(linitial_node(RawStmt, raw), sql, &ptypes, &np, NULL);
	if (np != nparams)
		return "a different number of parameters than the statement takes";
	rewritten = QueryRewrite(q);
	if (list_length(rewritten) != 1)
		return "rewritten to more than one query";
	q = linitial_node(Query, rewritten);
	if (q->commandType != CMD_SELECT || q->hasWindowFuncs || q->hasTargetSRFs || q->hasSubLinks || q->hasDistinctOn || q->hasModifyingCTE || q->hasForUpdate ||
		q->hasRecursive || q->cteList != NIL || q->groupingSets != NIL || q->setOperations != NULL || q->rowMarks != NIL || q->distinctClause != NIL ||
		q->limitOption == LIMIT_OPTION_WITH_TIES || q->jointree == NULL)
		return "a clause the prototype does not take";
	if (!q->hasAggs && q->groupClause == NIL)
		return "no aggregate and no GROUP BY";
	if (contain_volatile_functions((Node *) q))
		return "a volatile function";
	if (list_length(q->jointree->fromlist) != 1 || !IsA(linitial(q->jointree->fromlist), RangeTblRef))
		return "not one table in FROM";
	v->rtindex = linitial_node(RangeTblRef, q->jointree->fromlist)->rtindex;
	rte = rt_fetch(v->rtindex, q->rtable);
	if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_RELATION || rte->tablesample != NULL || rte->securityQuals != NIL)
		return "not one ordinary table with no policies";
	(void) query_tree_walker(q, lock_rels, NULL, QTW_EXAMINE_RTES_BEFORE);
	rel = table_open(rte->relid, AccessShareLock);
	if (rte->inh && rel->rd_rel->relhassubclass)
	{
		table_close(rel, AccessShareLock);
		return "a table with children";
	}
	v->relid = rte->relid;

	MemoryContextSwitchTo(v->cxt);
	v->sql = pstrdup(sql);
	v->nparams = nparams;
	v->params = makeParamList(nparams);
	for (i = 0; i < nparams; i++)
	{
		ParamExternData *prm = &v->params->params[i];
		Oid			t = OidIsValid(ptypes[i]) && ptypes[i] != UNKNOWNOID ? ptypes[i] : TEXTOID;
		Oid			in,
					ioparam;

		prm->ptype = t;
		prm->pflags = PARAM_FLAG_CONST;
		prm->isnull = pnulls[i];
		getTypeInputInfo(t, &in, &ioparam);
		prm->value = pnulls[i] ? (Datum) 0 : OidInputFunctionCall(in, params[i], ioparam, -1);
	}
	v->statecxt = AllocSetContextCreate(v->cxt, "kyber agg states", ALLOCSET_DEFAULT_SIZES);
	v->winctx = makeNode(WindowAggState);
	v->scan = MakeSingleTupleTableSlot(CreateTupleDescCopy(RelationGetDescr(rel)), &TTSOpsHeapTuple);
	v->econtext = CreateStandaloneExprContext();
	v->outecxt = CreateStandaloneExprContext();

	/* The primary key, for remember */
	{
		Oid			pk = RelationGetPrimaryKeyIndex(rel, false);

		if (OidIsValid(pk))
		{
			Relation	index = index_open(pk, AccessShareLock);

			v->npk = index->rd_index->indnkeyatts;
			for (i = 0; i < v->npk && v->npk <= AGG_MAX_PK; i++)
			{
				v->pkatt[i] = index->rd_index->indkey.values[i];
				if (v->pkatt[i] <= 0 || !TupleDescAttr(RelationGetDescr(rel), v->pkatt[i] - 1)->attbyval)
					v->npk = AGG_MAX_PK + 1;
			}
			index_close(index, AccessShareLock);
		}
		if (v->mode == MODE_REMEMBER && (v->npk == 0 || v->npk > AGG_MAX_PK))
		{
			table_close(rel, AccessShareLock);
			return "remember takes a primary key of up to four by-value columns";
		}
	}
	table_close(rel, AccessShareLock);

	/* Grouping */
	foreach(lc, q->rtable)
		if (lfirst_node(RangeTblEntry, lc)->rtekind == RTE_GROUP)
			group_rt = foreach_current_index(lc) + 1;
	v->ngroups = group_rt ? list_length(rt_fetch(group_rt, q->rtable)->groupexprs) : 0;
	if (v->ngroups > AGG_MAX_GROUPCOLS || v->ngroups != list_length(q->groupClause))
		return "more grouping columns than the prototype takes";
	for (i = 0; i < v->ngroups; i++)
	{
		Node	   *gx = flatten_group_vars((Node *) list_nth(rt_fetch(group_rt, q->rtable)->groupexprs, i), q->rtable);
		SortGroupClause *sc = NULL;
		Oid			lhash,
					rhash;

		foreach(lc, q->groupClause)
		{
			SortGroupClause *c = lfirst_node(SortGroupClause, lc);
			Node	   *te = (Node *) get_sortgroupclause_tle(c, q->targetList)->expr;

			if (IsA(te, Var) && (int) ((Var *) te)->varno == group_rt && ((Var *) te)->varattno == i + 1)
				sc = c;
		}
		if (sc == NULL || !sc->hashable || !get_op_hash_functions(sc->eqop, &lhash, &rhash))
			return "a grouping column with no hash";
		v->gnode[i] = gx;
		v->gtype[i] = exprType(gx);
		v->gtypmod[i] = exprTypmod(gx);
		v->gcoll[i] = exprCollation(gx);
		get_typlenbyval(v->gtype[i], &v->glen[i], &v->gbyval[i]);
		v->geqop[i] = sc->eqop;
		fmgr_info_cxt(lhash, &v->ghash[i], v->cxt);
		fmgr_info_cxt(get_opcode(sc->eqop), &v->geq[i], v->cxt);
		v->gexpr[i] = ExecInitExpr(expression_planner((Expr *) copyObject(gx)), NULL);
		intl = lappend(intl, makeTargetEntry((Expr *) copyObject(gx), list_length(intl) + 1, NULL, false));
	}
	if (q->jointree->quals != NULL)
		v->where = ExecInitQual(make_ands_implicit(expression_planner((Expr *) copyObject(q->jointree->quals))), NULL);

	/* Aggregates */
	(void) collect_aggs((Node *) q->targetList, &ca);
	(void) collect_aggs(q->havingQual, &ca);
	v->naggs = list_length(ca.aggs);
	if (v->naggs > 32)
		return "more aggregates than the prototype takes";
	v->aggs = palloc0(sizeof(AggMeta) * Max(v->naggs, 1));
	foreach(lc, ca.aggs)
	{
		AggMeta    *am = &v->aggs[foreach_current_index(lc)];
		Aggref	   *ref = lfirst_node(Aggref, lc);

		why = build_agg(v, am, ref);
		if (why != NULL)
			return why;
		if (!am->maintained)
		{
			v->any_unmaintained = true;
			continue;
		}
		am->val0 = v->nvals;
		v->nvals += am->nargs;
		am->in_argcol = list_length(intl);
		for (a = 0; a < am->nargs; a++)
		{
			Expr	   *arg = list_nth_node(TargetEntry, ref->args, a)->expr;

			am->args[a] = ExecInitExpr(expression_planner((Expr *) copyObject(arg)), NULL);
			get_typlenbyval(exprType((Node *) arg), &am->arglen[a], &am->argbyval[a]);
			intl = lappend(intl, makeTargetEntry((Expr *) copyObject(arg), list_length(intl) + 1, NULL, false));
		}
		if (ref->aggfilter != NULL)
		{
			am->filter = ExecInitQual(make_ands_implicit(expression_planner((Expr *) copyObject(ref->aggfilter))), NULL);
			am->in_filtercol = list_length(intl);
			intl = lappend(intl, makeTargetEntry((Expr *) copyObject(ref->aggfilter), list_length(intl) + 1, NULL, false));
		}
	}

	/* The output: a slot of keys and aggregate values, and the statement's expressions over it */
	outdesc = CreateTemplateTupleDesc(v->ngroups + v->naggs);
	for (i = 0; i < v->ngroups; i++)
	{
		TupleDescInitEntry(outdesc, i + 1, NULL, v->gtype[i], v->gtypmod[i], 0);
		TupleDescInitEntryCollation(outdesc, i + 1, v->gcoll[i]);
	}
	for (i = 0; i < v->naggs; i++)
	{
		TupleDescInitEntry(outdesc, v->ngroups + i + 1, NULL, v->aggs[i].restype, -1, 0);
		TupleDescInitEntryCollation(outdesc, v->ngroups + i + 1, v->aggs[i].rescoll);
	}
	v->outslot = MakeSingleTupleTableSlot(outdesc, &TTSOpsVirtual);
	orw.v = v;
	orw.group_rt = group_rt;
	orw.failed = false;
	if (q->havingQual != NULL)
		v->having = ExecInitQual(make_ands_implicit(expression_planner((Expr *) out_rewrite(copyObject(q->havingQual), &orw))), NULL);
	foreach(lc, q->targetList)
		if (!lfirst_node(TargetEntry, lc)->resjunk)
			v->nvis++;
	if (v->nvis > 64 || list_length(q->sortClause) > 16)
		return "more columns than the prototype takes";
	v->colname = palloc(sizeof(char *) * v->nvis);
	v->coltype = palloc(sizeof(Oid) * v->nvis);
	v->colout = palloc(sizeof(FmgrInfo) * v->nvis);
	v->proj = palloc(sizeof(ExprState *) * v->nvis);
	v->viscol = palloc(sizeof(int) * v->nvis);
	col = 0;
	foreach(lc, q->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Oid			out;
		bool		varlena;

		if (tle->resjunk)
			continue;
		v->colname[col] = pstrdup(tle->resname ? tle->resname : "?column?");
		v->coltype[col] = exprType((Node *) tle->expr);
		getTypeOutputInfo(v->coltype[col], &out, &varlena);
		fmgr_info_cxt(out, &v->colout[col], v->cxt);
		v->proj[col] = ExecInitExpr(expression_planner((Expr *) out_rewrite(copyObject((Node *) tle->expr), &orw)), NULL);
		v->viscol[col] = tle->resno - 1;
		col++;
	}
	v->nsort = list_length(q->sortClause);
	v->sortexpr = palloc(sizeof(ExprState *) * Max(v->nsort, 1));
	v->ssup = palloc0(sizeof(SortSupportData) * Max(v->nsort, 1));
	v->sortcol = palloc(sizeof(int) * Max(v->nsort, 1));
	v->sortlen = palloc(sizeof(int16) * Max(v->nsort, 1));
	v->sortbyval = palloc(sizeof(bool) * Max(v->nsort, 1));
	foreach(lc, q->sortClause)
	{
		SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sc, q->targetList);

		i = foreach_current_index(lc);
		v->sortexpr[i] = ExecInitExpr(expression_planner((Expr *) out_rewrite(copyObject((Node *) tle->expr), &orw)), NULL);
		v->sortcol[i] = tle->resno - 1;
		get_typlenbyval(exprType((Node *) tle->expr), &v->sortlen[i], &v->sortbyval[i]);
		v->ssup[i].ssup_cxt = v->cxt;
		v->ssup[i].ssup_collation = exprCollation((Node *) tle->expr);
		v->ssup[i].ssup_nulls_first = sc->nulls_first;
		PrepareSortSupportFromOrderingOp(sc->sortop, &v->ssup[i]);
	}
	if (orw.failed)
		return "a target the prototype cannot work out from the group";
	v->limit = -1;
	if (q->limitCount != NULL)
	{
		v->limit = eval_int8(q->limitCount, v->params);
		v->has_limit = v->limit >= 0;
	}
	if (q->limitOffset != NULL)
		v->offset = Max(eval_int8(q->limitOffset, v->params), 0);

	/* The seed: the statement with its hidden sort columns shown and its group columns after them */
	v->seedq = copyObject(q);
	foreach(lc, v->seedq->targetList)
		lfirst_node(TargetEntry, lc)->resjunk = false;
	v->seed_gcol0 = list_length(v->seedq->targetList);
	for (i = 0; i < v->ngroups; i++)
		v->seedq->targetList = lappend(v->seedq->targetList,
									   makeTargetEntry((Expr *) makeVar(group_rt, i + 1, v->gtype[i], v->gtypmod[i], v->gcoll[i], 0),
													   list_length(v->seedq->targetList) + 1, NULL, false));
	v->seed = plan_in(v, v->seedq);

	/* The input statement: each row's group columns, then each maintained aggregate's arguments and FILTER, then its key */
	v->inputq = copyObject(q);
	v->inputq->hasAggs = false;
	v->inputq->groupClause = NIL;
	v->inputq->havingQual = NULL;
	v->inputq->sortClause = NIL;
	v->inputq->limitCount = NULL;
	v->inputq->limitOffset = NULL;
	v->inputq->hasGroupRTE = false;
	foreach(lc, v->inputq->rtable)
	{
		RangeTblEntry *g = lfirst_node(RangeTblEntry, lc);

		if (g->rtekind == RTE_GROUP)
		{
			g->rtekind = RTE_RESULT;
			g->groupexprs = NIL;
		}
	}
	v->in_pkcol0 = list_length(intl);
	if (v->mode == MODE_REMEMBER)
		for (i = 0; i < v->npk; i++)
		{
			Form_pg_attribute att = TupleDescAttr(v->scan->tts_tupleDescriptor, v->pkatt[i] - 1);
			Expr	   *key = (Expr *) makeVar(v->rtindex, v->pkatt[i], att->atttypid, att->atttypmod, att->attcollation, 0);

			intl = lappend(intl, makeTargetEntry(key, list_length(intl) + 1, NULL, false));
		}
	if (intl == NIL)
		intl = list_make1(makeTargetEntry((Expr *) makeConst(INT4OID, -1, InvalidOid, 4, Int32GetDatum(1), false, true), 1, NULL, false));
	v->inputq->targetList = intl;
	if (v->mode != MODE_PROBE)
		v->input = plan_in(v, v->inputq);
	return NULL;
}

/* ---------------------------------------------------------------------------------------------
 * SQL
 */

static void
ensure_views(void)
{
	HASHCTL		ctl;

	if (views != NULL)
		return;
	views_cxt = AllocSetContextCreate(TopMemoryContext, "kyber agg views", ALLOCSET_DEFAULT_SIZES);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(ViewSlot);
	ctl.hcxt = views_cxt;
	views = hash_create("kyber agg views", 16, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

static void
drop_view(int64 id)
{
	ViewSlot   *slot;

	ensure_views();
	slot = hash_search(views, &id, HASH_FIND, NULL);
	if (slot != NULL)
	{
		MemoryContextDelete(slot->view->cxt);
		hash_search(views, &id, HASH_REMOVE, NULL);
	}
}

PG_FUNCTION_INFO_V1(kyber_agg_register);
Datum
kyber_agg_register(PG_FUNCTION_ARGS)
{
	int64		id = PG_GETARG_INT64(0);
	char	   *sql = text_to_cstring(PG_GETARG_TEXT_PP(1));
	char	   *modename = text_to_cstring(PG_GETARG_TEXT_PP(3));
	MemoryContext outer = CurrentMemoryContext;
	MemoryContext cxt;
	View	   *v;
	const char *why;
	StringInfoData out;
	Datum	   *elems = NULL;
	bool	   *nulls = NULL;
	char	  **params = NULL;
	int			nparams = 0;
	int			i;
	HASHCTL		ctl;
	Relation	rel;
	SeedArg		sa = {NULL, false, NIL};
	ListCell   *lc;
	ViewSlot   *slot;
	bool		found;

	ensure_views();
	drop_view(id);
	if (!PG_ARGISNULL(2))
	{
		deconstruct_array_builtin(PG_GETARG_ARRAYTYPE_P(2), TEXTOID, &elems, &nulls, &nparams);
		params = palloc(sizeof(char *) * Max(nparams, 1));
		for (i = 0; i < nparams; i++)
			params[i] = nulls[i] ? NULL : TextDatumGetCString(elems[i]);
	}
	cxt = AllocSetContextCreate(views_cxt, "kyber agg view", ALLOCSET_DEFAULT_SIZES);
	v = MemoryContextAllocZero(cxt, sizeof(View));
	v->id = id;
	v->cxt = cxt;
	v->mode = strcmp(modename, "probe") == 0 ? MODE_PROBE : strcmp(modename, "remember") == 0 ? MODE_REMEMBER : MODE_MOVING;
	PG_TRY();
	{
		why = build_view(v, sql, nparams, params, nulls);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(outer);
		MemoryContextDelete(cxt);
		PG_RE_THROW();
	}
	PG_END_TRY();
	MemoryContextSwitchTo(outer);
	initStringInfo(&out);
	if (why != NULL)
	{
		MemoryContextDelete(cxt);
		appendStringInfoString(&out, "{\"supported\":false,\"reason\":");
		escape_json(&out, why);
		appendStringInfoChar(&out, '}');
		PG_RETURN_TEXT_P(cstring_to_text(out.data));
	}
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(GKey);
	ctl.entrysize = sizeof(AggGroup);
	ctl.hash = gkey_hash;
	ctl.match = gkey_match;
	ctl.hcxt = v->cxt;
	v->groups = hash_create("kyber agg groups", 64, &ctl, HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(PKey);
	ctl.entrysize = sizeof(Remembered);
	ctl.hcxt = v->cxt;
	if (v->mode == MODE_REMEMBER)
		v->remembered = hash_create("kyber agg remembered", 1024, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	/* Watch the table, note where the ring is, then read at a snapshot taken after. */
	rel = table_open(v->relid, AccessShareLock);
	KyberRingSetEnabled(MyDatabaseId, true);
	KyberRingWatchRel(MyDatabaseId, v->relid, rel->rd_locator.relNumber);
	table_close(rel, AccessShareLock);
	pg_memory_barrier();
	v->ring_pos = KyberRingWritePos();
	PushActiveSnapshot(GetLatestSnapshot());
	PG_TRY();
	{
		if (v->ngroups == 0)
			(void) find_group(v, NULL, NULL, true, NULL);
		execute(v, v->seed, v->params, seed_row, &sa);
		if (v->mode != MODE_PROBE)
		{
			FoldArg		fa = {NULL};

			execute(v, v->input, v->params, fold_row, &fa);
		}
	}
	PG_CATCH();
	{
		PopActiveSnapshot();
		MemoryContextSwitchTo(outer);
		MemoryContextDelete(cxt);
		PG_RE_THROW();
	}
	PG_END_TRY();
	PopActiveSnapshot();

	slot = hash_search(views, &id, HASH_ENTER, &found);
	slot->view = v;
	appendStringInfo(&out, "{\"supported\":true,\"mode\":\"%s\",", modename);
	append_cols(&out, v);
	appendStringInfoString(&out, ",\"rows\":[");
	foreach(lc, sa.order)
		appendStringInfo(&out, "%s%s", foreach_current_index(lc) > 0 ? "," : "", (char *) lfirst(lc));
	appendStringInfoString(&out, "],\"maintained\":[");
	for (i = 0; i < v->naggs; i++)
		appendStringInfo(&out, "%s%s", i > 0 ? "," : "", v->aggs[i].maintained ? (v->aggs[i].extremum ? "\"extremum\"" : "\"inverse\"") : "\"probe\"");
	appendStringInfoString(&out, "]}");
	PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

PG_FUNCTION_INFO_V1(kyber_agg_sync);
Datum
kyber_agg_sync(PG_FUNCTION_ARGS)
{
	int64		id = PG_GETARG_INT64(0);
	ViewSlot   *slot;
	View	   *v;
	StringInfoData out;
	char	   *buf;
	uint64		pos,
				target;
	Size		got,
				off = 0;
	bool		overrun = false;
	MemoryContext outer = CurrentMemoryContext;
	MemoryContext work;

	ensure_views();
	slot = hash_search(views, &id, HASH_FIND, NULL);
	if (slot == NULL)
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("kyber agg view %lld not found", (long long) id)));
	v = slot->view;
	work = AllocSetContextCreate(outer, "kyber agg sync", ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(work);
	buf = palloc(AGG_RING_BUF);
	pos = v->ring_pos;
	target = KyberRingWritePos();
	got = KyberRingRead(&pos, buf, AGG_RING_BUF, &overrun);
	if (!overrun && pos < target)
		overrun = true;
	PushActiveSnapshot(GetLatestSnapshot());
	while (!overrun && off + sizeof(KyberRingTxnHeader) <= got)
	{
		KyberRingTxnHeader hdr;
		const char *p;
		uint32		i;

		memcpy(&hdr, buf + off, sizeof(hdr));
		if (hdr.magic != KYBER_RING_MAGIC || hdr.total_len == 0 || off + hdr.total_len > got)
			break;
		if (hdr.flags & (KYBER_TXN_FLAG_DDL | KYBER_TXN_FLAG_OVERFLOW))
		{
			overrun = true;
			break;
		}
		if (hdr.dboid == MyDatabaseId)
		{
			p = buf + off + MAXALIGN(sizeof(KyberRingTxnHeader)) + MAXALIGN((Size) hdr.nhits * sizeof(uint64));
			for (i = 0; i < hdr.nchanges && !overrun; i++)
			{
				KyberRingChangeHeader ch;
				HeapTupleData oldt,
							newt;
				const char *oldp,
						   *newp;

				memcpy(&ch, p, sizeof(ch));
				p += MAXALIGN(sizeof(KyberRingChangeHeader));
				oldp = p;
				p += MAXALIGN(ch.old_len);
				newp = p;
				p += MAXALIGN(ch.new_len);
				if (ch.relid != v->relid)
					continue;
				if (ch.op == KYBER_OP_COARSE)
				{
					overrun = true;
					break;
				}
				memset(&oldt, 0, sizeof(oldt));
				memset(&newt, 0, sizeof(newt));
				oldt.t_len = ch.old_len;
				oldt.t_data = (HeapTupleHeader) oldp;
				newt.t_len = ch.new_len;
				newt.t_data = (HeapTupleHeader) newp;
				if (!apply_change(v, ch.old_len >= SizeofHeapTupleHeader ? &oldt : NULL, ch.new_len >= SizeofHeapTupleHeader ? &newt : NULL))
					overrun = true;
			}
		}
		off += hdr.total_len;
	}
	initStringInfo(&out);
	if (!overrun)
	{
		settle(v);
		v->ring_pos = pos;
		appendStringInfoString(&out, "{\"overrun\":false,");
		append_result(&out, v);
		appendStringInfoChar(&out, '}');
	}
	else
		appendStringInfoString(&out, "{\"overrun\":true,\"cols\":[],\"rows\":[]}");
	PopActiveSnapshot();
	MemoryContextSwitchTo(outer);
	{
		text	   *result = cstring_to_text(out.data);

		MemoryContextDelete(work);
		PG_RETURN_TEXT_P(result);
	}
}

PG_FUNCTION_INFO_V1(kyber_agg_unregister);
Datum
kyber_agg_unregister(PG_FUNCTION_ARGS)
{
	drop_view(PG_GETARG_INT64(0));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_agg_stats);
Datum
kyber_agg_stats(PG_FUNCTION_ARGS)
{
	int64		id = PG_GETARG_INT64(0);
	ViewSlot   *slot;
	View	   *v;
	StringInfoData out;

	ensure_views();
	slot = hash_search(views, &id, HASH_FIND, NULL);
	if (slot == NULL)
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("kyber agg view %lld not found", (long long) id)));
	v = slot->view;
	initStringInfo(&out);
	appendStringInfo(&out, "{\"bytes\":%zu,\"groups\":%ld,\"maintained\":" UINT64_FORMAT ",\"group_probes\":" UINT64_FORMAT ",\"refolds\":" UINT64_FORMAT ",\"runs\":" UINT64_FORMAT "}",
					 MemoryContextMemAllocated(v->cxt, true), hash_get_num_entries(v->groups), v->n_maintained, v->n_group_probes, v->n_refolds, v->n_runs);
	PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

#else							/* no ring, or before Postgres 18 */

static text *
no_ring(void)
{
	return cstring_to_text("{\"supported\":false,\"reason\":\"the prototype reads the patched Postgres 18's commit ring\",\"overrun\":true,\"cols\":[],\"rows\":[]}");
}

PG_FUNCTION_INFO_V1(kyber_agg_register);
Datum
kyber_agg_register(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(no_ring());
}

PG_FUNCTION_INFO_V1(kyber_agg_sync);
Datum
kyber_agg_sync(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(no_ring());
}

PG_FUNCTION_INFO_V1(kyber_agg_unregister);
Datum
kyber_agg_unregister(PG_FUNCTION_ARGS)
{
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_agg_stats);
Datum
kyber_agg_stats(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(no_ring());
}

#endif
