/*
 * The delta path: a change applied to a result the worker holds, so that the query need not run.
 *
 * A live query is its statement's result, and rerunning it is always right. For the simplest
 * statements the change itself says what the new result is: a row of one table, tested against the
 * statement's own WHERE, projected through its own target list and placed by its own ORDER BY. Which
 * statements those are comes from the rewritten query tree of the plan that just ran, so it holds
 * for any SQL from any driver. A statement is on the path (kyber_delta_classify) when
 *
 * - it is one SELECT of one ordinary table, with no row-level security, inheritance children or
 *   sampling, so that its rows are that table's and no policy filters them unseen;
 * - it has no aggregate, window, DISTINCT, GROUP BY, set operation, CTE, sublink, locking or OFFSET;
 * - its WHERE calls only built-in immutable functions that cannot fail on a value (leakproof, or
 *   named below), so that it gives the same answer whatever order a plan tests it in; its targets
 *   are columns, or built-in immutable expressions; every column it reads is one a row holds, which
 *   a virtual generated column is not;
 * - its replica identity is an immediate unique index, of built-in or enum types, so that the bytes
 *   of a key say which row at every step of a statement;
 * - those columns are among its targets, so that a change finds its row, or it has at most one row,
 *   whose key its read set says; and
 * - its order is total, its ORDER BY taking in those columns, or it has at most one row, a unique
 *   index pinned by equalities in its WHERE.
 *
 * A LIMIT on a total order is a window, and nothing beyond it is held. A row that arrives above the
 * last of a full window pushes that one out; a row that sorts after it cannot enter, and changes
 * nothing; a row leaving a full window, or falling to below where the last one stood, makes room for
 * a row only a run can find, so the query runs. Its targets must then be unable to fail too, since a
 * plan may project rows it then discards.
 *
 * Everything here is proved again by the query itself: the classification is made by a run that
 * succeeded and lasts only until the next cache invalidation or configuration reload (worker.c), so
 * a permission revoked, a setting folded into it at parse time, a policy added or a column retyped sends the query back through a run, which fails or classifies it
 * anew. A change that cannot be applied (an unchanged TOASTed value the query needs, a tuple of
 * another shape, an evaluation that fails) also sends it back: the delta path never answers what it
 * cannot prove, and a rerun is always there to answer instead.
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "access/transam.h"
#include "catalog/index.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_class.h"
#include "catalog/pg_index.h"
#include "catalog/pg_opclass.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/parsenodes.h"
#include "optimizer/optimizer.h"
#include "optimizer/tlist.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/plancache.h"
#include "utils/rel.h"
#include "utils/relcache.h"
#include "utils/sortsupport.h"
#include "utils/syscache.h"

#include "kyber.h"

struct DeltaPlan
{
	MemoryContext cxt;
	uint64		gen;			/* tells this classification from any other */
	Oid			relid;
	TupleDesc	desc;			/* the table's, when classified */
	List	   *qual;			/* its WHERE, planned, as a list that must all be true */
	int			ncols;
	Expr	  **targets;		/* each result column's expression, planned */
	AttrNumber *target_att;		/* the column it is, for a plain column; 0 for an expression */
	Oid		   *target_type;
	int16	   *target_len;
	bool	   *target_byval;
	int			nkeys;			/* the replica identity's columns: */
	AttrNumber	keyatts[INDEX_MAX_KEYS];	/* in the table */
	int			keycols[INDEX_MAX_KEYS];	/* in the result */
	Oid			keytypes[INDEX_MAX_KEYS];
	int			nsort;
	int		   *sortcol;		/* each ORDER BY item's result column */
	Oid		   *sortop;
	Oid		   *sortcoll;
	bool	   *nullsfirst;
	bool		single;			/* at most one row, by a unique index its WHERE pins */
	Expr	   *limit;			/* its LIMIT, planned; NULL for none */
	bool		hidden_key;		/* its one row's key is not among its targets: its read set says it */
	Bitmapset  *needed;			/* the table's columns its WHERE and targets read */
	bool		uses_params;
	FmgrInfo	keysend[INDEX_MAX_KEYS];	/* the key columns' send functions, for seeding, once found */
	bool		keysend_ready;
};

/* A plan's expressions made ready to run, for one batch. */
struct DeltaEval
{
	DeltaPlan  *plan;
	ExprContext *econtext;
	TupleTableSlot *slot;
	ExprState  *qual;
	ExprState **targets;
	ExprState  *limit;
	FmgrInfo   *out;
	FmgrInfo	send[INDEX_MAX_KEYS];
	SortSupport ssup;
	ParamListInfo params;
	FmgrInfo   *input;
	Oid		   *ioparams;
	MemoryContext param_cxt;
	Datum	   *values;
	bool	   *nulls;
	StringInfo	key;
	StringInfo	row;
};

static uint64 next_gen = 1;

#ifdef KYBER_FAULTS
int			kyber_delta_faults_left = 0;
#endif

/* ---------------------------------------------------------------------------------------------
 * Changes
 */

static MemoryContext change_cxt = NULL;
static Size change_bytes = 0;

/*
 * A copy of a decoded tuple that outlives the replay: a value decoding reassembled from its TOAST
 * chunks is a pointer into the replay's memory, so it comes inline. An unchanged TOASTed value stays
 * a pointer, which says only that the value is not in the change.
 */
static HeapTuple
flat_copy(HeapTuple tuple, TupleDesc desc)
{
	Datum	   *values;
	bool	   *nulls;
	List	   *flattened = NIL;
	HeapTuple	out;
	int			i;

	if (!HeapTupleHasExternal(tuple))
		return heap_copytuple(tuple);
	values = palloc(sizeof(Datum) * desc->natts);
	nulls = palloc(sizeof(bool) * desc->natts);
	heap_deform_tuple(tuple, desc, values, nulls);
	for (i = 0; i < desc->natts; i++)
		if (!nulls[i] && TupleDescAttr(desc, i)->attlen == -1 && VARATT_IS_EXTERNAL_INDIRECT(DatumGetPointer(values[i])))
		{
			values[i] = PointerGetDatum(detoast_external_attr((struct varlena *) DatumGetPointer(values[i])));
			flattened = lappend(flattened, DatumGetPointer(values[i]));
		}
	out = flattened != NIL ? heap_form_tuple(desc, values, nulls) : heap_copytuple(tuple);
	/* The tuple holds its own copy of each, and the context they were made in outlives every change. */
	list_free_deep(flattened);
	pfree(values);
	pfree(nulls);
	return out;
}

KyberChange *
kyber_change_make(TupleDesc desc, HeapTuple newt, HeapTuple oldt, bool insert, TransactionId xid, XLogRecPtr lsn)
{
	MemoryContext old;
	KyberChange *c;

	if (change_cxt == NULL)
		change_cxt = AllocSetContextCreate(TopMemoryContext, "kyber changes", ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(change_cxt);
	c = palloc0(sizeof(KyberChange));
	c->refs = 1;
	c->xid = xid;
	c->lsn = lsn;
	c->insert = insert;
	c->newt = newt ? flat_copy(newt, desc) : NULL;
	c->oldt = oldt ? flat_copy(oldt, desc) : NULL;
	c->size = sizeof(KyberChange) + (c->newt ? HEAPTUPLESIZE + c->newt->t_len : 0) + (c->oldt ? HEAPTUPLESIZE + c->oldt->t_len : 0);
	change_bytes += c->size;
	MemoryContextSwitchTo(old);
	return c;
}

void
kyber_change_release(KyberChange *c)
{
	if (--c->refs > 0)
		return;
	change_bytes -= c->size;
	if (c->newt)
		heap_freetuple(c->newt);
	if (c->oldt)
		heap_freetuple(c->oldt);
	pfree(c);
}

Size
kyber_change_bytes(void)
{
	return change_bytes;
}

/* ---------------------------------------------------------------------------------------------
 * Classification
 */

/* Comparisons that are not marked leakproof, and that cannot fail on a value a table holds. */
static bool
never_fails(Oid fn)
{
	switch (fn)
	{
		case F_NUMERIC_EQ:
		case F_NUMERIC_NE:
		case F_NUMERIC_LT:
		case F_NUMERIC_LE:
		case F_NUMERIC_GT:
		case F_NUMERIC_GE:
		case F_ENUM_EQ:
		case F_ENUM_NE:
		case F_ENUM_LT:
		case F_ENUM_LE:
		case F_ENUM_GT:
		case F_ENUM_GE:
		case F_TEXT_LT:
		case F_TEXT_LE:
		case F_TEXT_GT:
		case F_TEXT_GE:
			return true;
	}
	return false;
}

typedef struct ExprCheck
{
	DeltaPlan  *plan;
	bool		qual;			/* in the WHERE, where a function must not fail either */
} ExprCheck;

static bool
func_ok(Oid fn, ExprCheck *check)
{
	if (fn >= FirstNormalObjectId || func_volatile(fn) != PROVOLATILE_IMMUTABLE)
		return false;
	return !check->qual || get_func_leakproof(fn) || never_fails(fn);
}

/* Whether an expression has anything but what the path can evaluate on a row: true stops the walk. */
static bool
unsafe_expr(Node *node, void *context)
{
	ExprCheck  *check = context;

	if (node == NULL)
		return false;
	switch (nodeTag(node))
	{
		case T_Var:
			{
				Var		   *var = (Var *) node;

				Form_pg_attribute att;

				if (var->varlevelsup != 0 || var->varattno <= 0 || var->varattno > check->plan->desc->natts)
					return true;
				att = TupleDescAttr(check->plan->desc, var->varattno - 1);
				/* Only a value a row holds, or a stored generated one: a virtual column is computed where it is read, and a change's tuple holds NULL for it. */
				if (att->attisdropped || (att->attgenerated != '\0' && att->attgenerated != ATTRIBUTE_GENERATED_STORED))
					return true;
				check->plan->needed = bms_add_member(check->plan->needed, var->varattno);
				return false;
			}
		case T_Const:
			return false;
		case T_Param:
			if (((Param *) node)->paramkind != PARAM_EXTERN)
				return true;
			check->plan->uses_params = true;
			return false;
		case T_FuncExpr:
			if (((FuncExpr *) node)->funcretset || !func_ok(((FuncExpr *) node)->funcid, check))
				return true;
			break;
		case T_OpExpr:
		case T_DistinctExpr:
		case T_NullIfExpr:
			if (((OpExpr *) node)->opretset || !func_ok(((OpExpr *) node)->opfuncid, check))
				return true;
			break;
		case T_ScalarArrayOpExpr:
			if (!func_ok(((ScalarArrayOpExpr *) node)->opfuncid, check))
				return true;
			break;
		case T_NullTest:
			if (((NullTest *) node)->argisrow)
				return true;
			break;
		case T_CoerceViaIO:
			{
				CoerceViaIO *io = (CoerceViaIO *) node;
				Oid			out,
							in,
							ioparam;
				bool		varlena;

				if (check->qual)
					return true;
				getTypeOutputInfo(exprType((Node *) io->arg), &out, &varlena);
				getTypeInputInfo(io->resulttype, &in, &ioparam);
				if (!func_ok(out, check) || !func_ok(in, check))
					return true;
				break;
			}
		case T_MinMaxExpr:
			if (check->qual)
				return true;
			break;
		case T_RelabelType:
		case T_BoolExpr:
		case T_BooleanTest:
		case T_CoalesceExpr:
		case T_CaseExpr:
		case T_CaseWhen:
		case T_CaseTestExpr:
		case T_ArrayExpr:
		case T_List:
			break;
		default:
			return true;
	}
	return expression_tree_walker(node, unsafe_expr, context);
}

static bool
expr_ok(DeltaPlan *plan, Node *expr, bool qual)
{
	ExprCheck	check = {plan, qual};

	return !unsafe_expr(expr, &check) && !contain_mutable_functions(expr);
}

/* The query's shape allows the path: everything but its WHERE, targets and order. */
static RangeTblEntry *
simple_scan(Query *q)
{
	RangeTblEntry *rte;

	if (q->commandType != CMD_SELECT || q->hasAggs || q->hasWindowFuncs || q->hasTargetSRFs || q->hasSubLinks ||
		q->hasDistinctOn || q->hasRecursive || q->hasModifyingCTE || q->hasForUpdate || q->hasRowSecurity ||
		q->cteList != NIL || q->groupClause != NIL || q->groupingSets != NIL || q->havingQual != NULL ||
		q->windowClause != NIL || q->distinctClause != NIL || q->setOperations != NULL || q->rowMarks != NIL ||
		q->limitOffset != NULL || q->limitOption == LIMIT_OPTION_WITH_TIES)
		return NULL;
	if (list_length(q->rtable) != 1 || q->jointree == NULL || list_length(q->jointree->fromlist) != 1 || !IsA(linitial(q->jointree->fromlist), RangeTblRef))
		return NULL;
	rte = linitial_node(RangeTblEntry, q->rtable);
	if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_RELATION || rte->tablesample != NULL || rte->securityQuals != NIL)
		return NULL;
	return rte;
}

/* The index whose columns are the replica identity's: the identity index, or for FULL the primary key. */
static Oid
identity_index(Relation rel)
{
	Oid			index;

	(void) RelationGetIndexList(rel);
	index = RelationGetReplicaIndex(rel);
	if (!OidIsValid(index) && rel->rd_rel->relreplident == REPLICA_IDENTITY_FULL)
		index = rel->rd_pkindex;
	return index;
}

/* The result column that is exactly this table column, or -1. */
static int
target_of(DeltaPlan *p, AttrNumber att)
{
	int			i;

	for (i = 0; i < p->ncols; i++)
		if (p->target_att[i] == att)
			return i;
	return -1;
}

/* Whether a unique index has every key column pinned by an equality in the WHERE: at most one row. */
static bool
pinned_unique(DeltaPlan *p, Relation rel)
{
	List	   *indexes = RelationGetIndexList(rel);
	ListCell   *lc;
	bool		found = false;

	foreach(lc, indexes)
	{
		Relation	index = index_open(lfirst_oid(lc), AccessShareLock);
		Form_pg_index form = index->rd_index;
		bool		all = form->indisunique && form->indimmediate && form->indisvalid && form->indislive &&
			heap_attisnull(index->rd_indextuple, Anum_pg_index_indpred, NULL) &&
			heap_attisnull(index->rd_indextuple, Anum_pg_index_indexprs, NULL);
		int			k;

		for (k = 0; all && k < form->indnkeyatts; k++)
		{
			ListCell   *qc;
			bool		pinned = false;

			foreach(qc, p->qual)
			{
				OpExpr	   *op = lfirst(qc);
				Node	   *left,
						   *right;

				if (!IsA(op, OpExpr) || list_length(op->args) != 2)
					continue;
				left = linitial(op->args);
				right = lsecond(op->args);
				if (IsA(left, RelabelType))
					left = (Node *) ((RelabelType *) left)->arg;
				if (IsA(right, RelabelType))
					right = (Node *) ((RelabelType *) right)->arg;
				if (!IsA(left, Var))
				{
					Node	   *swap = left;

					left = right;
					right = swap;
				}
				if (IsA(left, Var) && ((Var *) left)->varattno == form->indkey.values[k] && (IsA(right, Const) || IsA(right, Param)) &&
					get_op_opfamily_strategy(op->opno, index->rd_opfamily[k]) == BTEqualStrategyNumber &&
					op->inputcollid == index->rd_indcollation[k])
					pinned = true;
			}
			all = pinned;
		}
		index_close(index, AccessShareLock);
		if (all)
		{
			found = true;
			break;
		}
	}
	list_free(indexes);
	return found;
}

/* Whether the ORDER BY takes in every column of this unique index, in that index's own order. */
static bool
order_is_total(DeltaPlan *p, Relation index)
{
	int			k;

	for (k = 0; k < index->rd_index->indnkeyatts; k++)
	{
		int			col = target_of(p, index->rd_index->indkey.values[k]);
		bool		covered = false;
		int			s;

		for (s = 0; col >= 0 && s < p->nsort; s++)
		{
			int			strategy = get_op_opfamily_strategy(p->sortop[s], index->rd_opfamily[k]);

			if (p->sortcol[s] == col && (strategy == BTLessStrategyNumber || strategy == BTGreaterStrategyNumber) &&
				p->sortcoll[s] == index->rd_indcollation[k])
				covered = true;
		}
		if (!covered)
			return false;
	}
	return true;
}

static bool
classify(DeltaPlan *p, Query *q, RangeTblEntry *rte, Relation rel)
{
	Node	   *qual;
	ListCell   *lc;
	Oid			identity;
	Relation	index;
	bool		total;
	int			i;

	if (rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT || rel->rd_rel->relrowsecurity || rel->rd_rel->relforcerowsecurity ||
		(rte->inh && rel->rd_rel->relhassubclass))
		return false;
	identity = identity_index(rel);
	if (!OidIsValid(identity))
		return false;

	p->relid = rte->relid;
	p->desc = CreateTupleDescCopyConstr(RelationGetDescr(rel));

	/*
	 * Each expression is planned, then copied whole into the classification's memory: planning copies a constant's node but not its value, which would still point into the plan it came from, and a run's plan goes when its run does.
	 */
	qual = q->jointree->quals;
	if (qual)
	{
		qual = (Node *) copyObject(expression_planner((Expr *) qual));
		if (!expr_ok(p, qual, true))
			return false;
		p->qual = make_ands_implicit((Expr *) qual);
	}

	p->ncols = 0;
	foreach(lc, q->targetList)
		if (!lfirst_node(TargetEntry, lc)->resjunk)
			p->ncols++;
	p->targets = palloc(sizeof(Expr *) * Max(p->ncols, 1));
	p->target_att = palloc0(sizeof(AttrNumber) * Max(p->ncols, 1));
	p->target_type = palloc(sizeof(Oid) * Max(p->ncols, 1));
	p->target_len = palloc(sizeof(int16) * Max(p->ncols, 1));
	p->target_byval = palloc(sizeof(bool) * Max(p->ncols, 1));
	i = 0;
	foreach(lc, q->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Expr	   *expr;

		if (tle->resjunk)
			continue;
		expr = copyObject(expression_planner(tle->expr));
		if (!expr_ok(p, (Node *) expr, q->limitCount != NULL))
			return false;
		p->targets[i] = expr;
		if (IsA(expr, Var))
			p->target_att[i] = ((Var *) expr)->varattno;
		p->target_type[i] = exprType((Node *) expr);
		get_typlenbyval(p->target_type[i], &p->target_len[i], &p->target_byval[i]);
		i++;
	}

	p->nsort = list_length(q->sortClause);
	p->sortcol = palloc(sizeof(int) * Max(p->nsort, 1));
	p->sortop = palloc(sizeof(Oid) * Max(p->nsort, 1));
	p->sortcoll = palloc(sizeof(Oid) * Max(p->nsort, 1));
	p->nullsfirst = palloc(sizeof(bool) * Max(p->nsort, 1));
	i = 0;
	foreach(lc, q->sortClause)
	{
		SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sc, q->targetList);
		ListCell   *tc;
		int			col = 0;

		/* A sort column the result does not show could not be read from a rerun's rows. */
		if (tle->resjunk)
			return false;
		foreach(tc, q->targetList)
		{
			if (lfirst(tc) == tle)
				break;
			if (!lfirst_node(TargetEntry, tc)->resjunk)
				col++;
		}
		p->sortcol[i] = col;
		p->sortop[i] = sc->sortop;
		p->sortcoll[i] = exprCollation((Node *) p->targets[col]);
		p->nullsfirst[i] = sc->nulls_first;
		i++;
	}

	index = index_open(identity, AccessShareLock);
	/* A change finds its row by this key, so it must say which row at every step: a deferrable index lets two rows hold one key within a statement, and REPLICA IDENTITY FULL has one as its primary key. */
	if (!index->rd_index->indimmediate || !index->rd_index->indisvalid)
	{
		index_close(index, AccessShareLock);
		return false;
	}
	p->nkeys = index->rd_index->indnkeyatts;
	total = order_is_total(p, index);
	/* A row's key is its columns in the order of their numbers, whatever the index's: as the observer writes the keys a read set holds, which a hidden key is seeded from and every change is matched against. */
	for (i = 0; i < p->nkeys; i++)
	{
		AttrNumber	att = index->rd_index->indkey.values[i];
		int			at = i;

		for (; at > 0 && p->keyatts[at - 1] > att; at--)
			p->keyatts[at] = p->keyatts[at - 1];
		p->keyatts[at] = att;
	}
	for (i = 0; i < p->nkeys; i++)
	{
		p->keycols[i] = target_of(p, p->keyatts[i]);
		p->keytypes[i] = TupleDescAttr(RelationGetDescr(rel), p->keyatts[i] - 1)->atttypid;
	}
	index_close(index, AccessShareLock);
	p->single = pinned_unique(p, rel);
	for (i = 0; i < p->nkeys; i++)
	{
		Oid			send;
		bool		varlena;
		/* Two keys of the same bytes are one row only where a value's binary form says all its equality reads: a built-in type's does, and an enum's; a database's own type need not. */
		Oid			base = getBaseType(p->keytypes[i]);

		if (base >= FirstNormalObjectId && !type_is_enum(base))
			return false;
		if (p->keycols[i] < 0)
		{
			if (!p->single)
				return false;
			p->hidden_key = true;
		}
		getTypeBinaryOutputInfo(p->keytypes[i], &send, &varlena);
	}
	if (q->limitCount != NULL)
	{
		p->limit = copyObject(expression_planner((Expr *) q->limitCount));
		if (!expr_ok(p, (Node *) p->limit, false))
			return false;
		/* At most one row under any LIMIT of one or more is no window at all. */
		if (p->single && IsA(p->limit, Const) && !((Const *) p->limit)->constisnull && DatumGetInt64(((Const *) p->limit)->constvalue) >= 1)
			p->limit = NULL;
		else if (!total)
			return false;
	}
	return total || p->single;
}

/*
 * What a statement's plan says of the path: its classification, or NULL when it stays on reruns.
 * Called in the run's subtransaction, on the plan that just ran, as the query's role.
 */
DeltaPlan *
kyber_delta_classify(SPIPlanPtr spi, MemoryContext parent)
{
	List	   *sources = SPI_plan_get_plan_sources(spi);
	CachedPlanSource *ps;
	Query	   *q;
	RangeTblEntry *rte;
	MemoryContext cxt,
				old;
	DeltaPlan  *p;
	Relation	rel;
	bool		ok;

	if (list_length(sources) != 1)
		return NULL;
	ps = linitial(sources);
	if (list_length(ps->query_list) != 1)
		return NULL;
	q = linitial_node(Query, ps->query_list);
	rte = simple_scan(q);
	if (rte == NULL)
		return NULL;
	cxt = AllocSetContextCreate(parent, "kyber delta plan", ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(cxt);
	p = palloc0(sizeof(DeltaPlan));
	p->cxt = cxt;
	p->gen = next_gen++;
	rel = table_open(rte->relid, AccessShareLock);
	ok = classify(p, q, rte, rel);
	table_close(rel, AccessShareLock);
	MemoryContextSwitchTo(old);
	if (!ok)
	{
		MemoryContextDelete(cxt);
		return NULL;
	}
	return p;
}

/* Whether two classifications say the same, so that rows seeded under one serve under the other. */
bool
kyber_delta_same(DeltaPlan *a, DeltaPlan *b)
{
	int			i;

	if (a->relid != b->relid || a->ncols != b->ncols || a->nkeys != b->nkeys || a->nsort != b->nsort || a->single != b->single)
		return false;
	if (!equalTupleDescs(a->desc, b->desc) || !equal(a->qual, b->qual) || !equal(a->limit, b->limit))
		return false;
	for (i = 0; i < a->ncols; i++)
		if (!equal(a->targets[i], b->targets[i]))
			return false;
	for (i = 0; i < a->nkeys; i++)
		if (a->keyatts[i] != b->keyatts[i] || a->keycols[i] != b->keycols[i])
			return false;
	for (i = 0; i < a->nsort; i++)
		if (a->sortcol[i] != b->sortcol[i] || a->sortop[i] != b->sortop[i] || a->sortcoll[i] != b->sortcoll[i] || a->nullsfirst[i] != b->nullsfirst[i])
			return false;
	return true;
}

void
kyber_delta_free(DeltaPlan *plan)
{
	MemoryContextDelete(plan->cxt);
}

Oid
kyber_delta_relid(DeltaPlan *plan)
{
	return plan->relid;
}

uint64
kyber_delta_gen(DeltaPlan *plan)
{
	return plan->gen;
}

bool
kyber_delta_hidden_key(DeltaPlan *plan)
{
	return plan->hidden_key;
}

/* The columns of a row's key, by number, and their types. */
int
kyber_delta_key(DeltaPlan *plan, const AttrNumber **atts, const Oid **types)
{
	*atts = plan->keyatts;
	*types = plan->keytypes;
	return plan->nkeys;
}

/* Whether a decoded tuple has the shape of the table this plan was made for. */
bool
kyber_delta_desc_ok(DeltaPlan *plan, TupleDesc desc)
{
	int			i;

	if (desc->natts != plan->desc->natts)
		return false;
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, i);
		Form_pg_attribute b = TupleDescAttr(plan->desc, i);

		if (a->atttypid != b->atttypid || a->atttypmod != b->atttypmod || a->attisdropped != b->attisdropped ||
			a->attcollation != b->attcollation || a->attlen != b->attlen || a->attbyval != b->attbyval || a->attalign != b->attalign)
			return false;
	}
	return true;
}

/* ---------------------------------------------------------------------------------------------
 * Rows
 */

/* A sort value that outlives the tuple it came from: nothing of it is left in TOAST. */
static Datum
sort_copy(DeltaPlan *p, int col, Datum value)
{
	if (p->target_byval[col])
		return value;
	if (p->target_len[col] == -1)
		value = PointerGetDatum(PG_DETOAST_DATUM_PACKED(value));
	return datumCopy(value, false, p->target_len[col]);
}

static void
append_key_value(StringInfo key, FmgrInfo *send, Datum value)
{
	bytea	   *b = SendFunctionCall(send, value);
	size_t		len = VARSIZE(b) - VARHDRSZ;
	char	   *hex = palloc(len * 2 + 1);

	hex[hex_encode(VARDATA(b), len, hex)] = '\0';
	kyber_append_key_part(key, hex);
	pfree(hex);
	pfree(b);
}

/*
 * What one row of a run's result needs on the path, read from the slot the run's receiver was handed:
 * its key and its sort columns, in the current memory. False when a key cannot be made; a hidden key
 * is the read set's to give (worker.c), and is left empty here.
 */
bool
kyber_delta_seed_row(DeltaPlan *p, TupleTableSlot *slot, char **key_out, Datum *sort, bool *sortnull)
{
	StringInfoData key;
	int			k;

	if (!p->keysend_ready)
	{
		for (k = 0; k < p->nkeys; k++)
		{
			Oid			fn;
			bool		varlena;

			getTypeBinaryOutputInfo(p->keytypes[k], &fn, &varlena);
			fmgr_info_cxt(fn, &p->keysend[k], p->cxt);
		}
		p->keysend_ready = true;
	}
	initStringInfo(&key);
	for (k = 0; k < p->nkeys && !p->hidden_key; k++)
	{
		bool		isnull;
		Datum		d = slot_getattr(slot, p->keycols[k] + 1, &isnull);

		if (isnull)
			return false;
		append_key_value(&key, &p->keysend[k], d);
	}
	if (key.len >= KYBER_KEY_SIZE)
		return false;
	*key_out = key.data;
	for (k = 0; k < p->nsort; k++)
	{
		bool		isnull;
		Datum		d = slot_getattr(slot, p->sortcol[k] + 1, &isnull);

		sortnull[k] = isnull;
		sort[k] = isnull ? (Datum) 0 : sort_copy(p, p->sortcol[k], d);
	}
	return true;
}

/* What a classification holds, for the worker's budget. */
Size
kyber_delta_bytes(DeltaPlan *p)
{
	return MemoryContextMemAllocated(p->cxt, true);
}

/* How many sort values each row seeds. */
int
kyber_delta_nsort(DeltaPlan *p)
{
	return p->nsort;
}

/* A seed copied into the current memory. */
void
kyber_delta_copy_seed(DeltaPlan *p, int nrows, char **keys, Datum *sort, bool *sortnull, char ***keys_out, Datum **sort_out, bool **sortnull_out)
{
	char	  **k = palloc(sizeof(char *) * Max(nrows, 1));
	/* Room for a row even with none: the capacity the caller counts. */
	Datum	   *s = palloc(sizeof(Datum) * (Max(nrows, 1) * p->nsort + 1));
	bool	   *n = palloc(sizeof(bool) * (Max(nrows, 1) * p->nsort + 1));
	int			i,
				c;

	for (i = 0; i < nrows; i++)
	{
		k[i] = pstrdup(keys[i]);
		for (c = 0; c < p->nsort; c++)
		{
			int			at = i * p->nsort + c;

			n[at] = sortnull[at];
			s[at] = sortnull[at] ? (Datum) 0 : sort_copy(p, p->sortcol[c], sort[at]);
		}
	}
	*keys_out = k;
	*sort_out = s;
	*sortnull_out = n;
}

/* A shallow copy of a result's rows in the current memory, with room for `extra` more: what apply works on. */
void
kyber_delta_working_copy(DeltaPlan *p, DeltaRows *from, int extra, DeltaRows *to)
{
	int			cap = from->nrows + extra;
	int			stride = p->nsort;

	*to = *from;
	to->keyed = palloc(sizeof(KyberRowHash) * Max(cap, 1));
	to->hashes = palloc(sizeof(uint64) * Max(cap, 1));
	to->keys = palloc(sizeof(char *) * Max(cap, 1));
	to->sort = palloc(sizeof(Datum) * Max(cap * stride, 1));
	to->sortnull = palloc(sizeof(bool) * Max(cap * stride, 1));
	to->isnew = palloc0(sizeof(bool) * Max(cap, 1));
	memcpy(to->keyed, from->keyed, sizeof(KyberRowHash) * from->nrows);
	memcpy(to->hashes, from->hashes, sizeof(uint64) * from->nrows);
	memcpy(to->keys, from->keys, sizeof(char *) * from->nrows);
	memcpy(to->sort, from->sort, sizeof(Datum) * from->nrows * stride);
	memcpy(to->sortnull, from->sortnull, sizeof(bool) * from->nrows * stride);
}

/*
 * Makes a working copy the result it was made from, in the current memory, the result's own: the
 * rows it made are copied in, and what it replaced is freed. Nothing here depends on a value.
 */
void
kyber_delta_install(DeltaPlan *p, DeltaRows *from, DeltaRows *to, int *capacity, List *freed)
{
	int			stride = p->nsort;
	ListCell   *lc;
	int			i,
				c;

	if (from->nrows > *capacity)
	{
		int			cap = Max(from->nrows, *capacity * 2);

		to->keyed = repalloc(to->keyed, sizeof(KyberRowHash) * cap);
		to->hashes = repalloc(to->hashes, sizeof(uint64) * cap);
		to->keys = repalloc(to->keys, sizeof(char *) * cap);
		to->sort = repalloc(to->sort, sizeof(Datum) * (cap * stride + 1));
		to->sortnull = repalloc(to->sortnull, sizeof(bool) * (cap * stride + 1));
		*capacity = cap;
	}
	memcpy(to->keyed, from->keyed, sizeof(KyberRowHash) * from->nrows);
	memcpy(to->hashes, from->hashes, sizeof(uint64) * from->nrows);
	memcpy(to->sortnull, from->sortnull, sizeof(bool) * from->nrows * stride);
	for (i = 0; i < from->nrows; i++)
	{
		if (!from->isnew[i])
		{
			to->keys[i] = from->keys[i];
			for (c = 0; c < stride; c++)
				to->sort[i * stride + c] = from->sort[i * stride + c];
			continue;
		}
		to->keys[i] = pstrdup(from->keys[i]);
		for (c = 0; c < stride; c++)
		{
			int			at = i * stride + c;

			to->sort[at] = from->sortnull[at] ? (Datum) 0 : sort_copy(p, p->sortcol[c], from->sort[at]);
		}
	}
	foreach(lc, freed)
		pfree(lfirst(lc));
	to->nrows = from->nrows;
	to->xor = from->xor;
	to->first = from->first;
	to->last = from->last;
}

/* ---------------------------------------------------------------------------------------------
 * Applying changes
 */

DeltaEval *
kyber_delta_eval_begin(DeltaPlan *p, int nptypes, Oid *ptypes)
{
	DeltaEval  *ev = palloc0(sizeof(DeltaEval));
	int			i;

	ev->plan = p;
	ev->econtext = CreateStandaloneExprContext();
	ev->slot = MakeSingleTupleTableSlot(p->desc, &TTSOpsHeapTuple);
	ev->qual = ExecInitQual(p->qual, NULL);
	ev->limit = p->limit ? ExecInitExpr(p->limit, NULL) : NULL;
	ev->targets = palloc0(sizeof(ExprState *) * Max(p->ncols, 1));
	ev->out = palloc0(sizeof(FmgrInfo) * Max(p->ncols, 1));
	for (i = 0; i < p->ncols; i++)
	{
		Oid			out;
		bool		varlena;

		if (p->target_att[i] == 0)
			ev->targets[i] = ExecInitExpr(p->targets[i], NULL);
		getTypeOutputInfo(p->target_type[i], &out, &varlena);
		fmgr_info(out, &ev->out[i]);
	}
	for (i = 0; i < p->nkeys; i++)
	{
		Oid			send;
		bool		varlena;

		getTypeBinaryOutputInfo(p->keytypes[i], &send, &varlena);
		fmgr_info(send, &ev->send[i]);
	}
	ev->ssup = palloc0(sizeof(SortSupportData) * Max(p->nsort, 1));
	for (i = 0; i < p->nsort; i++)
	{
		ev->ssup[i].ssup_cxt = CurrentMemoryContext;
		ev->ssup[i].ssup_collation = p->sortcoll[i];
		ev->ssup[i].ssup_nulls_first = p->nullsfirst[i];
		PrepareSortSupportFromOrderingOp(p->sortop[i], &ev->ssup[i]);
	}
	if (p->uses_params)
	{
		ev->params = makeParamList(Max(nptypes, 1));
		ev->params->numParams = nptypes;
		ev->input = palloc0(sizeof(FmgrInfo) * Max(nptypes, 1));
		ev->ioparams = palloc0(sizeof(Oid) * Max(nptypes, 1));
		for (i = 0; i < nptypes; i++)
		{
			Oid			in;

			getTypeInputInfo(ptypes[i], &in, &ev->ioparams[i]);
			fmgr_info(in, &ev->input[i]);
			ev->params->params[i].ptype = ptypes[i];
			ev->params->params[i].pflags = PARAM_FLAG_CONST;
		}
		ev->param_cxt = AllocSetContextCreate(CurrentMemoryContext, "kyber delta params", ALLOCSET_SMALL_SIZES);
		ev->econtext->ecxt_param_list_info = ev->params;
	}
	ev->values = palloc(sizeof(Datum) * Max(p->ncols, 1));
	ev->nulls = palloc(sizeof(bool) * Max(p->ncols, 1));
	ev->key = makeStringInfo();
	ev->row = makeStringInfo();
	return ev;
}

void
kyber_delta_eval_end(DeltaEval *ev)
{
	ExecDropSingleTupleTableSlot(ev->slot);
	FreeExprContext(ev->econtext, true);
}

static void
set_params(DeltaEval *ev, int nparams, char **params)
{
	MemoryContext old;
	int			i;

	if (ev->params == NULL)
		return;
	MemoryContextReset(ev->param_cxt);
	old = MemoryContextSwitchTo(ev->param_cxt);
	for (i = 0; i < ev->params->numParams && i < nparams; i++)
	{
		ParamExternData *prm = &ev->params->params[i];

		prm->isnull = params[i] == NULL;
		prm->value = params[i] ? InputFunctionCall(&ev->input[i], params[i], ev->ioparams[i], -1) : (Datum) 0;
	}
	MemoryContextSwitchTo(old);
}

/* This query's window: how many rows, or -1 for no limit; -2 for a LIMIT only a run can answer. */
static int64
window_size(DeltaEval *ev)
{
	bool		isnull;
	Datum		d;
	int64		k;

	if (ev->limit == NULL)
		return -1;
	ResetExprContext(ev->econtext);
	d = ExecEvalExprSwitchContext(ev->limit, ev->econtext, &isnull);
	if (isnull)
		return -1;
	k = DatumGetInt64(d);
	return k < 0 ? -2 : k;
}

/* A tuple's replica identity key, in the current memory; NULL when the change does not hold it. */
static char *
tuple_key(DeltaEval *ev, HeapTuple tuple)
{
	DeltaPlan  *p = ev->plan;
	int			k;

	resetStringInfo(ev->key);
	for (k = 0; k < p->nkeys; k++)
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, p->keyatts[k], p->desc, &isnull);

		if (isnull || (TupleDescAttr(p->desc, p->keyatts[k] - 1)->attlen == -1 && VARATT_IS_EXTERNAL(DatumGetPointer(d))))
			return NULL;
		append_key_value(ev->key, &ev->send[k], d);
	}
	return pstrdup(ev->key->data);
}

/* Whether a new row holds every value the query reads: an unchanged TOASTed one is not in the change. */
static bool
values_present(DeltaEval *ev, HeapTuple tuple)
{
	DeltaPlan  *p = ev->plan;
	int			att = -1;

	if (!HeapTupleHasExternal(tuple))
		return true;
	while ((att = bms_next_member(p->needed, att)) >= 0)
	{
		bool		isnull;
		Datum		d = heap_getattr(tuple, att, p->desc, &isnull);

		if (!isnull && TupleDescAttr(p->desc, att - 1)->attlen == -1 && VARATT_IS_EXTERNAL(DatumGetPointer(d)))
			return false;
	}
	return true;
}

static int
find_key(DeltaRows *w, const char *key)
{
	int			i;

	for (i = 0; i < w->nrows; i++)
		if (strcmp(w->keys[i], key) == 0)
			return i;
	return -1;
}

static void
remove_row(DeltaPlan *p, DeltaRows *w, int i, List **freed)
{
	int			stride = p->nsort;
	int			after = w->nrows - i - 1;
	int			c;

	if (!w->isnew[i])
	{
		*freed = lappend(*freed, w->keys[i]);
		for (c = 0; c < stride; c++)
			if (!w->sortnull[i * stride + c] && !p->target_byval[p->sortcol[c]])
				*freed = lappend(*freed, DatumGetPointer(w->sort[i * stride + c]));
	}
	w->xor ^= w->hashes[i];
	memmove(&w->keyed[i], &w->keyed[i + 1], sizeof(KyberRowHash) * after);
	memmove(&w->hashes[i], &w->hashes[i + 1], sizeof(uint64) * after);
	memmove(&w->keys[i], &w->keys[i + 1], sizeof(char *) * after);
	memmove(&w->isnew[i], &w->isnew[i + 1], sizeof(bool) * after);
	memmove(&w->sort[i * stride], &w->sort[(i + 1) * stride], sizeof(Datum) * after * stride);
	memmove(&w->sortnull[i * stride], &w->sortnull[(i + 1) * stride], sizeof(bool) * after * stride);
	w->nrows--;
}

/* Where a row of these sort values belongs: the first position whose row sorts after it. */
static int
position_of(DeltaEval *ev, DeltaRows *w, Datum *sort, bool *sortnull)
{
	DeltaPlan  *p = ev->plan;
	int			lo = 0;
	int			hi = w->nrows;

	while (lo < hi)
	{
		int			mid = (lo + hi) / 2;
		int			cmp = 0;
		int			c;

		for (c = 0; c < p->nsort && cmp == 0; c++)
			cmp = ApplySortComparator(sort[c], sortnull[c], w->sort[mid * p->nsort + c], w->sortnull[mid * p->nsort + c], &ev->ssup[c]);
		if (cmp < 0)
			hi = mid;
		else
			lo = mid + 1;
	}
	return lo;
}

/* Tests a new row against the WHERE: its values are left to project, the slot holding the tuple. */
static bool
row_passes(DeltaEval *ev, HeapTuple tuple)
{
	ExecStoreHeapTuple(tuple, ev->slot, false);
	ev->econtext->ecxt_scantuple = ev->slot;
	return ExecQual(ev->qual, ev->econtext);
}

/* The new row's values, through the target list. */
static void
project_values(DeltaEval *ev)
{
	DeltaPlan  *p = ev->plan;
	MemoryContext old = MemoryContextSwitchTo(ev->econtext->ecxt_per_tuple_memory);
	int			c;

	for (c = 0; c < p->ncols; c++)
	{
		if (p->target_att[c] > 0)
			ev->values[c] = slot_getattr(ev->slot, p->target_att[c], &ev->nulls[c]);
		else
			ev->values[c] = ExecEvalExpr(ev->targets[c], ev->econtext, &ev->nulls[c]);
	}
	MemoryContextSwitchTo(old);
}

/* Those values as JSON text in ev->row, through each type's output function; their hash. */
static uint64
row_text(DeltaEval *ev)
{
	DeltaPlan  *p = ev->plan;
	MemoryContext old = MemoryContextSwitchTo(ev->econtext->ecxt_per_tuple_memory);
	uint64		hash = KYBER_ROW_HASH_START;
	int			c;

#ifdef KYBER_FAULTS
	/* A build for tests only: a planted bug, one text value built wrong with a digest that agrees, which only the check can find. */
	int			faulty = -1;

	for (c = 0; c < p->ncols && kyber_delta_faults_left > 0 && faulty < 0; c++)
		if (!ev->nulls[c] && (p->target_type[c] == TEXTOID || p->target_type[c] == VARCHAROID))
			faulty = c;
	if (faulty >= 0)
		kyber_delta_faults_left--;
#endif
	resetStringInfo(ev->row);
	appendStringInfoChar(ev->row, '[');
	for (c = 0; c < p->ncols; c++)
	{
		char	   *v = ev->nulls[c] ? NULL : OutputFunctionCall(&ev->out[c], ev->values[c]);

#ifdef KYBER_FAULTS
		if (c == faulty)
			v = psprintf("%s~", v);
#endif
		hash = kyber_row_append(ev->row, hash, v, c == 0);
	}
	appendStringInfoChar(ev->row, ']');
	MemoryContextSwitchTo(old);
	return hash;
}

/*
 * Applies committed changes, in commit order, to a working copy of a result: the state the query
 * would return with these commits in. Each is a row leaving, by the key of what it replaced, and a
 * row arriving if it passes the WHERE, at the place its sort columns give it; the edits say so as
 * they go. A change that leaves its row as it was makes no edit. False when a change cannot be
 * applied, and the caller runs the query instead; nothing of the result has been touched then.
 * `touched` is every key the changes named, `freed` what the result no longer holds.
 */
bool
kyber_delta_apply(DeltaEval *ev, int nparams, char **params, List *changes, DeltaRows *w, StringInfo edits, List **touched, List **freed)
{
	DeltaPlan  *p = ev->plan;
	Datum		sort[INDEX_MAX_KEYS * 4];
	bool		sortnull[INDEX_MAX_KEYS * 4];
	Datum		last[INDEX_MAX_KEYS * 4];
	bool		lastnull[INDEX_MAX_KEYS * 4];
	bool		first = true;
	int64		window;
	ListCell   *lc;

	if (p->nsort > lengthof(sort))
		return false;
	set_params(ev, nparams, params);
	window = window_size(ev);
	if (window == -2)
		return false;
	appendStringInfoChar(edits, '[');
	foreach(lc, changes)
	{
		KyberChange *c = lfirst(lc);
		char	   *oldkey = NULL;
		char	   *newkey = NULL;
		bool		member = false;
		bool		full = window >= 0 && w->nrows >= window;
		int			from = -1;
		int			to;
		uint64		hash;
		KyberRowHash keyed;
		uint64		fromhash = 0;
		KyberRowHash fromkeyed = {0, 0};
		int			s;

		/* A limit set on the turn takes effect between changes as well as within what they call. */
		CHECK_FOR_INTERRUPTS();
		ResetExprContext(ev->econtext);
		if (c->oldt)
		{
			oldkey = tuple_key(ev, c->oldt);
			if (oldkey == NULL)
				return false;
		}
		if (c->newt)
		{
			if (!values_present(ev, c->newt))
				return false;
			newkey = tuple_key(ev, c->newt);
			if (newkey == NULL)
				return false;
			if (oldkey == NULL && !c->insert)
				oldkey = newkey;
			/* A window of none holds no row whatever happens. */
			member = window != 0 && row_passes(ev, c->newt);
		}
		else if (oldkey == NULL)
			return false;
		if (oldkey)
		{
			*touched = lappend(*touched, oldkey);
			from = find_key(w, oldkey);
		}
		if (newkey)
			*touched = lappend(*touched, newkey);
		/* A row that takes a key the result holds is not what a key promises: a run says which row is which. */
		if (newkey && (c->insert || (oldkey && strcmp(oldkey, newkey) != 0)) && find_key(w, newkey) >= 0)
			return false;
		/* The last row of a full window, as it stands: every row beyond the window sorts after it. */
		if (full && window > 0)
			for (s = 0; s < p->nsort; s++)
			{
				last[s] = w->sort[(w->nrows - 1) * p->nsort + s];
				lastnull[s] = w->sortnull[(w->nrows - 1) * p->nsort + s];
			}
		if (!member)
		{
			if (from >= 0)
			{
				/* A row leaves a full window: what comes next is beyond what is held. */
				if (full)
					return false;
				remove_row(p, w, from, freed);
				appendStringInfo(edits, "%s[\"r\",%d]", first ? "" : ",", from);
				first = false;
			}
			continue;
		}
		project_values(ev);
		for (s = 0; s < p->nsort; s++)
		{
			int			col = p->sortcol[s];

			sortnull[s] = ev->nulls[col];
			sort[s] = ev->nulls[col] ? (Datum) 0 : sort_copy(p, col, ev->values[col]);
		}
		if (full)
		{
			int			cmp = 0;

			for (s = 0; s < p->nsort && cmp == 0; s++)
				cmp = ApplySortComparator(sort[s], sortnull[s], last[s], lastnull[s], &ev->ssup[s]);
			if (cmp > 0)
			{
				/* A row of the window fell below where the last stood: a row beyond may come before it. */
				if (from >= 0)
					return false;
				/* Below a full window, and it stays below. */
				continue;
			}
		}
		if (from >= 0)
		{
			fromhash = w->hashes[from];
			fromkeyed = w->keyed[from];
			remove_row(p, w, from, freed);
		}
		if (p->single && w->nrows > 0)
			return false;
		/* A row as a run would print it, so that the run after this matches it by the same keyed hash. */
		hash = row_text(ev);
		keyed = kyber_row_hash(ev->row->data, ev->row->len);
		to = p->nsort > 0 ? position_of(ev, w, sort, sortnull) : w->nrows;
		memmove(&w->keyed[to + 1], &w->keyed[to], sizeof(KyberRowHash) * (w->nrows - to));
		memmove(&w->hashes[to + 1], &w->hashes[to], sizeof(uint64) * (w->nrows - to));
		memmove(&w->keys[to + 1], &w->keys[to], sizeof(char *) * (w->nrows - to));
		memmove(&w->isnew[to + 1], &w->isnew[to], sizeof(bool) * (w->nrows - to));
		memmove(&w->sort[(to + 1) * p->nsort], &w->sort[to * p->nsort], sizeof(Datum) * (w->nrows - to) * p->nsort);
		memmove(&w->sortnull[(to + 1) * p->nsort], &w->sortnull[to * p->nsort], sizeof(bool) * (w->nrows - to) * p->nsort);
		for (s = 0; s < p->nsort; s++)
		{
			w->sort[to * p->nsort + s] = sort[s];
			w->sortnull[to * p->nsort + s] = sortnull[s];
		}
		w->keyed[to] = keyed;
		w->hashes[to] = hash;
		w->keys[to] = newkey;
		w->isnew[to] = true;
		w->xor ^= hash;
		w->nrows++;
		/* The keyed hash is a row's identity, as in a run's diff: the held result has no text to compare. */
		if (!(from == to && fromhash == hash && fromkeyed.a == keyed.a && fromkeyed.b == keyed.b))
		{
			if (from >= 0)
			{
				appendStringInfo(edits, "%s[\"r\",%d]", first ? "" : ",", from);
				first = false;
			}
			appendStringInfo(edits, "%s[\"a\",%d,%s]", first ? "" : ",", to, ev->row->data);
			first = false;
		}
		/* A row that came into a full window pushes the last one out of it. */
		if (from < 0 && full)
		{
			*touched = lappend(*touched, pstrdup(w->keys[w->nrows - 1]));
			appendStringInfo(edits, "%s[\"r\",%d]", first ? "" : ",", w->nrows - 1);
			remove_row(p, w, w->nrows - 1, freed);
		}
	}
	appendStringInfoChar(edits, ']');
	w->first = w->nrows > 0 ? w->hashes[0] : 0;
	w->last = w->nrows > 0 ? w->hashes[w->nrows - 1] : 0;
	return true;
}
