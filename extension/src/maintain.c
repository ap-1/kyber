/*
 * Aggregates kept, not computed again: a group's row worked out from the changes to its rows alone.
 *
 * On the delta path an aggregate statement's key is its group (delta.c, classify_group), and a group's row comes from the statement run for that group, which reads every row of it. Where the statement is simple enough, the worker instead holds each group's aggregates as Postgres holds a window frame's: one transition state an aggregate, moved by the row a change adds and the row it takes away, by the aggregate's own transition function and its inverse (pg_aggregate.aggmtransfn, aggminvtransfn), and read by its own final function. Nothing here adds, compares or rounds: a sum is what numeric_avg_accum and numeric_accum_inv leave and numeric_sum reads, so its value, its scale and its overflow are Postgres's. An inverse that cannot say what is left, as numeric's cannot when the value with the most decimal digits goes, says so, and the group's states are made again from its rows (a fold), which the statement's own scan returns. min and max have no inverse: their state is the extremum, a row past it changes nothing, and the extremum's own leaving is a fold.
 *
 * A statement is kept this way (kyber_maintain_analyze) when it reads one table and nothing else, with no policy, subquery or function that is not built in and immutable, and each of its aggregates is a plain one, with no DISTINCT or ORDER BY of its own, that has an inverse or is a min or max. Everything else stays with the group's probe, or a run.
 *
 * A statement that joins tables, by inner joins alone, is kept the same way, with one difference: a group's inputs are its join rows', which no one table's row says. So the executor works them out: each aggregate's filter and arguments are columns of the statements that read a group's join rows (a fold's), and of the statement that says which join rows a changed row is in (delta.c, kyber_image_stmt), and the worker only hands those columns to the transition functions, added for each join row the change's new row is in and taken away for each its old row was in (kyber_maintain_delta_row, kyber_maintain_apply_join).
 *
 * What is held is a claim about the rows, as every state the delta path builds is, and is held to the same account: at each check and by the scrub a run says whether it is so (worker.c). A state is only ever one a fold made at a batch's snapshot with every change since applied in commit order; a change it cannot apply (an old row the log does not hold whole, a value left in TOAST) drops the state, and the next change to the group folds it again.
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/sysattr.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_class.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parse_agg.h"
#include "parser/parsetree.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/sortsupport.h"
#include "utils/syscache.h"

#include "kyber.h"

#define MAINTAIN_MAX_ARGS 4

/* One aggregate of the statement. */
typedef struct MaintAgg
{
	Aggref	   *ref;
	bool		extremum;		/* a min or max: its state is the value, and it has no inverse */
	Oid			transfn;
	Oid			invfn;
	Oid			finalfn;
	int			final_nargs;
	Oid			transtype;
	int16		translen;
	bool		transbyval;
	bool		init_null;
	char	   *init_text;
	Oid			collid;
	Oid			sortop;
	int			nargs;
	Oid			argtypes[MAINTAIN_MAX_ARGS];
	Expr	   *args[MAINTAIN_MAX_ARGS];	/* over the table's row, planned */
	Expr	   *filter;
} MaintAgg;

struct KyberMaintain
{
	int			rtindex;
	int			nkeys;
	AttrNumber	keyatts[INDEX_MAX_KEYS];
	int			naggs;
	MaintAgg   *aggs;
	List	   *where;			/* the statement's WHERE over the table's row, as an implicit AND; NIL for none */
	List	   *out;			/* each result column, shown ones and then the hidden, over a row of the key's values and then the aggregates' */
	List	   *having;
	Bitmapset  *used;			/* the table's columns a change's row is read for, by number */
	int			nin;			/* the columns a fold reads, which the input statement returns in this order */
	AttrNumber *inatts;
	/* A statement that joins: what its aggregates take in is worked out by the executor, as columns */
	bool		join;
	List	   *contrib;		/* each aggregate's filter, where it has one, and then its arguments: the statement's own expressions, in the order those columns come */
	TupleDesc	indesc;			/* those columns' */
};

typedef struct MaintVal
{
	Datum		v;
	bool		isnull;
	int64		n;				/* the inputs it holds */
} MaintVal;

typedef struct MaintGroup
{
	uint64		hash;			/* of its key: what the table finds it by */
	char	   *key;
	int64		rows;			/* its rows the statement's WHERE passes */
	bool		pending;		/* changed by an attempt no outcome has taken */
	bool		stale;			/* a change could not move its states, and the fold that makes them again has not begun */
	MaintVal   *vals;
} MaintGroup;

struct KyberGroups
{
	MemoryContext cxt;
	HTAB	   *table;
	List	   *pending;
	bool		whole;			/* every group it holds is pending, a fold of them all having made them (kyber_groups_whole): none is on the list */
	bool		complete;		/* every group that has a row is held: a fold of them all made them, each commit since moved them, and none that had a row was let go. A group not held has no row, and begins from nothing */
	int			naggs;
	long		garbage;		/* states of type internal that were let go, whose memory only a reset gives back */
};

/* What one batch's work on a statement shares: its expressions made ready, in the batch's memory. */
struct KyberMaintEval
{
	KyberMaintain *m;
	DeltaPlan  *plan;
	TupleDesc	desc;			/* the table's */
	ExprContext *econtext;
	TupleTableSlot *row;		/* a row of the table, from a change or a fold */
	TupleTableSlot *old;		/* a change's old row beside its new one */
	TupleTableSlot *agg;		/* a group's key values and then its aggregates' */
	TupleTableSlot *result;		/* the group's row, as the probe would return it */
	ExprState  *where;
	ExprState  *having;
	ExprState **out;
	int			nout;
	ExprState **args;			/* [agg * MAINTAIN_MAX_ARGS + arg] */
	ExprState **filter;
	FmgrInfo   *transfn;
	FmgrInfo   *invfn;
	FmgrInfo   *finalfn;
	SortSupport cmp;
	WindowAggState *window;		/* what the transition functions take their memory from */
	/* The fold under way */
	KyberGroups *fold_groups;
	MaintGroup *fold_group;
	/* A turn's changes by the groups they name (index_changes) */
	const KyberChangeKeys *indexed;
	List	   *indexed_changes;
	struct ChangeAt *index;
	int			nindex;
	bool		any_unknown;
	/* A turn's join rows, by the groups they are of (kyber_maintain_delta_row) */
	MemoryContext delta_cxt;
	struct MaintDelta *deltas;
	int			ndeltas;
	int			deltas_cap;
	bool		deltas_sorted;
};

/* A change's place in its turn's list, under the hash of a group it names. */
typedef struct ChangeAt
{
	uint64		hash;
	int			at;
} ChangeAt;

/* A join row a turn's change adds to its group, or takes away: the columns its aggregates take in, and how many times over (kyber_maintain_delta_row). */
typedef struct MaintDelta
{
	uint64		hash;
	char	   *key;
	int64		net;			/* above zero added, below taken away */
	Datum	   *values;
	bool	   *nulls;
} MaintDelta;

static int
change_at_cmp(const void *a, const void *b)
{
	const ChangeAt *x = a;
	const ChangeAt *y = b;

	if (x->hash != y->hash)
		return x->hash < y->hash ? -1 : 1;
	return x->at < y->at ? -1 : x->at > y->at;
}

static inline uint64
group_hash(const char *key)
{
	return hash_bytes_extended((const unsigned char *) key, strlen(key), 0);
}

/*
 * A turn's changes, by the groups they name, made once for the turn: each group then meets its own changes, in their order, where it would otherwise look at every change of the commit, and
 * a commit of thousands of rows over hundreds of groups would cost their product. A change that names its old group and its new one is under both, once where they are one group (or hash
 * alike: the texts are compared again as it is applied). One whose old row's group nobody knows, or whose new row's key cannot be made, could be any group's: no group is moved by this turn.
 */
static void
index_changes(KyberMaintEval *ev, List *changes, const KyberChangeKeys *keys)
{
	ListCell   *lc;

	if (ev->indexed == keys && ev->indexed_changes == changes)
		return;
	ev->indexed = keys;
	ev->indexed_changes = changes;
	ev->index = palloc(sizeof(ChangeAt) * Max(2 * list_length(changes), 1));
	ev->nindex = 0;
	ev->any_unknown = false;
	foreach(lc, changes)
	{
		KyberChange *c = lfirst(lc);
		int			i = foreach_current_index(lc);
		bool		old = keys->old[i] != KYBER_OLD_NONE && keys->old[i] != KYBER_OLD_UNKNOWN && keys->oldkey[i] != NULL;
		uint64		oh = old ? group_hash(keys->oldkey[i]) : 0;

		if (keys->old[i] == KYBER_OLD_UNKNOWN || (c->newt != NULL && keys->newkey[i] == NULL))
			ev->any_unknown = true;
		if (old)
			ev->index[ev->nindex++] = (ChangeAt) {oh, i};
		if (c->newt != NULL && keys->newkey[i] != NULL)
		{
			uint64		nh = group_hash(keys->newkey[i]);

			if (!old || nh != oh)
				ev->index[ev->nindex++] = (ChangeAt) {nh, i};
		}
	}
	qsort(ev->index, ev->nindex, sizeof(ChangeAt), change_at_cmp);
}

/* ---------------------------------------------------------------------------------------------
 * Classification
 */

typedef struct Flatten
{
	List	   *rtable;
} Flatten;

/* An expression with each grouping column named as the table's own: from Postgres 18 the analysis names them through a range table entry of their own, and a join's column is named through the join's. */
static Node *
flatten_groups(Node *node, Flatten *c)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varlevelsup == 0 && var->varno >= 1 && var->varno <= list_length(c->rtable))
		{
			RangeTblEntry *rte = rt_fetch(var->varno, c->rtable);

#if PG_VERSION_NUM >= 180000
			if (rte->rtekind == RTE_GROUP && var->varattno >= 1 && var->varattno <= list_length(rte->groupexprs))
				return flatten_groups((Node *) copyObject(list_nth(rte->groupexprs, var->varattno - 1)), c);
#endif
			if (rte->rtekind == RTE_JOIN && var->varattno >= 1 && var->varattno <= list_length(rte->joinaliasvars) && list_nth(rte->joinaliasvars, var->varattno - 1) != NULL)
				return flatten_groups((Node *) copyObject(list_nth(rte->joinaliasvars, var->varattno - 1)), c);
		}
		return (Node *) copyObject(var);
	}
	return expression_tree_mutator(node, flatten_groups, c);
}

static bool
not_builtin(Oid fn, void *context)
{
	return fn >= FirstNormalObjectId;
}

typedef struct Plain
{
	int			rtindex;		/* the table whose columns it may read; 0 for any table of the statement's own FROM */
	bool		aggs;			/* an aggregate may stand here */
} Plain;

/* Whether anything here keeps an expression from being worked out by the worker, from a row alone: a column of anything but the table, a subquery, a parameter the executor would set, or a function that is not built in. */
static bool
not_plain(Node *node, Plain *c)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
		return ((Var *) node)->varlevelsup != 0 || (c->rtindex != 0 && (int) ((Var *) node)->varno != c->rtindex) || ((Var *) node)->varattno <= 0;
	if (IsA(node, Aggref))
	{
		if (!c->aggs)
			return true;
		return false;
	}
	if (IsA(node, Param))
		return ((Param *) node)->paramkind != PARAM_EXTERN;
	if (IsA(node, SubLink) || IsA(node, SubPlan) || IsA(node, AlternativeSubPlan) || IsA(node, WindowFunc) || IsA(node, GroupingFunc) ||
		IsA(node, CurrentOfExpr) || IsA(node, NextValueExpr) || IsA(node, SetToDefault) || IsA(node, CoerceToDomain) || IsA(node, CoerceToDomainValue) ||
		IsA(node, RowCompareExpr))
		return true;
	if (check_functions_in_node(node, not_builtin, NULL))
		return true;
	return expression_tree_walker(node, not_plain, c);
}

/* An expression of the table's columns the worker may evaluate: plain, and immutable, so that a row gives it one value whenever it is asked. */
static bool
evaluable(Node *node, int rtindex)
{
	Plain		plain = {rtindex, false};

	return !not_plain(node, &plain) && !contain_mutable_functions(node);
}

typedef struct Collect
{
	List	   *aggs;
} Collect;

static bool
collect_aggs(Node *node, Collect *c)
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

typedef struct Rewrite
{
	KyberMaintain *m;
	TupleDesc	desc;
	bool		failed;
} Rewrite;

/* A result column or HAVING over a row of the key's values and then the aggregates'. A column that is neither, one the grouping only implies, is not the worker's to know. */
static Node *
over_group(Node *node, Rewrite *c)
{
	int			i;

	if (node == NULL)
		return NULL;
	if (IsA(node, Aggref))
	{
		for (i = 0; i < c->m->naggs; i++)
			if (equal(node, c->m->aggs[i].ref))
				return (Node *) makeVar(1, c->m->nkeys + i + 1, c->m->aggs[i].ref->aggtype, -1, c->m->aggs[i].ref->aggcollid, 0);
		c->failed = true;
		return node;
	}
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		for (i = 0; i < c->m->nkeys; i++)
			if (var->varlevelsup == 0 && (int) var->varno == c->m->rtindex && var->varattno == c->m->keyatts[i])
			{
				Form_pg_attribute a = TupleDescAttr(c->desc, var->varattno - 1);

				return (Node *) makeVar(1, i + 1, a->atttypid, a->atttypmod, a->attcollation, 0);
			}
		c->failed = true;
		return node;
	}
	return expression_tree_mutator(node, over_group, c);
}

/* What the worker needs of one aggregate, or false for one it cannot keep. */
static bool
analyze_agg(MaintAgg *am, Aggref *ref, int rtindex)
{
	HeapTuple	tup;
	Form_pg_aggregate af;
	Datum		init;
	ListCell   *lc;
	bool		ok;
	int			i = 0;

	if (ref->aggfnoid >= FirstNormalObjectId || ref->agglevelsup != 0 || ref->aggdistinct != NIL || ref->aggorder != NIL || ref->aggdirectargs != NIL || ref->aggvariadic ||
		list_length(ref->args) > MAINTAIN_MAX_ARGS)
		return false;
	if (ref->aggfilter != NULL && !evaluable((Node *) ref->aggfilter, rtindex))
		return false;
	foreach(lc, ref->args)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (tle->resjunk || !evaluable((Node *) tle->expr, rtindex))
			return false;
	}
	tup = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(ref->aggfnoid));
	if (!HeapTupleIsValid(tup))
		return false;
	af = (Form_pg_aggregate) GETSTRUCT(tup);
	am->ref = ref;
	am->collid = ref->inputcollid;
	am->nargs = list_length(ref->args);
	ok = af->aggkind == AGGKIND_NORMAL;
	if (ok && OidIsValid(af->aggminvtransfn) && OidIsValid(af->aggmtransfn))
	{
		am->transfn = af->aggmtransfn;
		am->invfn = af->aggminvtransfn;
		am->finalfn = af->aggmfinalfn;
		am->transtype = af->aggmtranstype;
		am->final_nargs = 1 + (af->aggmfinalextra ? am->nargs : 0);
		init = SysCacheGetAttr(AGGFNOID, tup, Anum_pg_aggregate_aggminitval, &am->init_null);
		/* A final function that may spoil its state reads it once, and this one is read after every change. */
		ok = !OidIsValid(am->finalfn) || af->aggmfinalmodify == AGGMODIFY_READ_ONLY;
	}
	else if (ok && OidIsValid(af->aggsortop) && am->nargs == 1 && !OidIsValid(af->aggfinalfn))
	{
		am->extremum = true;
		am->transfn = af->aggtransfn;
		am->invfn = InvalidOid;
		am->finalfn = InvalidOid;
		am->transtype = af->aggtranstype;
		am->final_nargs = 1;
		am->sortop = af->aggsortop;
		init = SysCacheGetAttr(AGGFNOID, tup, Anum_pg_aggregate_agginitval, &am->init_null);
	}
	else
		ok = false;
	if (ok)
	{
		foreach(lc, ref->aggargtypes)
			am->argtypes[i++] = lfirst_oid(lc);
		am->transtype = resolve_aggregate_transtype(ref->aggfnoid, am->transtype, am->argtypes, am->nargs);
		get_typlenbyval(am->transtype, &am->translen, &am->transbyval);
		if (!am->init_null)
			am->init_text = TextDatumGetCString(init);
		/* An extremum's state is its argument's value, compared as one; a state that is made from text some other way is not one the first input can stand for. */
		if (am->extremum && (am->transtype != am->argtypes[0] || !am->init_null || !func_strict(am->transfn)))
			ok = false;
		/* Of two values its order calls equal, which one a min or max returns is the scan's to say, where they are not the same bytes (a numeric's 2 and 2.00). */
		if (am->extremum && ok && !kyber_expr_equal_is_identical((Node *) linitial_node(TargetEntry, ref->args)->expr))
			ok = false;
		if (ok && (am->transfn >= FirstNormalObjectId || am->invfn >= FirstNormalObjectId || am->finalfn >= FirstNormalObjectId))
			ok = false;
	}
	ReleaseSysCache(tup);
	if (!ok)
		return false;
	i = 0;
	foreach(lc, ref->args)
		am->args[i++] = expression_planner((Expr *) copyObject(lfirst_node(TargetEntry, lc)->expr));
	am->filter = ref->aggfilter ? expression_planner((Expr *) copyObject(ref->aggfilter)) : NULL;
	return true;
}

/*
 * Whether a FROM is plain tables joined by inner joins alone, each read as it is, with no policy and no sample: what a statement that joins must be for its groups to be kept. Its conditions are gathered in `quals`, and its tables counted.
 */
static bool
inner_joins(Query *query, Node *node, List **quals, int *tables)
{
	ListCell   *lc;

	if (node == NULL)
		return true;
	if (IsA(node, RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(((RangeTblRef *) node)->rtindex, query->rtable);

		(*tables)++;
		return rte->rtekind == RTE_RELATION && (rte->relkind == RELKIND_RELATION || rte->relkind == RELKIND_PARTITIONED_TABLE) && rte->securityQuals == NIL && rte->tablesample == NULL;
	}
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
			if (!inner_joins(query, lfirst(lc), quals, tables))
				return false;
		if (((FromExpr *) node)->quals != NULL)
			*quals = lappend(*quals, ((FromExpr *) node)->quals);
		return true;
	}
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *j = (JoinExpr *) node;

		if (j->jointype != JOIN_INNER || !inner_joins(query, j->larg, quals, tables) || !inner_joins(query, j->rarg, quals, tables))
			return false;
		if (j->quals != NULL)
			*quals = lappend(*quals, j->quals);
		return true;
	}
	return false;
}

/*
 * What keeping this statement's groups takes, in the current memory, or NULL for a statement that is not kept. `query` is the rewritten query the delta path classified, `rtindex` its driving table, and `keyatts` its grouping columns; `extra_targets` are the hidden columns its probe shows after its own. The driving table is the only thing in its FROM, or one of the tables its FROM joins, by inner joins alone: then the delta path must follow every one of them (delta.c, classify_images), or the statement is not kept after all.
 */
KyberMaintain *
kyber_maintain_analyze(Query *query, int rtindex, int nkeys, const AttrNumber *keyatts, List *extra_targets, TupleDesc desc)
{
	RangeTblEntry *rte = rt_fetch(rtindex, query->rtable);
	KyberMaintain *m;
	Flatten		flat = {query->rtable};
	Collect		collect = {NIL};
	Rewrite		rewrite;
	List	   *targets = NIL;
	Node	   *having;
	Node	   *where;
	Bitmapset  *in = NULL;
	ListCell   *lc;
	bool		join;
	int			i;
	int			x;

	if (kyber_delta_aggregates < KYBER_AGGREGATES_MAINTAIN || query->hasSubLinks || query->cteList != NIL || query->jointree == NULL ||
		rte->rtekind != RTE_RELATION || rte->securityQuals != NIL || rte->tablesample != NULL)
		return NULL;
	join = list_length(query->jointree->fromlist) != 1 || !IsA(linitial(query->jointree->fromlist), RangeTblRef);
	if (!join && linitial_node(RangeTblRef, query->jointree->fromlist)->rtindex != rtindex)
		return NULL;
	if (join)
	{
		List	   *quals = NIL;
		int			tables = 0;
		Plain		plain = {0, false};

		/* Its joins and WHERE are the executor's to work out, each time the same for the same rows: nothing in them that is not built in and immutable. */
		if (query->setOperations != NULL || query->hasWindowFuncs || query->hasTargetSRFs || query->groupingSets != NIL ||
			!inner_joins(query, (Node *) query->jointree, &quals, &tables) || tables < 2 || tables > KYBER_DELTA_MAX_SEC + 1 ||
			not_plain((Node *) quals, &plain) || contain_mutable_functions((Node *) quals))
			return NULL;
	}
	foreach(lc, query->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (!tle->resjunk)
			targets = lappend(targets, flatten_groups((Node *) tle->expr, &flat));
	}
	foreach(lc, extra_targets)
		targets = lappend(targets, flatten_groups((Node *) lfirst(lc), &flat));
	having = flatten_groups(query->havingQual, &flat);
	where = join ? NULL : flatten_groups(query->jointree->quals, &flat);
	(void) collect_aggs((Node *) targets, &collect);
	(void) collect_aggs(having, &collect);
	if (where != NULL && !evaluable(where, rtindex))
		return NULL;
	m = palloc0(sizeof(KyberMaintain));
	m->rtindex = rtindex;
	m->nkeys = nkeys;
	memcpy(m->keyatts, keyatts, sizeof(AttrNumber) * nkeys);
	m->naggs = list_length(collect.aggs);
	m->aggs = palloc0(sizeof(MaintAgg) * Max(m->naggs, 1));
	m->join = join;
	foreach(lc, collect.aggs)
		if (!analyze_agg(&m->aggs[foreach_current_index(lc)], lfirst_node(Aggref, lc), join ? 0 : rtindex))
			return NULL;
	rewrite.m = m;
	rewrite.desc = desc;
	rewrite.failed = false;
	foreach(lc, targets)
	{
		Node	   *e = over_group(lfirst(lc), &rewrite);
		Plain		plain = {1, false};

		if (rewrite.failed || not_plain(e, &plain) || contain_mutable_functions(e))
			return NULL;
		m->out = lappend(m->out, expression_planner((Expr *) e));
	}
	if (having != NULL)
	{
		Node	   *e = over_group(having, &rewrite);
		Plain		plain = {1, false};

		if (rewrite.failed || not_plain(e, &plain) || contain_mutable_functions(e))
			return NULL;
		m->having = make_ands_implicit(expression_planner((Expr *) e));
	}
	if (join)
	{
		int			n = 0;
		int			at = 0;

		/* What each aggregate takes in comes as a column, worked out by the executor over the join's rows: its filter, where it has one, and then its arguments. The worker's own expressions only read those columns. */
		for (i = 0; i < m->naggs; i++)
			n += m->aggs[i].nargs + (m->aggs[i].ref->aggfilter != NULL ? 1 : 0);
		m->indesc = CreateTemplateTupleDesc(n);
		m->inatts = palloc(sizeof(AttrNumber) * Max(n, 1));
		for (i = 0; i < m->naggs; i++)
		{
			MaintAgg   *am = &m->aggs[i];

			if (am->ref->aggfilter != NULL)
			{
				m->contrib = lappend(m->contrib, copyObject(am->ref->aggfilter));
				TupleDescInitEntry(m->indesc, ++at, NULL, BOOLOID, -1, 0);
				am->filter = (Expr *) makeVar(1, at, BOOLOID, -1, InvalidOid, 0);
			}
			x = 0;
			foreach(lc, am->ref->args)
			{
				Node	   *e = (Node *) lfirst_node(TargetEntry, lc)->expr;

				m->contrib = lappend(m->contrib, copyObject(e));
				TupleDescInitEntry(m->indesc, ++at, NULL, exprType(e), exprTypmod(e), 0);
				TupleDescInitEntryCollation(m->indesc, at, exprCollation(e));
				am->args[x++] = (Expr *) makeVar(1, at, exprType(e), exprTypmod(e), exprCollation(e), 0);
			}
		}
		for (i = 0; i < n; i++)
			m->inatts[i] = i + 1;
		m->nin = n;
		return m;
	}
	if (where != NULL)
		m->where = make_ands_implicit(expression_planner((Expr *) where));
	pull_varattnos((Node *) m->where, rtindex, &m->used);
	for (i = 0; i < m->naggs; i++)
	{
		for (x = 0; x < m->aggs[i].nargs; x++)
			pull_varattnos((Node *) m->aggs[i].args[x], rtindex, &in);
		pull_varattnos((Node *) m->aggs[i].filter, rtindex, &in);
	}
	m->used = bms_add_members(m->used, in);
	m->inatts = palloc(sizeof(AttrNumber) * Max(bms_num_members(in), 1));
	x = -1;
	while ((x = bms_next_member(in, x)) >= 0)
	{
		AttrNumber	att = x + FirstLowInvalidHeapAttributeNumber;

		/* A whole row, or a system column, is not in a change's row as a scan gives it. */
		if (att <= 0)
			return NULL;
		m->inatts[m->nin++] = att;
	}
	x = -1;
	while ((x = bms_next_member(m->used, x)) >= 0)
		if (x + FirstLowInvalidHeapAttributeNumber <= 0)
			return NULL;
	return m;
}

/* The columns a fold reads of each row of a group, as the targets of the statement that returns them (delta.c, kyber_maintain_stmt); NIL for a statement that reads none, a count's. */
List *
kyber_maintain_input(KyberMaintain *m, TupleDesc desc)
{
	List	   *tl = NIL;
	ListCell   *lc;
	int			i;

	if (m->join)
	{
		foreach(lc, m->contrib)
			tl = lappend(tl, makeTargetEntry((Expr *) copyObject(lfirst(lc)), foreach_current_index(lc) + 1, NULL, false));
		return tl;
	}
	for (i = 0; i < m->nin; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, m->inatts[i] - 1);

		tl = lappend(tl, makeTargetEntry((Expr *) makeVar(m->rtindex, m->inatts[i], a->atttypid, a->atttypmod, a->attcollation, 0), i + 1, pstrdup(NameStr(a->attname)), false));
	}
	return tl;
}

/* ---------------------------------------------------------------------------------------------
 * A query's groups
 */

static void
make_table(KyberGroups *g)
{
	HASHCTL		ctl;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(MaintGroup);
	ctl.hcxt = g->cxt;
	g->table = hash_create("kyber groups", 16, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	g->pending = NIL;
	g->whole = false;
	g->complete = false;
	g->garbage = 0;
}

/* A query's groups, none held yet, in a memory of their own under `parent`. */
KyberGroups *
kyber_groups_make(MemoryContext parent)
{
	KyberGroups *g = MemoryContextAllocZero(parent, sizeof(KyberGroups));

	g->cxt = AllocSetContextCreate(parent, "kyber groups", ALLOCSET_SMALL_SIZES);
	make_table(g);
	return g;
}

void
kyber_groups_free(KyberGroups *g)
{
	if (g == NULL)
		return;
	MemoryContextDelete(g->cxt);
	pfree(g);
}

/* Every state goes: a run has made the result anew, at a snapshot the states were not moved to. */
void
kyber_groups_reset(KyberGroups *g)
{
	/* With nothing held there is nothing to let go, unless every group that has a row was held and none had one: that was so before the changes this follows, and is not known of them. */
	if (g == NULL || (hash_get_num_entries(g->table) == 0 && g->pending == NIL && g->garbage == 0 && !g->whole && !g->complete))
		return;
	MemoryContextReset(g->cxt);
	make_table(g);
}

/* A fold of every group begins: none is held, and each one made from here to the turn's outcome is pending without being listed, a list of a hundred thousand being slow to take apart. */
void
kyber_groups_whole(KyberGroups *g)
{
	kyber_groups_reset(g);
	g->whole = true;
}

Size
kyber_groups_bytes(KyberGroups *g)
{
	return g ? MemoryContextMemAllocated(g->cxt, true) : 0;
}

long
kyber_groups_count(KyberGroups *g)
{
	return g ? hash_get_num_entries(g->table) : 0;
}

static MaintGroup *
find_group(KyberGroups *g, const char *key)
{
	uint64		h = hash_bytes_extended((const unsigned char *) key, strlen(key), 0);
	MaintGroup *grp = hash_search(g->table, &h, HASH_FIND, NULL);

	/* Two keys of one hash: the second is never held, and is folded each time. */
	return grp != NULL && strcmp(grp->key, key) == 0 ? grp : NULL;
}

/* Whether a group's states are held: a change that says its rows whole moves them, with no read of the group. */
bool
kyber_groups_has(KyberGroups *g, const char *key)
{
	return g != NULL && find_group(g, key) != NULL;
}

/* Whether every group that has a row is held: a fold of them all made them, and none was let go since. */
bool
kyber_groups_whole_held(KyberGroups *g)
{
	return g != NULL && g->complete;
}

/* Whether a change to this group takes a read of its rows: its states are not held, and it is not known to have no row. */
bool
kyber_groups_reads(KyberGroups *g, const char *key)
{
	return g == NULL || (!g->complete && find_group(g, key) == NULL);
}

/*
 * A state let go. One of type internal is whatever its functions made in the groups' memory, which nothing here can free piece by piece: it is counted, and the count is what brings a reset
 * (kyber_groups_attempt).
 */
static void
free_val(KyberGroups *g, MaintAgg *am, MaintVal *st)
{
	if (st->isnull)
		return;
	if (!am->transbyval)
		pfree(DatumGetPointer(st->v));
	else if (am->transtype == INTERNALOID)
		g->garbage++;
}

static void
free_vals(KyberMaintain *m, KyberGroups *g, MaintGroup *grp)
{
	int			i;

	for (i = 0; i < m->naggs; i++)
		free_val(g, &m->aggs[i], &grp->vals[i]);
	pfree(grp->vals);
}

/* Lets a group go. One that may have rows leaves the groups short of it: a group not held is no longer known to have none. */
static void
drop_group(KyberMaintain *m, KyberGroups *g, MaintGroup *grp)
{
	g->complete = false;
	g->pending = list_delete_ptr(g->pending, grp);
	free_vals(m, g, grp);
	pfree(grp->key);
	(void) hash_search(g->table, &grp->hash, HASH_REMOVE, NULL);
}

/* A query's turn at its changes begins: what an earlier turn did to its states and no outcome took is not known to be so. */
void
kyber_groups_attempt(KyberMaintain *m, KyberGroups *g)
{
	/* A fold of every group that no outcome took: none of them is known to be so. */
	if (g->whole)
		kyber_groups_reset(g);
	while (g->pending != NIL)
		drop_group(m, g, linitial(g->pending));
	/* More states let go than held: the memory they left is given back, and each group is read again at its next change. */
	if (g->garbage > hash_get_num_entries(g->table) + 256)
		kyber_groups_reset(g);
}

/* The outcome its states were moved for is the result now. */
void
kyber_groups_commit(KyberGroups *g)
{
	ListCell   *lc;

	if (g == NULL)
		return;
	if (g->whole)
	{
		HASH_SEQ_STATUS seq;
		MaintGroup *grp;

		hash_seq_init(&seq, g->table);
		while ((grp = hash_seq_search(&seq)) != NULL)
			grp->pending = false;
		g->whole = false;
		g->complete = true;
	}
	foreach(lc, g->pending)
		((MaintGroup *) lfirst(lc))->pending = false;
	list_free(g->pending);
	g->pending = NIL;
}

static void
mark_pending(KyberGroups *g, MaintGroup *grp)
{
	MemoryContext old;

	if (grp->pending)
		return;
	if (g->whole)
	{
		grp->pending = true;
		return;
	}
	old = MemoryContextSwitchTo(g->cxt);
	g->pending = lappend(g->pending, grp);
	MemoryContextSwitchTo(old);
	grp->pending = true;
}

/* ---------------------------------------------------------------------------------------------
 * Transitions: as nodeWindowAgg.c makes them
 */

static void
init_val(KyberMaintEval *ev, KyberGroups *g, int a, MaintVal *st)
{
	MaintAgg   *am = &ev->m->aggs[a];

	st->n = 0;
	st->isnull = am->init_null;
	st->v = (Datum) 0;
	if (!am->init_null)
	{
		MemoryContext old = MemoryContextSwitchTo(g->cxt);
		Oid			in;
		Oid			ioparam;

		getTypeInputInfo(am->transtype, &in, &ioparam);
		st->v = OidInputFunctionCall(in, am->init_text, ioparam, -1);
		MemoryContextSwitchTo(old);
	}
}

/* A value a state keeps past the snapshot it was read at, in the current memory: whole, never a pointer into a TOAST table. */
static Datum
keep_datum(Datum v, bool byval, int16 len)
{
	if (!byval && len == -1 && VARATT_IS_EXTERNAL(DatumGetPointer(v)) && !VARATT_IS_EXTERNAL_EXPANDED(DatumGetPointer(v)))
		return PointerGetDatum(detoast_external_attr((struct varlena *) DatumGetPointer(v)));
	return datumCopy(v, byval, len);
}

/* A transition's result is the state from here on, in the groups' memory. */
static void
take_result(KyberGroups *g, MaintAgg *am, MaintVal *st, Datum result, bool isnull)
{
	if (!am->transbyval && !isnull && (st->isnull || DatumGetPointer(result) != DatumGetPointer(st->v)))
	{
		MemoryContext old = MemoryContextSwitchTo(g->cxt);

		result = keep_datum(result, am->transbyval, am->translen);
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
advance(KyberMaintEval *ev, KyberGroups *g, int a, MaintVal *st, Datum *args, bool *nulls)
{
	MaintAgg   *am = &ev->m->aggs[a];
	LOCAL_FCINFO(fcinfo, MAINTAIN_MAX_ARGS + 1);
	Datum		result;
	int			i;

	if (ev->transfn[a].fn_strict)
	{
		for (i = 0; i < am->nargs; i++)
			if (nulls[i])
				return;
		/* A strict function's first input is its state, where it has no initial one. */
		if (st->n == 0 && st->isnull && am->init_null)
		{
			MemoryContext old = MemoryContextSwitchTo(g->cxt);

			st->v = keep_datum(args[0], am->transbyval, am->translen);
			st->isnull = false;
			st->n = 1;
			MemoryContextSwitchTo(old);
			return;
		}
		if (st->isnull)
			return;
	}
	InitFunctionCallInfoData(*fcinfo, &ev->transfn[a], am->nargs + 1, am->collid, (Node *) ev->window, NULL);
	ev->window->curaggcontext = g->cxt;
	fcinfo->args[0].value = st->v;
	fcinfo->args[0].isnull = st->isnull;
	for (i = 0; i < am->nargs; i++)
	{
		fcinfo->args[i + 1].value = args[i];
		fcinfo->args[i + 1].isnull = nulls[i];
	}
	result = FunctionCallInvoke(fcinfo);
	st->n++;
	take_result(g, am, st, result, fcinfo->isnull);
}

/* Takes an input out of a state; false where the state cannot say what is left, and a fold must. */
static bool
retreat(KyberMaintEval *ev, KyberGroups *g, int a, MaintVal *st, Datum *args, bool *nulls)
{
	MaintAgg   *am = &ev->m->aggs[a];
	LOCAL_FCINFO(fcinfo, MAINTAIN_MAX_ARGS + 1);
	Datum		result;
	int			i;

	if (am->extremum ? ev->transfn[a].fn_strict : ev->invfn[a].fn_strict)
		for (i = 0; i < am->nargs; i++)
			if (nulls[i])
				return true;
	if (st->n <= 0)
		return false;
	/* The last input out leaves the initial state, which an inverse need not give back. */
	if (st->n == 1)
	{
		free_val(g, am, st);
		init_val(ev, g, a, st);
		return true;
	}
	if (st->isnull)
		return false;
	if (am->extremum)
	{
		/* The extremum itself leaving: the next one is among the rows. Another row's leaving changes nothing. */
		if (ApplySortComparator(args[0], false, st->v, false, &ev->cmp[a]) == 0)
			return false;
		st->n--;
		return true;
	}
	InitFunctionCallInfoData(*fcinfo, &ev->invfn[a], am->nargs + 1, am->collid, (Node *) ev->window, NULL);
	ev->window->curaggcontext = g->cxt;
	fcinfo->args[0].value = st->v;
	fcinfo->args[0].isnull = false;
	for (i = 0; i < am->nargs; i++)
	{
		fcinfo->args[i + 1].value = args[i];
		fcinfo->args[i + 1].isnull = nulls[i];
	}
	result = FunctionCallInvoke(fcinfo);
	/* The inverse's way of saying it cannot (numeric_accum_inv, of the value with the most decimal digits). */
	if (fcinfo->isnull)
		return false;
	st->n--;
	take_result(g, am, st, result, false);
	return true;
}

static Datum
finalize(KyberMaintEval *ev, KyberGroups *g, int a, MaintVal *st, bool *isnull)
{
	MaintAgg   *am = &ev->m->aggs[a];
	LOCAL_FCINFO(fcinfo, FUNC_MAX_ARGS);
	Datum		result;
	int			i;

	if (!OidIsValid(am->finalfn))
	{
		*isnull = st->isnull;
		return st->v;
	}
	if (ev->finalfn[a].fn_strict && st->isnull)
	{
		*isnull = true;
		return (Datum) 0;
	}
	InitFunctionCallInfoData(*fcinfo, &ev->finalfn[a], am->final_nargs, am->collid, (Node *) ev->window, NULL);
	ev->window->curaggcontext = g->cxt;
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
 * A batch's work
 */

/*
 * The statement's expressions made ready for a batch, in the current memory. `desc` is the driving table's rows', `result` the probe's rows', and `params` the list the probe runs with: the statement's own parameters first.
 */
KyberMaintEval *
kyber_maintain_begin(KyberMaintain *m, DeltaPlan *plan, TupleDesc desc, TupleDesc result, ParamListInfo params)
{
	KyberMaintEval *ev = palloc0(sizeof(KyberMaintEval));
	TupleDesc	agg = CreateTemplateTupleDesc(m->nkeys + m->naggs);
	ListCell   *lc;
	int			i;
	int			x;

	ev->m = m;
	ev->plan = plan;
	/* A row its expressions read: the table's, or for a statement that joins the columns its aggregates take in. */
	ev->desc = m->join ? m->indesc : desc;
	ev->econtext = CreateStandaloneExprContext();
	ev->econtext->ecxt_param_list_info = params;
	ev->row = MakeSingleTupleTableSlot(ev->desc, &TTSOpsVirtual);
	ev->old = MakeSingleTupleTableSlot(ev->desc, &TTSOpsVirtual);
	ev->delta_cxt = AllocSetContextCreate(CurrentMemoryContext, "kyber join rows", ALLOCSET_DEFAULT_SIZES);
	for (i = 0; i < m->nkeys; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, m->keyatts[i] - 1);

		TupleDescInitEntry(agg, i + 1, NULL, a->atttypid, a->atttypmod, 0);
		TupleDescInitEntryCollation(agg, i + 1, a->attcollation);
	}
	for (i = 0; i < m->naggs; i++)
	{
		TupleDescInitEntry(agg, m->nkeys + i + 1, NULL, m->aggs[i].ref->aggtype, -1, 0);
		TupleDescInitEntryCollation(agg, m->nkeys + i + 1, m->aggs[i].ref->aggcollid);
	}
	ev->agg = MakeSingleTupleTableSlot(agg, &TTSOpsVirtual);
	ev->result = MakeSingleTupleTableSlot(result, &TTSOpsVirtual);
	ev->where = m->where ? ExecInitQual(m->where, NULL) : NULL;
	ev->having = m->having ? ExecInitQual(m->having, NULL) : NULL;
	ev->nout = list_length(m->out);
	if (ev->nout != result->natts)
		elog(ERROR, "kyber: a statement's kept columns are not its probe's");
	ev->out = palloc(sizeof(ExprState *) * Max(ev->nout, 1));
	foreach(lc, m->out)
		ev->out[foreach_current_index(lc)] = ExecInitExpr(lfirst(lc), NULL);
	ev->args = palloc0(sizeof(ExprState *) * Max(m->naggs, 1) * MAINTAIN_MAX_ARGS);
	ev->filter = palloc0(sizeof(ExprState *) * Max(m->naggs, 1));
	ev->transfn = palloc0(sizeof(FmgrInfo) * Max(m->naggs, 1));
	ev->invfn = palloc0(sizeof(FmgrInfo) * Max(m->naggs, 1));
	ev->finalfn = palloc0(sizeof(FmgrInfo) * Max(m->naggs, 1));
	ev->cmp = palloc0(sizeof(SortSupportData) * Max(m->naggs, 1));
	for (i = 0; i < m->naggs; i++)
	{
		MaintAgg   *am = &m->aggs[i];
		Expr	   *te;
		Expr	   *ie;
		Expr	   *fe;

		for (x = 0; x < am->nargs; x++)
			ev->args[i * MAINTAIN_MAX_ARGS + x] = ExecInitExpr(am->args[x], NULL);
		ev->filter[i] = am->filter ? ExecInitExpr(am->filter, NULL) : NULL;
		build_aggregate_transfn_expr(am->argtypes, am->nargs, 0, false, am->transtype, am->collid, am->transfn, am->invfn, &te, &ie);
		fmgr_info(am->transfn, &ev->transfn[i]);
		fmgr_info_set_expr((Node *) te, &ev->transfn[i]);
		if (OidIsValid(am->invfn))
		{
			fmgr_info(am->invfn, &ev->invfn[i]);
			fmgr_info_set_expr((Node *) ie, &ev->invfn[i]);
		}
		if (OidIsValid(am->finalfn))
		{
			build_aggregate_finalfn_expr(am->argtypes, am->final_nargs, am->transtype, am->ref->aggtype, am->collid, am->finalfn, &fe);
			fmgr_info(am->finalfn, &ev->finalfn[i]);
			fmgr_info_set_expr((Node *) fe, &ev->finalfn[i]);
		}
		if (am->extremum)
		{
			ev->cmp[i].ssup_cxt = CurrentMemoryContext;
			ev->cmp[i].ssup_collation = am->collid;
			ev->cmp[i].ssup_nulls_first = false;
			PrepareSortSupportFromOrderingOp(am->sortop, &ev->cmp[i]);
		}
	}
	ev->window = makeNode(WindowAggState);
	return ev;
}

void
kyber_maintain_end(KyberMaintEval *ev)
{
	ExecDropSingleTupleTableSlot(ev->row);
	ExecDropSingleTupleTableSlot(ev->old);
	ExecDropSingleTupleTableSlot(ev->agg);
	ExecDropSingleTupleTableSlot(ev->result);
	FreeExprContext(ev->econtext, true);
	MemoryContextDelete(ev->delta_cxt);
}

/*
 * A change's row as the expressions read it, in `slot`: false when a column they read is not in the change. An unchanged value that lives in TOAST is a pointer there, which says only that it did not change, so it is taken from the old row where the change holds that whole.
 */
static bool
load_row(KyberMaintEval *ev, TupleTableSlot *slot, HeapTuple tuple, HeapTuple other)
{
	KyberMaintain *m = ev->m;
	int			natts = ev->desc->natts;
	int			x = -1;

	ExecClearTuple(slot);
	heap_deform_tuple(tuple, ev->desc, slot->tts_values, slot->tts_isnull);
	while ((x = bms_next_member(m->used, x)) >= 0)
	{
		AttrNumber	att = x + FirstLowInvalidHeapAttributeNumber;

		if (att > natts)
			return false;
		if (slot->tts_isnull[att - 1] || TupleDescAttr(ev->desc, att - 1)->attlen != -1 || !VARATT_IS_EXTERNAL(DatumGetPointer(slot->tts_values[att - 1])))
			continue;
		if (other != NULL)
		{
			bool		isnull;
			Datum		d = heap_getattr(other, att, ev->desc, &isnull);

			if (!isnull && !VARATT_IS_EXTERNAL(DatumGetPointer(d)))
			{
				slot->tts_values[att - 1] = d;
				continue;
			}
		}
		return false;
	}
	ExecStoreVirtualTuple(slot);
	return true;
}

/* A row's part in its group: whether the statement's WHERE passes it, and then each aggregate's inputs for it added (or taken away). False when a state cannot give an input back. */
static bool
contribute(KyberMaintEval *ev, KyberGroups *g, MaintGroup *grp, TupleTableSlot *slot, bool add, bool filtered)
{
	KyberMaintain *m = ev->m;
	MemoryContext old;
	bool		ok = true;
	int			i;
	int			x;

	ResetExprContext(ev->econtext);
	ev->econtext->ecxt_scantuple = slot;
	if (filtered && ev->where != NULL && !ExecQual(ev->where, ev->econtext))
		return true;
	old = MemoryContextSwitchTo(ev->econtext->ecxt_per_tuple_memory);
	for (i = 0; ok && i < m->naggs; i++)
	{
		Datum		args[MAINTAIN_MAX_ARGS];
		bool		nulls[MAINTAIN_MAX_ARGS];

		if (ev->filter[i] != NULL)
		{
			bool		isnull;
			Datum		pass = ExecEvalExpr(ev->filter[i], ev->econtext, &isnull);

			if (isnull || !DatumGetBool(pass))
				continue;
		}
		for (x = 0; x < m->aggs[i].nargs; x++)
			args[x] = ExecEvalExpr(ev->args[i * MAINTAIN_MAX_ARGS + x], ev->econtext, &nulls[x]);
		if (add)
			advance(ev, g, i, &grp->vals[i], args, nulls);
		else
			ok = retreat(ev, g, i, &grp->vals[i], args, nulls);
	}
	MemoryContextSwitchTo(old);
	if (ok)
		grp->rows += add ? 1 : -1;
	return ok && grp->rows >= 0;
}

/*
 * Moves a group's states by the changes a batch's snapshot shows, in the order they were committed: true when the states are that group's at the snapshot, false when they are not held or could not be moved, and a fold must make them (kyber_maintain_fold_begin). `keys` says which group each change's rows are of (delta.c, kyber_delta_change_keys): an old row of this group that the change does not hold whole takes away something nothing here says, which is a fold's.
 */
/* The group a turn's changes move, marked as changed by this attempt: the one held under `key`, or one begun from nothing where every group that has a row is held and this is not among them. NULL where a fold must make its states. */
static MaintGroup *
group_to_move(KyberMaintEval *ev, KyberGroups *g, const char *key)
{
	KyberMaintain *m = ev->m;
	MaintGroup *grp = find_group(g, key);

	if (grp == NULL)
	{
		MemoryContext old;
		uint64		hash;
		bool		found;
		int			a;

		/* Not held, and not known to have no row: a fold reads it. */
		if (!g->complete)
			return NULL;
		/* It has no row, every group that has one being held: its states are those before any row, and these changes are all there is to it. Another key of the same hash in its place leaves it to a fold. */
		hash = group_hash(key);
		grp = hash_search(g->table, &hash, HASH_ENTER, &found);
		if (found)
			return NULL;
		old = MemoryContextSwitchTo(g->cxt);
		grp->key = pstrdup(key);
		grp->vals = palloc0(sizeof(MaintVal) * Max(m->naggs, 1));
		MemoryContextSwitchTo(old);
		grp->pending = false;
		grp->stale = false;
		grp->rows = 0;
		for (a = 0; a < m->naggs; a++)
			init_val(ev, g, a, &grp->vals[a]);
	}
	if (grp->stale)
		return NULL;
	mark_pending(g, grp);
	return grp;
}

bool
kyber_maintain_apply(KyberMaintEval *ev, KyberGroups *g, const char *key, List *changes, const KyberChangeKeys *keys)
{
	MaintGroup *grp = group_to_move(ev, g, key);
	uint64		hash;
	int			lo = 0;
	int			hi;
	int			at;

	if (grp == NULL)
		return false;
	index_changes(ev, changes, keys);
	if (ev->any_unknown)
	{
		grp->stale = true;
		return false;
	}
	/* The first change under the group's hash. */
	hash = group_hash(key);
	hi = ev->nindex;
	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (ev->index[mid].hash < hash)
			lo = mid + 1;
		else
			hi = mid;
	}
	for (at = lo; at < ev->nindex && ev->index[at].hash == hash; at++)
	{
		int			i = ev->index[at].at;
		KyberChange *c = list_nth(changes, i);
		bool		ok = true;

		if (keys->old[i] == KYBER_OLD_UNKNOWN)
			ok = false;
		else if (keys->old[i] != KYBER_OLD_NONE && strcmp(keys->oldkey[i], key) == 0)
			ok = keys->old[i] == KYBER_OLD_WHOLE && load_row(ev, ev->old, c->oldt, NULL) && contribute(ev, g, grp, ev->old, false, true);
		if (ok && c->newt != NULL)
		{
			if (keys->newkey[i] == NULL)
				ok = false;
			else if (strcmp(keys->newkey[i], key) == 0)
				ok = load_row(ev, ev->row, c->newt, c->whole_old ? c->oldt : NULL) && contribute(ev, g, grp, ev->row, true, true);
		}
		/* Its states are no longer its own: the fold the caller begins makes them again, and until then nothing reads them. The group stays, so that the others are still every group there is. */
		if (!ok)
		{
			grp->stale = true;
			return false;
		}
	}
	return true;
}

/* Whether the statement joins: its groups are moved by join rows (kyber_maintain_delta_row), and a turn's changes alone say nothing of them. */
bool
kyber_maintain_joins(KyberMaintain *m)
{
	return m != NULL && m->join;
}

/* A turn begins: the join rows of the last one are gone. */
void
kyber_maintain_delta_reset(KyberMaintEval *ev)
{
	MemoryContextReset(ev->delta_cxt);
	ev->deltas = NULL;
	ev->ndeltas = 0;
	ev->deltas_cap = 0;
	ev->deltas_sorted = false;
}

/*
 * A join row a change's row is in, of the group under `key`, as the statement that finds them returns it (delta.c, kyber_image_stmt): after its first `skip` columns, the columns the aggregates take in. `net` is how many more changes of the turn have that row as their new row than as their old one: the join row is added to the group that many times, or taken away.
 */
void
kyber_maintain_delta_row(KyberMaintEval *ev, const char *key, TupleTableSlot *slot, int skip, int64 net)
{
	KyberMaintain *m = ev->m;
	MemoryContext old = MemoryContextSwitchTo(ev->delta_cxt);
	MaintDelta *d;
	int			i;

	if (slot->tts_tupleDescriptor->natts < skip + m->nin)
		elog(ERROR, "kyber: a join row has %d columns, and its group's aggregates take in %d after its first %d", slot->tts_tupleDescriptor->natts, m->nin, skip);
	if (ev->ndeltas == ev->deltas_cap)
	{
		ev->deltas_cap = Max(ev->deltas_cap * 2, 64);
		ev->deltas = ev->deltas ? repalloc(ev->deltas, sizeof(MaintDelta) * ev->deltas_cap) : palloc(sizeof(MaintDelta) * ev->deltas_cap);
	}
	d = &ev->deltas[ev->ndeltas++];
	d->hash = group_hash(key);
	d->key = pstrdup(key);
	d->net = net;
	d->values = palloc(sizeof(Datum) * Max(m->nin, 1));
	d->nulls = palloc(sizeof(bool) * Max(m->nin, 1));
	slot_getallattrs(slot);
	for (i = 0; i < m->nin; i++)
	{
		Form_pg_attribute a = TupleDescAttr(m->indesc, i);

		d->nulls[i] = slot->tts_isnull[skip + i];
		if (d->nulls[i])
			d->values[i] = (Datum) 0;
		else if (a->attlen == -1)
			d->values[i] = PointerGetDatum(PG_DETOAST_DATUM_COPY(slot->tts_values[skip + i]));
		else
			d->values[i] = datumCopy(slot->tts_values[skip + i], a->attbyval, a->attlen);
	}
	ev->deltas_sorted = false;
	MemoryContextSwitchTo(old);
}

static int
delta_cmp(const void *a, const void *b)
{
	const MaintDelta *x = a;
	const MaintDelta *y = b;

	return x->hash < y->hash ? -1 : x->hash > y->hash;
}

/*
 * Moves a group's states by the turn's join rows of it: true when the states are then that group's at the turn's snapshot, false when they are not held or could not be moved, and a fold must make them. The rows added go first and the rows taken away after: what is left is the same either way for a state that has an inverse, and an extremum is then only ever asked to give back a value that is in it, which it answers by a fold where that value is the extremum.
 */
bool
kyber_maintain_apply_join(KyberMaintEval *ev, KyberGroups *g, const char *key)
{
	KyberMaintain *m = ev->m;
	MaintGroup *grp = group_to_move(ev, g, key);
	uint64		hash = group_hash(key);
	int			lo = 0;
	int			hi = ev->ndeltas;
	int			pass;
	int			at;

	if (grp == NULL)
		return false;
	if (!ev->deltas_sorted && ev->ndeltas > 1)
		qsort(ev->deltas, ev->ndeltas, sizeof(MaintDelta), delta_cmp);
	ev->deltas_sorted = true;
	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (ev->deltas[mid].hash < hash)
			lo = mid + 1;
		else
			hi = mid;
	}
	for (pass = 0; pass < 2; pass++)
		for (at = lo; at < ev->ndeltas && ev->deltas[at].hash == hash; at++)
		{
			MaintDelta *d = &ev->deltas[at];
			int64		times = pass == 0 ? d->net : -d->net;

			if (strcmp(d->key, key) != 0)
				continue;
			for (; times > 0; times--)
			{
				ExecClearTuple(ev->row);
				memcpy(ev->row->tts_values, d->values, sizeof(Datum) * m->nin);
				memcpy(ev->row->tts_isnull, d->nulls, sizeof(bool) * m->nin);
				ExecStoreVirtualTuple(ev->row);
				if (!contribute(ev, g, grp, ev->row, pass == 0, false))
				{
					/* Its states are no longer its own: the fold the caller begins makes them again. */
					grp->stale = true;
					return false;
				}
			}
		}
	return true;
}

/* A fold begins: the group's states as they are before any row, in place of whatever was held. */
void
kyber_maintain_fold_begin(KyberMaintEval *ev, KyberGroups *g, const char *key)
{
	KyberMaintain *m = ev->m;
	MaintGroup *grp = find_group(g, key);
	uint64		h = hash_bytes_extended((const unsigned char *) key, strlen(key), 0);
	MemoryContext old;
	bool		found;
	int			i;

	ev->fold_groups = g;
	ev->fold_group = NULL;
	/* The group's own place is kept, its states made again in it: the others are still every other group there is. */
	if (grp != NULL)
	{
		bool		complete = g->complete;

		drop_group(m, g, grp);
		g->complete = complete;
	}
	grp = hash_search(g->table, &h, HASH_ENTER, &found);
	/* Another key of the same hash holds the place, and gives it up: it is folded again when a change next names it. */
	if (found)
	{
		drop_group(m, g, grp);
		grp = hash_search(g->table, &h, HASH_ENTER, &found);
	}
	old = MemoryContextSwitchTo(g->cxt);
	grp->key = pstrdup(key);
	grp->vals = palloc0(sizeof(MaintVal) * Max(m->naggs, 1));
	MemoryContextSwitchTo(old);
	grp->pending = false;
	grp->stale = false;
	mark_pending(g, grp);
	grp->rows = 0;
	for (i = 0; i < m->naggs; i++)
		init_val(ev, g, i, &grp->vals[i]);
	ev->fold_group = grp;
}

/*
 * A fold of every group at once (kyber_groups_whole) reaches a row of the group under `key`: the group, made with its states as they are before any row where this is its first, or NULL where another key of the same hash holds its place, which a fold of one group takes over and a fold of them all cannot, the other's rows being among those still to come.
 */
void *
kyber_maintain_whole_group(KyberMaintEval *ev, KyberGroups *g, const char *key)
{
	KyberMaintain *m = ev->m;
	uint64		h = group_hash(key);
	MaintGroup *grp;
	MemoryContext old;
	bool		found;
	int			i;

	grp = hash_search(g->table, &h, HASH_ENTER, &found);
	if (found)
		return strcmp(grp->key, key) == 0 ? grp : NULL;
	old = MemoryContextSwitchTo(g->cxt);
	grp->key = pstrdup(key);
	grp->vals = palloc0(sizeof(MaintVal) * Max(m->naggs, 1));
	MemoryContextSwitchTo(old);
	grp->pending = true;
	grp->stale = false;
	grp->rows = 0;
	for (i = 0; i < m->naggs; i++)
		init_val(ev, g, i, &grp->vals[i]);
	return grp;
}

/* That row, as the statement that reads every group returns it: the input statement's columns first. */
void
kyber_maintain_whole_row(KyberMaintEval *ev, KyberGroups *g, void *group, TupleTableSlot *slot)
{
	ev->fold_groups = g;
	ev->fold_group = group;
	kyber_maintain_fold_row(ev, slot);
}

/* One row of the group, as the input statement returns it. */
void
kyber_maintain_fold_row(KyberMaintEval *ev, TupleTableSlot *slot)
{
	KyberMaintain *m = ev->m;
	int			i;

	ExecClearTuple(ev->row);
	memset(ev->row->tts_isnull, true, sizeof(bool) * ev->desc->natts);
	slot_getallattrs(slot);
	for (i = 0; i < m->nin; i++)
	{
		ev->row->tts_values[m->inatts[i] - 1] = slot->tts_values[i];
		ev->row->tts_isnull[m->inatts[i] - 1] = slot->tts_isnull[i];
	}
	ExecStoreVirtualTuple(ev->row);
	(void) contribute(ev, ev->fold_groups, ev->fold_group, ev->row, true, false);
}

/*
 * The group's row from its states, as the statement's probe would return it, or NULL for a group that has none: no row of it is left, or its HAVING does not pass. `values` are the key's, in the classification's order. The slot is the batch's, good until the next call.
 */
TupleTableSlot *
kyber_maintain_row(KyberMaintEval *ev, KyberGroups *g, const char *key, Datum *values)
{
	KyberMaintain *m = ev->m;
	MaintGroup *grp = find_group(g, key);
	uint32		nulls = kyber_key_nulls(key);
	MemoryContext old;
	int			i;

	ev->fold_group = NULL;
	if (grp == NULL || grp->stale)
		elog(ERROR, "kyber: a group's states are not held");
	/* A group with no row left is no group: a statement that is one group has its row all the same. Its going leaves every group that has a row held, where they were. */
	if (m->nkeys > 0 && grp->rows == 0)
	{
		bool		complete = g->complete;

		drop_group(m, g, grp);
		g->complete = complete;
		return NULL;
	}
	ResetExprContext(ev->econtext);
	ExecClearTuple(ev->agg);
	for (i = 0; i < m->nkeys; i++)
	{
		ev->agg->tts_values[i] = values[i];
		ev->agg->tts_isnull[i] = (nulls & ((uint32) 1 << i)) != 0;
	}
	old = MemoryContextSwitchTo(ev->econtext->ecxt_per_tuple_memory);
	for (i = 0; i < m->naggs; i++)
		ev->agg->tts_values[m->nkeys + i] = finalize(ev, g, i, &grp->vals[i], &ev->agg->tts_isnull[m->nkeys + i]);
	MemoryContextSwitchTo(old);
	ExecStoreVirtualTuple(ev->agg);
	ev->econtext->ecxt_scantuple = ev->agg;
	if (ev->having != NULL && !ExecQual(ev->having, ev->econtext))
		return NULL;
	ExecClearTuple(ev->result);
	for (i = 0; i < ev->nout; i++)
		ev->result->tts_values[i] = ExecEvalExprSwitchContext(ev->out[i], ev->econtext, &ev->result->tts_isnull[i]);
	ExecStoreVirtualTuple(ev->result);
	return ev->result;
}

/* ---------------------------------------------------------------------------------------------
 * Members: which group each row is in
 *
 * Under a replica identity that is not FULL, an update or a delete says which row but not what the row was, so not which group it left, unless the grouping columns are the identity's. The worker can remember that: each row of the statement's driving table that its scans returned, by a keyed hash of its replica identity, with its group's key. A run leaves them as it reads (kyber_capture_note), a probe adds the rows it read that another table's change can have brought in, and they follow every change the result takes. So they hold every row the result came of as it was read last, and a row they do not hold was in no group; one they hold that has left the result since names a group to read again for nothing. They cost memory by the row, so they are kept up to kyber.delta_members rows.
 */

typedef struct MemberGroup
{
	uint64		hash;
	char	   *key;
	int64		rows;
} MemberGroup;

typedef struct Member
{
	KyberRowHash row;
	MemberGroup *group;
} Member;

struct KyberMembers
{
	MemoryContext cxt;
	HTAB	   *rows;
	HTAB	   *groups;
	MemberGroup *last;			/* the group a row went into last: rows read together are often one group's */
};

KyberMembers *
kyber_members_make(MemoryContext parent)
{
	MemoryContext cxt = AllocSetContextCreate(parent, "kyber members", ALLOCSET_SMALL_SIZES);
	KyberMembers *m = MemoryContextAllocZero(cxt, sizeof(KyberMembers));
	HASHCTL		ctl;

	m->cxt = cxt;
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(KyberRowHash);
	ctl.entrysize = sizeof(Member);
	ctl.hcxt = m->cxt;
	m->rows = hash_create("kyber members", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(uint64);
	ctl.entrysize = sizeof(MemberGroup);
	ctl.hcxt = m->cxt;
	m->groups = hash_create("kyber member groups", 16, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	return m;
}

void
kyber_members_free(KyberMembers *m)
{
	if (m != NULL)
		MemoryContextDelete(m->cxt);
}

/* They live as long as this memory from here on. */
void
kyber_members_move(KyberMembers *m, MemoryContext parent)
{
	MemoryContextSetParent(m->cxt, parent);
}

long
kyber_members_count(KyberMembers *m)
{
	return m ? hash_get_num_entries(m->rows) : 0;
}

static void
take_hashed(KyberMembers *m, const KyberRowHash *h)
{
	Member	   *e = hash_search(m->rows, h, HASH_FIND, NULL);

	if (e == NULL)
		return;
	if (--e->group->rows == 0)
	{
		if (m->last == e->group)
			m->last = NULL;
		pfree(e->group->key);
		(void) hash_search(m->groups, &e->group->hash, HASH_REMOVE, NULL);
	}
	(void) hash_search(m->rows, h, HASH_REMOVE, NULL);
}

static bool
put_hashed(KyberMembers *m, const KyberRowHash *h, const char *group, uint64 gh)
{
	MemberGroup *g = m->last;
	Member	   *e;
	bool		found;

	if (g == NULL || g->hash != gh || strcmp(g->key, group) != 0)
	{
		g = hash_search(m->groups, &gh, HASH_ENTER, &found);
		if (!found)
		{
			g->key = MemoryContextStrdup(m->cxt, group);
			g->rows = 0;
		}
		else if (strcmp(g->key, group) != 0)
			return false;
	}
	/* Held by this row from here on, whatever group it leaves. */
	m->last = g;
	g->rows++;
	e = hash_search(m->rows, h, HASH_ENTER, &found);
	if (found && --e->group->rows == 0)
	{
		pfree(e->group->key);
		(void) hash_search(m->groups, &e->group->hash, HASH_REMOVE, NULL);
	}
	e->group = g;
	return hash_get_num_entries(m->rows) <= kyber_delta_members;
}

/* The row leaves whatever group it was in. */
void
kyber_members_take(KyberMembers *m, const char *row)
{
	KyberRowHash h = kyber_row_hash(row, strlen(row));

	take_hashed(m, &h);
}

/* The row is in this group from here on; false when the members are full, or two groups' keys share a hash. */
bool
kyber_members_put(KyberMembers *m, const char *row, const char *group)
{
	KyberRowHash h = kyber_row_hash(row, strlen(row));

	return put_hashed(m, &h, group, hash_bytes_extended((const unsigned char *) group, strlen(group), 0));
}

/* Every row of `from` is in the group it is in there from here on; false as a put's. */
bool
kyber_members_merge(KyberMembers *m, KyberMembers *from)
{
	HASH_SEQ_STATUS seq;
	Member	   *e;

	hash_seq_init(&seq, from->rows);
	while ((e = hash_seq_search(&seq)) != NULL)
		if (!put_hashed(m, &e->row, e->group->key, e->group->hash))
		{
			hash_seq_term(&seq);
			return false;
		}
	return true;
}

/* The key of the group the row is in, or NULL for a row in none. */
const char *
kyber_members_group(KyberMembers *m, const char *row)
{
	KyberRowHash h = kyber_row_hash(row, strlen(row));
	Member	   *e = hash_search(m->rows, &h, HASH_FIND, NULL);

	return e ? e->group->key : NULL;
}
