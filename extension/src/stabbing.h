/*
 * A priority search tree per (relation, column, type). Each node takes the
 * interval with the highest end out of its subtree. A separate cut partitions
 * the rest by start. On a point lookup at most one path straddles the point;
 * left of that path every node we descend through reports an interval, and
 * right of it we never descend. Thus O(log n + matches), even for windows.
 *
 * A cut survives the watcher that supplied it. Keep its own copy and use
 * the interval's address only as an integer tie breaker for equal starts.
 *
 * Nothing is freed before what replaces it is allocated, and the one node an
 * insertion adds is allocated before the insertion moves anything: an error,
 * which a probe catches in kyber_decoder_extend and carries on from, leaves a
 * tree that holds every span it held, balanced or not.
 */
typedef struct EndPoint
{
	unsigned char *bytes;
	int			len;
	int			side;			/* before (-1), at (0), after (+1); absent bytes mean infinity of that sign */
} EndPoint;

typedef struct Span
{
	AttrNumber	att;
	Oid			type;
	EndPoint	lo;
	EndPoint	hi;
	Watcher    *watcher;
	struct SpanGroup *group;
	struct Span *next;
} Span;

typedef struct Branch
{
	Span	   *top;
	EndPoint	cut;
	uintptr_t	tie;
	struct Branch *child[2];
	int			count;
} Branch;

typedef struct SpanGroup
{
	AttrNumber	att;
	Oid			type;
	Branch	   *root;
} SpanGroup;

static int
end_cmp(EndPoint a, EndPoint b)
{
	int			c;

	if (!a.bytes || !b.bytes)
		return (a.bytes ? 0 : a.side) - (b.bytes ? 0 : b.side);
	c = memcmp(a.bytes, b.bytes, Min(a.len, b.len));
	if (c)
		return c;
	return a.len == b.len ? a.side - b.side : a.len - b.len;
}

static int
start_cmp(Span *s, EndPoint cut, uintptr_t tie)
{
	int			c = end_cmp(s->lo, cut);

	if (c)
		return c;
	return ((uintptr_t) s > tie) - ((uintptr_t) s < tie);
}

static int
by_start(const void *a, const void *b)
{
	Span	   *s = *(Span *const *) b;

	return start_cmp(*(Span *const *) a, s->lo, (uintptr_t) s);
}

static int
flatten(Branch *b, Span **items)
{
	int			n;

	if (!b)
		return 0;
	items[0] = b->top;
	n = 1 + flatten(b->child[0], items + 1);
	n += flatten(b->child[1], items + n);
	return n;
}

static void
free_branch(Branch *b)
{
	if (!b)
		return;
	free_branch(b->child[0]);
	free_branch(b->child[1]);
	if (b->cut.bytes)
		pfree(b->cut.bytes);
	pfree(b);
}

/* The caller has sorted by start. Removing the highest end preserves that order. */
static Branch *
build_branch(Span **items, int n)
{
	Branch	   *b;
	int			i;
	int			best = 0;
	int			left = n / 2;

	if (!n)
		return NULL;
	b = palloc0(sizeof(Branch));
	b->count = n;
	for (i = 1; i < n; i++)
		if (end_cmp(items[i]->hi, items[best]->hi) > 0)
			best = i;
	b->top = items[best];
	/* A leaf's first child may fall on either side of this cut. */
	if (n > 1)
		memmove(items + best, items + best + 1, (n - best - 1) * sizeof(Span *));
	b->cut = items[left ? left - 1 : 0]->lo;
	b->tie = (uintptr_t) items[left ? left - 1 : 0];
	if (b->cut.bytes)
	{
		unsigned char *copy = palloc(b->cut.len + 1);

		memcpy(copy, b->cut.bytes, b->cut.len);
		b->cut.bytes = copy;
	}
	b->child[0] = build_branch(items, left);
	b->child[1] = build_branch(items + left, n - 1 - left);
	return b;
}

/* Rebuild only after a quarter of the subtree has moved to one side. */
static Branch *
balance_branch(Branch *b)
{
	int			l = b->child[0] ? b->child[0]->count : 0;
	int			r = b->child[1] ? b->child[1]->count : 0;

	b->count = 1 + l + r;
	if (Max(l, r) > b->count - (b->count + 3) / 4)
	{
		Span	  **items = palloc(sizeof(Span *) * b->count);
		int			n = flatten(b, items);
		Branch	   *rebuilt;

		qsort(items, n, sizeof(Span *), by_start);
		rebuilt = build_branch(items, n);
		pfree(items);
		free_branch(b);
		b = rebuilt;
	}
	return b;
}

/*
 * The node an insertion adds, allocated before it moves anything. A leaf's cut
 * can be any value, since nothing is below it yet: the new span's start.
 */
static Branch *
new_leaf(Span *s)
{
	Branch	   *leaf = palloc0(sizeof(Branch));

	if (s->lo.bytes)
	{
		leaf->cut.bytes = palloc(s->lo.len + 1);
		memcpy(leaf->cut.bytes, s->lo.bytes, s->lo.len);
	}
	leaf->cut.len = s->lo.len;
	leaf->cut.side = s->lo.side;
	leaf->tie = (uintptr_t) s;
	leaf->count = 1;
	return leaf;
}

static Branch *
insert_span(Branch *b, Span *s, Branch *leaf)
{
	int			side;

	if (!b)
	{
		leaf->top = s;
		return leaf;
	}
	if (end_cmp(s->hi, b->top->hi) > 0)
	{
		Span	   *down = b->top;

		b->top = s;
		s = down;
	}
	side = start_cmp(s, b->cut, b->tie) > 0;
	b->child[side] = insert_span(b->child[side], s, leaf);
	return balance_branch(b);
}

static Branch *
remove_span(Branch *b, Span *s)
{
	int			side;

	if (b->top == s)
	{
		Branch	   *l = b->child[0];
		Branch	   *r = b->child[1];

		if (!l && !r)
		{
			if (b->cut.bytes)
				pfree(b->cut.bytes);
			pfree(b);
			return NULL;
		}
		side = !l || (r && end_cmp(r->top->hi, l->top->hi) > 0);
		b->top = s = b->child[side]->top;
	}
	else
		side = start_cmp(s, b->cut, b->tie) > 0;
	b->child[side] = remove_span(b->child[side], s);
	return balance_branch(b);
}

/* Network bytes sort as the built-in btree does after biasing signed values.
 * Postgres's date and timestamp infinities are the extreme signed values. */
static void
bias_sign(Oid type, unsigned char *bytes)
{
	if (type == INT2OID || type == INT4OID || type == INT8OID ||
		type == DATEOID || type == TIMESTAMPOID || type == TIMESTAMPTZOID)
		bytes[0] ^= 0x80;
}

/* Only these same-type functions, never a cross-type or session-dependent comparison. */
static int
bound_kind(DTerm *t)
{
	static const struct
	{
		Oid			type, lt, le, gt, ge;
	} ops[] = {
		{INT2OID, F_INT2LT, F_INT2LE, F_INT2GT, F_INT2GE},
		{INT4OID, F_INT4LT, F_INT4LE, F_INT4GT, F_INT4GE},
		{INT8OID, F_INT8LT, F_INT8LE, F_INT8GT, F_INT8GE},
		{OIDOID, F_OIDLT, F_OIDLE, F_OIDGT, F_OIDGE},
		{DATEOID, F_DATE_LT, F_DATE_LE, F_DATE_GT, F_DATE_GE},
		{TIMESTAMPOID, F_TIMESTAMP_LT, F_TIMESTAMP_LE, F_TIMESTAMP_GT, F_TIMESTAMP_GE},
		{TIMESTAMPTZOID, F_TIMESTAMPTZ_LT, F_TIMESTAMPTZ_LE, F_TIMESTAMPTZ_GT, F_TIMESTAMPTZ_GE},
		{UUIDOID, F_UUID_LT, F_UUID_LE, F_UUID_GT, F_UUID_GE},
		{BYTEAOID, F_BYTEALT, F_BYTEALE, F_BYTEAGT, F_BYTEAGE},
		{TEXTOID, F_TEXT_LT, F_TEXT_LE, F_TEXT_GT, F_TEXT_GE}
	};
	Oid			type = t->coltype == VARCHAROID ? TEXTOID : t->coltype;
	int			i;

	if (t->kind != 'v' || type != t->type ||
		(type == TEXTOID && t->coll != C_COLLATION_OID))
		return 0;
	for (i = 0; i < lengthof(ops); i++)
		if (ops[i].type == type)
		{
			if (t->fn == ops[i].lt)
				return -1;
			if (t->fn == ops[i].le)
				return -2;
			if (t->fn == ops[i].gt)
				return 1;
			if (t->fn == ops[i].ge)
				return 2;
		}
	return 0;
}

/* Prefer a two-sided window to a single bound. Intersect repeated bounds.
 * Other columns remain part of the candidate's full check. `by_index` takes
 * the column from the index's terms alone: a page read in its key's order is
 * an interval over that key, which holds every key it read (key_covered),
 * where a window of its filter's on another column would hold none. */
static Span *
choose_span(DRange *range, Watcher *w, bool by_index)
{
	int			i;
	int			maxatt = 0;
	AttrNumber	att = 0;
	Oid			type = InvalidOid;
	unsigned char *sides;
	Span	   *s;

	for (i = 0; i < range->nterms; i++)
		maxatt = Max(maxatt, range->terms[i].att);
	sides = palloc0(maxatt + 1);
	for (i = 0; i < range->nterms; i++)
	{
		DTerm	   *t = &range->terms[i];
		int			k = bound_kind(t);

		if (!k || t->att < 1 || (by_index && t->filter) || strlen(t->hex) > 16384 ||
			!get_func_leakproof(t->fn) || func_volatile(t->fn) != PROVOLATILE_IMMUTABLE)
			continue;
		sides[t->att] |= k > 0 ? 1 : 2;
		att = t->att;
		type = t->coltype;
		if (sides[att] == 3)
			break;
	}
	pfree(sides);
	if (!att)
		return NULL;
	s = MemoryContextAllocZero(w->sub->cxt, sizeof(Span));
	s->watcher = w;
	s->att = att;
	s->type = type;
	s->lo.side = -1;
	s->hi.side = 1;
	for (i = 0; i < range->nterms; i++)
	{
		DTerm	   *t = &range->terms[i];
		int			k = bound_kind(t);
		EndPoint	e;
		EndPoint   *end = k > 0 ? &s->lo : &s->hi;
		int			size = binary_size(type);

		if (!k || t->att != att || t->coltype != type ||
			!get_func_leakproof(t->fn) || func_volatile(t->fn) != PROVOLATILE_IMMUTABLE)
			continue;
		e.len = strlen(t->hex) / 2;
		/* Bound the cost of copying cuts, even for very large qual literals. */
		if ((size && e.len != size) || e.len > 8192)
			continue;
		e.bytes = MemoryContextAlloc(w->sub->cxt, e.len + 1);
		hex_decode(t->hex, e.len * 2, (char *) e.bytes);
		bias_sign(type, e.bytes);
		e.side = abs(k) == 1 ? k : 0;
		if (k > 0 ? end_cmp(e, *end) > 0 : end_cmp(e, *end) < 0)
		{
			if (end->bytes)
				pfree(end->bytes);
			*end = e;
		}
		else
			pfree(e.bytes);
	}
	return s->lo.bytes || s->hi.bytes ? s : NULL;
}

static void
link_span(State *st, Watcher *w, Span *s)
{
	MemoryContext old = MemoryContextSwitchTo(st->cxt);
	ListCell   *lc;
	Branch	   *leaf;

	foreach(lc, w->br->spans)
	{
		SpanGroup  *g = lfirst(lc);

		if (s->att == g->att && s->type == g->type)
		{
			s->group = g;
			break;
		}
	}
	if (!s->group)
	{
		SpanGroup  *g = palloc0(sizeof(SpanGroup));

		g->att = s->att;
		g->type = s->type;
		w->br->spans = lappend(w->br->spans, g);
		s->group = g;
	}
	leaf = new_leaf(s);
	/* In the watcher's list first: unlink_spans finds it in the tree once the insertion has begun. */
	s->next = w->spans;
	w->spans = s;
	s->group->root = insert_span(s->group->root, s, leaf);
	MemoryContextSwitchTo(old);
}

static void
unlink_spans(State *st, Watcher *w)
{
	MemoryContext old = MemoryContextSwitchTo(st->cxt);
	Span	   *s;

	for (s = w->spans; s; s = s->next)
	{
		SpanGroup  *g = s->group;

		g->root = remove_span(g->root, s);
		if (!g->root)
		{
			w->br->spans = list_delete_ptr(w->br->spans, g);
			pfree(g);
		}
	}
	MemoryContextSwitchTo(old);
}
