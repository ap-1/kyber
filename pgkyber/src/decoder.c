/*
 * The output plugin: every committed change, matched against the read sets the driver registered,
 * inside the server. What leaves is one line per committed transaction that reached at least one
 * subscription:
 *
 *   H <xid> <end of commit lsn> <sub>,<sub>,…
 *
 * and, when a registration is refused, `X <sub> <reason>`.
 *
 * Read sets arrive as non-transactional logical decoding messages (pgkyber.c writes them), which
 * are decoded at their place in the WAL. A transaction is replayed at its commit, so it is
 * matched against every read set written before its commit record and none written after: the
 * driver's protocol (a provisional read set before its snapshot, the captured one after) relies on
 * exactly that.
 *
 * A change reaches a subscription when the table is watched whole; or when its new row, or its old
 * row where the table logs whole old rows, satisfies every term of one of the table's ranges; or
 * when the key of the row it updated or deleted is one the scans returned.
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/htup_details.h"
#include "catalog/pg_type.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "replication/logical.h"
#include "replication/output_plugin.h"
#include "replication/reorderbuffer.h"
#include "replication/slot.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"

#include "pgkyber.h"

#define KEY_SIZE 256

#if PG_VERSION_NUM >= 170000
#define CHANGE_NEW(c) ((c)->data.tp.newtuple)
#define CHANGE_OLD(c) ((c)->data.tp.oldtuple)
#else
#define CHANGE_NEW(c) ((c)->data.tp.newtuple ? &(c)->data.tp.newtuple->tuple : NULL)
#define CHANGE_OLD(c) ((c)->data.tp.oldtuple ? &(c)->data.tp.oldtuple->tuple : NULL)
#endif

typedef struct DTerm
{
	AttrNumber	att;
	Oid			fn;
	Oid			coll;
	Oid			type;
	char		kind;
	char	   *text;
	bool		ready;
	FmgrInfo	finfo;
	Datum		value;
	int			nelems;
	Datum	   *elems;
	bool	   *elemnulls;
} DTerm;

typedef struct DRange
{
	int			nterms;
	DTerm	   *terms;
} DRange;

typedef struct DKey
{
	char		key[KEY_SIZE];
} DKey;

typedef struct DRel
{
	Oid			relid;
	bool		coarse;
	char		mode;
	int			nkeyatts;
	AttrNumber	keyatts[INDEX_MAX_KEYS];
	Oid			keyout[INDEX_MAX_KEYS];
	bool		keyout_ready;
	List	   *ranges;
	HTAB	   *keys;
} DRel;

typedef struct DSub
{
	int64		id;				/* the hash key */
	MemoryContext cxt;
	bool		all;
	List	   *rels;
	TransactionId hit_xid;		/* the transaction it was last reached by */
} DSub;

typedef struct Watcher
{
	DSub	   *sub;
	DRel	   *rel;
} Watcher;

typedef struct ByRel
{
	Oid			relid;			/* the hash key */
	List	   *watchers;
} ByRel;

typedef struct State
{
	MemoryContext cxt;			/* the registry */
	MemoryContext index_cxt;	/* the index by table, rebuilt on every registration */
	MemoryContext change_cxt;	/* reset for every change */
	HTAB	   *subs;
	HTAB	   *byrel;
	List	   *all;
	Oid			role;
	char	   *slot;
	TransactionId xid;
	List	   *hits;			/* the subscriptions the current transaction reached */
	MemoryContext txn_cxt;
	StringInfo	key;
} State;

typedef struct SubEntry
{
	int64		id;
	DSub	   *sub;
} SubEntry;

static void
rebuild_index(State *st)
{
	HASHCTL		ctl;
	HASH_SEQ_STATUS seq;
	SubEntry   *entry;

	MemoryContextReset(st->index_cxt);
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(ByRel);
	ctl.hcxt = st->index_cxt;
	st->byrel = hash_create("pgkyber watchers", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	st->all = NIL;
	hash_seq_init(&seq, st->subs);
	while ((entry = hash_seq_search(&seq)) != NULL)
	{
		DSub	   *sub = entry->sub;
		ListCell   *lc;
		MemoryContext old = MemoryContextSwitchTo(st->index_cxt);

		if (sub->all)
			st->all = lappend(st->all, sub);
		foreach(lc, sub->rels)
		{
			DRel	   *rel = lfirst(lc);
			bool		found;
			ByRel	   *br = hash_search(st->byrel, &rel->relid, HASH_ENTER, &found);
			Watcher    *w = palloc(sizeof(Watcher));

			if (!found)
				br->watchers = NIL;
			w->sub = sub;
			w->rel = rel;
			br->watchers = lappend(br->watchers, w);
		}
		MemoryContextSwitchTo(old);
	}
}

static void
drop_sub(State *st, int64 id)
{
	SubEntry   *e = hash_search(st->subs, &id, HASH_FIND, NULL);

	if (e == NULL)
		return;
	MemoryContextDelete(e->sub->cxt);
	hash_search(st->subs, &id, HASH_REMOVE, NULL);
}

/* Reads `<len>\n<bytes>\n` after a tag's fields; NULL when the text ends first. */
static char *
read_value(const char **p, const char *end, size_t len)
{
	char	   *out;

	if (*p + len > end)
		return NULL;
	out = palloc(len + 1);
	memcpy(out, *p, len);
	out[len] = '\0';
	*p += len;
	if (*p < end && **p == '\n')
		(*p)++;
	return out;
}

static const char *
next_line(const char **p, const char *end, char *buf, size_t size)
{
	const char *nl = memchr(*p, '\n', end - *p);
	size_t		n;

	if (nl == NULL)
		nl = end;
	n = Min((size_t) (nl - *p), size - 1);
	memcpy(buf, *p, n);
	buf[n] = '\0';
	*p = nl < end ? nl + 1 : end;
	return buf;
}

/*
 * A read set, as observer.c writes it, into a subscription's own memory. A malformed one is not
 * an error, which would end the stream for every subscription: the subscription watches every
 * table instead, and the caller says why.
 */
static const char *
parse_readset(DSub *sub, const char *p, const char *end)
{
	DRel	   *rel = NULL;
	DRange	   *range = NULL;
	List	   *terms = NIL;
	char		line[256];

	while (p < end)
	{
		next_line(&p, end, line, sizeof(line));
		if (line[0] == '\0')
			continue;
		if (line[0] != 'T' && range && terms)
		{
			ListCell   *lc;
			int			i = 0;

			range->nterms = list_length(terms);
			range->terms = palloc(sizeof(DTerm) * range->nterms);
			foreach(lc, terms)
				range->terms[i++] = *(DTerm *) lfirst(lc);
			terms = NIL;
		}
		switch (line[0])
		{
			case 'A':
				sub->all = true;
				break;
			case 'R':
				{
					unsigned int relid;
					char		mode;
					int			off = 0;

					if (sscanf(line, "R %u %c%n", &relid, &mode, &off) < 2)
						return "a malformed table line";
					rel = palloc0(sizeof(DRel));
					rel->relid = relid;
					rel->coarse = mode == 'C';
					rel->mode = mode;
					if (mode == 'K')
					{
						char	   *s = line + off;
						HASHCTL		ctl;

						while (*s == ' ')
							s++;
						while (*s && rel->nkeyatts < INDEX_MAX_KEYS)
						{
							rel->keyatts[rel->nkeyatts++] = (AttrNumber) strtol(s, &s, 10);
							if (*s == ',')
								s++;
						}
						ctl.keysize = KEY_SIZE;
						ctl.entrysize = sizeof(DKey);
						ctl.hcxt = sub->cxt;
						rel->keys = hash_create("pgkyber keys", 64, &ctl, HASH_ELEM | HASH_STRINGS | HASH_CONTEXT);
					}
					sub->rels = lappend(sub->rels, rel);
					range = NULL;
					break;
				}
			case 'G':
				if (rel == NULL)
					return "a range before its table";
				range = palloc0(sizeof(DRange));
				rel->ranges = lappend(rel->ranges, range);
				break;
			case 'T':
				{
					DTerm	   *t = palloc0(sizeof(DTerm));
					int			att;
					unsigned int fn,
								coll,
								type;
					size_t		len;

					if (range == NULL || sscanf(line, "T %d %u %u %u %c %zu", &att, &fn, &coll, &type, &t->kind, &len) < 6)
						return "a malformed term";
					t->att = att;
					t->fn = fn;
					t->coll = coll;
					t->type = type;
					t->text = read_value(&p, end, len);
					if (t->text == NULL)
						return "a term's value runs past the end";
					terms = lappend(terms, t);
					break;
				}
			case 'I':
				{
					size_t		len;
					char	   *key;

					if (rel == NULL || sscanf(line, "I %zu", &len) < 1)
						return "a malformed key";
					key = read_value(&p, end, len);
					if (key == NULL)
						return "a key runs past the end";
					if (rel->keys && len < KEY_SIZE)
						hash_search(rel->keys, key, HASH_ENTER, NULL);
					else
						rel->coarse = true;
					break;
				}
			default:
				return "an unknown line";
		}
	}
	if (range && terms)
	{
		ListCell   *lc;
		int			i = 0;

		range->nterms = list_length(terms);
		range->terms = palloc(sizeof(DTerm) * range->nterms);
		foreach(lc, terms)
			range->terms[i++] = *(DTerm *) lfirst(lc);
	}
	return NULL;
}

/* The message's header: `<slot>\n<role>\n<op>\n<sub>\n`, then the read set. */
static void
apply_message(LogicalDecodingContext *ctx, State *st, const char *message, Size size)
{
	const char *p = message;
	const char *end = message + size;
	char		slot[NAMEDATALEN + 1];
	char		role[32];
	char		op[16];
	char		subtext[32];
	int64		id;

	next_line(&p, end, slot, sizeof(slot));
	if (strcmp(slot, st->slot) != 0)
		return;
	next_line(&p, end, role, sizeof(role));
	next_line(&p, end, op, sizeof(op));
	next_line(&p, end, subtext, sizeof(subtext));
	id = strtoll(subtext, NULL, 10);

	if ((Oid) strtoul(role, NULL, 10) != st->role)
	{
		/* Only the slot's own role registers read sets on it. */
		OutputPluginPrepareWrite(ctx, true);
		appendStringInfo(ctx->out, "X %lld a read set was written by another role than this stream's", (long long) id);
		OutputPluginWrite(ctx, true);
		return;
	}

	drop_sub(st, id);
	if (strcmp(op, "set") == 0)
	{
		MemoryContext cxt = AllocSetContextCreate(st->cxt, "pgkyber subscription", ALLOCSET_SMALL_SIZES);
		MemoryContext old = MemoryContextSwitchTo(cxt);
		DSub	   *sub = palloc0(sizeof(DSub));
		SubEntry   *e;
		const char *bad;

		sub->id = id;
		sub->cxt = cxt;
		sub->hit_xid = InvalidTransactionId;
		bad = parse_readset(sub, p, end);
		if (bad)
		{
			sub->all = true;
			OutputPluginPrepareWrite(ctx, true);
			appendStringInfo(ctx->out, "X %lld the read set is malformed: %s", (long long) id, bad);
			OutputPluginWrite(ctx, true);
		}
		MemoryContextSwitchTo(old);
		e = hash_search(st->subs, &id, HASH_ENTER, NULL);
		e->sub = sub;
	}
	rebuild_index(st);
}

static bool
term_true(DTerm *t, Datum *values, bool *nulls, TupleDesc desc, MemoryContext cxt)
{
	Datum		v;

	if (t->att < 1 || t->att > desc->natts)
		return true;
	if (t->kind == 'n')
		return nulls[t->att - 1];
	if (t->kind == 'm')
		return !nulls[t->att - 1];
	if (nulls[t->att - 1])
		return false;
	v = values[t->att - 1];
	/* An unchanged TOASTed value is not in the change: it could be anything. */
	if (TupleDescAttr(desc, t->att - 1)->attlen == -1 && VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(v)))
		return true;
	if (!t->ready)
	{
		/* Looked up at first use, inside a replayed transaction, where the catalog can be read. */
		MemoryContext old = MemoryContextSwitchTo(cxt);
		Oid			input,
					ioparam;

		fmgr_info_cxt(t->fn, &t->finfo, cxt);
		getTypeInputInfo(t->type, &input, &ioparam);
		t->value = OidInputFunctionCall(input, t->text, ioparam, -1);
		if (t->kind == 'a')
		{
			Oid			elem = get_element_type(t->type);
			int16		len;
			bool		byval;
			char		align;

			get_typlenbyvalalign(elem, &len, &byval, &align);
			deconstruct_array(DatumGetArrayTypeP(t->value), elem, len, byval, align, &t->elems, &t->elemnulls, &t->nelems);
		}
		t->ready = true;
		MemoryContextSwitchTo(old);
	}
	if (t->kind == 'a')
	{
		int			i;

		for (i = 0; i < t->nelems; i++)
			if (!t->elemnulls[i] && DatumGetBool(FunctionCall2Coll(&t->finfo, t->coll, v, t->elems[i])))
				return true;
		return false;
	}
	return DatumGetBool(FunctionCall2Coll(&t->finfo, t->coll, v, t->value));
}

static bool
in_some_range(DRel *rel, Datum *values, bool *nulls, TupleDesc desc, MemoryContext cxt)
{
	ListCell   *lc;

	foreach(lc, rel->ranges)
	{
		DRange	   *range = lfirst(lc);
		int			i;
		bool		all = true;

		for (i = 0; i < range->nterms && all; i++)
			all = term_true(&range->terms[i], values, nulls, desc, cxt);
		if (all)
			return true;
	}
	return false;
}

static bool
key_known(State *st, DRel *rel, Datum *values, bool *nulls, TupleDesc desc, MemoryContext cxt)
{
	int			i;

	if (!rel->keyout_ready)
	{
		for (i = 0; i < rel->nkeyatts; i++)
		{
			bool		varlena;

			if (rel->keyatts[i] < 1 || rel->keyatts[i] > desc->natts)
				return true;
			getTypeOutputInfo(TupleDescAttr(desc, rel->keyatts[i] - 1)->atttypid, &rel->keyout[i], &varlena);
		}
		rel->keyout_ready = true;
	}
	resetStringInfo(st->key);
	for (i = 0; i < rel->nkeyatts; i++)
	{
		AttrNumber	att = rel->keyatts[i];
		Datum		v;

		if (att < 1 || att > desc->natts || nulls[att - 1])
			return true;
		v = values[att - 1];
		if (TupleDescAttr(desc, att - 1)->attlen == -1 && VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(v)))
			return true;
		kyber_append_key_part(st->key, OidOutputFunctionCall(rel->keyout[i], v));
	}
	if (st->key->len >= KEY_SIZE)
		return true;
	return hash_search(rel->keys, st->key->data, HASH_FIND, NULL) != NULL;
}

static bool
reaches(State *st, DRel *rel, Relation relation, ReorderBufferChange *change)
{
	TupleDesc	desc = RelationGetDescr(relation);
	HeapTuple	newt = CHANGE_NEW(change);
	HeapTuple	oldt = CHANGE_OLD(change);
	Datum	   *values = palloc(sizeof(Datum) * desc->natts);
	bool	   *nulls = palloc(sizeof(bool) * desc->natts);
	MemoryContext cxt = GetMemoryChunkContext(rel);

	if (rel->coarse)
		return true;
	if (newt == NULL && oldt == NULL)
		return true;
	if (newt)
	{
		heap_deform_tuple(newt, desc, values, nulls);
		if (in_some_range(rel, values, nulls, desc, cxt))
			return true;
	}
	if (oldt && rel->mode == 'F')
	{
		heap_deform_tuple(oldt, desc, values, nulls);
		if (in_some_range(rel, values, nulls, desc, cxt))
			return true;
	}
	if (rel->mode == 'K')
	{
		heap_deform_tuple(oldt ? oldt : newt, desc, values, nulls);
		if (key_known(st, rel, values, nulls, desc, cxt))
			return true;
	}
	return false;
}

static void
hit(State *st, DSub *sub)
{
	if (sub->hit_xid == st->xid)
		return;
	sub->hit_xid = st->xid;
	{
		MemoryContext old = MemoryContextSwitchTo(st->txn_cxt);

		st->hits = lappend(st->hits, sub);
		MemoryContextSwitchTo(old);
	}
}

static void
kyber_startup(LogicalDecodingContext *ctx, OutputPluginOptions *opt, bool is_init)
{
	State	   *st = palloc0(sizeof(State));
	HASHCTL		ctl;

	st->cxt = AllocSetContextCreate(ctx->context, "pgkyber registry", ALLOCSET_DEFAULT_SIZES);
	st->index_cxt = AllocSetContextCreate(ctx->context, "pgkyber index", ALLOCSET_DEFAULT_SIZES);
	st->change_cxt = AllocSetContextCreate(ctx->context, "pgkyber change", ALLOCSET_DEFAULT_SIZES);
	st->txn_cxt = AllocSetContextCreate(ctx->context, "pgkyber transaction", ALLOCSET_SMALL_SIZES);
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(SubEntry);
	ctl.hcxt = st->cxt;
	st->subs = hash_create("pgkyber subscriptions", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	st->role = GetUserId();
	st->slot = pstrdup(NameStr(MyReplicationSlot->data.name));
	st->key = makeStringInfo();
	rebuild_index(st);
	ctx->output_plugin_private = st;
	opt->output_type = OUTPUT_PLUGIN_TEXTUAL_OUTPUT;
	opt->receive_rewrites = false;
}

static void
kyber_shutdown(LogicalDecodingContext *ctx)
{
}

static void
kyber_begin(LogicalDecodingContext *ctx, ReorderBufferTXN *txn)
{
	State	   *st = ctx->output_plugin_private;

	MemoryContextReset(st->txn_cxt);
	st->hits = NIL;
	st->xid = txn->xid;
}

static void
kyber_change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, Relation relation, ReorderBufferChange *change)
{
	State	   *st = ctx->output_plugin_private;
	Oid			relid = RelationGetRelid(relation);
	ByRel	   *br;
	ListCell   *lc;
	MemoryContext old;

	foreach(lc, st->all)
		hit(st, lfirst(lc));
	br = hash_search(st->byrel, &relid, HASH_FIND, NULL);
	if (br == NULL)
		return;
	old = MemoryContextSwitchTo(st->change_cxt);
	foreach(lc, br->watchers)
	{
		Watcher    *w = lfirst(lc);

		if (w->sub->hit_xid == st->xid)
			continue;
		if (reaches(st, w->rel, relation, change))
			hit(st, w->sub);
	}
	MemoryContextSwitchTo(old);
	MemoryContextReset(st->change_cxt);
}

static void
kyber_truncate(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, int nrelations, Relation relations[], ReorderBufferChange *change)
{
	State	   *st = ctx->output_plugin_private;
	int			i;
	ListCell   *lc;

	foreach(lc, st->all)
		hit(st, lfirst(lc));
	for (i = 0; i < nrelations; i++)
	{
		Oid			relid = RelationGetRelid(relations[i]);
		ByRel	   *br = hash_search(st->byrel, &relid, HASH_FIND, NULL);

		if (br == NULL)
			continue;
		foreach(lc, br->watchers)
			hit(st, ((Watcher *) lfirst(lc))->sub);
	}
}

static int
compare_subs(const ListCell *a, const ListCell *b)
{
	int64		x = ((DSub *) lfirst(a))->id;
	int64		y = ((DSub *) lfirst(b))->id;

	return x < y ? -1 : x > y;
}

static void
kyber_commit(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, XLogRecPtr commit_lsn)
{
	State	   *st = ctx->output_plugin_private;
	ListCell   *lc;
	bool		first = true;

	if (st->hits == NIL)
		return;
	list_sort(st->hits, compare_subs);
	OutputPluginPrepareWrite(ctx, true);
	appendStringInfo(ctx->out, "H %u %X/%X ", txn->xid, LSN_FORMAT_ARGS(txn->end_lsn));
	foreach(lc, st->hits)
	{
		appendStringInfo(ctx->out, first ? INT64_FORMAT : "," INT64_FORMAT, ((DSub *) lfirst(lc))->id);
		first = false;
	}
	OutputPluginWrite(ctx, true);
	st->hits = NIL;
	MemoryContextReset(st->txn_cxt);
}

static void
kyber_message(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, XLogRecPtr lsn, bool transactional,
			  const char *prefix, Size size, const char *message)
{
	State	   *st = ctx->output_plugin_private;

	if (transactional || strcmp(prefix, KYBER_MESSAGE_PREFIX) != 0)
		return;
	apply_message(ctx, st, message, size);
}

void		_PG_output_plugin_init(OutputPluginCallbacks *cb);

void
_PG_output_plugin_init(OutputPluginCallbacks *cb)
{
	cb->startup_cb = kyber_startup;
	cb->begin_cb = kyber_begin;
	cb->change_cb = kyber_change;
	cb->truncate_cb = kyber_truncate;
	cb->commit_cb = kyber_commit;
	cb->message_cb = kyber_message;
	cb->shutdown_cb = kyber_shutdown;
}
