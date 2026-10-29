/*
 * The output plugin: every committed change, matched against the read sets the driver registered,
 * inside the server. What leaves is one line per committed transaction that reached at least one
 * subscription:
 *
 *   H <xid> <end of commit lsn> <sub>,<sub>,…
 *
 * and, when a registration is malformed, `X <sub> <reason>`.
 *
 * Read sets arrive as non-transactional logical decoding messages (pgkyber.c writes them), decoded
 * at their place in the WAL. A transaction is replayed at its commit, so it is matched against
 * every read set written before its commit record. A commit can be in the WAL before a read set
 * and still not be visible to the snapshot the query ran in (its backend leaves the proc array
 * after its commit record), so the plugin keeps the tables each recent commit wrote: a read set
 * carries its snapshot, and every recent commit that snapshot does not show and that wrote a table
 * the query depends on is reported for it at once.
 *
 * A change reaches a subscription when the table is watched whole; or when its new row, or its old
 * row where the table logs whole old rows, satisfies every term of one of the table's ranges; or
 * when the key of the row it updated or deleted is one the scans returned. DDL on a relation a
 * query depends on (a partition attached, a column retyped, a view replaced) reaches it through
 * the relation's cache invalidation, which decoding runs as it replays the DDL's transaction.
 *
 * Nothing registered can make the plugin fail, which would end the stream for every subscription:
 * a malformed read set watches everything, a value of a type the column no longer has is a match.
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/transam.h"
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
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "pgkyber.h"

#if PG_VERSION_NUM >= 170000
#define CHANGE_NEW(c) ((c)->data.tp.newtuple)
#define CHANGE_OLD(c) ((c)->data.tp.oldtuple)
#else
#define CHANGE_NEW(c) ((c)->data.tp.newtuple ? &(c)->data.tp.newtuple->tuple : NULL)
#define CHANGE_OLD(c) ((c)->data.tp.oldtuple ? &(c)->data.tp.oldtuple->tuple : NULL)
#endif

/* Recent commits kept, and the tables kept for each before it counts as writing every table. */
#define RECENT 16384
#define RECENT_RELS 6
/* Invalidated relations held before they count as all of them. */
#define MAX_INVALIDATED 1024

typedef struct DTerm
{
	AttrNumber	att;
	Oid			coltype;
	Oid			fn;
	Oid			coll;
	Oid			type;
	char		kind;
	char	   *hex;
	bool		ready;
	bool		unusable;		/* a type the plugin cannot read: the term is a match */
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
	char		key[KYBER_KEY_SIZE];
} DKey;

typedef struct DRel
{
	Oid			relid;
	bool		coarse;
	char		mode;
	int			nkeyatts;
	AttrNumber	keyatts[INDEX_MAX_KEYS];
	Oid			keytypes[INDEX_MAX_KEYS];
	Oid			keysend[INDEX_MAX_KEYS];
	bool		keysend_ready;
	List	   *ranges;
	HTAB	   *keys;
} DRel;

typedef struct DSub
{
	int64		id;
	MemoryContext cxt;
	bool		all;
	List	   *rels;			/* DRel: the tables it read */
	List	   *depends;		/* Oid: every relation its plans depended on */
	TransactionId hit_xid;		/* the transaction it was last reached by */
} DSub;

typedef struct SubEntry
{
	int64		id;
	DSub	   *sub;
} SubEntry;

typedef struct Watcher
{
	DSub	   *sub;
	DRel	   *rel;			/* NULL for a relation the sub only depends on */
} Watcher;

typedef struct ByRel
{
	Oid			relid;
	List	   *watchers;
} ByRel;

/* A committed transaction, and the tables it wrote (nrels -1: more than RECENT_RELS). */
typedef struct Recent
{
	TransactionId xid;
	XLogRecPtr	lsn;
	int			nrels;
	Oid			rels[RECENT_RELS];
} Recent;

typedef struct State
{
	MemoryContext cxt;			/* the registry */
	MemoryContext index_cxt;	/* the index by relation, rebuilt on every registration */
	MemoryContext change_cxt;	/* reset for every change */
	MemoryContext txn_cxt;		/* reset for every transaction */
	HTAB	   *subs;
	HTAB	   *byrel;
	List	   *all;
	Oid			role;
	char	   *slot;
	TransactionId xid;
	List	   *hits;			/* the subscriptions the current transaction reached */
	StringInfo	key;
	/* the transaction being replayed: the tables it wrote */
	int			nrels;
	Oid			rels[RECENT_RELS];
	/* recent commits, a ring */
	Recent	   *recent;
	int			recent_next;
	int			recent_count;
	/* relations whose cache was invalidated since the last commit */
	List	   *invalidated;
	bool		invalidated_all;
} State;

/* The plugin's state in this process, for the relcache callback, which takes no argument of it. */
static State *current = NULL;
static bool callback_registered = false;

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
		foreach(lc, sub->depends)
		{
			Oid			relid = lfirst_oid(lc);
			bool		found;
			ByRel	   *br = hash_search(st->byrel, &relid, HASH_ENTER, &found);
			Watcher    *w = palloc(sizeof(Watcher));

			if (!found)
				br->watchers = NIL;
			w->sub = sub;
			w->rel = NULL;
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

static bool
is_hex(const char *s)
{
	size_t		n = strlen(s);

	if (n % 2)
		return false;
	for (; *s; s++)
		if (!isxdigit((unsigned char) *s))
			return false;
	return true;
}

/* The snapshot a read set was captured in. */
typedef struct Snap
{
	bool		present;
	TransactionId xmin;
	TransactionId xmax;
	List	   *xip;
} Snap;

static bool
snap_shows(Snap *s, TransactionId xid)
{
	ListCell   *lc;

	if (TransactionIdPrecedes(xid, s->xmin))
		return true;
	if (!TransactionIdPrecedes(xid, s->xmax))
		return false;
	foreach(lc, s->xip)
		if ((TransactionId) lfirst_oid(lc) == xid)
			return false;
	return true;
}

static void
flush_terms(DRange *range, List **terms)
{
	ListCell   *lc;
	int			i = 0;

	if (range == NULL || *terms == NIL)
		return;
	range->nterms = list_length(*terms);
	range->terms = palloc(sizeof(DTerm) * range->nterms);
	foreach(lc, *terms)
		range->terms[i++] = *(DTerm *) lfirst(lc);
	*terms = NIL;
}

/*
 * A read set, as observer.c writes it, into a subscription's own memory. A malformed one is not
 * an error: the caller watches every table instead, and says why.
 */
static const char *
parse_readset(DSub *sub, Snap *snap, const char *p, const char *end)
{
	DRel	   *rel = NULL;
	DRange	   *range = NULL;
	List	   *terms = NIL;
	char		line[1024];

	while (p < end)
	{
		next_line(&p, end, line, sizeof(line));
		if (line[0] == '\0')
			continue;
		if (line[0] != 'T')
			flush_terms(range, &terms);
		switch (line[0])
		{
			case 'A':
				sub->all = true;
				break;
			case 'S':
				{
					unsigned int xmin,
								xmax;
					int			off = 0;
					char	   *s;

					if (sscanf(line, "S %u %u%n", &xmin, &xmax, &off) < 2)
						return "a malformed snapshot";
					snap->present = true;
					snap->xmin = xmin;
					snap->xmax = xmax;
					for (s = line + off; *s;)
					{
						while (*s == ' ' || *s == ',')
							s++;
						if (!*s)
							break;
						snap->xip = lappend_oid(snap->xip, (Oid) strtoul(s, &s, 10));
					}
					break;
				}
			case 'D':
				{
					unsigned int relid;

					if (sscanf(line, "D %u", &relid) < 1)
						return "a malformed dependency";
					sub->depends = lappend_oid(sub->depends, relid);
					break;
				}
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
							rel->keyatts[rel->nkeyatts] = (AttrNumber) strtol(s, &s, 10);
							if (*s != ':')
								return "a malformed key column";
							rel->keytypes[rel->nkeyatts++] = (Oid) strtoul(s + 1, &s, 10);
							if (*s == ',')
								s++;
						}
						ctl.keysize = KYBER_KEY_SIZE;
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
					unsigned int coltype,
								fn,
								coll,
								type;
					size_t		len;

					if (range == NULL || sscanf(line, "T %d %u %u %u %u %c %zu", &att, &coltype, &fn, &coll, &type, &t->kind, &len) < 7)
						return "a malformed term";
					t->att = att;
					t->coltype = coltype;
					t->fn = fn;
					t->coll = coll;
					t->type = type;
					t->hex = read_value(&p, end, len);
					if (t->hex == NULL)
						return "a term's value runs past the end";
					if ((t->kind == 'v' || t->kind == 'a') && !is_hex(t->hex))
						return "a term's value is not hex";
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
					if (rel->keys && len < KYBER_KEY_SIZE)
						hash_search(rel->keys, key, HASH_ENTER, NULL);
					else
						rel->coarse = true;
					break;
				}
			default:
				return "an unknown line";
		}
	}
	flush_terms(range, &terms);
	return NULL;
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

static bool
depends_on(DSub *sub, Oid relid)
{
	ListCell   *lc;

	if (sub->all)
		return true;
	foreach(lc, sub->rels)
		if (((DRel *) lfirst(lc))->relid == relid)
			return true;
	return list_member_oid(sub->depends, relid);
}

/*
 * Reports, for a read set just registered, every recent commit its snapshot does not show that
 * wrote a relation it depends on: one line per commit, as a hit of that commit.
 */
static void
report_recent(LogicalDecodingContext *ctx, State *st, DSub *sub, Snap *snap)
{
	int			i;

	for (i = 0; i < st->recent_count; i++)
	{
		Recent	   *r = &st->recent[(st->recent_next - 1 - i + RECENT) % RECENT];
		bool		reaches = r->nrels < 0;
		int			j;

		if (snap_shows(snap, r->xid))
			continue;
		for (j = 0; j < r->nrels && !reaches; j++)
			reaches = depends_on(sub, r->rels[j]);
		if (!reaches)
			continue;
		OutputPluginPrepareWrite(ctx, true);
		appendStringInfo(ctx->out, "H %u %X/%X " INT64_FORMAT, r->xid, LSN_FORMAT_ARGS(r->lsn), sub->id);
		OutputPluginWrite(ctx, true);
	}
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

	/* Only the slot's own login role registers read sets on it; another role's are ignored. */
	if ((Oid) strtoul(role, NULL, 10) != st->role)
	{
		elog(DEBUG1, "pgkyber: ignored a read set for slot %s written by another role", st->slot);
		return;
	}

	drop_sub(st, id);
	if (strcmp(op, "set") == 0)
	{
		MemoryContext cxt = AllocSetContextCreate(st->cxt, "pgkyber subscription", ALLOCSET_SMALL_SIZES);
		MemoryContext old = MemoryContextSwitchTo(cxt);
		DSub	   *sub = palloc0(sizeof(DSub));
		SubEntry   *e;
		Snap		snap = {0};
		const char *bad;

		sub->id = id;
		sub->cxt = cxt;
		sub->hit_xid = InvalidTransactionId;
		bad = parse_readset(sub, &snap, p, end);
		if (bad)
		{
			sub->all = true;
			OutputPluginPrepareWrite(ctx, true);
			appendStringInfo(ctx->out, "X " INT64_FORMAT " the read set is malformed: %s", id, bad);
			OutputPluginWrite(ctx, true);
		}
		MemoryContextSwitchTo(old);
		e = hash_search(st->subs, &id, HASH_ENTER, NULL);
		e->sub = sub;
		if (snap.present)
			report_recent(ctx, st, sub, &snap);
	}
	rebuild_index(st);
}

/* Whether values of a type can be read back from their binary form. */
static bool
has_receive(Oid type)
{
	HeapTuple	tp;
	bool		ok;

	if (!OidIsValid(type))
		return false;
	tp = SearchSysCache1(TYPEOID, ObjectIdGetDatum(type));
	if (!HeapTupleIsValid(tp))
		return false;
	ok = ((Form_pg_type) GETSTRUCT(tp))->typtype != TYPTYPE_PSEUDO && OidIsValid(((Form_pg_type) GETSTRUCT(tp))->typreceive);
	ReleaseSysCache(tp);
	return ok;
}

/*
 * Registers a read set directly, for the worker that runs decoding in its own process: no message
 * goes through the WAL, since the worker registers between the records it decodes. Hits it
 * reports (recent commits its snapshot does not show) go through the context's writer.
 */
void
kyber_decoder_set(LogicalDecodingContext *ctx, int64 id, const char *readset, Size size)
{
	State	   *st = ctx->output_plugin_private;
	MemoryContext cxt = AllocSetContextCreate(st->cxt, "pgkyber subscription", ALLOCSET_SMALL_SIZES);
	MemoryContext old = MemoryContextSwitchTo(cxt);
	DSub	   *sub = palloc0(sizeof(DSub));
	SubEntry   *e;
	Snap		snap = {0};
	bool		accept = ctx->accept_writes;

	drop_sub(st, id);
	sub->id = id;
	sub->cxt = cxt;
	sub->hit_xid = InvalidTransactionId;
	if (parse_readset(sub, &snap, readset, readset + size))
		sub->all = true;
	MemoryContextSwitchTo(old);
	e = hash_search(st->subs, &id, HASH_ENTER, NULL);
	e->sub = sub;
	rebuild_index(st);
	if (snap.present)
	{
		ctx->accept_writes = true;
		report_recent(ctx, st, sub, &snap);
		ctx->accept_writes = accept;
	}
}

void
kyber_decoder_drop(LogicalDecodingContext *ctx, int64 id)
{
	State	   *st = ctx->output_plugin_private;

	drop_sub(st, id);
	rebuild_index(st);
}

/* A term's value, read at first use, inside a replayed transaction, where the catalog can be read. */
static void
prepare_term(DTerm *t, MemoryContext cxt)
{
	MemoryContext old = MemoryContextSwitchTo(cxt);
	Oid			recv,
				ioparam;
	StringInfoData buf;
	size_t		len = strlen(t->hex) / 2;

	t->ready = true;
	if (t->kind == 'n' || t->kind == 'm')
	{
		MemoryContextSwitchTo(old);
		return;
	}
	if (!has_receive(t->type))
	{
		t->unusable = true;
		MemoryContextSwitchTo(old);
		return;
	}
	fmgr_info_cxt(t->fn, &t->finfo, cxt);
	getTypeBinaryInputInfo(t->type, &recv, &ioparam);
	initStringInfo(&buf);
	enlargeStringInfo(&buf, len + 1);
	buf.len = hex_decode(t->hex, len * 2, buf.data);
	buf.data[buf.len] = '\0';
	t->value = OidReceiveFunctionCall(recv, &buf, ioparam, -1);
	if (t->kind == 'a')
	{
		Oid			elem = get_element_type(t->type);
		int16		elen;
		bool		byval;
		char		align;

		get_typlenbyvalalign(elem, &elen, &byval, &align);
		deconstruct_array(DatumGetArrayTypeP(t->value), elem, elen, byval, align, &t->elems, &t->elemnulls, &t->nelems);
	}
	MemoryContextSwitchTo(old);
}

static bool
term_true(DTerm *t, Datum *values, bool *nulls, TupleDesc desc, MemoryContext cxt)
{
	Datum		v;
	Form_pg_attribute att;

	if (t->att < 1 || t->att > desc->natts)
		return true;
	att = TupleDescAttr(desc, t->att - 1);
	/* The column's type changed since the capture: its values cannot be compared, so it matches. */
	if (att->attisdropped || att->atttypid != t->coltype)
		return true;
	if (t->kind == 'n')
		return nulls[t->att - 1];
	if (t->kind == 'm')
		return !nulls[t->att - 1];
	if (nulls[t->att - 1])
		return false;
	v = values[t->att - 1];
	/* An unchanged TOASTed value is not in the change: it could be anything. */
	if (att->attlen == -1 && VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(v)))
		return true;
	if (!t->ready)
		prepare_term(t, cxt);
	if (t->unusable)
		return true;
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
key_known(State *st, DRel *rel, Datum *values, bool *nulls, TupleDesc desc)
{
	int			i;

	for (i = 0; i < rel->nkeyatts; i++)
	{
		AttrNumber	att = rel->keyatts[i];
		Form_pg_attribute a;

		if (att < 1 || att > desc->natts)
			return true;
		a = TupleDescAttr(desc, att - 1);
		/* A key column whose type changed: the keys cannot be compared, so it matches. */
		if (a->attisdropped || a->atttypid != rel->keytypes[i])
			return true;
	}
	if (!rel->keysend_ready)
	{
		for (i = 0; i < rel->nkeyatts; i++)
		{
			bool		varlena;

			if (!has_receive(rel->keytypes[i]))
				return true;
			getTypeBinaryOutputInfo(rel->keytypes[i], &rel->keysend[i], &varlena);
		}
		rel->keysend_ready = true;
	}
	resetStringInfo(st->key);
	for (i = 0; i < rel->nkeyatts; i++)
	{
		AttrNumber	att = rel->keyatts[i];
		Datum		v;
		bytea	   *b;
		char	   *hex;
		size_t		len;

		if (nulls[att - 1])
			return true;
		v = values[att - 1];
		if (TupleDescAttr(desc, att - 1)->attlen == -1 && VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(v)))
			return true;
		b = OidSendFunctionCall(rel->keysend[i], v);
		len = VARSIZE(b) - VARHDRSZ;
		hex = palloc(len * 2 + 1);
		hex[hex_encode(VARDATA(b), len, hex)] = '\0';
		kyber_append_key_part(st->key, hex);
	}
	if (st->key->len >= KYBER_KEY_SIZE)
		return true;
	return hash_search(rel->keys, st->key->data, HASH_FIND, NULL) != NULL;
}

static bool
reaches(State *st, DRel *rel, Relation relation, ReorderBufferChange *change)
{
	TupleDesc	desc = RelationGetDescr(relation);
	HeapTuple	newt = CHANGE_NEW(change);
	HeapTuple	oldt = CHANGE_OLD(change);
	Datum	   *values;
	bool	   *nulls;
	MemoryContext cxt = GetMemoryChunkContext(rel);

	if (rel->coarse)
		return true;
	if (newt == NULL && oldt == NULL)
		return true;
	values = palloc(sizeof(Datum) * desc->natts);
	nulls = palloc(sizeof(bool) * desc->natts);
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
		if (key_known(st, rel, values, nulls, desc))
			return true;
	}
	/* Old rows that were whole when captured are keys-only since: nothing says where the row was. */
	if (rel->mode == 'F' && relation->rd_rel->relreplident != REPLICA_IDENTITY_FULL && change->action != REORDER_BUFFER_CHANGE_INSERT)
		return true;
	return false;
}

/* The transaction being replayed wrote this relation. */
static void
note_written(State *st, Oid relid)
{
	int			i;

	if (st->nrels < 0)
		return;
	for (i = 0; i < st->nrels; i++)
		if (st->rels[i] == relid)
			return;
	if (st->nrels == RECENT_RELS)
		st->nrels = -1;
	else
		st->rels[st->nrels++] = relid;
}

/* The subscriptions that depend on relations whose cache was invalidated are reached. */
static void
apply_invalidations(State *st)
{
	ListCell   *lc;

	if (st->invalidated_all)
	{
		HASH_SEQ_STATUS seq;
		SubEntry   *e;

		hash_seq_init(&seq, st->subs);
		while ((e = hash_seq_search(&seq)) != NULL)
			hit(st, e->sub);
	}
	else
		foreach(lc, st->invalidated)
		{
			Oid			relid = lfirst_oid(lc);
			ByRel	   *br = hash_search(st->byrel, &relid, HASH_FIND, NULL);
			ListCell   *wc;

			if (br == NULL)
				continue;
			foreach(wc, br->watchers)
				hit(st, ((Watcher *) lfirst(wc))->sub);
		}
	list_free(st->invalidated);
	st->invalidated = NIL;
	st->invalidated_all = false;
}

static void
relcache_callback(Datum arg, Oid relid)
{
	MemoryContext old;

	/*
	 * Only the invalidations decoding replays, under the historic snapshot of the transaction that
	 * made them; the ones this process accepts from other sessions now say nothing about the WAL.
	 */
	if (current == NULL || !HistoricSnapshotActive())
		return;
	if (!OidIsValid(relid) || list_length(current->invalidated) >= MAX_INVALIDATED)
	{
		current->invalidated_all = true;
		return;
	}
	old = MemoryContextSwitchTo(current->cxt);
	current->invalidated = list_append_unique_oid(current->invalidated, relid);
	MemoryContextSwitchTo(old);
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
	st->role = GetSessionUserId();
	st->slot = pstrdup(NameStr(MyReplicationSlot->data.name));
	st->key = makeStringInfo();
	st->recent = MemoryContextAllocZero(st->cxt, sizeof(Recent) * RECENT);
	rebuild_index(st);
	ctx->output_plugin_private = st;
	opt->output_type = OUTPUT_PLUGIN_TEXTUAL_OUTPUT;
	opt->receive_rewrites = false;
	current = st;
	if (!callback_registered)
	{
		CacheRegisterRelcacheCallback(relcache_callback, (Datum) 0);
		callback_registered = true;
	}
}

static void
kyber_shutdown(LogicalDecodingContext *ctx)
{
	if (current == ctx->output_plugin_private)
		current = NULL;
}

static void
kyber_begin(LogicalDecodingContext *ctx, ReorderBufferTXN *txn)
{
	State	   *st = ctx->output_plugin_private;

	MemoryContextReset(st->txn_cxt);
	st->hits = NIL;
	st->xid = txn->xid;
	st->nrels = 0;
}

static void
kyber_change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, Relation relation, ReorderBufferChange *change)
{
	State	   *st = ctx->output_plugin_private;
	Oid			relid = RelationGetRelid(relation);
	ByRel	   *br;
	ListCell   *lc;
	MemoryContext old;

	note_written(st, relid);
	foreach(lc, st->all)
		hit(st, lfirst(lc));
	br = hash_search(st->byrel, &relid, HASH_FIND, NULL);
	if (br == NULL)
		return;
	old = MemoryContextSwitchTo(st->change_cxt);
	foreach(lc, br->watchers)
	{
		Watcher    *w = lfirst(lc);

		if (w->rel == NULL || w->sub->hit_xid == st->xid)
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

		note_written(st, relid);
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

	/* DDL replayed in this transaction (or before it) reaches the queries that depend on it. */
	if (st->invalidated != NIL || st->invalidated_all)
		apply_invalidations(st);
	if (st->nrels != 0)
	{
		Recent	   *r = &st->recent[st->recent_next];

		r->xid = txn->xid;
		r->lsn = txn->end_lsn;
		r->nrels = st->nrels;
		memcpy(r->rels, st->rels, sizeof(r->rels));
		st->recent_next = (st->recent_next + 1) % RECENT;
		if (st->recent_count < RECENT)
			st->recent_count++;
	}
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
