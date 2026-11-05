/*
 * The output plugin: every committed change, matched against the read sets the driver registered,
 * inside the server. What leaves is one line per committed transaction that reached at least one
 * subscription:
 *
 *   H <xid> <end of commit lsn> <sub>,<sub>,…
 *
 * and, when a registration is malformed, `X <sub> <reason>`.
 *
 * Read sets arrive as non-transactional logical decoding messages (kyber.c writes them), decoded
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
#include "catalog/pg_language.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "fmgr.h"
#include "lib/ilist.h"
#include "miscadmin.h"
#include "parser/parse_coerce.h"
#include "port/pg_bswap.h"
#include "replication/logical.h"
#include "replication/output_plugin.h"
#include "replication/reorderbuffer.h"
#include "replication/slot.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

#include "kyber.h"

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
	/*
	 * The keys of the rows its scans returned, sorted, each once: an array of strings a few bytes
	 * long, where a hash table of fixed-size keys took 24 kB for any read set. `keyed` is false
	 * where the table is not watched by key.
	 */
	bool		keyed;
	int			nkeys;
	char	  **keys;
	List	   *pending;		/* the keys while the read set is parsed */
} DRel;

typedef struct DSub
{
	int64		id;
	MemoryContext cxt;
	bool		all;
	List	   *rels;			/* DRel: the tables it read */
	List	   *depends;		/* Oid: every relation its plans depended on */
	List	   *items;			/* ItemWatcher: every function and domain they depended on */
	TransactionId hit_xid;		/* the transaction it was last reached by */
	List	   *watchers;		/* its entries in the index by relation */
	bool		indexed_all;	/* in the list of read sets that watch everything */
	dlist_node	all_node;
} DSub;

typedef struct SubEntry
{
	int64		id;
	DSub	   *sub;
} SubEntry;

/* A catalog entry plans depend on, as the plan cache names it, and the read sets that do. */
typedef struct ItemKey
{
	int32		cache;
	uint32		hash;
} ItemKey;

typedef struct ItemWatchers
{
	ItemKey		key;
	dlist_head	watchers;
} ItemWatchers;

typedef struct ItemWatcher
{
	dlist_node	node;
	ItemKey		key;
	DSub	   *sub;
} ItemWatcher;

/*
 * The index by relation. Each read set has an entry per relation it read (a Watcher) on that
 * relation's list, which DDL and TRUNCATE reach whole. For the changes, a read set keyed by row
 * whose every range has an equality on a column of a type below is also put in two indexes: by
 * the value of that equality, and by each row key its scans returned. A change then checks the read
 * sets in its value's buckets and its key's, and those on the relation's scan list (every other read
 * set), rather than every read set on the relation. Each candidate is still checked whole, so a hash
 * that collides costs a check, never a miss.
 */

/* A column the index by value has entries for, of the type its read sets compared it as. */
typedef struct ValueGroup
{
	AttrNumber	att;
	Oid			coltype;
	int			refs;
} ValueGroup;

typedef struct ValueKey
{
	Oid			relid;
	Oid			coltype;
	int32		att;
	uint32		hash;
} ValueKey;

typedef struct KeyKey
{
	Oid			relid;
	uint64		hash;
} KeyKey;

typedef struct Bucket
{
	char		key[sizeof(ValueKey) > sizeof(KeyKey) ? sizeof(ValueKey) : sizeof(KeyKey)];
	dlist_head	entries;
} Bucket;

typedef struct Watcher
{
	dlist_node	node;			/* in its relation's list */
	dlist_node	scan_node;		/* on its relation's scan list, when not indexed */
	bool		scanned;
	bool		indexed;
	uint64		checked;		/* the change it was last checked against */
	struct ByRel *br;
	DSub	   *sub;
	DRel	   *rel;			/* NULL for a relation the sub only depends on */
	List	   *entries;		/* its entries in the indexes */
	List	   *groups;			/* the value groups it counts in */
} Watcher;

typedef struct Entry
{
	dlist_node	node;
	Watcher    *w;
	HTAB	   *table;
	char		key[sizeof(ValueKey) > sizeof(KeyKey) ? sizeof(ValueKey) : sizeof(KeyKey)];
} Entry;

typedef struct ByRel
{
	Oid			relid;
	dlist_head	watchers;		/* every read set on it */
	dlist_head	scan;			/* read sets each change is checked against one by one */
	int			nindexed;		/* read sets in the indexes instead */
	List	   *groups;			/* ValueGroup */
	int			nkeyed;			/* indexed read sets, which all key their rows on: */
	int			nkeyatts;
	AttrNumber	keyatts[INDEX_MAX_KEYS];
	Oid			keytypes[INDEX_MAX_KEYS];
	Oid			keysend[INDEX_MAX_KEYS];
	bool		keysend_ready;
} ByRel;


/*
 * A committed transaction, and the tables it wrote (nrels -1: more than RECENT_RELS). `newest` is
 * the newest xid of every commit recorded up to this one, so that a scan from the newest commit
 * back stops where every older commit is one a snapshot shows by its xmin alone.
 */
typedef struct Recent
{
	TransactionId xid;
	TransactionId newest;
	XLogRecPtr	lsn;
	int			nrels;
	Oid			rels[RECENT_RELS];
} Recent;

typedef struct State
{
	MemoryContext cxt;			/* the registry */
	MemoryContext change_cxt;	/* reset for every change */
	MemoryContext txn_cxt;		/* reset for every transaction */
	HTAB	   *subs;
	HTAB	   *byrel;			/* the index by relation: each read set's entries, kept as it is registered and dropped */
	HTAB	   *by_value;		/* Bucket by ValueKey */
	HTAB	   *by_key;			/* Bucket by KeyKey */
	HTAB	   *by_item;		/* ItemWatchers by ItemKey */
	uint64		stamp;			/* counts the changes, so a read set is checked once per change */
	bool		replaying;		/* between a transaction's begin and commit callbacks */
	dlist_head	all;			/* read sets that watch everything */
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
	/* catalog entries likewise: ItemKey */
	List	   *invalidated_items;
	bool		invalidated_all;
} State;

/* The plugin's state in this process, for the relcache callback, which takes no argument of it. */
static State *current = NULL;
static bool callback_registered = false;

/*
 * A value's binary form, as its type's send function writes it, for the types whose equal values
 * have equal binary forms and whose form no setting changes; 0 for any other type.
 */
static int
binary_form(Oid type, Datum d, unsigned char *out)
{
	switch (type)
	{
		case BOOLOID:
			out[0] = DatumGetBool(d) ? 1 : 0;
			return 1;
		case INT2OID:
			{
				uint16		v = pg_hton16((uint16) DatumGetInt16(d));

				memcpy(out, &v, 2);
				return 2;
			}
		case INT4OID:
		case DATEOID:
			{
				uint32		v = pg_hton32((uint32) DatumGetInt32(d));

				memcpy(out, &v, 4);
				return 4;
			}
		case OIDOID:
			{
				uint32		v = pg_hton32((uint32) DatumGetObjectId(d));

				memcpy(out, &v, 4);
				return 4;
			}
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			{
				uint64		v = pg_hton64((uint64) DatumGetInt64(d));

				memcpy(out, &v, 8);
				return 8;
			}
		case UUIDOID:
			memcpy(out, DatumGetPointer(d), 16);
			return 16;
	}
	return 0;
}

/* The equality function of each type above, the one an index scan's key on `col = value` calls. */
static Oid
equality_fn(Oid type)
{
	switch (type)
	{
		case BOOLOID:
			return F_BOOLEQ;
		case INT2OID:
			return F_INT2EQ;
		case INT4OID:
			return F_INT4EQ;
		case INT8OID:
			return F_INT8EQ;
		case OIDOID:
			return F_OIDEQ;
		case DATEOID:
			return F_DATE_EQ;
		case TIMESTAMPOID:
			return F_TIMESTAMP_EQ;
		case TIMESTAMPTZOID:
			return F_TIMESTAMPTZ_EQ;
		case UUIDOID:
			return F_UUID_EQ;
	}
	return InvalidOid;
}

/* The size of a type's binary form above, or 0. */
static int
binary_size(Oid type)
{
	switch (type)
	{
		case BOOLOID:
			return 1;
		case INT2OID:
			return 2;
		case INT4OID:
		case DATEOID:
		case OIDOID:
			return 4;
		case INT8OID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			return 8;
		case UUIDOID:
			return 16;
	}
	return 0;
}

/* A term the index by value can take: `column = value` with the column type's own equality. */
static bool
index_term(DTerm *t, uint32 *hash)
{
	unsigned char bytes[16];
	int			size = binary_size(t->coltype);

	if (t->kind != 'v' || t->type != t->coltype || size == 0 || t->fn != equality_fn(t->coltype))
		return false;
	if (strlen(t->hex) != (size_t) size * 2 || hex_decode(t->hex, size * 2, (char *) bytes) != size)
		return false;
	*hash = hash_bytes(bytes, size);
	return true;
}

static ByRel *
byrel_for(State *st, Oid relid)
{
	bool		found;
	ByRel	   *br = hash_search(st->byrel, &relid, HASH_ENTER, &found);

	if (!found)
	{
		dlist_init(&br->watchers);
		dlist_init(&br->scan);
		br->nindexed = 0;
		br->groups = NIL;
		br->nkeyed = 0;
		br->nkeyatts = 0;
		br->keysend_ready = false;
	}
	return br;
}

static void
add_entry(State *st, Watcher *w, HTAB *table, const void *key)
{
	bool		found;
	Bucket	   *b = hash_search(table, key, HASH_ENTER, &found);
	Entry	   *e = MemoryContextAllocZero(w->sub->cxt, sizeof(Entry));
	MemoryContext old;

	if (!found)
		dlist_init(&b->entries);
	e->w = w;
	e->table = table;
	memcpy(e->key, key, table == st->by_value ? sizeof(ValueKey) : sizeof(KeyKey));
	dlist_push_tail(&b->entries, &e->node);
	old = MemoryContextSwitchTo(w->sub->cxt);
	w->entries = lappend(w->entries, e);
	MemoryContextSwitchTo(old);
}

static bool
same_key_columns(ByRel *br, DRel *rel)
{
	return br->nkeyatts == rel->nkeyatts &&
		memcmp(br->keyatts, rel->keyatts, sizeof(AttrNumber) * rel->nkeyatts) == 0 &&
		memcmp(br->keytypes, rel->keytypes, sizeof(Oid) * rel->nkeyatts) == 0;
}

/* Puts a read set keyed by row in the indexes, when every one of its ranges can be; false when not. */
static bool
index_watcher(State *st, ByRel *br, Watcher *w)
{
	DRel	   *rel = w->rel;
	int			nranges = list_length(rel->ranges);
	DTerm	  **chosen;
	uint32	   *hashes;
	ListCell   *lc;
	int			i = 0;
	MemoryContext old;

	if (rel->coarse || rel->mode != 'K' || !rel->keyed)
		return false;
	if (br->nkeyed > 0 && !same_key_columns(br, rel))
		return false;
	chosen = palloc(sizeof(DTerm *) * Max(nranges, 1));
	hashes = palloc(sizeof(uint32) * Max(nranges, 1));
	foreach(lc, rel->ranges)
	{
		DRange	   *range = lfirst(lc);
		int			j;

		chosen[i] = NULL;
		for (j = 0; j < range->nterms && chosen[i] == NULL; j++)
			if (index_term(&range->terms[j], &hashes[i]))
				chosen[i] = &range->terms[j];
		if (chosen[i] == NULL)
		{
			pfree(chosen);
			pfree(hashes);
			return false;
		}
		i++;
	}
	if (br->nkeyed++ == 0)
	{
		br->nkeyatts = rel->nkeyatts;
		memcpy(br->keyatts, rel->keyatts, sizeof(AttrNumber) * rel->nkeyatts);
		memcpy(br->keytypes, rel->keytypes, sizeof(Oid) * rel->nkeyatts);
		br->keysend_ready = false;
	}
	for (i = 0; i < nranges; i++)
	{
		ValueKey	vk;
		ValueGroup *g = NULL;

		memset(&vk, 0, sizeof(vk));
		vk.relid = br->relid;
		vk.coltype = chosen[i]->coltype;
		vk.att = chosen[i]->att;
		vk.hash = hashes[i];
		add_entry(st, w, st->by_value, &vk);
		foreach(lc, br->groups)
		{
			ValueGroup *c = lfirst(lc);

			if (c->att == chosen[i]->att && c->coltype == chosen[i]->coltype)
				g = c;
		}
		if (g == NULL)
		{
			g = MemoryContextAllocZero(st->cxt, sizeof(ValueGroup));
			g->att = chosen[i]->att;
			g->coltype = chosen[i]->coltype;
			old = MemoryContextSwitchTo(st->cxt);
			br->groups = lappend(br->groups, g);
			MemoryContextSwitchTo(old);
		}
		g->refs++;
		old = MemoryContextSwitchTo(w->sub->cxt);
		w->groups = lappend(w->groups, g);
		MemoryContextSwitchTo(old);
	}
	for (i = 0; i < rel->nkeys; i++)
	{
		KeyKey		kk;

		memset(&kk, 0, sizeof(kk));
		kk.relid = br->relid;
		kk.hash = hash_bytes_extended((const unsigned char *) rel->keys[i], strlen(rel->keys[i]), 0);
		add_entry(st, w, st->by_key, &kk);
	}
	pfree(chosen);
	pfree(hashes);
	return true;
}

static void
add_watcher(State *st, DSub *sub, Oid relid, DRel *rel)
{
	Watcher    *w = MemoryContextAllocZero(sub->cxt, sizeof(Watcher));
	ByRel	   *br = byrel_for(st, relid);
	MemoryContext old = MemoryContextSwitchTo(sub->cxt);

	w->sub = sub;
	w->rel = rel;
	w->br = br;
	dlist_push_tail(&br->watchers, &w->node);
	sub->watchers = lappend(sub->watchers, w);
	MemoryContextSwitchTo(old);
	if (rel == NULL)
		return;
	if (index_watcher(st, br, w))
	{
		w->indexed = true;
		br->nindexed++;
	}
	else
	{
		dlist_push_tail(&br->scan, &w->scan_node);
		w->scanned = true;
	}
}

/* Puts a read set in the index by relation: a registration costs its own entries, not the others'. */
static void
index_sub(State *st, DSub *sub)
{
	ListCell   *lc;

	if (sub->all)
	{
		dlist_push_tail(&st->all, &sub->all_node);
		sub->indexed_all = true;
	}
	foreach(lc, sub->rels)
		add_watcher(st, sub, ((DRel *) lfirst(lc))->relid, lfirst(lc));
	foreach(lc, sub->depends)
		add_watcher(st, sub, lfirst_oid(lc), NULL);
	foreach(lc, sub->items)
	{
		ItemWatcher *w = lfirst(lc);
		bool		found;
		ItemWatchers *all = hash_search(st->by_item, &w->key, HASH_ENTER, &found);

		if (!found)
			dlist_init(&all->watchers);
		w->sub = sub;
		dlist_push_tail(&all->watchers, &w->node);
	}
}

static void
unindex_sub(State *st, DSub *sub)
{
	ListCell   *lc;

	if (sub->indexed_all)
		dlist_delete(&sub->all_node);
	sub->indexed_all = false;
	foreach(lc, sub->watchers)
	{
		Watcher    *w = lfirst(lc);
		ListCell   *ec;

		dlist_delete(&w->node);
		if (w->scanned)
			dlist_delete(&w->scan_node);
		if (w->indexed)
		{
			w->br->nindexed--;
			w->br->nkeyed--;
		}
		foreach(ec, w->entries)
		{
			Entry	   *e = lfirst(ec);
			Bucket	   *b;

			dlist_delete(&e->node);
			b = hash_search(e->table, e->key, HASH_FIND, NULL);
			if (b && dlist_is_empty(&b->entries))
				hash_search(e->table, e->key, HASH_REMOVE, NULL);
		}
		foreach(ec, w->groups)
		{
			ValueGroup *g = lfirst(ec);

			if (--g->refs == 0)
			{
				w->br->groups = list_delete_ptr(w->br->groups, g);
				pfree(g);
			}
		}
	}
	sub->watchers = NIL;
	foreach(lc, sub->items)
	{
		ItemWatcher *w = lfirst(lc);
		ItemWatchers *all;

		dlist_delete(&w->node);
		all = hash_search(st->by_item, &w->key, HASH_FIND, NULL);
		if (all && dlist_is_empty(&all->watchers))
			hash_search(st->by_item, &w->key, HASH_REMOVE, NULL);
	}
	sub->items = NIL;
}

static void
drop_sub(State *st, int64 id)
{
	SubEntry   *e = hash_search(st->subs, &id, HASH_FIND, NULL);

	if (e == NULL)
		return;
	unindex_sub(st, e->sub);
	MemoryContextDelete(e->sub->cxt);
	hash_search(st->subs, &id, HASH_REMOVE, NULL);
}

/* Reads `<len>\n<bytes>\n` after a tag's fields; NULL when the text ends first. */
static char *
read_value(const char **p, const char *end, size_t len)
{
	char	   *out;

	if (len > (size_t) (end - *p))
		return NULL;
	out = palloc(len + 1);
	memcpy(out, *p, len);
	out[len] = '\0';
	*p += len;
	if (*p < end && **p == '\n')
		(*p)++;
	return out;
}

/* The next line, cut to fit: only the lines that cannot be longer are read this way. */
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

/* TransactionIdPrecedes, inline for the normal xids a scan of recent commits compares by the thousand. */
static inline bool
xid_precedes(TransactionId a, TransactionId b)
{
	if (!TransactionIdIsNormal(a) || !TransactionIdIsNormal(b))
		return TransactionIdPrecedes(a, b);
	return (int32) (a - b) < 0;
}

static bool
snap_shows(Snap *s, TransactionId xid)
{
	ListCell   *lc;

	if (xid_precedes(xid, s->xmin))
		return true;
	if (!xid_precedes(xid, s->xmax))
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

static int
compare_keys(const void *a, const void *b)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

/* Each table's keys, as read, into a sorted array without repeats. */
static void
sort_keys(DSub *sub)
{
	ListCell   *lc;

	foreach(lc, sub->rels)
	{
		DRel	   *rel = lfirst(lc);
		ListCell   *kc;
		int			n = 0;
		int			i;

		if (rel->pending == NIL)
			continue;
		rel->keys = palloc(sizeof(char *) * list_length(rel->pending));
		foreach(kc, rel->pending)
			rel->keys[n++] = lfirst(kc);
		list_free(rel->pending);
		rel->pending = NIL;
		qsort(rel->keys, n, sizeof(char *), compare_keys);
		rel->nkeys = 0;
		for (i = 0; i < n; i++)
			if (rel->nkeys == 0 || strcmp(rel->keys[rel->nkeys - 1], rel->keys[i]) != 0)
				rel->keys[rel->nkeys++] = rel->keys[i];
	}
}

/* `S <xmin> <xmax> <xip>,…`. */
static bool
read_snapshot(char *line, Snap *snap)
{
	unsigned int xmin,
				xmax;
	int			off = 0;
	char	   *s;

	if (sscanf(line, "S %u %u%n", &xmin, &xmax, &off) < 2)
		return false;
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
	return true;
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
		/* A snapshot's line has every transaction in progress on it: any length. */
		if (*p == 'S')
		{
			const char *nl = memchr(p, '\n', end - p);
			size_t		n = nl ? (size_t) (nl - p) : (size_t) (end - p);
			char	   *text = pnstrdup(p, n);
			bool		ok = read_snapshot(text, snap);

			pfree(text);
			if (!ok)
				return "a malformed snapshot";
			p += n;
			if (p < end)
				p++;
			continue;
		}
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
			case 'D':
				{
					unsigned int relid;

					if (sscanf(line, "D %u", &relid) < 1)
						return "a malformed dependency";
					sub->depends = lappend_oid(sub->depends, relid);
					break;
				}
			case 'P':
				{
					int			cache;
					unsigned int hash;
					ItemWatcher *w;

					if (sscanf(line, "P %d %u", &cache, &hash) < 2)
						return "a malformed catalog entry";
					w = palloc0(sizeof(ItemWatcher));
					w->key.cache = cache;
					w->key.hash = hash;
					sub->items = lappend(sub->items, w);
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
						rel->keyed = true;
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
					if (t->kind != 'v' && t->kind != 'a' && t->kind != 'n' && t->kind != 'm')
						return "a term's kind is unknown";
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
					if (rel->keyed && len < KYBER_KEY_SIZE)
						rel->pending = lappend(rel->pending, key);
					else
						rel->coarse = true;
					break;
				}
			default:
				return "an unknown line";
		}
	}
	flush_terms(range, &terms);
	sort_keys(sub);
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
 * wrote a relation it depends on: one line per commit, as a hit of that commit. A snapshot shows
 * every xid before its xmin, so the scan back from the newest commit ends at the first whose
 * `newest` precedes the xmin: it and every commit before it are shown.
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

		if (xid_precedes(r->newest, snap->xmin))
			break;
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

/* The message's header: its MAC, then `<slot>\n<role>\n<op>\n<sub>\n`, then the read set. */
static void
apply_message(LogicalDecodingContext *ctx, State *st, const char *message, Size size)
{
	const char *p = message + KYBER_MESSAGE_MAC_SIZE + 1;
	const char *end = message + size;
	char		mac[KYBER_MESSAGE_MAC_SIZE + 1];
	char		slot[NAMEDATALEN + 1];
	char		role[32];
	char		op[16];
	char		subtext[32];
	int64		id;

	/* Only kyber's own functions sign a message: another's says nothing, whatever role it names. */
	if (size <= KYBER_MESSAGE_MAC_SIZE)
		return;
	kyber_message_mac(p, end - p, mac);
	if (memcmp(message, mac, KYBER_MESSAGE_MAC_SIZE) != 0)
	{
		elog(DEBUG1, "kyber: ignored a message that kyber did not write");
		return;
	}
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
		elog(DEBUG1, "kyber: ignored a read set for slot %s written by another role", st->slot);
		return;
	}

	drop_sub(st, id);
	if (strcmp(op, "set") == 0)
	{
		MemoryContext cxt = AllocSetContextCreate(st->cxt, "kyber subscription", ALLOCSET_SMALL_SIZES);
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
		index_sub(st, sub);
		if (snap.present)
			report_recent(ctx, st, sub, &snap);
	}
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
	MemoryContext cxt = AllocSetContextCreate(st->cxt, "kyber subscription", ALLOCSET_SMALL_SIZES);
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
	index_sub(st, sub);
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
}

/*
 * Whether reading a value of this type runs nothing but C its type's creator had to be a superuser to
 * write. A domain's check can call any function, which here would run as this process's role: a
 * superuser's, in the worker. A domain at the top is read as its base type; one inside an array, a
 * range or a composite cannot be stepped around.
 */
static bool
receives_without_code(Oid type, int depth)
{
	char		kind;
	Oid			inner;

	if (depth > 8)
		return false;
	check_stack_depth();
	kind = get_typtype(type);
	if (kind == TYPTYPE_DOMAIN || kind == TYPTYPE_PSEUDO)
		return false;
	if (kind == TYPTYPE_COMPOSITE)
	{
		TupleDesc	desc = lookup_rowtype_tupdesc(type, -1);
		bool		ok = true;
		int			i;

		for (i = 0; i < desc->natts && ok; i++)
			if (!TupleDescAttr(desc, i)->attisdropped)
				ok = receives_without_code(TupleDescAttr(desc, i)->atttypid, depth + 1);
		ReleaseTupleDesc(desc);
		return ok;
	}
	if (kind == TYPTYPE_MULTIRANGE)
		return receives_without_code(get_multirange_range(type), depth + 1);
	if (kind == TYPTYPE_RANGE)
		return receives_without_code(get_range_subtype(type), depth + 1);
	inner = get_element_type(type);
	return OidIsValid(inner) ? receives_without_code(inner, depth + 1) : true;
}

/*
 * Whether a term's function can be called on the column and the value, and by this slot's role. A
 * read set that came through kyber.watch() names any function by number, and a wrong one would read
 * the column's value as something else, or do anything: so it must take the two types and return a
 * boolean, and be written in C, by a superuser, and not be volatile, as an operator of an index's
 * operator class is. A function that is not is no loss: the term then counts as a match.
 */
static bool
callable_term(DTerm *t, Oid value_type)
{
	HeapTuple	tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(t->fn));
	bool		ok;

	if (!HeapTupleIsValid(tp))
		return false;
	{
		Form_pg_proc p = (Form_pg_proc) GETSTRUCT(tp);

		ok = p->prorettype == BOOLOID && p->pronargs == 2 && !p->proretset && p->prokind == PROKIND_FUNCTION &&
			(p->prolang == INTERNALlanguageId || p->prolang == ClanguageId) &&
			p->provolatile != PROVOLATILE_VOLATILE &&
			OidIsValid(value_type) &&
			IsBinaryCoercible(t->coltype, p->proargtypes.values[0]) &&
			IsBinaryCoercible(value_type, p->proargtypes.values[1]);
	}
	ReleaseSysCache(tp);
	if (!ok)
		return false;
#if PG_VERSION_NUM >= 160000
	return object_aclcheck(ProcedureRelationId, t->fn, current->role, ACL_EXECUTE) == ACLCHECK_OK;
#else
	return pg_proc_aclcheck(t->fn, current->role, ACL_EXECUTE) == ACLCHECK_OK;
#endif
}

/* A term's value, read at first use, inside a replayed transaction, where the catalog can be read. */
static void
prepare_term(DTerm *t, MemoryContext cxt)
{
	MemoryContext old = MemoryContextSwitchTo(cxt);
	Oid			recv,
				ioparam,
				type;
	StringInfoData buf;
	size_t		len = strlen(t->hex) / 2;

	t->ready = true;
	if (t->kind == 'n' || t->kind == 'm')
	{
		MemoryContextSwitchTo(old);
		return;
	}
	type = has_receive(t->type) ? getBaseType(t->type) : InvalidOid;
	if (!OidIsValid(type) || !receives_without_code(type, 0) ||
		!callable_term(t, t->kind == 'a' ? get_element_type(type) : type))
	{
		t->unusable = true;
		MemoryContextSwitchTo(old);
		return;
	}
	fmgr_info_cxt(t->fn, &t->finfo, cxt);
	getTypeBinaryInputInfo(type, &recv, &ioparam);
	initStringInfo(&buf);
	enlargeStringInfo(&buf, len + 1);
	buf.len = hex_decode(t->hex, len * 2, buf.data);
	buf.data[buf.len] = '\0';
	t->value = OidReceiveFunctionCall(recv, &buf, ioparam, -1);
	if (t->kind == 'a')
	{
		Oid			elem = get_element_type(type);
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

/*
 * What one change says, worked out once for every read set it is checked against: its rows,
 * deformed when first needed, and its row key for one set of key columns, with the key's hash.
 */
typedef struct ChangeView
{
	Relation	relation;
	TupleDesc	desc;
	HeapTuple	newt;
	HeapTuple	oldt;
	bool		insert;
	Datum	   *newv;
	bool	   *newn;
	Datum	   *oldv;
	bool	   *oldn;
	/* the key in st->key, for these columns and types; or `unusable`: it cannot be compared */
	bool		key_done;
	int			nkeyatts;
	AttrNumber	keyatts[INDEX_MAX_KEYS];
	Oid			keytypes[INDEX_MAX_KEYS];
	bool		unusable;
	uint64		key_hash64;		/* as the index by key does */
} ChangeView;

/* A row of the change, deformed once. */
static void
view_row(ChangeView *v, bool old, Datum **values, bool **nulls)
{
	Datum	  **vp = old ? &v->oldv : &v->newv;
	bool	  **np = old ? &v->oldn : &v->newn;

	if (*vp == NULL)
	{
		*vp = palloc(sizeof(Datum) * v->desc->natts);
		*np = palloc(sizeof(bool) * v->desc->natts);
		heap_deform_tuple(old ? v->oldt : v->newt, v->desc, *vp, *np);
	}
	*values = *vp;
	*nulls = *np;
}

/* The change's row key on these columns, as keyed read sets keep them, into st->key: false when it cannot be compared. */
static bool
compute_key(State *st, ChangeView *v, int n, const AttrNumber *atts, const Oid *types, Oid *send, bool *send_ready)
{
	TupleDesc	desc = v->desc;
	Datum	   *values;
	bool	   *nulls;
	int			i;

	for (i = 0; i < n; i++)
	{
		Form_pg_attribute a;

		if (atts[i] < 1 || atts[i] > desc->natts)
			return false;
		a = TupleDescAttr(desc, atts[i] - 1);
		/* A key column whose type changed: the keys cannot be compared, so it matches. */
		if (a->attisdropped || a->atttypid != types[i])
			return false;
	}
	if (!*send_ready)
	{
		for (i = 0; i < n; i++)
		{
			bool		varlena;

			if (!has_receive(types[i]))
				return false;
			getTypeBinaryOutputInfo(types[i], &send[i], &varlena);
		}
		*send_ready = true;
	}
	view_row(v, v->oldt != NULL, &values, &nulls);
	resetStringInfo(st->key);
	for (i = 0; i < n; i++)
	{
		AttrNumber	att = atts[i];
		Datum		d;
		bytea	   *b;
		char	   *hex;
		size_t		len;

		if (nulls[att - 1])
			return false;
		d = values[att - 1];
		if (TupleDescAttr(desc, att - 1)->attlen == -1 && VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(d)))
			return false;
		b = OidSendFunctionCall(send[i], d);
		len = VARSIZE(b) - VARHDRSZ;
		hex = palloc(len * 2 + 1);
		hex[hex_encode(VARDATA(b), len, hex)] = '\0';
		kyber_append_key_part(st->key, hex);
	}
	return st->key->len < KYBER_KEY_SIZE;
}

/* The change's row key on these columns, made once per change, in st->key with its hashes: false when it cannot be compared. */
static bool
view_key(State *st, ChangeView *v, int n, const AttrNumber *atts, const Oid *types, Oid *send, bool *send_ready)
{
	if (!v->key_done || v->nkeyatts != n ||
		memcmp(v->keyatts, atts, sizeof(AttrNumber) * n) != 0 ||
		memcmp(v->keytypes, types, sizeof(Oid) * n) != 0)
	{
		v->key_done = true;
		v->nkeyatts = n;
		memcpy(v->keyatts, atts, sizeof(AttrNumber) * n);
		memcpy(v->keytypes, types, sizeof(Oid) * n);
		v->unusable = !compute_key(st, v, n, atts, types, send, send_ready);
		if (!v->unusable)
		{
			/* As the index by key hashes it. */
			v->key_hash64 = hash_bytes_extended((const unsigned char *) st->key->data, st->key->len, 0);
		}
	}
	return !v->unusable;
}

/* Whether the change's row key is one a keyed read set's scans returned. */
static bool
key_known(State *st, ChangeView *v, DRel *rel)
{
	if (!view_key(st, v, rel->nkeyatts, rel->keyatts, rel->keytypes, rel->keysend, &rel->keysend_ready))
		return true;
	return rel->nkeys > 0 && bsearch(&st->key->data, rel->keys, rel->nkeys, sizeof(char *), compare_keys) != NULL;
}

static bool
reaches(State *st, DRel *rel, ChangeView *v)
{
	Datum	   *values;
	bool	   *nulls;
	MemoryContext cxt = GetMemoryChunkContext(rel);

	if (rel->coarse)
		return true;
	if (v->newt == NULL && v->oldt == NULL)
		return true;
	if (v->newt)
	{
		view_row(v, false, &values, &nulls);
		if (in_some_range(rel, values, nulls, v->desc, cxt))
			return true;
	}
	if (v->oldt && rel->mode == 'F')
	{
		view_row(v, true, &values, &nulls);
		if (in_some_range(rel, values, nulls, v->desc, cxt))
			return true;
	}
	if (rel->mode == 'K' && key_known(st, v, rel))
		return true;
	/* Old rows that were whole when captured are keys-only since: nothing says where the row was. */
	if (rel->mode == 'F' && v->relation->rd_rel->relreplident != REPLICA_IDENTITY_FULL && !v->insert)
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
			dlist_iter	iter;

			if (br == NULL)
				continue;
			dlist_foreach(iter, &br->watchers)
				hit(st, dlist_container(Watcher, node, iter.cur)->sub);
		}
	foreach(lc, st->invalidated_items)
	{
		ItemWatchers *all = hash_search(st->by_item, lfirst(lc), HASH_FIND, NULL);
		dlist_iter	iter;

		if (all == NULL)
			continue;
		dlist_foreach(iter, &all->watchers)
			hit(st, dlist_container(ItemWatcher, node, iter.cur)->sub);
	}
	list_free_deep(st->invalidated_items);
	st->invalidated_items = NIL;
	list_free(st->invalidated);
	st->invalidated = NIL;
	st->invalidated_all = false;
}

static void
relcache_callback(Datum arg, Oid relid)
{
	MemoryContext old;

	/*
	 * Only the invalidations a transaction's replay executes, under its historic snapshot: its
	 * DDL, logged command by command. Decoding runs them again after the commit callback, and runs
	 * others there (a statistics update's, which changes no result), and the ones this process
	 * accepts from other sessions say nothing about the WAL; counted, they would reach the queries
	 * at whatever transaction came next.
	 */
	if (current == NULL || !HistoricSnapshotActive() || !current->replaying)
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

/*
 * The plugin's state goes with its memory: decoding through SQL that ends in an error frees the
 * context without the shutdown callback, and the relcache callback outlives it, in the same session.
 */
static void
forget_current(void *arg)
{
	if (current == arg)
		current = NULL;
}

/* As the relcache callback: a function or a domain changed by the transaction being replayed. */
static void
syscache_callback(Datum arg, int cache, uint32 hash)
{
	MemoryContext old;
	ItemKey    *key;

	if (current == NULL || !HistoricSnapshotActive() || !current->replaying)
		return;
	if (hash == 0 || list_length(current->invalidated_items) >= MAX_INVALIDATED)
	{
		current->invalidated_all = true;
		return;
	}
	old = MemoryContextSwitchTo(current->cxt);
	key = palloc(sizeof(ItemKey));
	key->cache = cache;
	key->hash = hash;
	current->invalidated_items = lappend(current->invalidated_items, key);
	MemoryContextSwitchTo(old);
}

static void
kyber_startup(LogicalDecodingContext *ctx, OutputPluginOptions *opt, bool is_init)
{
	State	   *st = palloc0(sizeof(State));
	MemoryContextCallback *gone = MemoryContextAllocZero(ctx->context, sizeof(MemoryContextCallback));
	HASHCTL		ctl;

	gone->func = forget_current;
	gone->arg = st;
	MemoryContextRegisterResetCallback(ctx->context, gone);
	st->cxt = AllocSetContextCreate(ctx->context, "kyber registry", ALLOCSET_DEFAULT_SIZES);
	st->change_cxt = AllocSetContextCreate(ctx->context, "kyber change", ALLOCSET_DEFAULT_SIZES);
	st->txn_cxt = AllocSetContextCreate(ctx->context, "kyber transaction", ALLOCSET_SMALL_SIZES);
	ctl.keysize = sizeof(int64);
	ctl.entrysize = sizeof(SubEntry);
	ctl.hcxt = st->cxt;
	st->subs = hash_create("kyber subscriptions", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	st->role = GetSessionUserId();
	st->slot = pstrdup(NameStr(MyReplicationSlot->data.name));
	st->key = makeStringInfo();
	st->recent = MemoryContextAllocZero(st->cxt, sizeof(Recent) * RECENT);
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(ByRel);
	ctl.hcxt = st->cxt;
	st->byrel = hash_create("kyber watchers", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.keysize = sizeof(ValueKey);
	ctl.entrysize = sizeof(Bucket);
	st->by_value = hash_create("kyber index by value", 1024, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.keysize = sizeof(KeyKey);
	st->by_key = hash_create("kyber index by key", 1024, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	ctl.keysize = sizeof(ItemKey);
	ctl.entrysize = sizeof(ItemWatchers);
	st->by_item = hash_create("kyber catalog entries", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	dlist_init(&st->all);
	ctx->output_plugin_private = st;
	opt->output_type = OUTPUT_PLUGIN_TEXTUAL_OUTPUT;
	opt->receive_rewrites = false;
	current = st;
	if (!callback_registered)
	{
		CacheRegisterRelcacheCallback(relcache_callback, (Datum) 0);
		CacheRegisterSyscacheCallback(PROCOID, syscache_callback, (Datum) 0);
		CacheRegisterSyscacheCallback(TYPEOID, syscache_callback, (Datum) 0);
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
	st->replaying = true;
}

/* Checks a read set against the change, once per change. */
static void
check(State *st, Watcher *w, ChangeView *v)
{
	if (w->rel == NULL || w->sub->hit_xid == st->xid || w->checked == st->stamp)
		return;
	w->checked = st->stamp;
	if (reaches(st, w->rel, v))
		hit(st, w->sub);
}

/* Checks the read sets in a bucket of an index. */
static void
check_bucket(State *st, HTAB *table, const void *key, ChangeView *v)
{
	Bucket	   *b = hash_search(table, key, HASH_FIND, NULL);
	dlist_iter	iter;

	if (b == NULL)
		return;
	dlist_foreach(iter, &b->entries)
		check(st, dlist_container(Entry, node, iter.cur)->w, v);
}

static void
kyber_change(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, Relation relation, ReorderBufferChange *change)
{
	State	   *st = ctx->output_plugin_private;
	Oid			relid = RelationGetRelid(relation);
	ByRel	   *br;
	dlist_iter	iter;
	MemoryContext old;
	ChangeView	view = {0};

	note_written(st, relid);
	dlist_foreach(iter, &st->all)
		hit(st, dlist_container(DSub, all_node, iter.cur));
	br = hash_search(st->byrel, &relid, HASH_FIND, NULL);
	if (br == NULL)
		return;
	view.relation = relation;
	view.desc = RelationGetDescr(relation);
	view.newt = CHANGE_NEW(change);
	view.oldt = CHANGE_OLD(change);
	view.insert = change->action == REORDER_BUFFER_CHANGE_INSERT;
	st->stamp++;
	old = MemoryContextSwitchTo(st->change_cxt);
	dlist_foreach(iter, &br->scan)
		check(st, dlist_container(Watcher, scan_node, iter.cur), &view);
	if (br->nindexed > 0)
	{
		/* A change the indexes cannot place is checked against every indexed read set. */
		bool		every = view.newt == NULL && view.oldt == NULL;
		ListCell   *lc;

		if (!every && view.newt)
		{
			Datum	   *values;
			bool	   *nulls;

			view_row(&view, false, &values, &nulls);
			foreach(lc, br->groups)
			{
				ValueGroup *g = lfirst(lc);
				Form_pg_attribute a;
				unsigned char bytes[16];
				ValueKey	vk;

				if (g->att < 1 || g->att > view.desc->natts)
				{
					every = true;
					break;
				}
				a = TupleDescAttr(view.desc, g->att - 1);
				if (a->attisdropped || a->atttypid != g->coltype)
				{
					every = true;
					break;
				}
				if (nulls[g->att - 1])
					continue;
				memset(&vk, 0, sizeof(vk));
				vk.relid = relid;
				vk.coltype = g->coltype;
				vk.att = g->att;
				vk.hash = hash_bytes(bytes, binary_form(g->coltype, values[g->att - 1], bytes));
				check_bucket(st, st->by_value, &vk, &view);
			}
		}
		if (!every && br->nkeyed > 0)
		{
			KeyKey		kk;

			if (!view_key(st, &view, br->nkeyatts, br->keyatts, br->keytypes, br->keysend, &br->keysend_ready))
				every = true;
			else
			{
				memset(&kk, 0, sizeof(kk));
				kk.relid = relid;
				kk.hash = view.key_hash64;
				check_bucket(st, st->by_key, &kk, &view);
			}
		}
		if (every)
			dlist_foreach(iter, &br->watchers)
			{
				Watcher    *w = dlist_container(Watcher, node, iter.cur);

				if (w->indexed)
					check(st, w, &view);
			}
	}
	MemoryContextSwitchTo(old);
	MemoryContextReset(st->change_cxt);
}

static void
kyber_truncate(LogicalDecodingContext *ctx, ReorderBufferTXN *txn, int nrelations, Relation relations[], ReorderBufferChange *change)
{
	State	   *st = ctx->output_plugin_private;
	int			i;
	dlist_iter	iter;

	dlist_foreach(iter, &st->all)
		hit(st, dlist_container(DSub, all_node, iter.cur));
	for (i = 0; i < nrelations; i++)
	{
		Oid			relid = RelationGetRelid(relations[i]);
		ByRel	   *br = hash_search(st->byrel, &relid, HASH_FIND, NULL);

		note_written(st, relid);
		if (br == NULL)
			continue;
		dlist_foreach(iter, &br->watchers)
			hit(st, dlist_container(Watcher, node, iter.cur)->sub);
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

	/* DDL replayed in this transaction reaches the queries that depend on it. */
	if (st->invalidated != NIL || st->invalidated_items != NIL || st->invalidated_all)
		apply_invalidations(st);
	st->replaying = false;
	if (st->nrels != 0)
	{
		Recent	   *r = &st->recent[st->recent_next];
		TransactionId before = st->recent_count > 0 ? st->recent[(st->recent_next - 1 + RECENT) % RECENT].newest : txn->xid;

		r->xid = txn->xid;
		r->newest = xid_precedes(before, txn->xid) ? txn->xid : before;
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
