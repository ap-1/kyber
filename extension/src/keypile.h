/*
 * The keys of the rows a run's scans return, included by observer.c.
 *
 * A scan returns one row at a time, the same one as often as a join asks for it, and a read set wants
 * each key once and in order. So a pile only appends, which costs a copy, and puts its keys in order
 * when it is read, or has PILE_ROOM of them: a hash table would cost every row a lookup, and an entry
 * as wide as the longest key. Keys that all have the same parts at the same lengths, as keys of
 * fixed-size columns do, are kept without them, as a KeySet keeps them (keys.h), and a read set hands
 * them over as they lie.
 */

/* Keys a pile takes before it looks for those it has twice: past the most a read set keeps of one table (MAX_KEYS_PER_REL). */
#define PILE_ROOM 32768

typedef struct KeyPile
{
	uint32		n;
	uint32		settled;		/* the first of them in order, each there once */
	uint32		room;
	int32		width;			/* a key's bytes, where all have one shape; -1: `data` holds each key's offset in `pool` */
	int			nshape;
	uint8		shape[INDEX_MAX_KEYS];
	char	   *data;
	char	   *pool;			/* each key's packed length in two bytes, and its packed bytes */
	uint32		used;
	uint32		size;
} KeyPile;

static inline const unsigned char *
pile_pooled(const KeyPile *p, uint32 i, int *len)
{
	const char *at = p->pool + ((const uint32 *) p->data)[i];
	uint16		l;

	memcpy(&l, at, sizeof(l));
	*len = l;
	return (const unsigned char *) at + sizeof(l);
}

/* Two keys of a pile, as a KeySet orders them. */
static int
pile_cmp(const KeyPile *p, uint32 a, uint32 b)
{
	const unsigned char *x,
			   *y;
	int			xl,
				yl,
				c;

	if (p->width >= 0)
		return memcmp(p->data + (Size) a * p->width, p->data + (Size) b * p->width, p->width);
	x = pile_pooled(p, a, &xl);
	y = pile_pooled(p, b, &yl);
	c = memcmp(x, y, Min(xl, yl));
	return c ? c : (xl > yl) - (xl < yl);
}

/* A key to put in order: its first eight bytes, as a number that orders as they do, and where it lies. */
typedef struct PileRef
{
	uint64		prefix;
	uint32		at;
} PileRef;

static int
pile_ref_cmp(const void *a, const void *b, void *arg)
{
	const PileRef *x = a;
	const PileRef *y = b;

	if (x->prefix != y->prefix)
		return x->prefix < y->prefix ? -1 : 1;
	return pile_cmp(arg, x->at, y->at);
}

/* The refs in the order of their prefixes, by one pass for each byte in which any two differ; in `refs` or in `spare`, whichever it returns. */
static PileRef *
pile_radix(PileRef *refs, PileRef *spare, uint32 n)
{
	uint64		any = 0;
	uint64		all = ~UINT64CONST(0);
	uint32		i;
	int			shift;

	for (i = 0; i < n; i++)
	{
		any |= refs[i].prefix;
		all &= refs[i].prefix;
	}
	for (shift = 0; shift < 64; shift += 8)
	{
		uint32		start[256] = {0};
		uint32		sum = 0;
		PileRef    *swap;

		if (((any ^ all) >> shift & 0xff) == 0)
			continue;
		for (i = 0; i < n; i++)
			start[refs[i].prefix >> shift & 0xff]++;
		for (i = 0; i < 256; i++)
		{
			uint32		c = start[i];

			start[i] = sum;
			sum += c;
		}
		for (i = 0; i < n; i++)
			spare[start[refs[i].prefix >> shift & 0xff]++] = refs[i];
		swap = refs;
		refs = spare;
		spare = swap;
	}
	return refs;
}

/* Puts a pile's keys in order, each there once. */
static void
pile_settle(KeyPile *p, MemoryContext cxt)
{
	PileRef    *refs,
			   *spare,
			   *sorted;
	KeyPile		out;
	uint32		kept = 0;
	uint32		i;

	/* Keys come in order more often than not, from an index on the key or a table no row of which has moved. */
	for (i = Max(p->settled, 1); i < p->n && pile_cmp(p, i - 1, i) < 0; i++)
		;
	if (i >= p->n)
	{
		p->settled = p->n;
		return;
	}

	refs = MemoryContextAllocHuge(cxt, sizeof(PileRef) * 2 * p->n);
	spare = refs + p->n;
	for (i = 0; i < p->n; i++)
	{
		unsigned char first[8] = {0};
		uint64		prefix;

		if (p->width >= 0)
			memcpy(first, p->data + (Size) i * p->width, Min(p->width, sizeof(first)));
		else
		{
			int			len;
			const unsigned char *b = pile_pooled(p, i, &len);

			memcpy(first, b, Min(len, sizeof(first)));
		}
		memcpy(&prefix, first, sizeof(prefix));
		refs[i].prefix = pg_ntoh64(prefix);
		refs[i].at = i;
	}
	if (p->n < 128)
	{
		qsort_arg(refs, p->n, sizeof(PileRef), pile_ref_cmp, p);
		sorted = refs;
	}
	else
	{
		sorted = pile_radix(refs, spare, p->n);
		/* Keys longer than a prefix can share one. */
		if (p->width < 0 || p->width > (int) sizeof(uint64))
			for (i = 0; i < p->n;)
			{
				uint32		to = i + 1;

				while (to < p->n && sorted[to].prefix == sorted[i].prefix)
					to++;
				if (to - i > 1)
					qsort_arg(sorted + i, to - i, sizeof(PileRef), pile_ref_cmp, p);
				i = to;
			}
	}

	/* Into memory of their own, the pool's order their own too. */
	out = *p;
	out.data = MemoryContextAllocHuge(cxt, (Size) p->room * (p->width >= 0 ? Max(p->width, 1) : sizeof(uint32)));
	out.used = 0;
	if (p->width < 0)
		out.pool = MemoryContextAllocHuge(cxt, p->size);
	for (i = 0; i < p->n; i++)
	{
		if (i > 0 && pile_cmp(p, sorted[i - 1].at, sorted[i].at) == 0)
			continue;
		if (p->width >= 0)
			memcpy(out.data + (Size) kept * p->width, p->data + (Size) sorted[i].at * p->width, p->width);
		else
		{
			int			len;
			const unsigned char *b = pile_pooled(p, sorted[i].at, &len);

			((uint32 *) out.data)[kept] = out.used;
			memcpy(out.pool + out.used, b - sizeof(uint16), sizeof(uint16) + len);
			out.used += sizeof(uint16) + len;
		}
		kept++;
	}
	out.n = out.settled = kept;
	pfree(refs);
	pfree(p->data);
	if (p->pool)
		pfree(p->pool);
	*p = out;
}

static void
pile_pool_add(KeyPile *p, const uint8 *shape, int nshape, const unsigned char *raw, int rawlen, MemoryContext cxt)
{
	uint16		l = (uint16) (nshape + rawlen);
	uint32		need = p->used + sizeof(l) + l;
	char	   *to;
	int			i;

	if (need > p->size)
	{
		uint32		size = Max(Max(need, p->size * 2), 256);

		p->pool = p->pool ? repalloc_huge(p->pool, size) : MemoryContextAllocHuge(cxt, size);
		p->size = size;
	}
	((uint32 *) p->data)[p->n++] = p->used;
	to = p->pool + p->used;
	memcpy(to, &l, sizeof(l));
	to += sizeof(l);
	for (i = 0; i < nshape; i++)
	{
		*to++ = (char) shape[i];
		memcpy(to, raw, shape[i]);
		to += shape[i];
		raw += shape[i];
	}
	p->used = need;
}

/* A pile of one shape given a key of another: each key holds its own parts' lengths from here on. */
static void
pile_to_variable(KeyPile *p, MemoryContext cxt)
{
	KeyPile		v = *p;
	uint32		i;

	v.width = -1;
	v.n = v.used = v.size = 0;
	v.pool = NULL;
	v.data = MemoryContextAllocHuge(cxt, sizeof(uint32) * (Size) p->room);
	/* In the order they were in: keys of one shape order as their bytes do, with their parts' lengths or without. */
	for (i = 0; i < p->n; i++)
		pile_pool_add(&v, p->shape, p->nshape, (const unsigned char *) p->data + (Size) i * p->width, p->width, cxt);
	if (p->data)
		pfree(p->data);
	*p = v;
}

/* Adds a key: its parts' lengths, and their bytes one after the other. */
static void
pile_add(KeyPile *p, const uint8 *shape, int nshape, const unsigned char *raw, int rawlen, MemoryContext cxt)
{
	if (p->room == 0)
	{
		p->nshape = nshape;
		memcpy(p->shape, shape, nshape);
		p->width = rawlen;
	}
	else if (p->width >= 0 && (nshape != p->nshape || memcmp(shape, p->shape, nshape) != 0))
		pile_to_variable(p, cxt);
	/* The row a join's other side asked for again at once. */
	if (p->width >= 0 && p->n > 0 && memcmp(p->data + (Size) (p->n - 1) * p->width, raw, p->width) == 0)
		return;
	if (p->n == p->room)
	{
		if (p->room >= PILE_ROOM)
			pile_settle(p, cxt);
		if (p->n > p->room / 2 || p->room == 0)
		{
			uint32		room = p->room ? p->room * 2 : 16;
			Size		bytes = (Size) room * (p->width >= 0 ? Max(p->width, 1) : sizeof(uint32));

			p->data = p->data ? repalloc_huge(p->data, bytes) : MemoryContextAllocHuge(cxt, bytes);
			p->room = room;
		}
	}
	if (p->width >= 0)
		memcpy(p->data + (Size) p->n++ * p->width, raw, p->width);
	else
		pile_pool_add(p, shape, nshape, raw, rawlen, cxt);
}

/*
 * A settled pile as a read set holds it, which is text: `K <keys> <shape> <length>`, a newline, the
 * keys in hex one after the other, and a newline. The shape is each part's length, with commas; or `-`
 * where the keys have no one shape, and each is its packed length in two bytes and its packed bytes.
 */
static void
pile_write(StringInfo s, const KeyPile *p)
{
	static const char digits[] = "0123456789abcdef";
	const unsigned char *from = (const unsigned char *) (p->width >= 0 ? p->data : p->pool);
	Size		bytes = p->width >= 0 ? (Size) p->n * p->width : p->used;
	char	   *to;
	Size		i;

	if (p->n == 0)
		return;
	appendStringInfo(s, "K %u ", p->n);
	if (p->width < 0)
		appendStringInfoChar(s, '-');
	else
		for (i = 0; i < (Size) p->nshape; i++)
			appendStringInfo(s, i ? ",%d" : "%d", p->shape[i]);
	appendStringInfo(s, " %zu\n", bytes * 2);
	enlargeStringInfo(s, (int) (bytes * 2 + 1));
	to = s->data + s->len;
	for (i = 0; i < bytes; i++)
	{
		*to++ = digits[from[i] >> 4];
		*to++ = digits[from[i] & 15];
	}
	*to++ = '\n';
	*to = '\0';
	s->len += (int) (bytes * 2 + 1);
}
