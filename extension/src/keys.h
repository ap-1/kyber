/*
 * Row keys as the plugin holds them, included by decoder.c.
 *
 * A key's text, as the observer and compute_key write it, is each key column's binary form in hex
 * after its length: `8:0000002a`. Packed, each part is its length in a byte and then its bytes, half
 * the size. Equal texts pack equal and different texts differently, so packed keys compare as their
 * texts did. A text in any other form does not pack: a read set that holds one watches its table
 * whole, and a change whose key does not pack counts as a match.
 *
 * A read set's keys (KeySet) are its packed keys, sorted, in one allocation. Where every key has the
 * same parts at the same lengths, as a key of fixed-size columns does, the lengths are kept once and a
 * key is its bytes alone: 4 bytes for an int4 key, where a pointer and its own string took 32.
 */

/*
 * The seed of keys' hashes, drawn once for the process, so that whoever writes rows cannot choose keys
 * that pile into one chain of the index by key. It never changes after: every dictionary of the
 * process hashes with it.
 */
static uint64 key_seed;
static bool key_seed_drawn;

static void
draw_key_seed(void)
{
	if (key_seed_drawn)
		return;
	if (!pg_strong_random(&key_seed, sizeof(key_seed)))
		key_seed = (uint64) GetCurrentTimestamp() ^ ((uint64) MyProcPid << 32);
	key_seed_drawn = true;
}

static inline uint32
key_hash(const unsigned char *bytes, int len)
{
	return (uint32) hash_bytes_extended(bytes, len, key_seed);
}

#include "packed.h"

/* Packs a key's text, as pack_key_text does, with its hash for the dictionaries. */
static bool
pack_key(const char *text, size_t textlen, PackedKey *k)
{
	if (!pack_key_text(text, textlen, k))
		return false;
	k->hash = key_hash(k->bytes, k->len);
	return true;
}

/* Packed keys in the order a KeySet sorts them: by their bytes, a shorter one first where one begins the other. */
static int
packed_cmp(const unsigned char *a, int alen, const unsigned char *b, int blen)
{
	int			c = memcmp(a, b, Min(alen, blen));

	if (c)
		return c;
	return (alen > blen) - (alen < blen);
}

/*
 * A read set's keys: sorted, each once. Fixed, where every key has one shape: `width` bytes a key,
 * its parts' lengths kept once in `shape`, in the order of the packed keys, which is theirs. Otherwise
 * variable: `data` holds each key's offset in `pool`, sorted by key, and `pool` each key's packed
 * length in two bytes and its bytes, the keys taken out of the set left in place until they are half
 * of it.
 */
typedef struct KeySet
{
	uint32		n;
	uint32		room;			/* keys `data` has room for */
	int32		width;			/* fixed: a key's bytes; -1: variable */
	uint8		nshape;
	uint8		shape[INDEX_MAX_KEYS];
	char	   *data;
	char	   *pool;
	uint32		used;			/* bytes of the pool in use, the keys taken out included */
	uint32		size;			/* the pool's bytes */
	uint32		garbage;		/* the bytes of keys taken out */
} KeySet;

static inline const unsigned char *
keyset_fixed_at(const KeySet *ks, uint32 i)
{
	return (const unsigned char *) ks->data + (Size) i * ks->width;
}

static inline const unsigned char *
keyset_var_at(const KeySet *ks, uint32 i, int *len)
{
	uint32		off = ((const uint32 *) ks->data)[i];
	uint16		l;

	memcpy(&l, ks->pool + off, sizeof(l));
	*len = l;
	return (const unsigned char *) ks->pool + off + sizeof(l);
}

/* Where a key is in the set, or would go: true when it is there. A fixed set holds no key of another shape. */
static bool
keyset_find(const KeySet *ks, const PackedKey *k, const unsigned char *raw, uint32 *at)
{
	uint32		lo = 0;
	uint32		hi = ks->n;

	if (ks->width >= 0)
	{
		if (k->nparts != ks->nshape || memcmp(k->shape, ks->shape, ks->nshape) != 0)
		{
			*at = 0;
			return false;
		}
		while (lo < hi)
		{
			uint32		mid = lo + (hi - lo) / 2;
			int			c = memcmp(keyset_fixed_at(ks, mid), raw, ks->width);

			if (c == 0)
			{
				*at = mid;
				return true;
			}
			if (c < 0)
				lo = mid + 1;
			else
				hi = mid;
		}
	}
	else
	{
		while (lo < hi)
		{
			uint32		mid = lo + (hi - lo) / 2;
			int			len;
			const unsigned char *b = keyset_var_at(ks, mid, &len);
			int			c = packed_cmp(b, len, k->bytes, k->len);

			if (c == 0)
			{
				*at = mid;
				return true;
			}
			if (c < 0)
				lo = mid + 1;
			else
				hi = mid;
		}
	}
	*at = lo;
	return false;
}

static bool
keyset_has(const KeySet *ks, const PackedKey *k)
{
	unsigned char raw[PACKED_MAX];
	uint32		at;

	if (ks->n == 0)
		return false;
	if (ks->width >= 0)
	{
		if (k->nparts != ks->nshape)
			return false;
		packed_raw(k, raw);
	}
	return keyset_find(ks, k, raw, &at);
}

/* The i-th key, packed again. */
static void
keyset_get(const KeySet *ks, uint32 i, PackedKey *k)
{
	if (ks->width >= 0)
	{
		const unsigned char *raw = keyset_fixed_at(ks, i);
		int			p;
		int			o = 0;

		k->len = 0;
		for (p = 0; p < ks->nshape; p++)
		{
			k->bytes[k->len++] = ks->shape[p];
			memcpy(k->bytes + k->len, raw + o, ks->shape[p]);
			k->len += ks->shape[p];
			o += ks->shape[p];
		}
	}
	else
	{
		int			len;
		const unsigned char *b = keyset_var_at(ks, i, &len);

		memcpy(k->bytes, b, len);
		k->len = len;
	}
	packed_shape(k);
	k->hash = key_hash(k->bytes, k->len);
}

/* Appends a key's packed bytes to a variable set's pool, growing it: its offset. */
static uint32
keyset_pool_add(KeySet *ks, const unsigned char *b, int len, MemoryContext cxt)
{
	uint16		l = (uint16) len;
	uint32		need;
	uint32		off = ks->used;

	/* Offsets are 32 bits: 4 GB of one read set's keys, past any memory a worker gets. */
	if (ks->used > PG_UINT32_MAX / 2)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("kyber: more row keys in one read set than it holds")));
	need = ks->used + sizeof(l) + len;
	if (need > ks->size)
	{
		uint32		size = Max(need, Min(ks->size, PG_UINT32_MAX / 2) * 2);

		size = Max(size, 64);
		ks->pool = ks->pool ? repalloc_huge(ks->pool, size) : MemoryContextAllocHuge(cxt, size);
		ks->size = size;
	}
	memcpy(ks->pool + off, &l, sizeof(l));
	memcpy(ks->pool + off + sizeof(l), b, len);
	ks->used = need;
	return off;
}

/* A fixed set made variable, for a key of another shape. */
static void
keyset_to_variable(KeySet *ks, MemoryContext cxt)
{
	KeySet		v = {0};
	PackedKey	k;
	uint32		i;

	v.width = -1;
	v.room = Max(ks->n + 1, 4);
	v.data = MemoryContextAllocHuge(cxt, sizeof(uint32) * v.room);
	for (i = 0; i < ks->n; i++)
	{
		keyset_get(ks, i, &k);
		((uint32 *) v.data)[i] = keyset_pool_add(&v, k.bytes, k.len, cxt);
	}
	v.n = ks->n;
	if (ks->data)
		pfree(ks->data);
	*ks = v;
}

/* The pool again without the keys taken out, once they are half of it. The new pool is allocated before anything changes. */
static void
keyset_compact_pool(KeySet *ks, MemoryContext cxt)
{
	uint32		size = Max(ks->used - ks->garbage, 64);
	char	   *pool = MemoryContextAllocHuge(cxt, size);
	uint32		used = 0;
	uint32		i;

	for (i = 0; i < ks->n; i++)
	{
		uint32	   *off = &((uint32 *) ks->data)[i];
		uint16		l;

		memcpy(&l, ks->pool + *off, sizeof(l));
		memcpy(pool + used, ks->pool + *off, sizeof(l) + l);
		*off = used;
		used += sizeof(l) + l;
	}
	pfree(ks->pool);
	ks->pool = pool;
	ks->used = used;
	ks->size = size;
	ks->garbage = 0;
}

/* Adds a key: false when it was there. */
static bool
keyset_add(KeySet *ks, const PackedKey *k, MemoryContext cxt)
{
	unsigned char raw[PACKED_MAX];
	uint32		at;

	if (ks->n == 0 && ks->width >= 0)
	{
		/* An empty set takes the shape of its first key, and room for its width. */
		if (ks->data)
			pfree(ks->data);
		ks->data = NULL;
		ks->room = 0;
		ks->nshape = (uint8) k->nparts;
		memcpy(ks->shape, k->shape, k->nparts);
		ks->width = k->rawlen;
	}
	if (ks->width >= 0 && (k->nparts != ks->nshape || memcmp(k->shape, ks->shape, ks->nshape) != 0))
		keyset_to_variable(ks, cxt);
	if (ks->width >= 0)
		packed_raw(k, raw);
	if (keyset_find(ks, k, raw, &at))
		return false;
	if (ks->n == ks->room)
	{
		uint32		room = Max(ks->room * 2, 4);
		Size		each = ks->width >= 0 ? (Size) Max(ks->width, 1) : sizeof(uint32);

		ks->data = ks->data ? repalloc_huge(ks->data, each * room) : MemoryContextAllocHuge(cxt, each * room);
		ks->room = room;
	}
	if (ks->width >= 0)
	{
		memmove(ks->data + (Size) (at + 1) * ks->width, ks->data + (Size) at * ks->width, (Size) (ks->n - at) * ks->width);
		memcpy(ks->data + (Size) at * ks->width, raw, ks->width);
	}
	else
	{
		uint32		off = keyset_pool_add(ks, k->bytes, k->len, cxt);
		uint32	   *offs = (uint32 *) ks->data;

		memmove(offs + at + 1, offs + at, sizeof(uint32) * (ks->n - at));
		offs[at] = off;
	}
	ks->n++;
	return true;
}

/* Takes a key out: false when it was not there. */
static bool
keyset_remove(KeySet *ks, const PackedKey *k, MemoryContext cxt)
{
	unsigned char raw[PACKED_MAX];
	uint32		at;

	if (ks->n == 0)
		return false;
	if (ks->width >= 0)
	{
		if (k->nparts != ks->nshape)
			return false;
		packed_raw(k, raw);
	}
	if (!keyset_find(ks, k, raw, &at))
		return false;
	if (ks->width >= 0)
		memmove(ks->data + (Size) at * ks->width, ks->data + (Size) (at + 1) * ks->width, (Size) (ks->n - at - 1) * ks->width);
	else
	{
		uint32	   *offs = (uint32 *) ks->data;

		ks->garbage += sizeof(uint16) + k->len;
		memmove(offs + at, offs + at + 1, sizeof(uint32) * (ks->n - at - 1));
	}
	ks->n--;
	if (ks->width < 0 && ks->garbage > ks->used / 2)
		keyset_compact_pool(ks, cxt);
	/* Room follows the keys down as it does up, by halves: a shrinking repalloc moves at most. */
	if (ks->room > 16 && ks->n < ks->room / 4)
	{
		uint32		room = ks->room / 2;
		Size		each = ks->width >= 0 ? (Size) Max(ks->width, 1) : sizeof(uint32);

		ks->data = repalloc_huge(ks->data, each * room);
		ks->room = room;
	}
	return true;
}

/*
 * A read set's keys of one table as the observer writes them (pile_write), while they are read: what
 * is left of them, in hex.
 */
typedef struct KeyBlock
{
	uint32		n;
	int			nshape;			/* -1: each key its packed length in two bytes, and its packed bytes */
	uint8		shape[INDEX_MAX_KEYS];
	int32		width;			/* the shape's bytes */
	const char *at;
	const char *end;
} KeyBlock;

static bool
block_bytes(KeyBlock *b, unsigned char *out, Size n)
{
	const unsigned char *p = (const unsigned char *) b->at;
	uint8		bad = 0;
	Size		i;

	if ((Size) (b->end - b->at) < n * 2)
		return false;
	for (i = 0; i < n; i++)
	{
		uint8		hi = hex_digit[p[i * 2]];
		uint8		lo = hex_digit[p[i * 2 + 1]];

		bad |= (hi == 0) | (lo == 0);
		out[i] = (unsigned char) (((hi - 1) << 4) | ((lo - 1) & 15));
	}
	b->at += n * 2;
	return !bad;
}

/* Opens the block whose first line is `line`, its keys at *p, which moves past them: false for a malformed one. */
static bool
block_open(KeyBlock *b, const char *line, const char **p, const char *end)
{
	const char *s = line + 1;
	char	   *to;
	unsigned long len;

	memset(b, 0, sizeof(KeyBlock));
	b->n = (uint32) strtoul(s, &to, 10);
	if (to == s || *to++ != ' ' || b->n == 0)
		return false;
	if (*to == '-')
	{
		b->nshape = -1;
		to++;
	}
	else
		for (;;)
		{
			unsigned long part;

			s = to;
			part = strtoul(s, &to, 10);
			if (to == s || part > PG_UINT8_MAX || b->nshape == INDEX_MAX_KEYS)
				return false;
			b->shape[b->nshape++] = (uint8) part;
			b->width += (int32) part;
			if (*to != ',')
				break;
			to++;
		}
	/* Keys of no bytes are all one key, and a set holds a key once: the count is not taken for the room to make. */
	if (b->width + b->nshape > PACKED_MAX || (b->nshape >= 0 && b->width == 0 && b->n > 1) || *to++ != ' ')
		return false;
	s = to;
	len = strtoul(s, &to, 10);
	if (to == s || len > (Size) (end - *p) || (b->nshape >= 0 && len != (unsigned long) b->n * b->width * 2))
		return false;
	b->at = *p;
	b->end = *p += len;
	if (*p < end && **p == '\n')
		(*p)++;
	return true;
}

/* A block's next key, without its hash, for as many as it has: false for a malformed one. */
static bool
block_next(KeyBlock *b, PackedKey *k)
{
	if (b->nshape >= 0)
	{
		int			i;

		k->len = 0;
		for (i = 0; i < b->nshape; i++)
		{
			k->bytes[k->len++] = b->shape[i];
			if (!block_bytes(b, k->bytes + k->len, b->shape[i]))
				return false;
			k->len += b->shape[i];
		}
	}
	else
	{
		unsigned char two[sizeof(uint16)];
		uint16		l;
		int			i;
		int			parts = 0;

		if (!block_bytes(b, two, sizeof(two)))
			return false;
		memcpy(&l, two, sizeof(l));
		if (l == 0 || l > PACKED_MAX || !block_bytes(b, k->bytes, l))
			return false;
		for (i = 0; i < l && parts < INDEX_MAX_KEYS; parts++)
			i += 1 + k->bytes[i];
		if (i != l)
			return false;
		k->len = l;
	}
	packed_shape(k);
	return true;
}

/* A read set's keys, from the block they were written in: false for a malformed one, or one out of order. In the subscription's context. */
static bool
keyset_read(KeySet *out, KeyBlock *b, MemoryContext cxt)
{
	KeySet		ks = {0};
	uint32		i;

	ks.n = ks.room = b->n;
	if (b->nshape >= 0)
	{
		ks.width = b->width;
		ks.nshape = (uint8) b->nshape;
		memcpy(ks.shape, b->shape, b->nshape);
		ks.data = MemoryContextAllocHuge(cxt, (Size) Max(ks.width, 1) * ks.n);
		if (!block_bytes(b, (unsigned char *) ks.data, (Size) ks.width * ks.n))
			return false;
		for (i = 1; i < ks.n; i++)
			if (memcmp(keyset_fixed_at(&ks, i - 1), keyset_fixed_at(&ks, i), ks.width) >= 0)
				return false;
	}
	else
	{
		PackedKey	k;

		ks.width = -1;
		ks.size = (uint32) ((b->end - b->at) / 2);
		/* A key takes three bytes at least: no more is allocated than the block has. */
		if (ks.size / 3 < ks.n)
			return false;
		ks.data = MemoryContextAllocHuge(cxt, sizeof(uint32) * ks.n);
		ks.pool = MemoryContextAllocHuge(cxt, ks.size);
		for (i = 0; i < ks.n; i++)
		{
			int			len;
			const unsigned char *last = i ? keyset_var_at(&ks, i - 1, &len) : NULL;

			if (!block_next(b, &k) || (last && packed_cmp(last, len, k.bytes, k.len) >= 0))
				return false;
			((uint32 *) ks.data)[i] = keyset_pool_add(&ks, k.bytes, k.len, cxt);
		}
	}
	/* Whole, or not there: an error in an allocation, caught by a probe, leaves an empty set. */
	*out = ks;
	return b->at == b->end;
}
