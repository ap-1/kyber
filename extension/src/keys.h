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

/* A key's packed length, at most: a text shorter than KYBER_KEY_SIZE packs shorter. */
#define PACKED_MAX KYBER_KEY_SIZE

typedef struct PackedKey
{
	uint32		hash;
	int			len;
	int			nparts;
	uint8		shape[INDEX_MAX_KEYS];	/* each part's length */
	int			rawlen;			/* its parts' bytes, without their lengths */
	unsigned char bytes[PACKED_MAX];
} PackedKey;

/* Each hex digit's value plus one; 0 for any other byte, as an uppercase digit, which a canonical text never holds. */
static const uint8 hex_digit[256] = {
	['0'] = 1,['1'] = 2,['2'] = 3,['3'] = 4,['4'] = 5,['5'] = 6,['6'] = 7,['7'] = 8,['8'] = 9,['9'] = 10,
	['a'] = 11,['b'] = 12,['c'] = 13,['d'] = 14,['e'] = 15,['f'] = 16
};

/* A packed key's shape: its parts' lengths. */
static void
packed_shape(PackedKey *k)
{
	int			i = 0;

	k->nparts = 0;
	k->rawlen = 0;
	while (i < k->len)
	{
		uint8		part = k->bytes[i];

		k->shape[k->nparts++] = part;
		k->rawlen += part;
		i += 1 + part;
	}
}

/*
 * Packs a key's text, `<length>:<hex>` for each column, the length in decimal without leading zeros
 * and the hex in lowercase, as kyber_append_key_part writes them. False for a text in any other form,
 * of more parts than a key has columns, or of KYBER_KEY_SIZE or longer, which no read set holds.
 */
static bool
pack_key(const char *text, size_t textlen, PackedKey *k)
{
	const char *p = text;
	const char *end = text + textlen;
	int			len = 0;
	int			parts = 0;

	if (textlen >= KYBER_KEY_SIZE)
		return false;
	while (p < end)
	{
		const char *digits = p;
		size_t		n = 0;
		size_t		i;

		while (p < end && *p >= '0' && *p <= '9' && p - digits < 4)
			n = n * 10 + (*p++ - '0');
		if (p == digits || p == end || *p != ':' || (*digits == '0' && p - digits > 1) ||
			n % 2 != 0 || n / 2 > PG_UINT8_MAX || (size_t) (end - p - 1) < n || parts == INDEX_MAX_KEYS)
			return false;
		p++;
		k->bytes[len++] = (unsigned char) (n / 2);
		for (i = 0; i < n; i += 2)
		{
			uint8		hi = hex_digit[(unsigned char) p[i]];
			uint8		lo = hex_digit[(unsigned char) p[i + 1]];

			if (!hi || !lo)
				return false;
			k->bytes[len++] = (unsigned char) (((hi - 1) << 4) | (lo - 1));
		}
		p += n;
		parts++;
	}
	if (parts == 0)
		return false;
	k->len = len;
	packed_shape(k);
	k->hash = key_hash(k->bytes, k->len);
	return true;
}

/* A packed key's parts' bytes, without their lengths, into out. */
static void
packed_raw(const PackedKey *k, unsigned char *out)
{
	int			i = 0;
	int			o = 0;

	while (i < k->len)
	{
		uint8		part = k->bytes[i];

		memcpy(out + o, k->bytes + i + 1, part);
		o += part;
		i += 1 + part;
	}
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

static int
packed_ptr_cmp(const void *a, const void *b)
{
	const unsigned char *x = *(const unsigned char *const *) a;
	const unsigned char *y = *(const unsigned char *const *) b;
	uint16		xl,
				yl;

	memcpy(&xl, x, sizeof(xl));
	memcpy(&yl, y, sizeof(yl));
	return packed_cmp(x + sizeof(xl), xl, y + sizeof(yl), yl);
}

/*
 * A read set's keys, from the packed keys its parse read: each a length in two bytes and the packed
 * key, in a context the caller resets. Sorted, each once, in the subscription's context.
 */
static void
keyset_build(KeySet *out, unsigned char **keys, int n, MemoryContext cxt)
{
	PackedKey	pk;
	PackedKey  *k = &pk;
	KeySet		b = {0};
	KeySet	   *ks = &b;
	int			kept = 0;
	int			i;
	bool		fixed = true;

	/* Empty until the set is whole: an error in an allocation, caught by a probe, leaves an empty set. */
	memset(out, 0, sizeof(KeySet));
	if (n == 0)
		return;
	qsort(keys, n, sizeof(unsigned char *), packed_ptr_cmp);
	for (i = 0; i < n; i++)
		if (kept == 0 || packed_ptr_cmp(&keys[kept - 1], &keys[i]) != 0)
			keys[kept++] = keys[i];
	/* One shape for all, or none. */
	for (i = 0; i < kept && fixed; i++)
	{
		uint16		l;

		memcpy(&l, keys[i], sizeof(l));
		memcpy(k->bytes, keys[i] + sizeof(l), l);
		k->len = l;
		packed_shape(k);
		if (i == 0)
		{
			ks->nshape = (uint8) k->nparts;
			memcpy(ks->shape, k->shape, ks->nshape);
			ks->width = k->rawlen;
		}
		else
			fixed = k->nparts == ks->nshape && memcmp(k->shape, ks->shape, ks->nshape) == 0;
	}
	ks->room = kept;
	if (fixed)
	{
		ks->data = MemoryContextAllocHuge(cxt, (Size) Max(ks->width, 1) * kept);
		for (i = 0; i < kept; i++)
		{
			uint16		l;

			memcpy(&l, keys[i], sizeof(l));
			memcpy(k->bytes, keys[i] + sizeof(l), l);
			k->len = l;
			packed_shape(k);
			packed_raw(k, (unsigned char *) ks->data + (Size) i * ks->width);
		}
	}
	else
	{
		uint32		total = 0;

		ks->width = -1;
		ks->nshape = 0;
		for (i = 0; i < kept; i++)
		{
			uint16		l;

			memcpy(&l, keys[i], sizeof(l));
			total += sizeof(l) + l;
		}
		ks->data = MemoryContextAllocHuge(cxt, sizeof(uint32) * kept);
		ks->pool = MemoryContextAllocHuge(cxt, total);
		ks->size = total;
		for (i = 0; i < kept; i++)
		{
			uint16		l;

			memcpy(&l, keys[i], sizeof(l));
			((uint32 *) ks->data)[i] = keyset_pool_add(ks, keys[i] + sizeof(l), l, cxt);
		}
	}
	ks->n = kept;
	*out = b;
}

/* A key as a parse keeps it until keyset_build: its packed length in two bytes, then the key. */
static unsigned char *
packed_copy(const PackedKey *k)
{
	uint16		l = (uint16) k->len;
	unsigned char *out = palloc(sizeof(l) + k->len);

	memcpy(out, &l, sizeof(l));
	memcpy(out + sizeof(l), k->bytes, k->len);
	return out;
}

