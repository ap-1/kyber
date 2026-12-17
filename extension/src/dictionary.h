/*
 * The index by key, included by decoder.c.
 *
 * The index by key (Dictionary) is per relation, for the read sets indexed on it: each key they hold,
 * once, with the read sets that hold it. A read set there has a number of its own on the relation
 * (Watcher.widx); a key held by one has that number, and a key held by several has a set of them, a
 * sorted array or a bitmap, whichever is smaller. A change looks up its row's key there and checks
 * those read sets. The keys are compared whole, so a hash that collides costs a comparison, never a
 * miss. A dictionary whose keys or read sets have fallen below a quarter of its room is made again,
 * smaller, in a context of its own, so that what the worker holds follows what its queries hold.
 */

struct ChangeView;

/*
 * The index by key. Slot 0 is no slot, and so is watcher 0. A slot's owner is one read set's number,
 * or OWNERS and the number of a set of them, or FREE for a slot on the free list.
 */
#define OWNERS 0x80000000U
#define FREE_SLOT 0xFFFFFFFFU
#define KEY_INLINE 22

/* A free entry of a table of pointers holds the next free one's number, shifted, its low bit set: no pointer's is. */
#define FREE_LINK(n) ((void *) (((uintptr_t) (n) << 1) | 1))
#define IS_FREE_LINK(p) (((uintptr_t) (p) & 1) != 0)
#define FREE_NEXT(p) ((uint32) ((uintptr_t) (p) >> 1))

typedef struct KeySlot
{
	uint32		next;			/* the next in its chain, or on the free list */
	uint32		owner;
	union
	{
		struct
		{
			uint16		len;
			unsigned char bytes[KEY_INLINE];
		}			in;
		struct
		{
			uint16		len;
			unsigned char *bytes;
		}			out;
	}			key;
} KeySlot;

StaticAssertDecl(sizeof(KeySlot) == 32, "a key's slot is 32 bytes");

/* The read sets that hold a key, more than one: their numbers sorted, or a bit for each number. */
typedef struct OwnerSet
{
	uint32		count;
	uint32		room;			/* numbers the array has room for, or the bitmap's 64-bit words */
	bool		bitmap;
	uint64		words[FLEXIBLE_ARRAY_MEMBER];
} OwnerSet;

typedef struct Dictionary
{
	MemoryContext cxt;
	Size		bytes;			/* counted in State.key_bytes */
	uint32		capacity;		/* slots, and chains: a power of two */
	uint32		live;
	uint32		free_id;
	uint32	   *heads;
	KeySlot    *slots;
	Watcher   **watchers;		/* by number; a free number's entry is a FREE_LINK */
	uint32		nwatchers;
	uint32		wroom;
	uint32		free_widx;
	OwnerSet  **sets;			/* by number, likewise */
	uint32		sroom;
	uint32		free_set;
} Dictionary;

static inline const unsigned char *
slot_bytes(const KeySlot *s)
{
	return s->key.in.len <= KEY_INLINE ? s->key.in.bytes : s->key.out.bytes;
}

static uint32
dict_find(const Dictionary *d, const PackedKey *k)
{
	uint32		id;

	if (d == NULL || d->capacity == 0)
		return 0;
	for (id = d->heads[k->hash & (d->capacity - 1)]; id; id = d->slots[id].next)
	{
		const KeySlot *s = &d->slots[id];

		if (s->key.in.len == k->len && memcmp(slot_bytes(s), k->bytes, k->len) == 0)
			return id;
	}
	return 0;
}

/*
 * Posting a read set's keys, or taking them back, looks each up in a table far larger than the
 * processor's caches, in the order of the keys, which is no order there: nearly every lookup waits for
 * memory, twice, for its chain's head and for its slot. So the next KEYS_AHEAD keys are asked for
 * together, and the waits overlap.
 */
#define KEYS_AHEAD 16

#if defined(__GNUC__)
#define ask_for(p) __builtin_prefetch(p)
#else
#define ask_for(p) ((void) (p))
#endif

/* The next keys of a set, from the i-th, at most KEYS_AHEAD of them, into `k`, their slots asked for: how many. */
static int
keys_ahead(const Dictionary *d, const KeySet *ks, uint32 i, PackedKey *k)
{
	int			n = (int) Min(ks->n - i, KEYS_AHEAD);
	int			j;

	for (j = 0; j < n; j++)
	{
		keyset_get(ks, i + j, &k[j]);
		if (d->capacity)
			ask_for(&d->heads[k[j].hash & (d->capacity - 1)]);
	}
	for (j = 0; j < n && d->capacity; j++)
		ask_for(&d->slots[d->heads[k[j].hash & (d->capacity - 1)]]);
	return n;
}

/*
 * Twice the slots and chains, every slot being in use. Nothing changes until both are allocated: an
 * error there, caught by a probe, leaves the dictionary as it was.
 */
static void
dict_grow(Dictionary *d)
{
	uint32		old = d->capacity;
	uint32		capacity = old ? old * 2 : 16;
	uint32	   *heads;
	uint32		i;

	/* Slot ids stay below FREE_SLOT: 2^31 slots are 64 GB, past any memory a worker gets. */
	if (old >= (uint32) 1 << 30)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("kyber: more distinct row keys on one table than the index by key holds")));
	heads = MemoryContextAllocExtended(d->cxt, sizeof(uint32) * capacity, MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);
	d->slots = old ? repalloc_huge(d->slots, sizeof(KeySlot) * capacity) :
		MemoryContextAllocHuge(d->cxt, sizeof(KeySlot) * capacity);
	if (old)
		pfree(d->heads);
	d->heads = heads;
	d->capacity = capacity;
	for (i = 1; i < old; i++)
	{
		KeySlot    *s = &d->slots[i];
		uint32	   *head = &d->heads[key_hash(slot_bytes(s), s->key.in.len) & (d->capacity - 1)];

		s->next = *head;
		*head = i;
	}
	for (i = d->capacity - 1; i >= Max(old, 1); i--)
	{
		d->slots[i].owner = FREE_SLOT;
		d->slots[i].next = d->free_id;
		d->free_id = i;
	}
}

/* A number for a read set, among those of the dictionary's relation. */
static uint32
dict_add_watcher(Dictionary *d, Watcher *w)
{
	uint32		widx;

	if (d->free_widx == 0)
	{
		uint32		old = d->wroom;
		uint32		i;

		uint32		room = old ? old * 2 : 8;

		d->watchers = old ? repalloc_huge(d->watchers, sizeof(Watcher *) * room) :
			MemoryContextAllocHuge(d->cxt, sizeof(Watcher *) * room);
		d->wroom = room;
		for (i = d->wroom - 1; i >= Max(old, 1); i--)
		{
			d->watchers[i] = FREE_LINK(d->free_widx);
			d->free_widx = i;
		}
	}
	widx = d->free_widx;
	d->free_widx = FREE_NEXT(d->watchers[widx]);
	d->watchers[widx] = w;
	d->nwatchers++;
	return widx;
}

static void
dict_remove_watcher(Dictionary *d, uint32 widx)
{
	d->watchers[widx] = FREE_LINK(d->free_widx);
	d->free_widx = widx;
	d->nwatchers--;
}

static uint32
dict_add_set(Dictionary *d, OwnerSet *set)
{
	uint32		n;

	if (d->free_set == 0)
	{
		uint32		old = d->sroom;
		uint32		i;

		uint32		room = old ? old * 2 : 8;

		d->sets = old ? repalloc_huge(d->sets, sizeof(OwnerSet *) * room) :
			MemoryContextAllocHuge(d->cxt, sizeof(OwnerSet *) * room);
		d->sroom = room;
		for (i = d->sroom - 1; i >= Max(old, 1); i--)
		{
			d->sets[i] = FREE_LINK(d->free_set);
			d->free_set = i;
		}
	}
	n = d->free_set;
	d->free_set = FREE_NEXT(d->sets[n]);
	d->sets[n] = set;
	return n;
}

static void
dict_remove_set(Dictionary *d, uint32 n)
{
	pfree(d->sets[n]);
	d->sets[n] = FREE_LINK(d->free_set);
	d->free_set = n;
}

static inline uint32 *
set_array(OwnerSet *set)
{
	return (uint32 *) set->words;
}

/* Where a number is in an array of them, or would go. */
static bool
set_array_find(OwnerSet *set, uint32 widx, uint32 *at)
{
	uint32	   *a = set_array(set);
	uint32		lo = 0;
	uint32		hi = set->count;

	while (lo < hi)
	{
		uint32		mid = lo + (hi - lo) / 2;

		if (a[mid] == widx)
		{
			*at = mid;
			return true;
		}
		if (a[mid] < widx)
			lo = mid + 1;
		else
			hi = mid;
	}
	*at = lo;
	return false;
}

/* The words a bitmap needs for numbers up to widx. */
static inline uint32
bitmap_words(uint32 widx)
{
	return widx / 64 + 1;
}

static OwnerSet *
set_alloc(Dictionary *d, bool bitmap, uint32 room)
{
	Size		bytes = offsetof(OwnerSet, words) + (bitmap ? sizeof(uint64) * room : sizeof(uint32) * room);
	OwnerSet   *set = MemoryContextAllocExtended(d->cxt, bytes, MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);

	set->bitmap = bitmap;
	set->room = room;
	return set;
}

/*
 * A set as an array or a bitmap, whichever its numbers fit in fewer bytes, by half at least, so that
 * a set near the line does not change back and forth: a new set, or the same. The set functions free
 * only the sets they made along the way, never the one they were given, which the caller replaces
 * once they have returned: an error in one, caught by a probe, leaves the dictionary's sets whole.
 */
static OwnerSet *
set_reshape(Dictionary *d, OwnerSet *set)
{
	uint32		top;
	Size		as_array;
	Size		as_bitmap;
	OwnerSet   *out;
	uint32		i;

	if (set->bitmap)
	{
		for (top = set->room; top > 0 && set->words[top - 1] == 0; top--)
			;
		as_bitmap = sizeof(uint64) * top;
	}
	else
	{
		top = set->count ? bitmap_words(set_array(set)[set->count - 1]) : 0;
		as_bitmap = sizeof(uint64) * top;
	}
	as_array = sizeof(uint32) * set->count;
	if (set->bitmap ? as_array * 2 > as_bitmap : as_bitmap * 2 > as_array)
		return set;
	out = set_alloc(d, !set->bitmap, set->bitmap ? Max(set->count, 4) : top);
	out->count = set->count;
	if (set->bitmap)
	{
		uint32		n = 0;

		for (i = 0; i < top; i++)
		{
			uint64		word = set->words[i];

			while (word)
			{
				int			bit = pg_rightmost_one_pos64(word);

				set_array(out)[n++] = i * 64 + bit;
				word &= word - 1;
			}
		}
	}
	else
		for (i = 0; i < set->count; i++)
			out->words[set_array(set)[i] / 64] |= UINT64CONST(1) << (set_array(set)[i] % 64);
	return out;
}

/* A set made along the way, reshaped: the one made along the way freed if the reshape replaced it. */
static OwnerSet *
set_settle(Dictionary *d, OwnerSet *made, const OwnerSet *given)
{
	OwnerSet   *out = set_reshape(d, made);

	if (out != made && made != given)
		pfree(made);
	return out;
}

static bool
set_has(OwnerSet *set, uint32 widx)
{
	uint32		at;

	if (set->bitmap)
		return widx / 64 < set->room && (set->words[widx / 64] >> (widx % 64)) & 1;
	return set_array_find(set, widx, &at);
}

/* Adds a number the set does not hold: the set, or a new one in its place. */
static OwnerSet *
set_add(Dictionary *d, OwnerSet *given, uint32 widx)
{
	OwnerSet   *set = given;
	uint32		at;

	if (set->bitmap)
	{
		if (widx / 64 >= set->room)
		{
			uint32		room = Max(bitmap_words(widx), set->room * 2);
			OwnerSet   *grown = set_alloc(d, true, room);

			memcpy(grown->words, set->words, sizeof(uint64) * set->room);
			grown->count = set->count;
			set = grown;
		}
		set->words[widx / 64] |= UINT64CONST(1) << (widx % 64);
		set->count++;
		return set_settle(d, set, given);
	}
	if (set_array_find(set, widx, &at))
		return set;
	if (set->count == set->room)
	{
		OwnerSet   *grown = set_alloc(d, false, set->room * 2);

		memcpy(set_array(grown), set_array(set), sizeof(uint32) * set->count);
		grown->count = set->count;
		set = grown;
	}
	memmove(set_array(set) + at + 1, set_array(set) + at, sizeof(uint32) * (set->count - at));
	set_array(set)[at] = widx;
	set->count++;
	return set_settle(d, set, given);
}

/* Takes out a number the set holds: the set, or a new one in its place. */
static OwnerSet *
set_remove(Dictionary *d, OwnerSet *given, uint32 widx)
{
	OwnerSet   *set = given;
	uint32		at;

	if (set->bitmap)
	{
		set->words[widx / 64] &= ~(UINT64CONST(1) << (widx % 64));
		set->count--;
	}
	else
	{
		if (!set_array_find(set, widx, &at))
			return set;
		memmove(set_array(set) + at, set_array(set) + at + 1, sizeof(uint32) * (set->count - at - 1));
		set->count--;
		if (set->count > 1 && set->room > 8 && set->count < set->room / 4)
		{
			OwnerSet   *shrunk = set_alloc(d, false, set->room / 2);

			memcpy(set_array(shrunk), set_array(set), sizeof(uint32) * set->count);
			shrunk->count = set->count;
			set = shrunk;
		}
	}
	/* A set of one is the caller's to take apart, with nothing allocated after the number went. */
	if (set->count <= 1)
		return set;
	return set_settle(d, set, given);
}

/* A set's entry given what a set function returned for it. */
static void
set_replace(Dictionary *d, uint32 n, OwnerSet *out)
{
	if (out != d->sets[n])
	{
		pfree(d->sets[n]);
		d->sets[n] = out;
	}
}

/* The lowest number in a set. */
static uint32
set_first(OwnerSet *set)
{
	uint32		i;

	if (!set->bitmap)
		return set_array(set)[0];
	for (i = 0; set->words[i] == 0; i++)
		;
	return i * 64 + pg_rightmost_one_pos64(set->words[i]);
}

/* A read set holds a key: false when it did already. */
static bool
dict_post(Dictionary *d, uint32 widx, const PackedKey *k)
{
	uint32		id = dict_find(d, k);
	KeySlot    *s;

	if (id == 0)
	{
		uint32	   *head;
		unsigned char *out = NULL;

		/* What can fail comes before the slot is taken. */
		if (d->free_id == 0)
			dict_grow(d);
		if (k->len > KEY_INLINE)
		{
			out = MemoryContextAlloc(d->cxt, k->len);
			memcpy(out, k->bytes, k->len);
		}
		id = d->free_id;
		s = &d->slots[id];
		d->free_id = s->next;
		head = &d->heads[k->hash & (d->capacity - 1)];
		s->next = *head;
		*head = id;
		s->owner = widx;
		s->key.in.len = (uint16) k->len;
		if (out)
			s->key.out.bytes = out;
		else
			memcpy(s->key.in.bytes, k->bytes, k->len);
		d->live++;
		return true;
	}
	s = &d->slots[id];
	if (!(s->owner & OWNERS))
	{
		OwnerSet   *set;
		uint32		first = s->owner;

		if (first == widx)
			return false;
		set = set_alloc(d, false, 4);
		set_array(set)[0] = Min(first, widx);
		set_array(set)[1] = Max(first, widx);
		set->count = 2;
		set = set_settle(d, set, NULL);
		/* dict_add_set can move the slots no more than the sets: s stays put. */
		s->owner = OWNERS | dict_add_set(d, set);
		return true;
	}
	{
		uint32		n = s->owner & ~OWNERS;

		if (set_has(d->sets[n], widx))
			return false;
		set_replace(d, n, set_add(d, d->sets[n], widx));
	}
	return true;
}

/* A read set no longer holds a key: false when it did not. */
static bool
dict_unpost(Dictionary *d, uint32 widx, const PackedKey *k)
{
	uint32		id = dict_find(d, k);
	KeySlot    *s;

	if (id == 0)
		return false;
	s = &d->slots[id];
	if (s->owner & OWNERS)
	{
		uint32		n = s->owner & ~OWNERS;
		OwnerSet   *set = d->sets[n];

		if (!set_has(set, widx))
			return false;
		set_replace(d, n, set_remove(d, set, widx));
		if (d->sets[n]->count == 1)
		{
			s->owner = set_first(d->sets[n]);
			dict_remove_set(d, n);
		}
		return true;
	}
	if (s->owner != widx)
		return false;
	{
		uint32	   *link = &d->heads[k->hash & (d->capacity - 1)];

		while (*link != id)
			link = &d->slots[*link].next;
		*link = s->next;
	}
	if (s->key.in.len > KEY_INLINE)
		pfree(s->key.out.bytes);
	s->owner = FREE_SLOT;
	s->next = d->free_id;
	d->free_id = id;
	d->live--;
	return true;
}

/* Every read set that holds the key in slot id, checked against a change. */
static void check(State *st, Watcher *w, struct ChangeView *v);

static void
dict_check_owners(State *st, Dictionary *d, uint32 id, struct ChangeView *v)
{
	uint32		owner = d->slots[id].owner;
	OwnerSet   *set;
	uint32		i;

	/*
	 * A check can learn a key of its read set, which can move the slots and the table of sets, but
	 * adds to no set but that key's: the read sets here already hold this one.
	 */
	if (!(owner & OWNERS))
	{
		check(st, d->watchers[owner], v);
		return;
	}
	set = d->sets[owner & ~OWNERS];
	if (!set->bitmap)
	{
		for (i = 0; i < set->count; i++)
			check(st, d->watchers[set_array(set)[i]], v);
		return;
	}
	for (i = 0; i < set->room; i++)
	{
		uint64		word = set->words[i];

		while (word)
		{
			check(st, d->watchers[i * 64 + pg_rightmost_one_pos64(word)], v);
			word &= word - 1;
		}
	}
}

/*
 * The dictionary made again in a context of its own, its slots and numbers as many as it holds and
 * no more, once they are below a quarter of their room. A read set's number changes, in the order
 * of the numbers, so that a set's array stays sorted.
 */
static Dictionary *
dict_compact(Dictionary *d)
{
	/* A child of the old one's until it is whole, so that an error leaves nothing behind. */
	MemoryContext cxt = AllocSetContextCreate(d->cxt, "kyber row keys", ALLOCSET_SMALL_SIZES);
	Dictionary *n = MemoryContextAllocZero(cxt, sizeof(Dictionary));
	/* In the old dictionary's context, which goes at the end. */
	uint32	   *renumber = MemoryContextAllocExtended(d->cxt, sizeof(uint32) * Max(d->wroom, 1), MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);
	PackedKey	pk;
	PackedKey  *k = &pk;
	uint32		i;

	n->cxt = cxt;
	for (i = 1; i < d->wroom; i++)
	{
		Watcher    *w = d->watchers[i];

		if (IS_FREE_LINK(w))
			continue;
		renumber[i] = dict_add_watcher(n, w);
	}
	for (i = 1; i < d->capacity; i++)
	{
		KeySlot    *s = &d->slots[i];

		if (s->owner == FREE_SLOT)
			continue;
		k->len = s->key.in.len;
		memcpy(k->bytes, slot_bytes(s), k->len);
		k->hash = key_hash(k->bytes, k->len);
		if (!(s->owner & OWNERS))
			dict_post(n, renumber[s->owner], k);
		else
		{
			OwnerSet   *set = d->sets[s->owner & ~OWNERS];
			uint32		j;

			if (!set->bitmap)
				for (j = 0; j < set->count; j++)
					dict_post(n, renumber[set_array(set)[j]], k);
			else
				for (j = 0; j < set->room; j++)
				{
					uint64		word = set->words[j];

					while (word)
					{
						dict_post(n, renumber[j * 64 + pg_rightmost_one_pos64(word)], k);
						word &= word - 1;
					}
				}
		}
	}
	/* Nothing below can fail: an error above leaves the read sets on the old dictionary, whole. */
	for (i = 1; i < d->wroom; i++)
		if (!IS_FREE_LINK(d->watchers[i]))
			d->watchers[i]->widx = renumber[i];
	MemoryContextSetParent(cxt, MemoryContextGetParent(d->cxt));
	MemoryContextDelete(d->cxt);
	return n;
}

static bool
dict_sparse(const Dictionary *d)
{
	return (d->capacity > 64 && d->live < d->capacity / 4) ||
		(d->wroom > 64 && d->nwatchers < d->wroom / 4);
}
