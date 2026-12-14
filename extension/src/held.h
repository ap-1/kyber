/*
 * The rows a live query holds on the delta path, found by place and by key in time that does not grow
 * with the result: included by delta.c.
 *
 * Each row is in a slot that does not move while the row is held, so what finds a row (its key's chain,
 * its joined rows' keys' chains) points at it however many rows come and go before it.
 *
 * HeldOrder is the result's order: the slots in blocks of up to HELD_BLOCK, the blocks in order, a
 * Fenwick tree over their counts, and each slot's block. A place gives its slot, and a slot its place, by
 * a search of the tree and of one block; a row goes in or out by moving the slots of one block. A block
 * that fills splits in two, and one that empties below a quarter merges with a neighbour that has room;
 * either renumbers the blocks after it, a cost of the blocks' count, at most once per HELD_BLOCK / 4 rows
 * the block took in or gave up since it was made.
 *
 * HeldChain finds slots by a hash: a chain of slots per bucket, the buckets doubling as the slots
 * outgrow them.
 *
 * What a call allocates it allocates before it changes anything, so an error leaves the structure as
 * it was before that call.
 */

/* A block's slots at most: with its count and room, 1 kB, a size Postgres's allocator rounds to nothing. */
#define HELD_BLOCK 254
/* How full a block is made, and how full two merged may be: room for rows to come before it splits. */
#define HELD_FILL (HELD_BLOCK * 3 / 4)
/*
 * The room a result's one block starts with where its rows need less, so a short result's order is
 * bytes, not a kilobyte. It grows to 2 * room + 2 as rows come, 6, 14, 30 and on to HELD_BLOCK, each a
 * size the allocator rounds to nothing.
 */
#define HELD_FIRST 6
#define HELD_GROW(room) Min(HELD_BLOCK, (room) * 2 + 2)

typedef struct HeldBlock
{
	int32		n;
	int32		room;			/* HELD_BLOCK in an order of more than one block */
	int32		slot[FLEXIBLE_ARRAY_MEMBER];
} HeldBlock;

static inline HeldBlock *
held_block_alloc(MemoryContext cxt, int32 room)
{
	HeldBlock  *b = MemoryContextAlloc(cxt, offsetof(HeldBlock, slot) + sizeof(int32) * room);

	b->n = 0;
	b->room = room;
	return b;
}

/* An order, in the memory its arrays are in, which `of` always is. */
typedef struct HeldOrder
{
	int32		nrows;
	int32		nblocks;		/* blocks in the order */
	int32		room;			/* the block ids block, order, place, spare and tree have room for */
	int32		nids;			/* block ids handed out, some of them spare */
	int32		nspare;
	int32		slot_room;		/* the slots `of` has room for */
	int32		nfree;			/* slots let go, linked through `of` from free */
	int32		free;
	HeldBlock **block;			/* by id; NULL for a spare id */
	int32	   *order;			/* block ids in the result's order */
	int32	   *place;			/* each block id's index in order */
	int32	   *spare;			/* ids no block has */
	int32	   *tree;			/* a Fenwick tree over order's counts, tree[1..nblocks] */
	int32	   *of;				/* each slot's block id; below zero for a slot no row is in, -2 - the next free one */
} HeldOrder;

static void
held_tree_build(HeldOrder *o)
{
	int32		i;

	for (i = 1; i <= o->nblocks; i++)
		o->tree[i] = o->block[o->order[i - 1]]->n;
	for (i = 1; i <= o->nblocks; i++)
	{
		int32		j = i + (i & -i);

		if (j <= o->nblocks)
			o->tree[j] += o->tree[i];
	}
}

static inline void
held_tree_add(HeldOrder *o, int32 at, int32 delta)
{
	int32		i;

	for (i = at + 1; i <= o->nblocks; i += i & -i)
		o->tree[i] += delta;
}

/* The rows of the first `nblocks` blocks in order. */
static inline int32
held_tree_prefix(const HeldOrder *o, int32 nblocks)
{
	int32		s = 0;
	int32		i;

	for (i = nblocks; i > 0; i -= i & -i)
		s += o->tree[i];
	return s;
}

/* The index in order of the block that holds place p (0 <= p < nrows), and the rows before that block. */
static inline int32
held_tree_find(const HeldOrder *o, int32 p, int32 *before)
{
	int32		at = 0;
	int32		s = 0;
	int32		step = 1;

	while (step * 2 <= o->nblocks)
		step *= 2;
	for (; step > 0; step /= 2)
		if (at + step <= o->nblocks && s + o->tree[at + step] <= p)
		{
			at += step;
			s += o->tree[at];
		}
	*before = s;
	return at;
}

/* Room for `need` block ids. */
static void
held_order_room(HeldOrder *o, int32 need)
{
	int32		room;

	if (need <= o->room)
		return;
	room = Max(need, o->room * 2);
	o->block = repalloc(o->block, sizeof(HeldBlock *) * room);
	o->order = repalloc(o->order, sizeof(int32) * room);
	o->place = repalloc(o->place, sizeof(int32) * room);
	o->spare = repalloc(o->spare, sizeof(int32) * room);
	o->tree = repalloc(o->tree, sizeof(int32) * (room + 1));
	o->room = room;
}

/* Room for slots 0..slot_room-1. */
static void
held_order_slot_room(HeldOrder *o, int32 slot_room)
{
	int32		i;

	if (slot_room <= o->slot_room)
		return;
	o->of = repalloc(o->of, sizeof(int32) * slot_room);
	for (i = o->slot_room; i < slot_room; i++)
		o->of[i] = -1;
	o->slot_room = slot_room;
}

/* A slot let go, out of the order, for a row to take again. */
static inline void
held_free_push(HeldOrder *o, int32 slot)
{
	Assert(o->of[slot] < 0);
	o->of[slot] = -2 - o->free;
	o->free = slot;
	o->nfree++;
}

/* The slot a row takes next, once it holds that row's values: one let go, or -1 for none. */
static inline int32
held_free_peek(const HeldOrder *o)
{
	return o->free;
}

static inline void
held_free_pop(HeldOrder *o)
{
	int32		slot = o->free;

	Assert(slot >= 0 && o->nfree > 0);
	o->free = -2 - o->of[slot];
	o->of[slot] = -1;
	o->nfree--;
}

/*
 * An order of these slots, in this order, in `cxt`, with room for slots 0..slot_room-1. `o` is
 * filled in place, and only the caller's publishing it makes it used: an error partway leaves what
 * was allocated to `cxt`.
 */
static void
held_order_build(HeldOrder *o, MemoryContext cxt, const int32 *slots, int32 n, int32 slot_room)
{
	int32		nblocks = Max(1, (n + HELD_FILL - 1) / HELD_FILL);
	int32		room = Max(4, nblocks * 2);
	int32		b,
				i;

	memset(o, 0, sizeof(*o));
	o->free = -1;
	o->block = MemoryContextAllocZero(cxt, sizeof(HeldBlock *) * room);
	o->order = MemoryContextAlloc(cxt, sizeof(int32) * room);
	o->place = MemoryContextAlloc(cxt, sizeof(int32) * room);
	o->spare = MemoryContextAlloc(cxt, sizeof(int32) * room);
	o->tree = MemoryContextAlloc(cxt, sizeof(int32) * (room + 1));
	o->of = MemoryContextAlloc(cxt, sizeof(int32) * Max(slot_room, 1));
	for (b = 0; b < nblocks; b++)
	{
		int32		r = HELD_BLOCK;

		if (nblocks == 1)
			for (r = HELD_FIRST; r < n + 1 && r < HELD_BLOCK; r = HELD_GROW(r))
				;
		o->block[b] = held_block_alloc(cxt, r);
	}
	o->room = room;
	o->slot_room = Max(slot_room, 1);
	for (i = 0; i < o->slot_room; i++)
		o->of[i] = -1;
	for (b = 0; b < nblocks; b++)
	{
		HeldBlock  *blk = o->block[b];
		int32		from = b * HELD_FILL;

		blk->n = Min(HELD_FILL, n - from);
		if (blk->n < 0)
			blk->n = 0;
		for (i = 0; i < blk->n; i++)
		{
			blk->slot[i] = slots[from + i];
			o->of[slots[from + i]] = b;
		}
		o->order[b] = b;
		o->place[b] = b;
	}
	o->nblocks = nblocks;
	o->nids = nblocks;
	o->nrows = n;
	held_tree_build(o);
}

/* The slot at place p (0 <= p < nrows). */
static inline int32
held_at(const HeldOrder *o, int32 p)
{
	int32		before;
	int32		at = held_tree_find(o, p, &before);

	return o->block[o->order[at]]->slot[p - before];
}

/* A slot's index in its block. */
static inline int32
held_index_in(const HeldBlock *b, int32 slot)
{
	int32		i;

	for (i = 0; i < b->n; i++)
		if (b->slot[i] == slot)
			return i;
	Assert(false);
	return -1;
}

/* The place of a slot a row is in. */
static inline int32
held_place(const HeldOrder *o, int32 slot)
{
	int32		id = o->of[slot];

	Assert(id >= 0);
	return held_tree_prefix(o, o->place[id]) + held_index_in(o->block[id], slot);
}

/* Takes the block at index `at` in order out of it, its id spare. */
static void
held_drop_block(HeldOrder *o, int32 at)
{
	int32		id = o->order[at];
	int32		i;

	pfree(o->block[id]);
	o->block[id] = NULL;
	o->spare[o->nspare++] = id;
	memmove(&o->order[at], &o->order[at + 1], sizeof(int32) * (o->nblocks - at - 1));
	o->nblocks--;
	for (i = at; i < o->nblocks; i++)
		o->place[o->order[i]] = i;
	held_tree_build(o);
}

/* Takes a slot's row out of the order. Allocates nothing. */
static void
held_remove(HeldOrder *o, int32 slot)
{
	int32		id = o->of[slot];
	HeldBlock  *b = o->block[id];
	int32		at = o->place[id];
	int32		i = held_index_in(b, slot);

	memmove(&b->slot[i], &b->slot[i + 1], sizeof(int32) * (b->n - i - 1));
	b->n--;
	o->nrows--;
	o->of[slot] = -1;
	held_tree_add(o, at, -1);
	if (o->nblocks == 1)
		return;
	if (b->n == 0)
	{
		held_drop_block(o, at);
		return;
	}
	if (b->n < HELD_BLOCK / 4)
	{
		/* Into the block before it, or the one after it into it, where the two fit in one. */
		HeldBlock  *prev = at > 0 ? o->block[o->order[at - 1]] : NULL;
		HeldBlock  *next = at + 1 < o->nblocks ? o->block[o->order[at + 1]] : NULL;
		int32		first = -1;

		if (prev != NULL && prev->n + b->n <= Min(HELD_FILL, prev->room))
			first = at - 1;
		else if (next != NULL && next->n + b->n <= Min(HELD_FILL, b->room))
			first = at;
		if (first >= 0)
		{
			HeldBlock  *f = o->block[o->order[first]];
			HeldBlock  *s = o->block[o->order[first + 1]];
			int32		fid = o->order[first];

			for (i = 0; i < s->n; i++)
			{
				f->slot[f->n + i] = s->slot[i];
				o->of[s->slot[i]] = fid;
			}
			f->n += s->n;
			s->n = 0;
			held_drop_block(o, first + 1);
		}
	}
}

/*
 * Puts a slot's row in at place p (0 <= p <= nrows). The slot needs room in `of`
 * (held_order_slot_room). A block short of HELD_BLOCK grows, and a full one splits, what it needs
 * allocated before anything moves.
 */
static void
held_insert(HeldOrder *o, int32 p, int32 slot)
{
	int32		at;
	int32		before;
	int32		i;
	HeldBlock  *b;

	Assert(slot >= 0 && slot < o->slot_room && o->of[slot] < 0);
	if (p == o->nrows)
	{
		at = o->nblocks - 1;
		before = o->nrows - o->block[o->order[at]]->n;
	}
	else
		at = held_tree_find(o, p, &before);
	b = o->block[o->order[at]];
	i = p - before;
	if (b->n == b->room && b->room < HELD_BLOCK)
	{
		int32		room = HELD_GROW(b->room);

		b = repalloc(b, offsetof(HeldBlock, slot) + sizeof(int32) * room);
		b->room = room;
		o->block[o->order[at]] = b;
	}
	if (b->n == HELD_BLOCK)
	{
		HeldBlock  *nb;
		int32		nid;
		int32		half = HELD_BLOCK / 2;
		int32		k;

		if (o->nspare == 0)
			held_order_room(o, o->nids + 1);
		nb = held_block_alloc(GetMemoryChunkContext(o->of), HELD_BLOCK);
		/* Nothing allocates from here. */
		nid = o->nspare > 0 ? o->spare[--o->nspare] : o->nids++;
		nb->n = HELD_BLOCK - half;
		memcpy(nb->slot, &b->slot[half], sizeof(int32) * nb->n);
		b->n = half;
		for (k = 0; k < nb->n; k++)
			o->of[nb->slot[k]] = nid;
		o->block[nid] = nb;
		memmove(&o->order[at + 2], &o->order[at + 1], sizeof(int32) * (o->nblocks - at - 1));
		o->order[at + 1] = nid;
		o->nblocks++;
		for (k = at + 1; k < o->nblocks; k++)
			o->place[o->order[k]] = k;
		held_tree_build(o);
		if (i > half)
		{
			at++;
			i -= half;
			b = nb;
		}
	}
	memmove(&b->slot[i + 1], &b->slot[i], sizeof(int32) * (b->n - i));
	b->slot[i] = slot;
	b->n++;
	o->nrows++;
	o->of[slot] = o->order[at];
	held_tree_add(o, at, 1);
}

/*
 * Where a row goes among the rows, which are in strictly increasing order: the place of the first not
 * before it, by `cmp`, which says whether the row comes before (< 0), after (> 0) or with (0) a slot's.
 * `with` is the slot that compares equal, -1 for none. About log2(blocks) + log2(HELD_BLOCK) + 2 calls.
 */
static int32
held_lower(const HeldOrder *o, int (*cmp) (void *arg, int32 slot), void *arg, int32 *with)
{
	int32		lo = 0;
	int32		hi = o->nblocks;
	int32		at;
	int32		place;
	const HeldBlock *b;
	int			c;

	*with = -1;
	if (o->nrows == 0)
		return 0;
	/* The first block whose first row is not before it. */
	while (lo < hi)
	{
		int32		mid = (lo + hi) / 2;

		if (cmp(arg, o->block[o->order[mid]]->slot[0]) > 0)
			lo = mid + 1;
		else
			hi = mid;
	}
	if (lo == 0)
	{
		if (cmp(arg, o->block[o->order[0]]->slot[0]) == 0)
			*with = o->block[o->order[0]]->slot[0];
		return 0;
	}
	/* Then within the block before that: its first row is before it. */
	at = lo - 1;
	b = o->block[o->order[at]];
	lo = 1;
	hi = b->n;
	while (lo < hi)
	{
		int32		mid = (lo + hi) / 2;

		if (cmp(arg, b->slot[mid]) > 0)
			lo = mid + 1;
		else
			hi = mid;
	}
	place = held_tree_prefix(o, at) + lo;
	if (lo < b->n)
		c = cmp(arg, b->slot[lo]);
	else if (at + 1 < o->nblocks)
	{
		lo = 0;
		b = o->block[o->order[at + 1]];
		c = cmp(arg, b->slot[0]);
	}
	else
		return place;
	if (c == 0)
		*with = b->slot[lo];
	return place;
}

/* Every slot a row is in, in order, into `out`, which has room for nrows. */
static void
held_slots(const HeldOrder *o, int32 *out)
{
	int32		at,
				i,
				n = 0;

	for (at = 0; at < o->nblocks; at++)
	{
		const HeldBlock *b = o->block[o->order[at]];

		for (i = 0; i < b->n; i++)
			out[n++] = b->slot[i];
	}
}

/* ------------------------------------------------------------------------------------------- */

/* A chain, in the memory its arrays are in. */
typedef struct HeldChain
{
	int32		mask;			/* the buckets' count, less one */
	int32		n;				/* the slots in it */
	int32		slot_room;
	int32	   *head;			/* each bucket's first slot, -1 for none */
	int32	   *next;			/* each slot's next in its bucket */
} HeldChain;

static void
held_chain_init(HeldChain *c, MemoryContext cxt, int32 n, int32 slot_room)
{
	int32		size = 4;

	while (size < n)
		size *= 2;
	memset(c, 0, sizeof(*c));
	c->head = MemoryContextAlloc(cxt, sizeof(int32) * size);
	c->next = MemoryContextAlloc(cxt, sizeof(int32) * Max(slot_room, 1));
	memset(c->head, -1, sizeof(int32) * size);
	c->mask = size - 1;
	c->slot_room = Max(slot_room, 1);
}

static void
held_chain_slot_room(HeldChain *c, int32 slot_room)
{
	if (slot_room <= c->slot_room)
		return;
	c->next = repalloc(c->next, sizeof(int32) * slot_room);
	c->slot_room = slot_room;
}

/* Buckets for `n` slots: as many, doubled while fewer, its slots' hashes from `hash`. */
static void
held_chain_reserve(HeldChain *c, int32 n, uint64 (*hash) (void *arg, int32 slot), void *arg)
{
	int32		size = c->mask + 1;
	int32	   *head;
	int32		b;

	if (n <= size)
		return;
	while (size < n)
		size *= 2;
	head = MemoryContextAlloc(GetMemoryChunkContext(c->head), sizeof(int32) * size);
	memset(head, -1, sizeof(int32) * size);
	/* Nothing allocates from here. */
	for (b = 0; b <= c->mask; b++)
	{
		int32		s = c->head[b];

		while (s >= 0)
		{
			int32		next = c->next[s];
			int32		to = (int32) (hash(arg, s) & (uint64) (size - 1));

			c->next[s] = head[to];
			head[to] = s;
			s = next;
		}
	}
	pfree(c->head);
	c->head = head;
	c->mask = size - 1;
}

/* Adds a slot under its hash. The slot needs room (held_chain_slot_room); allocates nothing. */
static inline void
held_chain_add(HeldChain *c, int32 slot, uint64 hash)
{
	int32		b = (int32) (hash & (uint64) c->mask);

	Assert(slot >= 0 && slot < c->slot_room);
	c->next[slot] = c->head[b];
	c->head[b] = slot;
	c->n++;
}

/* Takes out a slot added under this hash. Allocates nothing. */
static inline void
held_chain_remove(HeldChain *c, int32 slot, uint64 hash)
{
	int32	   *link = &c->head[hash & (uint64) c->mask];

	while (*link != slot)
	{
		Assert(*link >= 0);
		link = &c->next[*link];
	}
	*link = c->next[slot];
	c->n--;
}

/* The first slot of a hash's bucket, then each next, -1 at the end: a bucket holds other hashes too. */
static inline int32
held_chain_first(const HeldChain *c, uint64 hash)
{
	return c->head[hash & (uint64) c->mask];
}

static inline int32
held_chain_next(const HeldChain *c, int32 slot)
{
	return c->next[slot];
}
