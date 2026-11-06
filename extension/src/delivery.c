/*
 * Delivery: how results reach clients, in shared memory. Nothing here touches a table, so nothing
 * here writes WAL, leaves dead rows to vacuum, or needs a server that can write: a hot standby
 * delivers as a primary does.
 *
 * Each client's channel is a slot in a fixed table, found by its database, role and number, so a
 * role reaches only its own. A slot holds a lease (when its client last called) and a queue of
 * bodies, oldest first. The worker appends; kyber.next() copies out what follows `after` and frees
 * what the client acknowledged, at once, so memory follows what clients have not read yet.
 *
 * All of it lives in one dynamic shared memory area, the table included, made at the server's first
 * subscription. A server that preloads kyber and runs no live query reserves a few bytes at startup
 * and maps nothing, which is what lets a fleet of small instances preload it.
 *
 * Memory is bounded by kyber.delivery_memory, the most unread bodies may hold across the server. A
 * channel may hold a quarter of it. A channel past that loses its lease (evict_channel) as a silent
 * channel does: its bodies are freed, its subscriptions dropped, and its next kyber.next() says so,
 * and the client subscribes again. No other channel notices. A first result is the one body that
 * waits for room rather than evicting, since it is what a client that subscribes to a lot at once
 * receives while it is reading as fast as it can: dropping it would have it subscribe again forever.
 * When the area itself is full, a first result waits for it too, and any other body evicts the
 * channel holding the most, whichever it is. A channel with nothing queued takes one body of any
 * size that fits in the area, so a result larger than a channel's budget still arrives; one larger
 * than the area is refused with the reason.
 *
 * The table is shared by every role and database on the server, and any role can name a channel, so a role that names thousands loses its own. When the table is full, a new channel takes the slot of the longest silent one past its lease, which holds nothing any client is waiting for; with none, the oldest of whichever role holds the most, so that a role can push another out only down to an equal share.
 *
 * A slot's lease number changes each time its subscriptions are dropped. A subscription keeps the
 * number it joined under: under any other, it is gone, even though the client has since called
 * again or subscribed something new on the same channel.
 *
 * Locks: channels_lock guards which slot holds which channel (exclusive to change that, shared to
 * look one up), then each slot's own lock guards its lease and queue. A reader holds its slot's lock
 * shared while it copies, a bounded amount, so the worker waits on a client for no longer than that.
 * The area's memory is never allocated with a slot's lock held, since allocating may evict.
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/condition_variable.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/dsa.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

#include "kyber.h"

#define KYBER_MAX_CHANNELS 4096
#define CHANNEL_BUCKETS 8192

/* The most one kyber.next() copies out beyond its first body: what the worker may wait on, and what a client holds per call. */
#define READ_BYTES (8 * 1024 * 1024)

typedef struct ChannelKey
{
	Oid			dboid;
	Oid			owner;			/* the role that called it: each role has its own */
	int64		channel;
} ChannelKey;

/* A body's text, in the area, once for every subscription it went to with the same delivery number: a whole result to many new subscribers costs one copy. */
typedef struct KyberText
{
	pg_atomic_uint32 refs;
	char		text[FLEXIBLE_ARRAY_MEMBER];
} KyberText;

#define TEXT_SIZE(len) (offsetof(KyberText, text) + (len))

/* A body waiting to be read, in the area. */
typedef struct KyberBody
{
	dsa_pointer next;
	dsa_pointer text;
	int64		seq;
	int64		sub;
	Size		len;
} KyberBody;

/* What a body counts for against its channel's budget: its text in full, shared or not, so that a stalled client's share does not depend on who else reads it. */
#define BODY_SIZE(len) (sizeof(KyberBody) + (len))

struct KyberChannel
{
	ChannelKey	key;			/* dboid is invalid on a free slot */
	int32		chain;			/* the next slot in its bucket, -1 for none */
	LWLock		lock;
	ConditionVariable cv;		/* bodies arrived, or the lease was lost */
	uint64		lease;
	bool		tell;			/* its subscriptions were dropped and its client does not know yet */
	bool		waiting;		/* the worker holds a first result for room here: an acknowledgement wakes it */
	bool		wake;			/* the worker's own: on its list of channels to wake */
	TimestampTz seen;
	dsa_pointer head;
	dsa_pointer tail;
	Size		bytes;
};

/* In the area. */
typedef struct ChannelTable
{
	LWLock		channels_lock;
	int32		buckets[CHANNEL_BUCKETS];	/* the first slot of each, -1 for none */
	KyberChannel channels[KYBER_MAX_CHANNELS];
} ChannelTable;

/* The one thing reserved at startup. */
typedef struct KyberDelivery
{
	LWLock		area_lock;
	int			tranche;
	bool		area_ready;
	dsa_handle	area_handle;
	dsa_pointer table;
	pg_atomic_uint64 next_lease;
	pg_atomic_uint64 bytes;		/* of the area's bodies and texts */
	pg_atomic_uint64 evictions;
} KyberDelivery;

int			kyber_delivery_memory = 64;

static KyberDelivery *delivery = NULL;
static dsa_area *area = NULL;
static ChannelTable *table = NULL;

/* The channels this worker queued to since it last woke them. */
static KyberChannel *touched[KYBER_MAX_CHANNELS];
static int	ntouched = 0;

Size
kyber_delivery_shmem_size(void)
{
	return MAXALIGN(sizeof(KyberDelivery));
}

/* Under AddinShmemInitLock. */
void
kyber_delivery_shmem_init(void)
{
	bool		found;

	delivery = ShmemInitStruct("kyber delivery", sizeof(KyberDelivery), &found);
	if (!found)
	{
		memset(delivery, 0, sizeof(KyberDelivery));
#if PG_VERSION_NUM >= 190000
		delivery->tranche = LWLockNewTrancheId("kyber");
#else
		delivery->tranche = LWLockNewTrancheId();
#endif
		LWLockInitialize(&delivery->area_lock, delivery->tranche);
		pg_atomic_init_u64(&delivery->next_lease, 1);
		pg_atomic_init_u64(&delivery->bytes, 0);
		pg_atomic_init_u64(&delivery->evictions, 0);
	}
#if PG_VERSION_NUM < 190000
	LWLockRegisterTranche(delivery->tranche, "kyber");
#endif
}

static Size
area_limit(void)
{
	return (Size) kyber_delivery_memory * 1024 * 1024;
}

static Size
channel_budget(void)
{
	return area_limit() / 4;
}

/* The table of channels, in a new area: every lock and condition variable in it works at any address. */
static void
make_area(void)
{
	int			i;

	area = dsa_create(delivery->tranche);
	dsa_pin(area);
	dsa_set_size_limit(area, area_limit() * 2);
	delivery->table = dsa_allocate_extended(area, sizeof(ChannelTable), DSA_ALLOC_ZERO);
	table = dsa_get_address(area, delivery->table);
	LWLockInitialize(&table->channels_lock, delivery->tranche);
	memset(table->buckets, -1, sizeof(table->buckets));
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		LWLockInitialize(&table->channels[i].lock, delivery->tranche);
		ConditionVariableInit(&table->channels[i].cv);
		table->channels[i].head = InvalidDsaPointer;
		table->channels[i].tail = InvalidDsaPointer;
	}
	delivery->area_handle = dsa_get_handle(area);
	delivery->area_ready = true;
}

/* The area, made by the first process that needs it and kept for the server's life; each process maps it once. */
void
kyber_delivery_attach(void)
{
	MemoryContext old;

	if (area != NULL)
		return;
	old = MemoryContextSwitchTo(TopMemoryContext);
	LWLockAcquire(&delivery->area_lock, LW_EXCLUSIVE);
	if (delivery->area_ready)
	{
		area = dsa_attach(delivery->area_handle);
		table = dsa_get_address(area, delivery->table);
	}
	else
		make_area();
	dsa_pin_mapping(area);
	LWLockRelease(&delivery->area_lock);
	MemoryContextSwitchTo(old);
}

/* The largest result the worker tries to deliver: what the area holds, and less than one text value's limit. */
Size
kyber_delivery_limit(void)
{
	return Min(area_limit(), MaxAllocSize - 1024 * 1024);
}

void *
kyber_delivery_address(dsa_pointer p)
{
	return dsa_get_address(area, p);
}

void
kyber_delivery_free(dsa_pointer p)
{
	dsa_free(area, p);
}

/* kyber.delivery_memory, read again: the worker calls this after a reload. */
void
kyber_delivery_set_limit(void)
{
	kyber_delivery_attach();
	dsa_set_size_limit(area, area_limit() * 2);
}

/*
 * Memory from the area, or invalid when what is held already leaves no room for it. The area maps
 * twice that at most, since its segments grow by doubling and a large body needs one piece: the
 * difference is what lets a body up to the limit fit while small ones pin parts of old segments.
 * A shared memory device that is full (Docker's /dev/shm is 64 MB unless told otherwise) raises an
 * error, with the area's lock held, and is the same answer. The caller holds no lock of its own.
 */
static dsa_pointer
try_allocate(Size size)
{
	MemoryContext cxt = CurrentMemoryContext;
	volatile dsa_pointer p = InvalidDsaPointer;

	if (pg_atomic_read_u64(&delivery->bytes) + size > area_limit())
		return InvalidDsaPointer;
	PG_TRY();
	{
		p = dsa_allocate_extended(area, size, DSA_ALLOC_HUGE | DSA_ALLOC_NO_OOM);
	}
	PG_CATCH();
	{
		ErrorData  *e;

		MemoryContextSwitchTo(cxt);
		e = CopyErrorData();
		FlushErrorState();
		LWLockReleaseAll();
		ereport(LOG, (errmsg("kyber: could not grow its shared memory: %s", e->message)));
		FreeErrorData(e);
	}
	PG_END_TRY();
	return p;
}

static uint32
bucket_of(const ChannelKey *key)
{
	return hash_bytes((const unsigned char *) key, sizeof(ChannelKey)) % CHANNEL_BUCKETS;
}

/* With channels_lock, in either mode. */
static KyberChannel *
lookup(const ChannelKey *key)
{
	int32		i;

	for (i = table->buckets[bucket_of(key)]; i >= 0; i = table->channels[i].chain)
		if (memcmp(&table->channels[i].key, key, sizeof(ChannelKey)) == 0)
			return &table->channels[i];
	return NULL;
}

static void
make_key(ChannelKey *key, int64 channel, Oid owner)
{
	memset(key, 0, sizeof(ChannelKey));
	key->dboid = MyDatabaseId;
	key->owner = owner;
	key->channel = channel;
}

/* Lets go of a body's text; the last to hold it frees it. */
void
kyber_text_release(dsa_pointer p, Size len)
{
	KyberText  *t;

	if (!DsaPointerIsValid(p))
		return;
	t = dsa_get_address(area, p);
	if (pg_atomic_fetch_sub_u32(&t->refs, 1) == 1)
	{
		pg_atomic_sub_fetch_u64(&delivery->bytes, TEXT_SIZE(len));
		dsa_free(area, p);
	}
}

/* Frees a body, and returns the next. */
static dsa_pointer
free_body(dsa_pointer p)
{
	KyberBody  *b = dsa_get_address(area, p);
	dsa_pointer next = b->next;

	kyber_text_release(b->text, b->len);
	pg_atomic_sub_fetch_u64(&delivery->bytes, sizeof(KyberBody));
	dsa_free(area, p);
	return next;
}

/* Frees a channel's queue. With its lock exclusive. */
static void
free_queue(KyberChannel *c)
{
	dsa_pointer p = c->head;

	while (DsaPointerIsValid(p))
		p = free_body(p);
	c->head = c->tail = InvalidDsaPointer;
	c->bytes = 0;
}

/* Its subscriptions are dropped: the worker sees the new lease number, and its client is told. With its lock exclusive. */
static void
lose_lease(KyberChannel *c)
{
	free_queue(c);
	c->lease = pg_atomic_fetch_add_u64(&delivery->next_lease, 1);
	c->tell = true;
	c->waiting = false;
}

static void
evict_channel(KyberChannel *c)
{
	Oid			dboid;
	Size		bytes;

	LWLockAcquire(&c->lock, LW_EXCLUSIVE);
	dboid = c->key.dboid;
	bytes = c->bytes;
	if (OidIsValid(dboid))
		lose_lease(c);
	LWLockRelease(&c->lock);
	if (!OidIsValid(dboid))
		return;
	pg_atomic_fetch_add_u64(&delivery->evictions, 1);
	ConditionVariableBroadcast(&c->cv);
	kyber_worker_wake(dboid, true);
	ereport(LOG,
			(errmsg("kyber: a live query client fell behind by %zu bytes, past what kyber.delivery_memory allows; it will subscribe again", bytes)));
}

/* The channel holding the most, or NULL when none holds anything. */
static KyberChannel *
fullest_channel(void)
{
	KyberChannel *best = NULL;
	Size		most = 0;
	int			i;

	LWLockAcquire(&table->channels_lock, LW_SHARED);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &table->channels[i];

		if (!OidIsValid(c->key.dboid))
			continue;
		if (c->bytes > most)
		{
			best = c;
			most = c->bytes;
		}
	}
	LWLockRelease(&table->channels_lock);
	return best;
}

/*
 * Memory from the area, the fullest channels evicted until it fits: a client that holds the most
 * unread is the one that lags. Invalid when nothing is left to evict.
 */
dsa_pointer
kyber_delivery_allocate(Size size)
{
	kyber_delivery_attach();
	if (size > area_limit() || !AllocHugeSizeIsValid(size))
		return InvalidDsaPointer;
	for (;;)
	{
		dsa_pointer p = try_allocate(size);
		KyberChannel *victim;

		if (DsaPointerIsValid(p))
			return p;
		victim = fullest_channel();
		if (victim == NULL)
			return InvalidDsaPointer;
		evict_channel(victim);
	}
}

/*
 * Memory for a request. A small one may evict, as a body may, since clients that lag should not keep the next one from subscribing; one the size of a channel's budget or more only takes what is free, or any role could evict every client with one long statement.
 */
dsa_pointer
kyber_delivery_allocate_request(Size size)
{
	if (size < channel_budget())
		return kyber_delivery_allocate(size);
	kyber_delivery_attach();
	return AllocHugeSizeIsValid(size) ? try_allocate(size) : InvalidDsaPointer;
}

static int
compare_holders(const void *a, const void *b)
{
	const KyberChannel *x = *(KyberChannel *const *) a;
	const KyberChannel *y = *(KyberChannel *const *) b;

	if (x->key.dboid != y->key.dboid)
		return x->key.dboid < y->key.dboid ? -1 : 1;
	if (x->key.owner != y->key.owner)
		return x->key.owner < y->key.owner ? -1 : 1;
	return 0;
}

/* The oldest channel of the role, in its database, that holds the most. The table is full, so every slot has a channel. */
static KyberChannel *
oldest_of_most(void)
{
	KyberChannel **all = palloc(sizeof(KyberChannel *) * KYBER_MAX_CHANNELS);
	KyberChannel *oldest = NULL;
	int			most = 0;
	int			i = 0;

	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
		all[i] = &table->channels[i];
	qsort(all, KYBER_MAX_CHANNELS, sizeof(KyberChannel *), compare_holders);
	for (i = 0; i < KYBER_MAX_CHANNELS;)
	{
		KyberChannel *group_oldest = all[i];
		int			from = i;

		for (i++; i < KYBER_MAX_CHANNELS && compare_holders(&all[from], &all[i]) == 0; i++)
			if (all[i]->seen < group_oldest->seen)
				group_oldest = all[i];
		if (i - from > most)
		{
			most = i - from;
			oldest = group_oldest;
		}
	}
	pfree(all);
	return oldest;
}

/* A free slot, or one a channel loses (see the top of this file). With channels_lock exclusive. */
static KyberChannel *
take_slot(void)
{
	TimestampTz lapsed = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), -KYBER_LEASE_SECONDS * 1000);
	KyberChannel *oldest = NULL;
	int32	   *link;
	Oid			dboid;
	int			i;

	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &table->channels[i];

		if (!OidIsValid(c->key.dboid))
			return c;
		if (oldest == NULL || c->seen < oldest->seen)
			oldest = c;
	}
	if (oldest->seen >= lapsed)
		oldest = oldest_of_most();
	dboid = oldest->key.dboid;
	LWLockAcquire(&oldest->lock, LW_EXCLUSIVE);
	free_queue(oldest);
	for (link = &table->buckets[bucket_of(&oldest->key)]; &table->channels[*link] != oldest; link = &table->channels[*link].chain)
		;
	*link = oldest->chain;
	oldest->key.dboid = InvalidOid;
	LWLockRelease(&oldest->lock);
	ConditionVariableBroadcast(&oldest->cv);
	kyber_worker_wake(dboid, true);
	return oldest;
}

/*
 * Renews a channel's lease, and frees what its client acknowledged. A channel with no lease starts
 * one. For a client reading (`reading`), *tell says its subscriptions were dropped since it last
 * read, and it is told once: a channel new to the table was, as far as anyone knows, dropped and
 * forgotten. A client subscribing is not told here: its new subscription joins the new lease, and
 * its next read tells it about the others.
 */
KyberChannel *
kyber_channel_touch(int64 channel, int64 after, Oid owner, bool reading, bool *tell)
{
	ChannelKey	key;
	KyberChannel *c;
	bool		wake = false;

	make_key(&key, channel, owner);
	kyber_delivery_attach();
	*tell = false;
	LWLockAcquire(&table->channels_lock, LW_SHARED);
	c = lookup(&key);
	if (c == NULL)
	{
		LWLockRelease(&table->channels_lock);
		LWLockAcquire(&table->channels_lock, LW_EXCLUSIVE);
		c = lookup(&key);
		if (c == NULL)
		{
			uint32		bucket = bucket_of(&key);

			c = take_slot();
			LWLockAcquire(&c->lock, LW_EXCLUSIVE);
			c->key = key;
			c->chain = table->buckets[bucket];
			table->buckets[bucket] = (int32) (c - table->channels);
			c->lease = pg_atomic_fetch_add_u64(&delivery->next_lease, 1);
			c->tell = reading;
			c->waiting = false;
			c->wake = false;
			c->head = c->tail = InvalidDsaPointer;
			c->bytes = 0;
			c->seen = GetCurrentTimestamp();
			LWLockRelease(&c->lock);
		}
	}
	LWLockAcquire(&c->lock, LW_EXCLUSIVE);
	LWLockRelease(&table->channels_lock);
	c->seen = GetCurrentTimestamp();
	if (reading)
	{
		*tell = c->tell;
		c->tell = false;
		while (DsaPointerIsValid(c->head))
		{
			KyberBody  *b = dsa_get_address(area, c->head);

			if (b->seq > after)
				break;
			c->bytes -= BODY_SIZE(b->len);
			c->head = free_body(c->head);
		}
		if (!DsaPointerIsValid(c->head))
			c->tail = InvalidDsaPointer;
		if (c->waiting && c->bytes < channel_budget())
		{
			c->waiting = false;
			wake = true;
		}
	}
	LWLockRelease(&c->lock);
	if (wake)
		kyber_worker_wake(MyDatabaseId, false);
	return c;
}

ConditionVariable *
kyber_channel_cv(KyberChannel *c)
{
	return &c->cv;
}

typedef struct BodyCopy
{
	int64		seq;
	int64		sub;
	text	   *body;
} BodyCopy;

/*
 * Copies out what follows `after`, up to `limit` bodies and a bound in bytes, into a tuple store,
 * and says the last seq it copied and whether it left any behind. The copy is made under the
 * channel's lock and stored after it, since a tuple store may write to disk.
 */
int
kyber_channel_read(KyberChannel *c, int64 channel, Oid owner, int64 after, int limit, Tuplestorestate *store, TupleDesc desc, int64 *last, bool *more)
{
	ChannelKey	key;
	BodyCopy   *rows = palloc(sizeof(BodyCopy) * limit);
	Size		bytes = 0;
	dsa_pointer p;
	int			n = 0;
	int			i;

	make_key(&key, channel, owner);
	*more = false;
	LWLockAcquire(&c->lock, LW_SHARED);
	if (memcmp(&c->key, &key, sizeof(ChannelKey)) == 0)
	{
		for (p = c->head; DsaPointerIsValid(p);)
		{
			KyberBody  *b = dsa_get_address(area, p);

			if (b->seq > after)
			{
				if (n == limit || (n > 0 && bytes + b->len > READ_BYTES))
				{
					*more = true;
					break;
				}
				rows[n].seq = b->seq;
				rows[n].sub = b->sub;
				rows[n].body = cstring_to_text_with_len(((KyberText *) dsa_get_address(area, b->text))->text, (int) b->len);
				bytes += b->len;
				n++;
			}
			p = b->next;
		}
	}
	LWLockRelease(&c->lock);
	for (i = 0; i < n; i++)
	{
		Datum		values[3] = {Int64GetDatum(rows[i].seq), Int64GetDatum(rows[i].sub), PointerGetDatum(rows[i].body)};
		bool		nulls[3] = {false, false, false};

		tuplestore_putvalues(store, desc, values, nulls);
		*last = rows[i].seq;
		pfree(rows[i].body);
	}
	pfree(rows);
	return n;
}

/* A channel's lease number as the worker takes in a subscription; 0 for none. */
uint64
kyber_channel_lease(int64 channel, Oid owner)
{
	ChannelKey	key;
	KyberChannel *c;
	uint64		lease = 0;

	make_key(&key, channel, owner);
	LWLockAcquire(&table->channels_lock, LW_SHARED);
	c = lookup(&key);
	if (c)
	{
		LWLockAcquire(&c->lock, LW_SHARED);
		lease = c->lease;
		LWLockRelease(&c->lock);
	}
	LWLockRelease(&table->channels_lock);
	return lease;
}

/*
 * Whether a first result `need` bytes long (0 when it is not known yet) may be made for this
 * channel now. Told no, the worker holds it, and the client's next acknowledgement wakes the worker.
 */
KyberRoom
kyber_channel_room(int64 channel, Oid owner, uint64 lease, Size need)
{
	ChannelKey	key;
	KyberChannel *c;
	KyberRoom	room = KYBER_ROOM_GONE;

	make_key(&key, channel, owner);
	LWLockAcquire(&table->channels_lock, LW_SHARED);
	c = lookup(&key);
	if (c)
	{
		LWLockAcquire(&c->lock, LW_EXCLUSIVE);
		if (c->lease == lease)
		{
			if ((c->bytes == 0 || c->bytes + need < channel_budget()) && pg_atomic_read_u64(&delivery->bytes) + need <= area_limit())
				room = KYBER_ROOM;
			else
			{
				room = KYBER_ROOM_NONE;
				c->waiting = true;
			}
		}
		LWLockRelease(&c->lock);
	}
	LWLockRelease(&table->channels_lock);
	return room;
}

/*
 * Appends a body to a subscription's channel. A first result (`first`) waits for room; any other
 * body that does not fit evicts the channel, since its client lags. Says what became of it:
 * KYBER_QUEUED, KYBER_NO_ROOM (only for a first result: nothing was queued), KYBER_GONE (the
 * subscription's lease is over, and nothing more will reach it) or KYBER_TOO_BIG (the area could
 * not hold it, were it alone there).
 *
 * *shared_text is the same text already in the area, which this body shares, or invalid, when it
 * is set to the copy made here. The caller holds a reference to it, and lets go with
 * kyber_text_release when it has no more bodies to share it.
 */
KyberQueued
kyber_channel_queue(int64 channel, Oid owner, uint64 lease, int64 seq, int64 sub, const char *text, Size len, bool first, dsa_pointer *shared_text)
{
	ChannelKey	key;
	KyberChannel *c;
	Size		size = BODY_SIZE(len);
	dsa_pointer p;
	KyberBody  *b;
	bool		evict = false;

	make_key(&key, channel, owner);
	LWLockAcquire(&table->channels_lock, LW_SHARED);
	c = lookup(&key);
	if (c == NULL)
	{
		LWLockRelease(&table->channels_lock);
		return KYBER_GONE;
	}
	LWLockAcquire(&c->lock, LW_EXCLUSIVE);
	LWLockRelease(&table->channels_lock);
	if (c->lease != lease)
	{
		LWLockRelease(&c->lock);
		return KYBER_GONE;
	}
	if (c->bytes > 0 && c->bytes + size > channel_budget())
	{
		if (first)
		{
			c->waiting = true;
			LWLockRelease(&c->lock);
			return KYBER_NO_ROOM;
		}
		evict = true;
	}
	LWLockRelease(&c->lock);
	if (evict)
	{
		evict_channel(c);
		return KYBER_GONE;
	}

	/* A first result waits for the area as it waits for its channel: it evicts nobody, and many of them at once would evict everybody. */
	if (!DsaPointerIsValid(*shared_text))
	{
		dsa_pointer t;

		if (first)
		{
			if (TEXT_SIZE(len) > area_limit())
				return KYBER_TOO_BIG;
			t = try_allocate(TEXT_SIZE(len));
			if (!DsaPointerIsValid(t))
				return pg_atomic_read_u64(&delivery->bytes) > 0 ? KYBER_NO_ROOM : KYBER_TOO_BIG;
		}
		else
		{
			t = kyber_delivery_allocate(TEXT_SIZE(len));
			if (!DsaPointerIsValid(t))
				return KYBER_TOO_BIG;
		}
		pg_atomic_init_u32(&((KyberText *) dsa_get_address(area, t))->refs, 1);
		memcpy(((KyberText *) dsa_get_address(area, t))->text, text, len);
		pg_atomic_add_fetch_u64(&delivery->bytes, TEXT_SIZE(len));
		*shared_text = t;
	}
	p = first ? try_allocate(sizeof(KyberBody)) : kyber_delivery_allocate(sizeof(KyberBody));
	if (!DsaPointerIsValid(p))
		return first ? KYBER_NO_ROOM : KYBER_TOO_BIG;
	b = dsa_get_address(area, p);
	b->next = InvalidDsaPointer;
	b->text = *shared_text;
	b->seq = seq;
	b->sub = sub;
	b->len = len;
	pg_atomic_fetch_add_u32(&((KyberText *) dsa_get_address(area, *shared_text))->refs, 1);
	pg_atomic_add_fetch_u64(&delivery->bytes, sizeof(KyberBody));

	/* Allocating may have evicted this very channel, and nothing else takes a body from under it. */
	LWLockAcquire(&table->channels_lock, LW_SHARED);
	if (lookup(&key) != c)
	{
		LWLockRelease(&table->channels_lock);
		(void) free_body(p);
		return KYBER_GONE;
	}
	LWLockAcquire(&c->lock, LW_EXCLUSIVE);
	LWLockRelease(&table->channels_lock);
	if (c->lease != lease)
	{
		LWLockRelease(&c->lock);
		(void) free_body(p);
		return KYBER_GONE;
	}
	if (DsaPointerIsValid(c->tail))
		((KyberBody *) dsa_get_address(area, c->tail))->next = p;
	else
		c->head = p;
	c->tail = p;
	c->bytes += size;
	LWLockRelease(&c->lock);
	if (!c->wake)
	{
		c->wake = true;
		touched[ntouched++] = c;
	}
	return KYBER_QUEUED;
}

/* Wakes the clients of the channels this worker queued to, once for any number of bodies. */
void
kyber_channels_wake(void)
{
	int			i;

	for (i = 0; i < ntouched; i++)
	{
		touched[i]->wake = false;
		ConditionVariableBroadcast(&touched[i]->cv);
	}
	ntouched = 0;
}

/*
 * The worker's pass over its database's channels: those silent since `cutoff` lose their leases.
 * Fills `leases` (room for every channel) with every lease number of the database, and returns how
 * many.
 */
int
kyber_channels_expire(TimestampTz cutoff, uint64 *leases)
{
	int			n = 0;
	int			i;

	LWLockAcquire(&table->channels_lock, LW_SHARED);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &table->channels[i];

		if (c->key.dboid != MyDatabaseId)
			continue;
		LWLockAcquire(&c->lock, LW_EXCLUSIVE);
		if (c->seen < cutoff)
			lose_lease(c);
		leases[n++] = c->lease;
		LWLockRelease(&c->lock);
	}
	LWLockRelease(&table->channels_lock);
	return n;
}

int
kyber_channels_max(void)
{
	return KYBER_MAX_CHANNELS;
}

/*
 * A worker of this database starts or ends: nothing is queued any more, and no client has anything
 * to be told but the new epoch, which it learns first. Waiting clients look at the epoch again.
 */
void
kyber_channels_reset(Oid dboid)
{
	int			i;

	kyber_delivery_attach();
	LWLockAcquire(&table->channels_lock, LW_SHARED);
	for (i = 0; i < KYBER_MAX_CHANNELS; i++)
	{
		KyberChannel *c = &table->channels[i];

		if (c->key.dboid != dboid)
			continue;
		LWLockAcquire(&c->lock, LW_EXCLUSIVE);
		free_queue(c);
		c->tell = false;
		c->waiting = false;
		c->wake = false;
		LWLockRelease(&c->lock);
		ConditionVariableBroadcast(&c->cv);
	}
	LWLockRelease(&table->channels_lock);
	ntouched = 0;
}

void
kyber_delivery_stats(uint64 *bytes, uint64 *evictions)
{
	*bytes = pg_atomic_read_u64(&delivery->bytes);
	*evictions = pg_atomic_read_u64(&delivery->evictions);
}
