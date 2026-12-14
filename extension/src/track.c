/*
 * Tracked unlogged tables. An unlogged table writes no WAL for its rows, so logical decoding never
 * sees them, and a live query that reads one is refused unless it is tracked:
 *
 *   kyber.track(regclass)
 *
 * installs kyber.capture() on it as an AFTER ROW trigger for INSERT, UPDATE and DELETE and an AFTER
 * TRUNCATE one, both enabled ALWAYS, so that session_replication_role = replica does not skip them.
 * The trigger copies each row a statement writes, the old and the new with their TOASTed values
 * read in, into the transaction's memory, where a rolled-back subtransaction takes its own back. At
 * its pre-commit the transaction puts the rows in shared memory under its transaction id, and logs
 * one transactional logical message naming the tables it wrote. Decoding replays the message at the
 * transaction's commit, in commit order, beside the rest of its changes and under the catalog as of
 * its commit: the plugin (decoder.c) takes the rows and matches each as it matches a change it
 * decoded, so a transaction that wrote both kinds of table reaches its queries in one report.
 *
 * A message whose rows are not there reaches every query on its tables: kyber not preloaded, no
 * worker running for the database, the area full or the transaction larger than it, a prepared
 * transaction, or a worker that read the message once already. Preloaded, a transaction whose only
 * WAL is the message commits without waiting for its flush, as Postgres commits one that wrote
 * none, and the worker counts it among the asynchronous commits it flushes for (worker.c,
 * wake_callback). Without the preload nothing counts it, so it waits for its flush as a commit to
 * a logged table does, which wakes the worker: committed without it, it would reach live queries
 * only when the WAL writer next flushed, up to wal_writer_delay later.
 *
 * A live query reads a tracked table only while both triggers are there and enabled ALWAYS, which
 * the observer checks at every run (kyber_track_captures): disabling or dropping one invalidates
 * the table, which reruns every query on it, and each of those runs is refused.
 *
 * Any role may log a message under the prefix (pg_logical_emit_message is open to PUBLIC), so the
 * message ends in an HMAC of the rest under a key in the data directory, which the first session to
 * write a tracked table makes. The plugin reads no message without it: a forged one reruns nothing.
 */
#include "postgres.h"

#include <unistd.h>

#include "access/heaptoast.h"
#include "access/htup_details.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/catalog.h"
#include "catalog/dependency.h"
#include "catalog/pg_class.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_language.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_trigger.h"
#include "commands/extension.h"
#include "commands/trigger.h"
#include "common/cryptohash.h"
#include "common/hmac.h"
#include "common/sha2.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "replication/message.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/lmgr.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/dsa.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#include "kyber.h"

/* How many transactions' rows may wait in shared memory for their database's worker, across the server: one past it reaches every query on its tables. Each place takes 56 bytes at startup, with its bucket. */
#define TRACKED_TXNS 4096

/* One committed transaction's rows, waiting for its database's worker to decode its message. */
typedef struct TrackedTxn
{
	TransactionId xid;			/* hash key */
	Oid			dboid;
	dsa_pointer data;
	Size		bytes;
	XLogRecPtr	message_end;	/* where its message ends, once it is logged */
} TrackedTxn;

typedef struct KyberTracked
{
	LWLock		lock;			/* the table of transactions */
	LWLock		area_lock;
	int			tranche;
	bool		area_ready;
	dsa_handle	area_handle;
	int			ntxns;
	pg_atomic_uint64 bytes;
	pg_atomic_uint64 queued;	/* transactions whose rows went through shared memory */
	pg_atomic_uint64 whole;		/* and those whose message reached every query on a table instead */
} KyberTracked;

static KyberTracked *tracked = NULL;
static HTAB *tracked_txns = NULL;
static dsa_area *area = NULL;

static int	kyber_tracked_memory = 64;

#if PG_VERSION_NUM >= 150000
static shmem_request_hook_type prev_shmem_request = NULL;
#endif
static shmem_startup_hook_type prev_shmem_startup = NULL;

/* What this transaction wrote of each tracked table: its flags in the message, and the record of its shape its newest rows were copied by, an offset into `rows` (-1 for none). */
typedef struct Written
{
	Oid			relid;
	uint32		flags;
	int			shape;
} Written;

/* This transaction's records, and what it wrote, in TopTransactionContext. */
static StringInfo rows = NULL;
static bool rows_given_up = false;	/* past what the area may hold: no rows kept, every table reaches every query on it */
static Written *written = NULL;
static int	nwritten = 0;
static int	written_cap = 0;
static int	last_written = -1;
static TransactionId queued_xid = InvalidTransactionId;

/* Where each subtransaction's records start: a rolled-back one takes back every record from its own start. */
typedef struct TrackMark
{
	SubTransactionId subid;
	int			offset;
} TrackMark;

static TrackMark *marks = NULL;
static int	nmarks = 0;
static int	marks_cap = 0;

/* The function kyber.capture() is, as the observer last found it by a trigger's function. Any session's message about pg_proc forgets it, so a function made again under another OID is looked up again. */
static Oid	capture_oid = InvalidOid;
static bool capture_watched = false;

/* The server's key for the message's MAC, a file in the data directory, read once a process. */
#define KEY_FILE "kyber_track.key"
#define KEY_BYTES 32

static uint8 track_key[KEY_BYTES];
static bool track_key_ready = false;
static bool track_key_warned = false;	/* the plugin says once a process that it cannot read the key */

typedef enum KeyState
{
	KEY_READY,
	KEY_NONE,					/* no file: no session has made one */
	KEY_BROKEN,					/* a file that could not be read, or of another size */
} KeyState;

/* ---------- the key */

/*
 * A new key, written under this process's own name and linked into place, so that no process reads
 * half of one: a session that loses the race to make it reads the winner's.
 */
static void
make_key(void)
{
	char		tmp[MAXPGPATH];
	uint8		key[KEY_BYTES];
	int			fd;
	int			save;

	if (!pg_strong_random(key, KEY_BYTES))
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("kyber: could not generate a key for tracked tables")));
	snprintf(tmp, sizeof(tmp), "%s.%d.tmp", KEY_FILE, MyProcPid);
	fd = OpenTransientFile(tmp, O_CREAT | O_TRUNC | O_WRONLY | PG_BINARY);
	if (fd < 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("could not create file \"%s\": %m", tmp)));
	errno = 0;
	if (write(fd, key, KEY_BYTES) != KEY_BYTES || pg_fsync(fd) != 0)
	{
		save = errno ? errno : ENOSPC;
		CloseTransientFile(fd);
		unlink(tmp);
		errno = save;
		ereport(ERROR, (errcode_for_file_access(), errmsg("could not write file \"%s\": %m", tmp)));
	}
	explicit_bzero(key, KEY_BYTES);
	if (CloseTransientFile(fd) != 0)
	{
		save = errno;
		unlink(tmp);
		errno = save;
		ereport(ERROR, (errcode_for_file_access(), errmsg("could not close file \"%s\": %m", tmp)));
	}
	if (link(tmp, KEY_FILE) != 0 && errno != EEXIST)
	{
		save = errno;
		unlink(tmp);
		errno = save;
		ereport(ERROR, (errcode_for_file_access(), errmsg("could not link file \"%s\" to \"%s\": %m", tmp, KEY_FILE)));
	}
	unlink(tmp);
	/* On disk before any message it signs, so that a crash keeps the key its WAL was signed with. */
	(void) fsync_fname_ext(KEY_FILE, false, false, ERROR);
	(void) fsync_fname_ext(".", true, false, ERROR);
}

/* Reads the key, once a process, making it first when there is none and `make`. A session that writes raises on any failure; the plugin, which must not, logs it and says KEY_BROKEN. */
static KeyState
load_key(bool make)
{
	int			fd;
	int			n;
	int			save;
	int			elevel = make ? ERROR : track_key_warned ? DEBUG1 : WARNING;

	if (track_key_ready)
		return KEY_READY;
	fd = OpenTransientFile(KEY_FILE, O_RDONLY | PG_BINARY);
	if (fd < 0 && errno == ENOENT)
	{
		if (!make)
			return KEY_NONE;
		make_key();
		fd = OpenTransientFile(KEY_FILE, O_RDONLY | PG_BINARY);
	}
	if (fd < 0)
	{
		ereport(elevel, (errcode_for_file_access(), errmsg("could not open file \"%s\": %m", KEY_FILE)));
		track_key_warned = true;
		return KEY_BROKEN;
	}
	errno = 0;
	n = read(fd, track_key, KEY_BYTES);
	save = errno;
	CloseTransientFile(fd);
	if (n != KEY_BYTES)
	{
		errno = save;
		if (n < 0)
			ereport(elevel, (errcode_for_file_access(), errmsg("could not read file \"%s\": %m", KEY_FILE)));
		else
			ereport(elevel, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("kyber: file \"%s\" holds %d bytes, not %d", KEY_FILE, n, KEY_BYTES)));
		track_key_warned = true;
		return KEY_BROKEN;
	}
	track_key_ready = true;
	return KEY_READY;
}

/* The message's MAC: the start of an HMAC-SHA256 of `len` bytes under the key. False when pg_hmac fails, which it says without raising. */
static bool
message_mac(const char *data, Size len, uint8 *mac)
{
	pg_hmac_ctx *ctx = pg_hmac_create(PG_SHA256);
	uint8		out[PG_SHA256_DIGEST_LENGTH];
	bool		ok;

	if (ctx == NULL)
		return false;
	ok = pg_hmac_init(ctx, track_key, KEY_BYTES) == 0 &&
		pg_hmac_update(ctx, (const uint8 *) data, len) == 0 &&
		pg_hmac_final(ctx, out, sizeof(out)) == 0;
	pg_hmac_free(ctx);
	if (ok)
		memcpy(mac, out, KYBER_TRACK_MAC);
	return ok;
}

/* Whether a message under the prefix was logged by a session that held the key. */
KyberTrackSigned
kyber_track_signed(const char *message, Size size)
{
	uint8		mac[KYBER_TRACK_MAC];
	uint8		diff = 0;
	KeyState	key;
	int			i;

	if (size < sizeof(KyberTrackMessage) + KYBER_TRACK_MAC)
		return KYBER_TRACK_FORGED;
	key = load_key(false);
	/* No session has written a tracked table since the data directory was made, so none logged this. */
	if (key == KEY_NONE)
		return KYBER_TRACK_FORGED;
	if (key == KEY_BROKEN || !message_mac(message, size - KYBER_TRACK_MAC, mac))
		return KYBER_TRACK_UNCHECKED;
	for (i = 0; i < KYBER_TRACK_MAC; i++)
		diff |= mac[i] ^ (uint8) message[size - KYBER_TRACK_MAC + i];
	return diff == 0 ? KYBER_TRACK_SIGNED : KYBER_TRACK_FORGED;
}

/* ---------- shared memory */

static Size
tracked_size(void)
{
	return add_size(MAXALIGN(sizeof(KyberTracked)), hash_estimate_size(TRACKED_TXNS, sizeof(TrackedTxn)));
}

#if PG_VERSION_NUM >= 150000
static void
track_shmem_request(void)
{
	if (prev_shmem_request)
		prev_shmem_request();
	RequestAddinShmemSpace(tracked_size());
}
#endif

static void
track_shmem_startup(void)
{
	bool		found;
	HASHCTL		ctl;

	if (prev_shmem_startup)
		prev_shmem_startup();
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	tracked = ShmemInitStruct("kyber tracked tables", sizeof(KyberTracked), &found);
	if (!found)
	{
		memset(tracked, 0, sizeof(KyberTracked));
#if PG_VERSION_NUM >= 190000
		tracked->tranche = LWLockNewTrancheId("kyber tracked");
#else
		tracked->tranche = LWLockNewTrancheId();
#endif
		LWLockInitialize(&tracked->lock, tracked->tranche);
		LWLockInitialize(&tracked->area_lock, tracked->tranche);
		pg_atomic_init_u64(&tracked->bytes, 0);
		pg_atomic_init_u64(&tracked->queued, 0);
		pg_atomic_init_u64(&tracked->whole, 0);
	}
#if PG_VERSION_NUM < 190000
	LWLockRegisterTranche(tracked->tranche, "kyber tracked");
#endif
	/* Every entry made now, so that the table never takes from the shared memory others grow into. */
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(TransactionId);
	ctl.entrysize = sizeof(TrackedTxn);
#if PG_VERSION_NUM >= 190000
	tracked_txns = ShmemInitHash("kyber tracked transactions", TRACKED_TXNS, &ctl, HASH_ELEM | HASH_BLOBS);
#else
	tracked_txns = ShmemInitHash("kyber tracked transactions", TRACKED_TXNS, TRACKED_TXNS, &ctl, HASH_ELEM | HASH_BLOBS);
#endif
	LWLockRelease(AddinShmemInitLock);
}

static Size
memory_limit(void)
{
	return (Size) kyber_tracked_memory * 1024 * 1024;
}

/* The area that holds the rows, made by the first process that needs it and kept for the server's life; each process maps it once. */
static void
attach_area(void)
{
	MemoryContext old;

	if (area != NULL)
		return;
	old = MemoryContextSwitchTo(TopMemoryContext);
	LWLockAcquire(&tracked->area_lock, LW_EXCLUSIVE);
	if (tracked->area_ready)
		area = dsa_attach(tracked->area_handle);
	else
	{
		area = dsa_create(tracked->tranche);
		dsa_pin(area);
		tracked->area_handle = dsa_get_handle(area);
		tracked->area_ready = true;
	}
	dsa_pin_mapping(area);
	LWLockRelease(&tracked->area_lock);
	MemoryContextSwitchTo(old);
}

/* Memory from the area, or invalid (kyber_area_allocate). */
static dsa_pointer
try_allocate(Size size)
{
	static Size limit = 0;

	/* Twice the budget, as kyber.delivery_memory's area: its segments grow by doubling. */
	if (limit != memory_limit() * 2)
	{
		limit = memory_limit() * 2;
		dsa_set_size_limit(area, limit);
	}
	return kyber_area_allocate(area, size, "the shared memory of tracked tables");
}

/* Takes a transaction's entry out of the table, and frees its rows. */
static void
drop_txn(TransactionId xid)
{
	TrackedTxn *t;
	dsa_pointer data = InvalidDsaPointer;
	Size		bytes = 0;

	LWLockAcquire(&tracked->lock, LW_EXCLUSIVE);
	t = hash_search(tracked_txns, &xid, HASH_FIND, NULL);
	if (t != NULL && t->dboid == MyDatabaseId)
	{
		data = t->data;
		bytes = t->bytes;
		(void) hash_search(tracked_txns, &xid, HASH_REMOVE, NULL);
		tracked->ntxns--;
	}
	LWLockRelease(&tracked->lock);
	if (DsaPointerIsValid(data))
	{
		attach_area();
		dsa_free(area, data);
		pg_atomic_sub_fetch_u64(&tracked->bytes, bytes);
	}
}

/* ---------- what a transaction wrote */

static void
reset_xact(void)
{
	rows = NULL;
	rows_given_up = false;
	written = NULL;
	nwritten = written_cap = 0;
	last_written = -1;
	marks = NULL;
	nmarks = marks_cap = 0;
	queued_xid = InvalidTransactionId;
}

static Written *
written_for(Oid relid)
{
	int			i;

	if (last_written >= 0 && written[last_written].relid == relid)
		return &written[last_written];
	for (i = 0; i < nwritten; i++)
		if (written[i].relid == relid)
		{
			last_written = i;
			return &written[i];
		}
	if (nwritten == written_cap)
	{
		written_cap = Max(8, written_cap * 2);
		written = written ? repalloc(written, sizeof(Written) * written_cap) : MemoryContextAlloc(TopTransactionContext, sizeof(Written) * written_cap);
	}
	written[nwritten].relid = relid;
	written[nwritten].flags = rows_given_up ? KYBER_TRACK_WHOLE : 0;
	written[nwritten].shape = -1;
	last_written = nwritten;
	return &written[nwritten++];
}

static void
note_subtransaction(void)
{
	SubTransactionId sub = GetCurrentSubTransactionId();

	if (nmarks > 0 && marks[nmarks - 1].subid == sub)
		return;
	if (nmarks == marks_cap)
	{
		marks_cap = Max(8, marks_cap * 2);
		marks = marks ? repalloc(marks, sizeof(TrackMark) * marks_cap) : MemoryContextAlloc(TopTransactionContext, sizeof(TrackMark) * marks_cap);
	}
	marks[nmarks].subid = sub;
	marks[nmarks].offset = rows->len;
	nmarks++;
}

/* The most one transaction's rows may take: what the area holds, and what one allocation may. */
static Size
transaction_limit(void)
{
	return Min(memory_limit(), MaxAllocSize / 2);
}

/* Past the limit: the rows go, and every table this transaction wrote, or writes from now, reaches every query on it. */
static void
give_up_rows(void)
{
	int			i;

	rows_given_up = true;
	for (i = 0; i < nwritten; i++)
		written[i].flags |= KYBER_TRACK_WHOLE;
	if (rows != NULL)
	{
		pfree(rows->data);
		pfree(rows);
		rows = NULL;
	}
	nmarks = 0;
}

/* Room for a record of `len` bytes, or false once the transaction has given its rows up. */
static bool
make_room(uint32 len)
{
	if (rows_given_up)
		return false;
	if (rows == NULL)
	{
		MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);

		rows = makeStringInfo();
		MemoryContextSwitchTo(old);
	}
	if ((Size) rows->len + len > transaction_limit())
	{
		give_up_rows();
		return false;
	}
	note_subtransaction();
	enlargeStringInfo(rows, len);
	return true;
}

/* Whether the shape record at `offset` reads as the table's descriptor now: each column's type, a dropped one as InvalidOid. */
static bool
same_shape(int offset, TupleDesc desc)
{
	KyberTrackRecord *r = (KyberTrackRecord *) (rows->data + offset);
	const Oid  *types = (const Oid *) (rows->data + offset + KYBER_TRACK_HEADER);
	int			i;

	if (r->shape != (uint32) desc->natts)
		return false;
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, i);

		if (types[i] != (a->attisdropped ? InvalidOid : a->atttypid))
			return false;
	}
	return true;
}

static bool
append_shape(Written *w, Oid relid, TupleDesc desc)
{
	uint32		len = MAXALIGN(KYBER_TRACK_HEADER + sizeof(Oid) * desc->natts);
	KyberTrackRecord *r;
	Oid		   *types;
	int			i;

	if (!make_room(len))
		return false;
	r = (KyberTrackRecord *) (rows->data + rows->len);
	memset(r, 0, len);
	r->len = len;
	r->kind = KYBER_TRACK_SHAPE;
	r->relid = relid;
	r->shape = desc->natts;
	types = (Oid *) (rows->data + rows->len + KYBER_TRACK_HEADER);
	for (i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute a = TupleDescAttr(desc, i);

		types[i] = a->attisdropped ? InvalidOid : a->atttypid;
	}
	w->shape = rows->len;
	rows->len += len;
	rows->data[rows->len] = '\0';
	return true;
}

/* A row the trigger saw, copied with its TOASTed values read in: the table's TOAST rows can be gone by the time the worker reads it. */
static void
append_row(Relation rel, uint8 kind, HeapTuple oldt, HeapTuple newt)
{
	TupleDesc	desc = RelationGetDescr(rel);
	Oid			relid = RelationGetRelid(rel);
	Written    *w = written_for(relid);
	uint32		oldlen;
	uint32		newlen;
	uint32		len;
	KyberTrackRecord *r;
	char	   *at;

	/* The commit ring carries the row to its worker itself, so it is not copied. Its table is named whole, for a worker that starts on logical decoding before this commit is read. */
	if (rows_given_up || kyber_worker_reads_ring())
	{
		w->flags |= KYBER_TRACK_WHOLE;
		return;
	}
	if (w->shape < 0 || !same_shape(w->shape, desc))
	{
		if (!append_shape(w, relid, desc))
			return;
	}
	if (oldt != NULL && HeapTupleHasExternal(oldt))
		oldt = toast_flatten_tuple(oldt, desc);
	if (newt != NULL && HeapTupleHasExternal(newt))
		newt = toast_flatten_tuple(newt, desc);
	oldlen = oldt ? oldt->t_len : 0;
	newlen = newt ? newt->t_len : 0;
	len = KYBER_TRACK_HEADER + MAXALIGN(oldlen) + MAXALIGN(newlen);
	if (!make_room(len))
		return;
	r = (KyberTrackRecord *) (rows->data + rows->len);
	memset(r, 0, KYBER_TRACK_HEADER);
	r->len = len;
	r->kind = kind;
	r->relid = relid;
	r->shape = w->shape;
	r->oldlen = oldlen;
	r->newlen = newlen;
	at = rows->data + rows->len + KYBER_TRACK_HEADER;
	if (oldt)
		memcpy(at, oldt->t_data, oldlen);
	at += MAXALIGN(oldlen);
	if (newt)
		memcpy(at, newt->t_data, newlen);
	rows->len += len;
	rows->data[rows->len] = '\0';
}

PG_FUNCTION_INFO_V1(kyber_capture);

/* kyber.capture(): the trigger kyber.track installs. */
Datum
kyber_capture(PG_FUNCTION_ARGS)
{
	TriggerData *td = (TriggerData *) fcinfo->context;
	Relation	rel;

	if (!CALLED_AS_TRIGGER(fcinfo) || !TRIGGER_FIRED_AFTER(td->tg_event))
		ereport(ERROR,
				(errcode(ERRCODE_E_R_I_E_TRIGGER_PROTOCOL_VIOLATED),
				 errmsg("kyber.capture is called as an AFTER trigger only")));
	rel = td->tg_relation;
	/* A table made logged since it was tracked writes WAL, which decoding reads. */
	if (rel->rd_rel->relpersistence != RELPERSISTENCE_UNLOGGED)
		return PointerGetDatum(NULL);
	/* Here rather than at the pre-commit, so that a key that cannot be made fails the statement. */
	(void) load_key(true);
	if (TRIGGER_FIRED_BY_TRUNCATE(td->tg_event))
	{
		written_for(RelationGetRelid(rel))->flags |= KYBER_TRACK_TRUNCATED;
		return PointerGetDatum(NULL);
	}
	if (!TRIGGER_FIRED_FOR_ROW(td->tg_event))
		ereport(ERROR,
				(errcode(ERRCODE_E_R_I_E_TRIGGER_PROTOCOL_VIOLATED),
				 errmsg("kyber.capture is called for each row, or for a TRUNCATE")));
	if (TRIGGER_FIRED_BY_INSERT(td->tg_event))
		append_row(rel, KYBER_TRACK_INSERT, NULL, td->tg_trigtuple);
	else if (TRIGGER_FIRED_BY_UPDATE(td->tg_event))
		append_row(rel, KYBER_TRACK_UPDATE, td->tg_trigtuple, td->tg_newtuple);
	else if (TRIGGER_FIRED_BY_DELETE(td->tg_event))
		append_row(rel, KYBER_TRACK_DELETE, td->tg_trigtuple, NULL);
	return PointerGetDatum(NULL);
}

/* ---------- pre-commit */

/* The rows into shared memory under the transaction's id, for its database's worker: false when they cannot wait there. */
static bool
queue_rows(TransactionId xid)
{
	dsa_pointer p;
	TrackedTxn *t = NULL;
	bool		found = false;
	dsa_pointer stale = InvalidDsaPointer;
	Size		stale_bytes = 0;

	if (tracked == NULL || rows == NULL || !kyber_worker_running())
		return false;
	attach_area();
	if (pg_atomic_read_u64(&tracked->bytes) + rows->len > memory_limit())
		return false;
	p = try_allocate(rows->len);
	if (!DsaPointerIsValid(p))
		return false;
	memcpy(dsa_get_address(area, p), rows->data, rows->len);
	LWLockAcquire(&tracked->lock, LW_EXCLUSIVE);
	if (tracked->ntxns < TRACKED_TXNS)
		t = hash_search(tracked_txns, &xid, HASH_ENTER_NULL, &found);
	if (t != NULL)
	{
		/* One left by a transaction of this xid four billion transactions ago, which no worker read. */
		if (found)
		{
			stale = t->data;
			stale_bytes = t->bytes;
		}
		else
			tracked->ntxns++;
		t->dboid = MyDatabaseId;
		t->data = p;
		t->bytes = rows->len;
		t->message_end = InvalidXLogRecPtr;
	}
	LWLockRelease(&tracked->lock);
	if (DsaPointerIsValid(stale))
	{
		dsa_free(area, stale);
		pg_atomic_sub_fetch_u64(&tracked->bytes, stale_bytes);
	}
	if (t == NULL)
	{
		dsa_free(area, p);
		return false;
	}
	pg_atomic_add_fetch_u64(&tracked->bytes, rows->len);
	queued_xid = xid;
	return true;
}

/*
 * Logs the transaction's message, after its rows have joined the queue, so that a worker that
 * decodes the message finds them. `prepare` for a transaction about to be prepared: its rows would
 * not outlive a restart that keeps it, so none are kept.
 */
static void
log_message(bool prepare)
{
	bool		wrote_wal = XactLastRecEnd != InvalidXLogRecPtr;
	bool		any_rows = rows != NULL && rows->len > 0;
	bool		any = rows_given_up || any_rows;
	bool		ring;
	TransactionId xid;
	KyberTrackMessage m;
	StringInfoData buf;
	uint8		mac[KYBER_TRACK_MAC];
	XLogRecPtr	end;
	int			i;

	for (i = 0; i < nwritten && !any; i++)
		any = written[i].flags != 0;
	/* Every row rolled back, and no TRUNCATE: nothing to say. Nor with no logical decoding to say it to, as Postgres logs a logged table's changes for it only then. */
	if (!any || !XLogLogicalInfoActive())
		return;
	xid = GetTopTransactionId();
	memset(&m, 0, sizeof(m));
	m.version = KYBER_TRACK_VERSION;
	m.xid = xid;
	m.ntables = nwritten;
	/* The commit ring carries the rows to its worker itself, so none wait in shared memory, where nothing would take them. The message says the tables changed whole, for a worker that starts on logical decoding before this commit is read. */
	ring = kyber_worker_reads_ring();
	if (any_rows && !prepare && !ring && queue_rows(xid))
		m.flags |= KYBER_TRACK_QUEUED;
	else if (any_rows)
		for (i = 0; i < nwritten; i++)
			written[i].flags |= KYBER_TRACK_WHOLE;
	initStringInfo(&buf);
	appendBinaryStringInfo(&buf, (const char *) &m, sizeof(m));
	for (i = 0; i < nwritten; i++)
	{
		KyberTrackTable t;

		t.relid = written[i].relid;
		t.flags = written[i].flags;
		appendBinaryStringInfo(&buf, (const char *) &t, sizeof(t));
	}
	(void) load_key(true);
	if (!message_mac(buf.data, buf.len, mac))
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("kyber: could not sign the message of tracked tables")));
	appendBinaryStringInfo(&buf, (const char *) mac, KYBER_TRACK_MAC);
	/* kyber.server()'s counts are of the transactions whose rows went through shared memory, or reached every query on their tables instead: on the ring, neither. */
	if (tracked != NULL && !ring)
	{
		bool		whole = false;

		for (i = 0; i < nwritten && !whole; i++)
			whole = (written[i].flags & KYBER_TRACK_WHOLE) != 0;
		pg_atomic_fetch_add_u64(whole ? &tracked->whole : &tracked->queued, 1);
	}
#if PG_VERSION_NUM >= 170000
	end = LogLogicalMessage(KYBER_TRACK_PREFIX, buf.data, buf.len, true, false);
#else
	end = LogLogicalMessage(KYBER_TRACK_PREFIX, buf.data, buf.len, true);
#endif
	pfree(buf.data);
	if (TransactionIdIsValid(queued_xid))
	{
		TrackedTxn *t;

		LWLockAcquire(&tracked->lock, LW_EXCLUSIVE);
		t = hash_search(tracked_txns, &queued_xid, HASH_FIND, NULL);
		if (t != NULL)
			t->message_end = end;
		LWLockRelease(&tracked->lock);
	}

	/*
	 * Postgres commits a transaction that wrote no WAL without waiting for its flush, its rows being
	 * in tables a crash empties: this one wrote only the message, so it commits so too, where the
	 * worker flushes for it. The setting is local to the transaction, so the worker's commit
	 * callback, which runs after this one, counts it among the commits it must flush for. Without
	 * the preload there is no such callback, and it waits for its flush, as Postgres makes a commit
	 * that wrote WAL wait.
	 */
	if (!wrote_wal && !prepare && synchronous_commit > SYNCHRONOUS_COMMIT_OFF && kyber_flushes_async_commits())
		(void) set_config_option("synchronous_commit", "off", PGC_USERSET, PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
}

static void
track_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
			if (nwritten > 0)
				log_message(false);
			break;
		case XACT_EVENT_PRE_PREPARE:
			if (nwritten > 0)
				log_message(true);
			break;
		case XACT_EVENT_ABORT:
			if (TransactionIdIsValid(queued_xid) && tracked != NULL)
				drop_txn(queued_xid);
			reset_xact();
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			reset_xact();
			break;
		default:
			break;
	}
}

/* A rolled-back subtransaction takes back the rows it copied, and those of its own subtransactions. */
static void
track_subxact_callback(SubXactEvent event, SubTransactionId mySubid, SubTransactionId parentSubid, void *arg)
{
	int			i;
	int			j;

	if (event != SUBXACT_EVENT_ABORT_SUB || rows == NULL)
		return;
	for (i = 0; i < nmarks; i++)
		if (marks[i].subid >= mySubid)
		{
			rows->len = marks[i].offset;
			rows->data[rows->len] = '\0';
			nmarks = i;
			/* A shape record taken back with them is copied again by the next row. */
			for (j = 0; j < nwritten; j++)
				if (written[j].shape >= rows->len)
					written[j].shape = -1;
			return;
		}
}

/* ---------- the worker's side */

/*
 * A transaction's rows, out of shared memory into `cxt`, for the plugin that decodes its message:
 * NULL when they are not there. Only the worker takes them, so that a session decoding by hand
 * leaves them for it.
 */
char *
kyber_track_take(TransactionId xid, Size *bytes)
{
	TrackedTxn *t;
	dsa_pointer data = InvalidDsaPointer;
	char	   *out;

	*bytes = 0;
	if (tracked == NULL || !kyber_is_worker())
		return NULL;
	LWLockAcquire(&tracked->lock, LW_EXCLUSIVE);
	t = hash_search(tracked_txns, &xid, HASH_FIND, NULL);
	if (t != NULL && t->dboid == MyDatabaseId)
	{
		data = t->data;
		*bytes = t->bytes;
		(void) hash_search(tracked_txns, &xid, HASH_REMOVE, NULL);
		tracked->ntxns--;
	}
	LWLockRelease(&tracked->lock);
	if (!DsaPointerIsValid(data))
		return NULL;
	attach_area();
	out = palloc_extended(*bytes, MCXT_ALLOC_HUGE);
	memcpy(out, dsa_get_address(area, data), *bytes);
	dsa_free(area, data);
	pg_atomic_sub_fetch_u64(&tracked->bytes, *bytes);
	return out;
}

/*
 * Frees the rows of this database's transactions whose message ends at or before `below`, a
 * position no transaction still open in decoding started before: such a transaction committed,
 * and its rows were taken, or it aborted, or decoding skipped it, as it does a transaction that
 * began before a new slot's consistent point. Either way no worker reads them now.
 */
void
kyber_track_sweep(XLogRecPtr below)
{
	HASH_SEQ_STATUS seq;
	TrackedTxn *t;
	List	   *freed = NIL;
	ListCell   *lc;
	Size		bytes = 0;

	if (tracked == NULL || tracked->ntxns == 0)
		return;
	LWLockAcquire(&tracked->lock, LW_EXCLUSIVE);
	hash_seq_init(&seq, tracked_txns);
	while ((t = hash_seq_search(&seq)) != NULL)
		if (t->dboid == MyDatabaseId && !XLogRecPtrIsInvalid(t->message_end) && t->message_end <= below)
		{
			freed = lappend(freed, (void *) (uintptr_t) t->data);
			bytes += t->bytes;
			(void) hash_search(tracked_txns, &t->xid, HASH_REMOVE, NULL);
			tracked->ntxns--;
		}
	LWLockRelease(&tracked->lock);
	if (freed == NIL)
		return;
	attach_area();
	foreach(lc, freed)
		dsa_free(area, (dsa_pointer) (uintptr_t) lfirst(lc));
	pg_atomic_sub_fetch_u64(&tracked->bytes, bytes);
	list_free(freed);
}

/* A database dropped: no worker reads its rows again. */
void
kyber_track_discard(Oid dboid)
{
	HASH_SEQ_STATUS seq;
	TrackedTxn *t;
	List	   *freed = NIL;
	ListCell   *lc;
	Size		bytes = 0;

	if (tracked == NULL || tracked->ntxns == 0)
		return;
	LWLockAcquire(&tracked->lock, LW_EXCLUSIVE);
	hash_seq_init(&seq, tracked_txns);
	while ((t = hash_seq_search(&seq)) != NULL)
		if (t->dboid == dboid)
		{
			freed = lappend(freed, (void *) (uintptr_t) t->data);
			bytes += t->bytes;
			(void) hash_search(tracked_txns, &t->xid, HASH_REMOVE, NULL);
			tracked->ntxns--;
		}
	LWLockRelease(&tracked->lock);
	if (freed == NIL)
		return;
	attach_area();
	foreach(lc, freed)
		dsa_free(area, (dsa_pointer) (uintptr_t) lfirst(lc));
	pg_atomic_sub_fetch_u64(&tracked->bytes, bytes);
	list_free(freed);
}

/* kyber.server()'s "tracked": the bytes of rows waiting, and the transactions whose rows went through shared memory or reached every query on their tables instead, since the server started. */
void
kyber_track_json(StringInfo s)
{
	if (tracked == NULL)
		return;
	appendStringInfo(s, ",\"tracked\":{\"waiting\":" UINT64_FORMAT ",\"queued\":" UINT64_FORMAT ",\"whole\":" UINT64_FORMAT "}",
					 pg_atomic_read_u64(&tracked->bytes), pg_atomic_read_u64(&tracked->queued), pg_atomic_read_u64(&tracked->whole));
}

/* ---------- the observer's side */

static void
forget_capture(Datum arg, int cacheid, uint32 hashvalue)
{
	capture_oid = InvalidOid;
}

/* Whether a trigger's function is kyber.capture(): this library's, whatever its name. Only a C function named so in its library is looked up, so that no other library is loaded to find out. */
static bool
calls_capture(Oid fn)
{
	FmgrInfo	finfo;
	HeapTuple	tuple;
	bool		named = false;

	if (!capture_watched)
	{
		CacheRegisterSyscacheCallback(PROCOID, forget_capture, (Datum) 0);
		capture_watched = true;
	}
	if (OidIsValid(capture_oid) && fn == capture_oid)
		return true;
	tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn));
	if (!HeapTupleIsValid(tuple))
		return false;
	if (((Form_pg_proc) GETSTRUCT(tuple))->prolang == ClanguageId)
	{
		bool		isnull;
		Datum		src = SysCacheGetAttr(PROCOID, tuple, Anum_pg_proc_prosrc, &isnull);

		named = !isnull && strcmp(TextDatumGetCString(src), "kyber_capture") == 0;
	}
	ReleaseSysCache(tuple);
	if (!named)
		return false;
	fmgr_info(fn, &finfo);
	if (finfo.fn_addr != kyber_capture)
		return false;
	capture_oid = fn;
	return true;
}

/*
 * Whether kyber.capture() sees every write to an unlogged table: a row trigger after INSERT, UPDATE
 * and DELETE on every column with no WHEN, and a statement trigger after TRUNCATE, each enabled
 * ALWAYS, so that no session's session_replication_role skips it.
 */
bool
kyber_track_captures(Relation rel)
{
	TriggerDesc *td = rel->trigdesc;
	bool		writes = false;
	bool		truncates = false;
	int			i;

	if (td == NULL)
		return false;
	for (i = 0; i < td->numtriggers; i++)
	{
		Trigger    *t = &td->triggers[i];
		int16		type = t->tgtype;

		if (t->tgenabled != TRIGGER_FIRES_ALWAYS || t->tgqual != NULL || t->tgnattr != 0 || !TRIGGER_FOR_AFTER(type))
			continue;
		if (TRIGGER_FOR_ROW(type) ? !(TRIGGER_FOR_INSERT(type) && TRIGGER_FOR_UPDATE(type) && TRIGGER_FOR_DELETE(type)) : !TRIGGER_FOR_TRUNCATE(type))
			continue;
		if (!calls_capture(t->tgfoid))
			continue;
		if (TRIGGER_FOR_ROW(type))
			writes = true;
		else
			truncates = true;
	}
	return writes && truncates;
}

/* ---------- kyber.track */

PG_FUNCTION_INFO_V1(kyber_track);

/* Tracks an unlogged table, so that live queries read it: its owner may, and any member of the owning role. Calling it again enables a trigger disabled since. */
Datum
kyber_track(PG_FUNCTION_ARGS)
{
	Oid			relid;
	HeapTuple	tuple;
	Form_pg_class form;
	char	   *name;
	char	   *qualified;
	Oid			extension = get_extension_oid("kyber", true);
	StringInfoData sql;

	kyber_refuse_in_worker();
	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("kyber.track needs a table")));
	relid = PG_GETARG_OID(0);
	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tuple))
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("relation with OID %u does not exist", relid)));
	form = (Form_pg_class) GETSTRUCT(tuple);
	name = pstrdup(NameStr(form->relname));
	if (!has_privs_of_role(GetUserId(), form->relowner))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, name);
	if (IsCatalogRelationOid(relid))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is a system catalog", name)));
	ReleaseSysCache(tuple);

	/* Checked again under the lock CREATE TRIGGER takes, which a rename, a SET LOGGED or a DROP waits for: the triggers are made by the table's name. */
	LockRelationOid(relid, ShareRowExclusiveLock);
	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tuple))
		ereport(ERROR, (errcode(ERRCODE_UNDEFINED_TABLE), errmsg("relation with OID %u does not exist", relid)));
	form = (Form_pg_class) GETSTRUCT(tuple);
	name = pstrdup(NameStr(form->relname));
	qualified = quote_qualified_identifier(get_namespace_name(form->relnamespace), name);
	if (!has_privs_of_role(GetUserId(), form->relowner))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE, name);
	if (OidIsValid(extension) && getExtensionOfObject(RelationRelationId, relid) == extension)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("\"%s\" is kyber's own", name)));
	if (form->relkind == RELKIND_PARTITIONED_TABLE)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" is partitioned, and holds no rows itself", name),
				 errhint("Track each of its unlogged partitions.")));
	if (form->relkind != RELKIND_RELATION)
		ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE), errmsg("\"%s\" is not a table", name)));
	if (form->relpersistence == RELPERSISTENCE_PERMANENT)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" is logged, and live queries read it as it is", name)));
	if (form->relpersistence == RELPERSISTENCE_TEMP)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("\"%s\" is temporary, which the worker, a session of its own, cannot see", name)));
	ReleaseSysCache(tuple);

	initStringInfo(&sql);
	appendStringInfo(&sql,
					 "CREATE OR REPLACE TRIGGER kyber_capture AFTER INSERT OR UPDATE OR DELETE ON %s FOR EACH ROW EXECUTE FUNCTION kyber.capture();"
					 "CREATE OR REPLACE TRIGGER kyber_capture_truncate AFTER TRUNCATE ON %s FOR EACH STATEMENT EXECUTE FUNCTION kyber.capture();"
					 "ALTER TABLE %s ENABLE ALWAYS TRIGGER kyber_capture, ENABLE ALWAYS TRIGGER kyber_capture_truncate",
					 qualified, qualified, qualified);
	SPI_connect();
	if (SPI_execute(sql.data, false, 0) < 0)
		elog(ERROR, "kyber: could not install the triggers on %s", qualified);
	SPI_finish();
	PG_RETURN_VOID();
}

/* ---------- setup */

void
kyber_track_init(void)
{
	DefineCustomIntVariable("kyber.tracked_memory",
							"The most the rows of tracked unlogged tables may hold in shared memory while they wait for their worker, across the server.",
							"It grows on use, from nothing. A transaction whose rows do not fit reaches every live query on the tables it wrote.",
							&kyber_tracked_memory, 64, 1, MAX_KILOBYTES / 1024, PGC_SIGHUP, GUC_UNIT_MB, NULL, NULL, NULL);
	/* The message needs no shared memory, so a session that loads the library on its own logs it too. */
	RegisterXactCallback(track_xact_callback, NULL);
	RegisterSubXactCallback(track_subxact_callback, NULL);
	if (!process_shared_preload_libraries_in_progress || IsBinaryUpgrade)
		return;
#if PG_VERSION_NUM >= 150000
	prev_shmem_request = shmem_request_hook;
	shmem_request_hook = track_shmem_request;
#else
	RequestAddinShmemSpace(tracked_size());
#endif
	prev_shmem_startup = shmem_startup_hook;
	shmem_startup_hook = track_shmem_startup;
}
