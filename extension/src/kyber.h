/*
 * kyber: live queries inside Postgres.
 *
 * The observer (observer.c) records what a live query read as it runs: for each table, the index
 * ranges its scans covered and the keys of the rows they returned, or the whole table where a scan
 * covered no range. The output plugin (decoder.c), which the worker (worker.c) runs in its own
 * process, matches every committed change against those read sets, and reports which queries a
 * transaction reached. The worker reruns them.
 */
#ifndef PGKYBER_H
#define PGKYBER_H

#include "postgres.h"
#include "access/tupdesc.h"
#include "datatype/timestamp.h"
#include "lib/stringinfo.h"
#include "storage/condition_variable.h"
#include "utils/dsa.h"
#include "utils/tuplestore.h"
#if PG_VERSION_NUM >= 160000
#include "varatt.h"
#endif

/* The longest row key, its columns' binary forms in hex: a longer one watches the table whole. */
#define KYBER_KEY_SIZE 320

/*
 * The read set text, one line per record. Values are length-prefixed, so any bytes may follow.
 *
 *   A                                every table
 *   S <xmin> <xmax> <xip>,…          the snapshot the query ran in
 *   D <relid>                        a relation the plans depended on: DDL on it reaches the query
 *   R <relid> C                      a table, every change to it
 *   R <relid> F                      a table, by range; its old rows are whole (REPLICA IDENTITY FULL)
 *   R <relid> K <att>:<type>[,…]     a table, by range and by the keys of the rows read, these columns
 *   G                                a range of the last table: the terms that follow, all true
 *   T <att> <coltype> <fn> <coll> <type> <k> <len>\n<value>\n
 *                                    a term: fn(column att, value) is true, where the column is of
 *                                    type coltype; k is v (a value of type), a (an array of type,
 *                                    any element), n (IS NULL) or m (IS NOT NULL); the value is the
 *                                    type's binary form in hex
 *   I <len>\n<key>\n                 the key of a row the scans returned: each column's binary form
 *                                    in hex, as kyber_append_key_part writes it
 */

/* kyber.c */
extern int kyber_max_result_rows;
extern int kyber_max_result_bytes;
extern int kyber_max_worker_memory;
extern bool kyber_worker_enabled;
extern int kyber_rerun_timeout;
extern int kyber_rerun_lock_timeout;
extern int kyber_rerun_max_share;

/* observer.c */
extern bool kyber_capture_in_server;
extern void kyber_observer_init(void);
extern void kyber_capture_begin(void);
extern void kyber_capture_end(StringInfo readset, StringInfo json);
extern void kyber_capture_reset(void);
extern bool kyber_capture_refused(void);
extern char *kyber_capture_refusal(void);
extern void kyber_capture_watches(void (*add) (int cacheid, uint32 hash));
extern char *kyber_capture_coarse(MemoryContext cxt);

/* decoder.c, for the worker */
struct LogicalDecodingContext;
extern void kyber_decoder_set(struct LogicalDecodingContext *ctx, int64 id, const char *readset, Size size);
extern void kyber_decoder_drop(struct LogicalDecodingContext *ctx, int64 id);
extern uint64 kyber_decoder_checks(struct LogicalDecodingContext *ctx);
extern Size kyber_decoder_bytes(struct LogicalDecodingContext *ctx, int64 id);

/* worker.c */
extern void kyber_worker_init(void);
extern void kyber_worker_wake(Oid dboid, bool sweep);

/* delivery.c: each client's channel and what waits there, in shared memory */
typedef struct KyberChannel KyberChannel;
typedef enum KyberRoom
{
	KYBER_ROOM,
	KYBER_ROOM_NONE,
	KYBER_ROOM_GONE
} KyberRoom;
typedef enum KyberQueued
{
	KYBER_QUEUED,
	KYBER_NO_ROOM,
	KYBER_GONE,
	KYBER_TOO_BIG
} KyberQueued;
extern int kyber_delivery_memory;
extern Size kyber_delivery_shmem_size(void);
extern void kyber_delivery_shmem_init(void);
extern void kyber_delivery_attach(void);
extern void kyber_delivery_set_limit(void);
extern Size kyber_delivery_limit(void);
extern dsa_pointer kyber_delivery_allocate(Size size);
extern void *kyber_delivery_address(dsa_pointer p);
extern void kyber_delivery_free(dsa_pointer p);
extern void kyber_delivery_stats(uint64 *bytes, uint64 *evictions);
extern KyberChannel *kyber_channel_touch(int64 channel, int64 after, Oid owner, bool reading, bool *tell);
extern ConditionVariable *kyber_channel_cv(KyberChannel *c);
extern int kyber_channel_read(KyberChannel *c, int64 channel, Oid owner, int64 after, int limit, Tuplestorestate *store, TupleDesc desc, int64 *last, bool *more);
extern uint64 kyber_channel_lease(int64 channel, Oid owner);
extern KyberRoom kyber_channel_room(int64 channel, Oid owner, uint64 lease, Size need);
extern KyberQueued kyber_channel_queue(int64 channel, Oid owner, uint64 lease, int64 seq, int64 sub, const char *text, Size len, bool first, dsa_pointer *shared_text);
extern void kyber_text_release(dsa_pointer p, Size len);
extern void kyber_channels_wake(void);
extern int kyber_channels_max(void);
extern int kyber_channels_expire(TimestampTz cutoff, uint64 *leases);
extern void kyber_channels_reset(Oid dboid);

/* a row key, one length-prefixed column at a time, each its binary form in hex (observer.c) */
extern void kyber_append_key_part(StringInfo key, const char *hex);

#endif
