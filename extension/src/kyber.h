/*
 * kyber: live queries inside Postgres.
 *
 * The observer (observer.c) records what a live query read as it runs: for each table, the index
 * ranges its scans covered and the keys of the rows they returned, or the whole table where a scan
 * covered no range. The output plugin (decoder.c) matches every committed change against the read
 * sets the driver registered, and sends the driver only which subscriptions a transaction reached.
 *
 * A read set travels from the driver's session to the walsender as a logical decoding message,
 * not as a table: it is decoded in WAL order with the commits around it, so the plugin applies
 * each read set from exactly the point it was written.
 */
#ifndef PGKYBER_H
#define PGKYBER_H

#include "postgres.h"
#include "access/htup.h"
#include "access/tupdesc.h"
#include "access/xlogdefs.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "nodes/pg_list.h"
#if PG_VERSION_NUM >= 160000
#include "varatt.h"
#endif

/* The prefix of every logical decoding message kyber writes. */
#define KYBER_MESSAGE_PREFIX "kyber"

/* The longest row key, its columns' binary forms in hex: a longer one watches the table whole. */
#define KYBER_KEY_SIZE 320

/*
 * The read set text, one line per record. Values are length-prefixed, so any bytes may follow.
 *
 *   A                                every table (a provisional read set)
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
extern bool kyber_delta_path;
extern int kyber_delta_check_seconds;

/* observer.c */
extern void kyber_observer_init(void);
extern void kyber_capture_begin(void);
extern void kyber_capture_end(StringInfo readset, StringInfo json);
extern void kyber_capture_reset(void);
extern bool kyber_capture_refused(void);
extern char *kyber_capture_refusal(void);

/* decoder.c, for the worker */
struct LogicalDecodingContext;
extern void kyber_decoder_set(struct LogicalDecodingContext *ctx, int64 id, const char *readset, Size size);
extern void kyber_decoder_drop(struct LogicalDecodingContext *ctx, int64 id);
extern bool kyber_decoder_delta(struct LogicalDecodingContext *ctx, int64 id, Oid relid);
extern const char *kyber_decoder_sole_key(struct LogicalDecodingContext *ctx, int64 id);
extern void kyber_decoder_drop_key(struct LogicalDecodingContext *ctx, int64 id, const char *key);

/* worker.c */
extern void kyber_worker_init(void);

/* delta.c: a change the worker applies to a result instead of running the query again. */

/* A committed change, shared by every query it reached until each has applied it. */
typedef struct KyberChange
{
	int			refs;
	TransactionId xid;
	XLogRecPtr	lsn;			/* the end of its commit record */
	bool		insert;
	HeapTuple	newt;			/* whole but for unchanged TOASTed values, which stay pointers; NULL for a deletion */
	HeapTuple	oldt;			/* the replica identity of the row it replaced; NULL when that is the new row's */
	Size		size;
} KyberChange;

/* The rows of a result, in order, with what a change needs to place itself among them. */
typedef struct DeltaRows
{
	int			nrows;
	char	  **rows;			/* each row as JSON text */
	uint64	   *hashes;
	char	  **keys;			/* each row's replica identity key */
	Datum	   *sort;			/* each row's sort columns' values */
	bool	   *sortnull;
	bool	   *isnew;			/* a working copy's: made by this apply, in its memory */
	uint64		xor;
	uint64		first;
	uint64		last;
} DeltaRows;

typedef struct DeltaPlan DeltaPlan;
typedef struct DeltaEval DeltaEval;

/* What FNV-1a 64 starts from, and one value of a row added to its JSON text and its hash (worker.c). */
#define KYBER_ROW_HASH_START UINT64CONST(0xcbf29ce484222325)
extern uint64 kyber_row_append(StringInfo s, uint64 hash, const char *value, bool first);
extern bool kyber_delta_note(int64 id, KyberChange *change, TupleDesc desc);

extern KyberChange *kyber_change_make(TupleDesc desc, HeapTuple newt, HeapTuple oldt, bool insert, TransactionId xid, XLogRecPtr lsn);
extern void kyber_change_release(KyberChange *change);
extern Size kyber_change_bytes(void);
extern DeltaPlan *kyber_delta_classify(SPIPlanPtr plan, MemoryContext parent);
extern bool kyber_delta_same(DeltaPlan *a, DeltaPlan *b);
extern void kyber_delta_free(DeltaPlan *plan);
extern Oid kyber_delta_relid(DeltaPlan *plan);
extern bool kyber_delta_desc_ok(DeltaPlan *plan, TupleDesc desc);
extern uint64 kyber_delta_gen(DeltaPlan *plan);
extern bool kyber_delta_hidden_key(DeltaPlan *plan);
extern bool kyber_delta_seed(DeltaPlan *plan, SPITupleTable *table, int nrows, char ***keys, Datum **sort, bool **sortnull);
extern void kyber_delta_copy_seed(DeltaPlan *plan, int nrows, char **keys, Datum *sort, bool *sortnull, char ***keys_out, Datum **sort_out, bool **sortnull_out);
extern void kyber_delta_working_copy(DeltaPlan *plan, DeltaRows *from, int extra, DeltaRows *to);
extern void kyber_delta_install(DeltaPlan *plan, DeltaRows *from, DeltaRows *to, int *capacity, List *freed);
extern DeltaEval *kyber_delta_eval_begin(DeltaPlan *plan, int nptypes, Oid *ptypes);
extern void kyber_delta_eval_end(DeltaEval *ev);
extern bool kyber_delta_apply(DeltaEval *ev, int nparams, char **params, List *changes, DeltaRows *rows, StringInfo edits, List **touched, List **freed);

/* a row key, one length-prefixed column at a time, each its binary form in hex (observer.c) */
extern void kyber_append_key_part(StringInfo key, const char *hex);

#endif
