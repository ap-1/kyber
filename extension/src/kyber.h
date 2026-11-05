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
#include "lib/stringinfo.h"
#if PG_VERSION_NUM >= 160000
#include "varatt.h"
#endif

/* The prefix of every logical decoding message kyber writes. */
#define KYBER_MESSAGE_PREFIX "kyber"

/* A message's first line: its HMAC-SHA256, in hex, over everything after that line. */
#define KYBER_MESSAGE_MAC_SIZE 64

/* The longest row key, its columns' binary forms in hex: a longer one watches the table whole. */
#define KYBER_KEY_SIZE 320

/*
 * The read set text, one line per record. Values are length-prefixed, so any bytes may follow.
 *
 *   A                                every table (a provisional read set)
 *   S <xmin> <xmax> <xip>,…          the snapshot the query ran in
 *   D <relid>                        a relation the plans depended on: DDL on it reaches the query
 *   P <cache> <hash>                 a catalog entry the plans depended on (a function, a domain), as the
 *                                    plan cache names it: an invalidation of it reaches the query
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
extern void kyber_message_mac(const char *message, size_t len, char *hex);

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

/* worker.c */
extern void kyber_worker_init(void);

/* a row key, one length-prefixed column at a time, each its binary form in hex (observer.c) */
extern void kyber_append_key_part(StringInfo key, const char *hex);

#endif
