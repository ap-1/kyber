/*
 * pgkyber: live queries inside Postgres.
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

/* The prefix of every logical decoding message pgkyber writes. */
#define KYBER_MESSAGE_PREFIX "kyber"

/*
 * The read set text, one line per record. Values are length-prefixed, so any bytes may follow.
 *
 *   A                                every table (a provisional read set)
 *   R <relid> C                      a table, every change to it
 *   R <relid> F                      a table, by range; its old rows are whole (REPLICA IDENTITY FULL)
 *   R <relid> K <att>[,<att>…]       a table, by range and by the keys of the rows read, these columns
 *   G                                a range of the last table: the terms that follow, all true
 *   T <att> <fn> <coll> <type> <k> <len>\n<value>\n
 *                                    a term: fn(column att, value) is true; k is v (a value of
 *                                    type), a (an array of type, any element), n (IS NULL) or m
 *                                    (IS NOT NULL)
 *   I <len>\n<key>\n                 the key of a row the scans returned, as kyber_key encodes it
 */

/* observer.c */
extern void kyber_observer_init(void);
extern void kyber_capture_begin(void);
extern void kyber_capture_end(StringInfo readset, StringInfo json);
extern void kyber_capture_reset(void);
extern bool kyber_capture_refused(void);

/* a row key, one length-prefixed column at a time (observer.c) */
extern void kyber_append_key_part(StringInfo key, const char *value);

#endif
