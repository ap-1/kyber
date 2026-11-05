/*
 * kyber's SQL functions, and the read sets they write into the WAL for the output plugin.
 *
 *   kyber.capture_begin()                    starts recording what this backend's queries read
 *   kyber.capture_end(slot, sub) -> text     stops, registers the read set on the slot, returns it as JSON
 *   kyber.capture_reset()                    forgets a capture, as after an error
 *   kyber.watch(slot, sub, readset)          registers a read set given as text (a provisional one)
 *   kyber.unwatch(slot, sub)                 forgets a subscription
 *   kyber.version() -> text
 *
 * A registration is a non-transactional logical decoding message: the plugin applies it at its
 * place in the WAL, whether or not the transaction that wrote it commits.
 */
#include "postgres.h"

#include "access/xlog.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "replication/message.h"
#include "utils/builtins.h"

#include "utils/guc.h"

#include "kyber.h"

PG_MODULE_MAGIC;

#define PGKYBER_VERSION "0.1.0"

void		_PG_init(void);

#define KYBER_RERUN_LOCK_TIMEOUT_DEFAULT 50

/* The most rows a live query's result may have inside the server; 0 for no limit. */
int			kyber_max_result_rows = 10000;

/* The longest one rerun may take, in milliseconds; 0 for no limit. */
int			kyber_rerun_timeout = 1000;

/* The longest a rerun waits for a lock, in milliseconds; 0 for as long as kyber.rerun_timeout allows. */
int			kyber_rerun_lock_timeout = KYBER_RERUN_LOCK_TIMEOUT_DEFAULT;

/* The most of the worker's time one query's reruns may take, in percent; 100 for no limit. */
int			kyber_rerun_max_share = 10;

void
_PG_init(void)
{
	/* Superuser-only: a role may not raise its own limit, so it bounds what one subscriber holds in the worker. */
	DefineCustomIntVariable("kyber.max_result_rows",
							"The most rows a live query's result may have inside the server; 0 for no limit.",
							"A subscription keeps the limit in force when it subscribed; a result with more rows ends it with an error.",
							&kyber_max_result_rows, 10000, 0, PG_INT32_MAX, PGC_SUSET, 0, NULL, NULL, NULL);
	/* Superuser-only: the worker is every live query's, so a subscriber's settings may not lift it. */
	DefineCustomIntVariable("kyber.rerun_timeout",
							"The longest one rerun of a live query may take; 0 for no limit.",
							"A rerun that takes longer ends its live query with an error naming this setting. The worker reads it when it starts and at a reload.",
							&kyber_rerun_timeout, 1000, 0, PG_INT32_MAX, PGC_SUSET, GUC_UNIT_MS, NULL, NULL, NULL);
	/* Superuser-only too: while a migration waits for its lock, every query on the table queues behind it, and a rerun there holds up the worker. */
	DefineCustomIntVariable("kyber.rerun_lock_timeout",
							"The longest a rerun of a live query waits for a lock; 0 for as long as kyber.rerun_timeout allows.",
							"A rerun that waits this long is no failure: its live query stays dirty and runs again shortly. The worker reads it when it starts and at a reload.",
							&kyber_rerun_lock_timeout, KYBER_RERUN_LOCK_TIMEOUT_DEFAULT, 0, PG_INT32_MAX, PGC_SUSET, GUC_UNIT_MS, NULL, NULL, NULL);
	/* Superuser-only: it is what keeps one expensive query under constant writes from taking the worker from the others. */
	DefineCustomIntVariable("kyber.rerun_max_share",
							"The most of the worker's time one live query's reruns may take, in percent; 100 for no limit.",
							"After a rerun, the query waits until this share holds: at 10, a rerun that took 100 ms runs again no sooner than 900 ms later, however many commits reached it. The worker reads it when it starts and at a reload.",
							&kyber_rerun_max_share, 10, 1, 100, PGC_SUSET, 0, NULL, NULL, NULL);
	kyber_observer_init();
	kyber_worker_init();
}

static void
emit(text *slot, text *sub, const char *op, const char *body, size_t len)
{
	StringInfoData msg;

	if (!XLogLogicalInfoActive())
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("live queries need wal_level = logical")));
	initStringInfo(&msg);
	/* The login role, which a SET ROLE to a subscriber does not change. */
	appendStringInfo(&msg, "%s\n%u\n%s\n%s\n", text_to_cstring(slot), GetSessionUserId(), op, text_to_cstring(sub));
	appendBinaryStringInfo(&msg, body, len);
#if PG_VERSION_NUM >= 170000
	LogLogicalMessage(KYBER_MESSAGE_PREFIX, msg.data, msg.len, false, true);
#else
	/* Flushed at once, as 17 and later do when asked: a walsender reads only flushed WAL. */
	XLogFlush(LogLogicalMessage(KYBER_MESSAGE_PREFIX, msg.data, msg.len, false));
#endif
	pfree(msg.data);
}

PG_FUNCTION_INFO_V1(kyber_capture_begin_sql);
Datum
kyber_capture_begin_sql(PG_FUNCTION_ARGS)
{
	kyber_capture_begin();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_capture_end_sql);
Datum
kyber_capture_end_sql(PG_FUNCTION_ARGS)
{
	StringInfoData readset;
	StringInfoData json;
	bool		refused = kyber_capture_refused();

	initStringInfo(&readset);
	initStringInfo(&json);
	kyber_capture_end(&readset, &json);
	/*
	 * A refused read set is not registered, and the provisional one is withdrawn: the driver ends
	 * the live query with the reason.
	 */
	if (!PG_ARGISNULL(0) && !PG_ARGISNULL(1))
	{
		if (refused)
			emit(PG_GETARG_TEXT_PP(0), PG_GETARG_TEXT_PP(1), "drop", "", 0);
		else
			emit(PG_GETARG_TEXT_PP(0), PG_GETARG_TEXT_PP(1), "set", readset.data, readset.len);
	}
	kyber_capture_reset();
	PG_RETURN_TEXT_P(cstring_to_text_with_len(json.data, json.len));
}

PG_FUNCTION_INFO_V1(kyber_capture_reset_sql);
Datum
kyber_capture_reset_sql(PG_FUNCTION_ARGS)
{
	kyber_capture_reset();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_watch_sql);
Datum
kyber_watch_sql(PG_FUNCTION_ARGS)
{
	text	   *readset = PG_GETARG_TEXT_PP(2);

	emit(PG_GETARG_TEXT_PP(0), PG_GETARG_TEXT_PP(1), "set", VARDATA_ANY(readset), VARSIZE_ANY_EXHDR(readset));
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_unwatch_sql);
Datum
kyber_unwatch_sql(PG_FUNCTION_ARGS)
{
	emit(PG_GETARG_TEXT_PP(0), PG_GETARG_TEXT_PP(1), "drop", "", 0);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_version);
Datum
kyber_version(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(PGKYBER_VERSION));
}
