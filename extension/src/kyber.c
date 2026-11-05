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

/* The most rows a live query's result may have inside the server; 0 for no limit. */
int			kyber_max_result_rows = 10000;

/* The most bytes of JSON text a live query's rows may take inside the server; 0 for no limit. */
int			kyber_max_result_bytes = 8 * 1024 * 1024;

/* The most memory, in kB, one database's worker may hold in live queries; 0 for no limit. Its default is for the smallest instance a host runs, with 1 GB of RAM. */
int			kyber_max_worker_memory = 64 * 1024;

void
_PG_init(void)
{
	/* Superuser-only: a role may not raise its own limit, so it bounds what one subscriber holds in the worker. */
	DefineCustomIntVariable("kyber.max_result_rows",
							"The most rows a live query's result may have inside the server; 0 for no limit.",
							"A subscription keeps the limit in force when it subscribed; a result with more rows ends it with an error.",
							&kyber_max_result_rows, 10000, 0, PG_INT32_MAX, PGC_SUSET, 0, NULL, NULL, NULL);
	/* Superuser-only for the same reason: a run holds its rows' text, and each subscriber that needs it a copy of it. */
	DefineCustomIntVariable("kyber.max_result_bytes",
							"The most bytes of JSON text a live query's rows may take inside the server; 0 for no limit.",
							"A subscription keeps the limit in force when it subscribed; a larger result ends it with an error.",
							&kyber_max_result_bytes, 8 * 1024 * 1024, 0, PG_INT32_MAX, PGC_SUSET, GUC_UNIT_BYTE, NULL, NULL, NULL);
	/* Superuser-only, and read by the worker alone: from the server's configuration, at each reload, and from ALTER DATABASE … SET, when the worker starts. */
	DefineCustomIntVariable("kyber.max_worker_memory",
							"The most memory one database's worker may hold in live queries; 0 for no limit.",
							"Past it, a new subscription is refused, and a query whose result grows past it ends, each with an error naming this setting.",
							&kyber_max_worker_memory, 64 * 1024, 0, PG_INT32_MAX, PGC_SUSET, GUC_UNIT_KB, NULL, NULL, NULL);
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
