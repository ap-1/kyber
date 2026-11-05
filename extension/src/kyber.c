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
#include "catalog/pg_control.h"
#include "common/cryptohash.h"
#include "common/hmac.h"
#include "common/sha2.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "replication/message.h"
#include "utils/builtins.h"
#include "utils/resowner.h"

#include "utils/guc.h"

#include "kyber.h"

PG_MODULE_MAGIC;

#define PGKYBER_VERSION "0.1.0"

void		_PG_init(void);

/* The most rows a live query's result may have inside the server; 0 for no limit. */
int			kyber_max_result_rows = 10000;

void
_PG_init(void)
{
	/* Superuser-only: a role may not raise its own limit, so it bounds what one subscriber holds in the worker. */
	DefineCustomIntVariable("kyber.max_result_rows",
							"The most rows a live query's result may have inside the server; 0 for no limit.",
							"A subscription keeps the limit in force when it subscribed; a result with more rows ends it with an error.",
							&kyber_max_result_rows, 10000, 0, PG_INT32_MAX, PGC_SUSET, 0, NULL, NULL, NULL);
	kyber_observer_init();
	kyber_worker_init();
}

/*
 * A message's HMAC-SHA256 in hex, keyed by the cluster's secret nonce, which no SQL function shows.
 * Any role can write a logical decoding message of any prefix (pg_logical_emit_message is open to
 * PUBLIC), so a message's words alone say nothing of who wrote it: without this, any role could
 * register or drop read sets on another role's slot under whatever role it named. The nonce is in
 * shared memory in every process, and the decoding callback may run with no resource owner, which
 * OpenSSL's HMAC needs.
 */
void
kyber_message_mac(const char *message, size_t len, char *hex)
{
	uint8		mac[PG_SHA256_DIGEST_LENGTH];
	ResourceOwner saved = CurrentResourceOwner;
	ResourceOwner owner = saved ? NULL : ResourceOwnerCreate(NULL, "kyber message");
	pg_hmac_ctx *ctx;

	if (owner)
		CurrentResourceOwner = owner;
	ctx = pg_hmac_create(PG_SHA256);
	if (ctx == NULL ||
		pg_hmac_init(ctx, (const uint8 *) GetMockAuthenticationNonce(), MOCK_AUTH_NONCE_LEN) < 0 ||
		pg_hmac_update(ctx, (const uint8 *) message, len) < 0 ||
		pg_hmac_final(ctx, mac, sizeof(mac)) < 0)
		elog(ERROR, "kyber: could not sign a message");
	pg_hmac_free(ctx);
	CurrentResourceOwner = saved;
	if (owner)
		ResourceOwnerDelete(owner);
	hex[hex_encode((const char *) mac, sizeof(mac), hex)] = '\0';
}

static void
emit(text *slot, text *sub, const char *op, const char *body, size_t len)
{
	StringInfoData msg;
	char		mac[KYBER_MESSAGE_MAC_SIZE + 1];

	if (!XLogLogicalInfoActive())
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("live queries need wal_level = logical")));
	initStringInfo(&msg);
	/* Room for the MAC, which covers what follows it. */
	appendStringInfoSpaces(&msg, KYBER_MESSAGE_MAC_SIZE);
	appendStringInfoChar(&msg, '\n');
	/* The login role, which a SET ROLE to a subscriber does not change. */
	appendStringInfo(&msg, "%s\n%u\n%s\n%s\n", text_to_cstring(slot), GetSessionUserId(), op, text_to_cstring(sub));
	appendBinaryStringInfo(&msg, body, len);
	kyber_message_mac(msg.data + KYBER_MESSAGE_MAC_SIZE + 1, msg.len - KYBER_MESSAGE_MAC_SIZE - 1, mac);
	memcpy(msg.data, mac, KYBER_MESSAGE_MAC_SIZE);
#if PG_VERSION_NUM >= 170000
	LogLogicalMessage(KYBER_MESSAGE_PREFIX, msg.data, msg.len, false, true);
#else
	/* Flushed at once, as 17 and later do when asked: a walsender reads only flushed WAL. */
	XLogFlush(LogLogicalMessage(KYBER_MESSAGE_PREFIX, msg.data, msg.len, false));
#endif
	pfree(msg.data);
}

/*
 * The worker captures each rerun itself. A live query that called these would end or restart the
 * capture of its own run, and register a read set that watches nothing: stale for good, and past
 * every refusal.
 */
static void
refuse_in_worker(const char *name)
{
	if (MyBackendType == B_BG_WORKER)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("A live query cannot call %s", name)));
}

PG_FUNCTION_INFO_V1(kyber_capture_begin_sql);
Datum
kyber_capture_begin_sql(PG_FUNCTION_ARGS)
{
	refuse_in_worker("kyber.capture_begin()");
	kyber_capture_begin();
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(kyber_capture_end_sql);
Datum
kyber_capture_end_sql(PG_FUNCTION_ARGS)
{
	StringInfoData readset;
	StringInfoData json;
	bool		refused;

	refuse_in_worker("kyber.capture_end()");
	refused = kyber_capture_refused();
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
	refuse_in_worker("kyber.capture_reset()");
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
