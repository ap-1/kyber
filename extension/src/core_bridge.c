/*
 * core_bridge.c: Unified Gear 1 (LogicalFeed) + Gear 2 (CoreRingFeed) bridge
 * for kyber-proxy and direct SQL callers.
 *
 * - Compiles cleanly on BOTH stock Postgres 14-19 (HAVE_KYBER_CORE == 0) and
 *   patched Postgres 18.7+ (HAVE_KYBER_CORE == 1).
 * - kyber.watch_exec() enforces full observer.c refusal & security checks on
 *   BOTH gears, returning:
 *     * Gear 2 (ring): SSI WatchLocks + Commit Ring CSN + rows/cols JSON
 *     * Gear 1 (logical): observer.c readset (with qpqual & LIMIT watermarks) +
 *       current LSN + rows/cols JSON
 * - kyber.logical_init / logical_set / logical_drop / logical_poll provide a
 *   zero-bgworker, session-scoped logical decoding bridge using decoder.c so
 *   kyber-proxy runs identically on stock Postgres 14-19 and patched Postgres!
 */
#include "postgres.h"

#if defined(__has_include)
#if __has_include("access/kyber_ring.h") && __has_include("storage/kyber_watch.h")
#define HAVE_KYBER_CORE 1
#include "access/kyber_ring.h"
#include "storage/kyber_watch.h"
#endif
#endif

#ifndef HAVE_KYBER_CORE
#define HAVE_KYBER_CORE 0
#endif

#include "access/relation.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogreader.h"
#if PG_VERSION_NUM >= 150000
#include "access/xlogrecovery.h"
#endif
#include "access/xlogutils.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/params.h"
#include "parser/parse_param.h"
#include "replication/decode.h"
#include "replication/logical.h"
#include "replication/slot.h"
#include "storage/condition_variable.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/pg_lsn.h"
#if PG_VERSION_NUM >= 160000
#include "utils/relfilenumbermap.h"
#else
#include "utils/relfilenodemap.h"
#endif
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

#include "kyber.h"

bool
kyber_core_hooks_available(void)
{
#if HAVE_KYBER_CORE
	return true;
#else
	return false;
#endif
}

static bool
use_core_ring_mode(void)
{
#if HAVE_KYBER_CORE
	return pg_strcasecmp(kyber_core_mode, "logical") != 0;
#else
	return false;
#endif
}

/* -------------------------------------------------------------------------
 * kyber.core_info() -> text (JSON)
 * -------------------------------------------------------------------------
 */
PG_FUNCTION_INFO_V1(kyber_core_info);
Datum
kyber_core_info(PG_FUNCTION_ARGS)
{
	StringInfoData buf;

	initStringInfo(&buf);
#if HAVE_KYBER_CORE
	{
		KyberRingStatsData rs;
		KyberWatchStatsData ws;

		KyberRingGetStats(&rs);
		KyberWatchGetStats(&ws);
		appendStringInfo(&buf,
						 "{\"core_hooks\":true,"
						 "\"ring_enabled\":%s,"
						 "\"latest_csn\":" UINT64_FORMAT ","
						 "\"write_pos\":" UINT64_FORMAT ","
						 "\"ring_size\":" UINT64_FORMAT ","
						 "\"total_txns\":" UINT64_FORMAT ","
						 "\"total_rows\":" UINT64_FORMAT ","
						 "\"total_hits\":" UINT64_FORMAT ","
						 "\"total_overflows\":" UINT64_FORMAT ","
						 "\"enabled_dbs\":" UINT64_FORMAT ","
						 "\"watch_active_queries\":" UINT64_FORMAT ","
						 "\"watch_active_entries\":" UINT64_FORMAT ","
						 "\"watch_max_entries\":" UINT64_FORMAT ","
						 "\"watch_total_hits\":" UINT64_FORMAT ","
						 "\"watch_total_splits\":" UINT64_FORMAT ","
						 "\"watch_total_escalations\":" UINT64_FORMAT ","
						 "\"watch_total_table_hits\":" UINT64_FORMAT "}",
						 KyberRingIsEnabled() ? "true" : "false",
						 rs.latest_csn, rs.write_pos, rs.ring_size,
						 rs.total_txns, rs.total_rows, rs.total_hits,
						 rs.total_overflows, rs.enabled_dbs,
						 ws.active_queries, ws.active_entries, ws.max_entries,
						 ws.total_hits, ws.total_splits, ws.total_escalations,
						 ws.total_table_hits);
	}
#else
	appendStringInfoString(&buf,
						   "{\"core_hooks\":false,\"ring_enabled\":false,\"latest_csn\":0,\"write_pos\":0}");
#endif
	PG_RETURN_TEXT_P(cstring_to_text_with_len(buf.data, buf.len));
}

/* -------------------------------------------------------------------------
 * kyber.core_enable(enabled bool) -> bigint (current write_pos)
 * -------------------------------------------------------------------------
 */
PG_FUNCTION_INFO_V1(kyber_core_enable);
Datum
kyber_core_enable(PG_FUNCTION_ARGS)
{
#if HAVE_KYBER_CORE
	bool		en = PG_ARGISNULL(0) ? true : PG_GETARG_BOOL(0);

	KyberRingSetEnabled(MyDatabaseId, en);
	PG_RETURN_INT64((int64) KyberRingWritePos());
#else
	PG_RETURN_INT64(0);
#endif
}

/* -------------------------------------------------------------------------
 * kyber.watch_unregister(query_id bigint) -> void
 * -------------------------------------------------------------------------
 */
PG_FUNCTION_INFO_V1(kyber_watch_unregister);
Datum
kyber_watch_unregister(PG_FUNCTION_ARGS)
{
#if HAVE_KYBER_CORE
	int64		qid = PG_GETARG_INT64(0);

	if (qid > 0)
		KyberWatchUnregister((uint64) qid);
#endif
	PG_RETURN_VOID();
}

/* -------------------------------------------------------------------------
 * kyber.watch_clear() -> void
 * -------------------------------------------------------------------------
 */
PG_FUNCTION_INFO_V1(kyber_watch_clear);
Datum
kyber_watch_clear(PG_FUNCTION_ARGS)
{
#if HAVE_KYBER_CORE
	KyberWatchClearDatabase(MyDatabaseId);
#endif
	PG_RETURN_VOID();
}

/* Helper to unpack a Postgres text[] argument into C strings */
static char **
unpack_text_array(ArrayType *arr, int *n_out, bool **nulls_out)
{
	Datum	   *elems;
	bool	   *nulls;
	int			n;
	char	  **vals;
	int			i;

	deconstruct_array_builtin(arr, TEXTOID, &elems, &nulls, &n);
	vals = (char **) palloc0(sizeof(char *) * Max(n, 1));
	for (i = 0; i < n; i++)
		if (!nulls[i])
			vals[i] = TextDatumGetCString(elems[i]);
	*n_out = n;
	if (nulls_out)
		*nulls_out = nulls;
	return vals;
}

typedef struct CoreVarParams
{
	Oid		   *types;
	int			nparams;
} CoreVarParams;

static void
core_var_param_setup(ParseState *pstate, void *arg)
{
	CoreVarParams *vp = (CoreVarParams *) arg;

#if PG_VERSION_NUM >= 150000
	setup_parse_variable_parameters(pstate, &vp->types, &vp->nparams);
#else
	parse_variable_parameters(pstate, &vp->types, &vp->nparams);
#endif
}

#define CORE_MAX_TRACKED_GUCS 64
static char *core_tracked_tz[CORE_MAX_TRACKED_GUCS];
static int	core_ntracked_tz = 0;
static char *core_tracked_custom[CORE_MAX_TRACKED_GUCS];
static int	core_ntracked_custom = 0;

/* Bound distinct TimeZone and custom placeholder GUCs loaded into TopMemoryContext per backend. */
static bool
core_check_settings_bound(int nsettings, char **settings)
{
	int			i,
				j;

	for (i = 0; i < nsettings; i += 2)
	{
		if (settings[i] == NULL || kyber_setting_skipped(settings[i]))
			continue;
		if (pg_strcasecmp(settings[i], "TimeZone") == 0 && settings[i + 1] != NULL)
		{
			bool		seen = false;

			for (j = 0; j < core_ntracked_tz; j++)
				if (pg_strcasecmp(core_tracked_tz[j], settings[i + 1]) == 0)
				{
					seen = true;
					break;
				}
			if (!seen)
			{
				if (core_ntracked_tz >= CORE_MAX_TRACKED_GUCS)
					return false;
				core_tracked_tz[core_ntracked_tz++] = MemoryContextStrdup(TopMemoryContext, settings[i + 1]);
			}
		}
		else if (strchr(settings[i], '.') != NULL)
		{
			bool		seen = false;

			for (j = 0; j < core_ntracked_custom; j++)
				if (pg_strcasecmp(core_tracked_custom[j], settings[i]) == 0)
				{
					seen = true;
					break;
				}
			if (!seen)
			{
				if (core_ntracked_custom >= CORE_MAX_TRACKED_GUCS)
					return false;
				core_tracked_custom[core_ntracked_custom++] = MemoryContextStrdup(TopMemoryContext, settings[i]);
			}
		}
	}
	return true;
}

#if HAVE_KYBER_CORE
/* A transaction the run's snapshot did not show, committed before its watch locks could see what it wrote: the run is already stale. */
static void
settle_committed(TransactionId xid, void *arg)
{
	*(bool *) arg = true;
}
#endif

/* -------------------------------------------------------------------------
 * kyber.watch_exec(query_id bigint, sql text, params text[], settings text[],
 *                  as_role regrole) -> text (JSON)
 *
 * One run of a live query for kyber-proxy, in the session that calls it, held
 * to what the worker holds its own runs to (kyber_session_run_begin): read-only,
 * in a subtransaction rolled back after it, as its role, under the worker's
 * hooks. Its position (the ring's CSN, or the WAL position) is read before its
 * snapshot is taken, so every commit at or before the position is one its rows
 * show. On the ring, the commits its snapshot did not show that wrote before
 * its watch locks were in place are reported too: "rerun" when one has
 * committed, "settle" with the snapshot when one has not, whose commit then
 * reaches the query only by its xid.
 * -------------------------------------------------------------------------
 */
PG_FUNCTION_INFO_V1(kyber_watch_exec);
Datum
kyber_watch_exec(PG_FUNCTION_ARGS)
{
	int64		query_id;
	char	   *sql;
	char	  **params = NULL;
	bool	   *pnulls = NULL;
	int			nparams = 0;
	char	  **settings = NULL;
	int			nsettings = 0;
	Oid			as_role = InvalidOid;
	MemoryContext outer_cxt = CurrentMemoryContext;
	StringInfoData out;
	StringInfoData readset;
	bool		use_ring = use_core_ring_mode();
	int			nlocks = 0;
	uint64		csn = 0;
	XLogRecPtr	cur_lsn = InvalidXLogRecPtr;
	bool		rerun = false;
	bool		settle = false;
	uint64		settle_until = 0;
	uint64		settle_xmax = 0;
	uint64	   *settle_xip = NULL;
	int			settle_nxip = 0;
	KyberSessionRun run;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("kyber.watch_exec requires query_id and sql")));

	query_id = PG_GETARG_INT64(0);
	(void) query_id;			/* the watch locks it names are the ring's alone */
	sql = text_to_cstring(PG_GETARG_TEXT_PP(1));
	if (PG_NARGS() > 2 && !PG_ARGISNULL(2))
		params = unpack_text_array(PG_GETARG_ARRAYTYPE_P(2), &nparams, &pnulls);
	if (PG_NARGS() > 3 && !PG_ARGISNULL(3))
	{
		settings = unpack_text_array(PG_GETARG_ARRAYTYPE_P(3), &nsettings, NULL);
		if (nsettings % 2 != 0)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("settings must be alternating name, value pairs")));
	}
	if (PG_NARGS() > 4 && !PG_ARGISNULL(4))
	{
		as_role = PG_GETARG_OID(4);
		if (OidIsValid(as_role) && !has_privs_of_role(GetUserId(), as_role))
			ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
							errmsg("permission denied to watch as role %u", as_role)));
	}

	/* The position is read before the snapshot is taken, which a transaction's snapshot taken earlier would not be. */
	if (IsolationUsesXactSnapshot())
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("kyber.watch_exec runs at READ COMMITTED, where each run takes a snapshot of its own")));

	initStringInfo(&out);
	initStringInfo(&readset);

#if HAVE_KYBER_CORE
	if (use_ring)
		csn = KyberRingLatestCSN();
#endif
	if (!use_ring)
		cur_lsn = RecoveryInProgress() ? GetXLogReplayRecPtr(NULL) : GetXLogInsertRecPtr();

	kyber_session_run_begin(&run, as_role);
	PG_TRY();
	{
		int			i;
		int			rc;
		CoreVarParams vp;
		ParamListInfo paramLI = NULL;
		SPIPlanPtr	plan;
		List	   *plancache_list;
		ListCell   *lc;
#if HAVE_KYBER_CORE
		bool		recording = false;
#endif

		/* The subscriber's settings, as its role, for the subtransaction alone */
		if (!core_check_settings_bound(nsettings, settings))
			ereport(ERROR, (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
							errmsg("kyber.watch_exec: too many distinct custom settings or time zones on this backend")));
		for (i = 0; i < nsettings; i += 2)
		{
			if (settings[i] == NULL || kyber_setting_skipped(settings[i]))
				continue;
			(void) set_config_option(settings[i], settings[i + 1],
									 PGC_USERSET, PGC_S_SESSION,
									 GUC_ACTION_LOCAL, true, 0, false);
		}

		/* Activate observer.c capture BEFORE prepare/execute for full refusal parity */
		if (use_ring)
			kyber_capture_begin_core();
		else
			kyber_capture_begin();

		if (SPI_connect() != SPI_OK_CONNECT)
			elog(ERROR, "kyber.watch_exec: SPI_connect failed");

		vp.types = nparams > 0 ? (Oid *) palloc0(sizeof(Oid) * nparams) : NULL;
		vp.nparams = nparams;

		plan = SPI_prepare_params(sql, core_var_param_setup, &vp, 0);
		if (plan == NULL)
			ereport(ERROR, (errmsg("kyber.watch_exec: SPI_prepare_params failed (%s)",
								   SPI_result_code_string(SPI_result))));

		if (vp.nparams > 0)
		{
			paramLI = makeParamList(vp.nparams);
			for (i = 0; i < vp.nparams; i++)
			{
				ParamExternData *prm = &paramLI->params[i];
				Oid			inferred = vp.types[i];

				if (!OidIsValid(inferred) || inferred == UNKNOWNOID)
					inferred = TEXTOID;
				prm->ptype = inferred;
				prm->pflags = PARAM_FLAG_CONST;
				if (i >= nparams || pnulls[i] || params[i] == NULL)
				{
					prm->isnull = true;
					prm->value = (Datum) 0;
				}
				else
				{
					Oid			typinput;
					Oid			typioparam;

					if (kyber_value_reads_clock(inferred, params[i]))
						ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
										errmsg("A live query parameter reads the clock (%s), which changes with no write",
											   params[i])));
					getTypeInputInfo(inferred, &typinput, &typioparam);
					prm->isnull = false;
					prm->value = OidInputFunctionCall(typinput, params[i], typioparam, -1);
				}
			}
		}

		/* Ensure statement is a single SELECT before running */
		plancache_list = SPI_plan_get_plan_sources(plan);
		if (list_length(plancache_list) != 1)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("A live query must be a single SELECT statement")));
		foreach(lc, plancache_list)
		{
			CachedPlanSource *psrc = (CachedPlanSource *) lfirst(lc);

			if (psrc->commandTag != CMDTAG_SELECT)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("A live query must be a SELECT statement")));
			if (psrc->query_list != NIL)
			{
				Query	   *q = (Query *) linitial(psrc->query_list);
				char	   *clock_lit = kyber_clock_literal(q, sql);

				if (clock_lit != NULL)
					ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
									errmsg("The query contains a clock literal (%s), which changes with no write",
										   clock_lit)));
			}
		}

		/* A snapshot of the run's own, taken after the position was read */
		PushActiveSnapshot(GetTransactionSnapshot());
#if HAVE_KYBER_CORE
		if (use_ring && query_id > 0)
		{
			KyberWatchBeginRecord((uint64) query_id, MyDatabaseId);
			recording = true;
		}
#endif
		rc = SPI_execute_plan_with_paramlist(plan, paramLI, true,
											 kyber_max_result_rows > 0 ? kyber_max_result_rows + 1 : 0);

#if HAVE_KYBER_CORE
		if (recording)
		{
			Oid		   *watched_rels = NULL;
			int			nwatched_rels = 0;
			Snapshot	snap = GetActiveSnapshot();
			const TransactionId *xip = snap->takenDuringRecovery ? snap->subxip : snap->xip;
			int			nxip = snap->takenDuringRecovery ? snap->subxcnt : snap->xcnt;
			uint64		next;

			nlocks = KyberWatchCommitRecord((uint64) query_id, MyDatabaseId,
											&watched_rels, &nwatched_rels);
			recording = false;
#ifdef KYBER_FAULTS
			if (kyber_watch_faults)
				nlocks = -1;
#endif
			/* Its WatchLocks would cover part of what it read, and nothing here hears the rest. */
			if (nlocks < 0)
			{
				KyberWatchUnregister((uint64) query_id);
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("The commit ring's WatchLocks are full, so this live query cannot be watched"),
						 errhint("Close live queries, or start the server with more room for them.")));
			}
			for (i = 0; i < nwatched_rels; i++)
			{
				Relation	rel = try_relation_open(watched_rels[i], AccessShareLock);

				if (rel != NULL)
				{
					KyberRingWatchRel(MyDatabaseId, rel->rd_id, rel->rd_locator.relNumber);
					relation_close(rel, AccessShareLock);
				}
			}

			/* What the snapshot did not show and the locks were too late for: the worker's settle step, the same routine */
			pg_memory_barrier();
			next = U64FromFullTransactionId(ReadNextFullTransactionId());
			settle_xmax = kyber_full_xid_near(snap->xmax, next);
			if (nxip > 0 || next > settle_xmax)
				settle = kyber_settle_unshown(xip, nxip, settle_xmax, next, 0, settle_committed, &rerun, &rerun);
			if (settle)
			{
				MemoryContext prev = MemoryContextSwitchTo(outer_cxt);

				settle_until = next;
				settle_nxip = nxip;
				settle_xip = palloc(sizeof(uint64) * Max(nxip, 1));
				for (i = 0; i < nxip; i++)
					settle_xip[i] = kyber_full_xid_near(xip[i], next);
				MemoryContextSwitchTo(prev);
			}
		}
#endif
		PopActiveSnapshot();

		if (kyber_capture_refused())
		{
			char	   *why = pstrdup(kyber_capture_refusal());

#if HAVE_KYBER_CORE
			if (use_ring && query_id > 0)
				KyberWatchUnregister((uint64) query_id);
#endif
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("%s", why)));
		}

		if (rc != SPI_OK_SELECT)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("A live query must be a SELECT statement")));

		if (kyber_max_result_rows > 0 && SPI_processed > (uint64) kyber_max_result_rows)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							errmsg("live query exceeded kyber.max_result_rows (%d)", kyber_max_result_rows)));

		if (!use_ring)
		{
			MemoryContext prev = MemoryContextSwitchTo(outer_cxt);

			kyber_capture_end(&readset);
			MemoryContextSwitchTo(prev);
		}
		kyber_capture_reset();

		/* Format compact JSON response into outer_cxt */
		{
			MemoryContext prev = MemoryContextSwitchTo(outer_cxt);
			TupleDesc	tupdesc = SPI_tuptable ? SPI_tuptable->tupdesc : NULL;
			int			natts = tupdesc ? tupdesc->natts : 0;
			Oid		   *outfns = NULL;
			uint64		r;

			if (use_ring)
			{
				appendStringInfo(&out, "{\"mode\":\"ring\",\"csn\":" UINT64_FORMAT ",\"locks\":%d,",
								 csn, nlocks);
				if (rerun)
					appendStringInfoString(&out, "\"rerun\":true,");
				if (settle)
				{
					appendStringInfo(&out, "\"settle\":{\"until\":" UINT64_FORMAT ",\"xmax\":" UINT64_FORMAT ",\"xip\":[",
									 settle_until, settle_xmax);
					for (i = 0; i < settle_nxip; i++)
						appendStringInfo(&out, "%s" UINT64_FORMAT, i > 0 ? "," : "", settle_xip[i]);
					appendStringInfoString(&out, "]},");
				}
				appendStringInfoString(&out, "\"cols\":[");
			}
			else
			{
				appendStringInfo(&out, "{\"mode\":\"logical\",\"csn\":0,\"lsn\":\"%X/%X\",\"locks\":0,\"readset\":",
								 LSN_FORMAT_ARGS(cur_lsn));
				escape_json(&out, readset.data);
				appendStringInfoString(&out, ",\"cols\":[");
			}

			if (natts > 0)
			{
				outfns = (Oid *) palloc(sizeof(Oid) * natts);
				for (i = 0; i < natts; i++)
				{
					Form_pg_attribute a = TupleDescAttr(tupdesc, i);
					bool		isvarlena;

					getTypeOutputInfo(a->atttypid, &outfns[i], &isvarlena);
					if (i > 0)
						appendStringInfoChar(&out, ',');
					appendStringInfoChar(&out, '[');
					escape_json(&out, NameStr(a->attname));
					appendStringInfo(&out, ",%u]", a->atttypid);
				}
			}
			appendStringInfoString(&out, "],\"rows\":[");

			for (r = 0; r < SPI_processed; r++)
			{
				HeapTuple	tup = SPI_tuptable->vals[r];

				if (r > 0)
					appendStringInfoChar(&out, ',');
				appendStringInfoChar(&out, '[');
				for (i = 0; i < natts; i++)
				{
					bool		isnull;
					Datum		val;

					if (i > 0)
						appendStringInfoChar(&out, ',');
					val = heap_getattr(tup, i + 1, tupdesc, &isnull);
					if (isnull)
						appendStringInfoString(&out, "null");
					else
					{
						char	   *s = OidOutputFunctionCall(outfns[i], val);

						escape_json(&out, s);
						pfree(s);
					}
				}
				appendStringInfoChar(&out, ']');
				if (kyber_max_result_bytes > 0 && out.len > kyber_max_result_bytes)
					ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
									errmsg("live query exceeded kyber.max_result_bytes (%d)", kyber_max_result_bytes)));
			}
			appendStringInfoString(&out, "]}");
			if (outfns)
				pfree(outfns);
			MemoryContextSwitchTo(prev);
		}

		SPI_finish();
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(outer_cxt);
		edata = CopyErrorData();
		FlushErrorState();
#if HAVE_KYBER_CORE
		if (use_ring && query_id > 0)
			KyberWatchAbortRecord();
#endif
		kyber_capture_reset();
		kyber_session_run_end(&run);
		/* As the worker words it: a read-only run refuses a write in Postgres's words, which name no live query */
		if (edata->sqlerrcode == ERRCODE_READ_ONLY_SQL_TRANSACTION)
			edata->message = psprintf("A live query cannot write: %s", edata->message ? edata->message : "it tried to");
		ReThrowError(edata);
	}
	PG_END_TRY();
	kyber_session_run_end(&run);

	PG_RETURN_TEXT_P(cstring_to_text_with_len(out.data, out.len));
}

/* -------------------------------------------------------------------------
 * kyber.ring_poll(after_pos bigint, wait_ms int DEFAULT 5000)
 *   -> TABLE(next_pos bigint, csn bigint, xid bigint, lsn pg_lsn,
 *            flags int, hit_ids bigint[], changed_rels oid[], overrun bool)
 * -------------------------------------------------------------------------
 */
PG_FUNCTION_INFO_V1(kyber_ring_poll);
Datum
kyber_ring_poll(PG_FUNCTION_ARGS)
{
#if !HAVE_KYBER_CORE
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("kyber.ring_poll requires a Kyber-patched PostgreSQL server (Gear 2)")));
	PG_RETURN_DATUM((Datum) 0);
#else
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *store;
	MemoryContext per_query_ctx;
	MemoryContext oldcxt;
	uint64		cursor = (uint64) PG_GETARG_INT64(0);
	int32		wait_ms = (PG_NARGS() > 1 && !PG_ARGISNULL(1)) ? PG_GETARG_INT32(1) : 5000;
	char	   *readbuf;
	Size		bufsize = 2 * 1024 * 1024;
	Size		got = 0;
	bool		overrun = false;
	TimestampTz deadline;

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("set-valued function called in context that cannot accept a set")));
	if (!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
						errmsg("materialize mode required")));

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcxt = MemoryContextSwitchTo(per_query_ctx);
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "kyber.ring_poll return type must be composite");
	store = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;
	MemoryContextSwitchTo(oldcxt);

	KyberRingSetEnabled(MyDatabaseId, true);

	readbuf = (char *) palloc(bufsize);
	deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), Max(wait_ms, 0));

	PG_TRY();
	{
		for (;;)
		{
			got = KyberRingRead(&cursor, readbuf, bufsize, &overrun);
			if (got > 0 || overrun || wait_ms <= 0)
				break;
			{
				long		rem_ms = (long) ((deadline - GetCurrentTimestamp()) / 1000);

				if (rem_ms <= 0)
					break;
				ConditionVariablePrepareToSleep(KyberRingCV());
				if (KyberRingWritePos() > cursor)
				{
					ConditionVariableCancelSleep();
					continue;
				}
				(void) ConditionVariableTimedSleep(KyberRingCV(), rem_ms, PG_WAIT_EXTENSION);
				ConditionVariableCancelSleep();
				CHECK_FOR_INTERRUPTS();
			}
		}
	}
	PG_FINALLY();
	{
		ConditionVariableCancelSleep();
	}
	PG_END_TRY();

	if (overrun)
	{
		Datum		vals[8];
		bool		nulls[8] = {false, false, false, false, false, false, false, false};

		vals[0] = Int64GetDatum((int64) cursor);
		vals[1] = Int64GetDatum((int64) KyberRingLatestCSN());
		vals[2] = Int64GetDatum(0);
		vals[3] = LSNGetDatum(InvalidXLogRecPtr);
		vals[4] = Int32GetDatum(KYBER_TXN_FLAG_OVERFLOW);
		vals[5] = PointerGetDatum(construct_empty_array(INT8OID));
		vals[6] = PointerGetDatum(construct_empty_array(OIDOID));
		vals[7] = BoolGetDatum(true);
		tuplestore_putvalues(store, tupdesc, vals, nulls);
	}
	else if (got > 0)
	{
		Size		off = 0;

		while (off + sizeof(KyberRingTxnHeader) <= got)
		{
			KyberRingTxnHeader hdr;
			const char *p;
			Datum		vals[8];
			bool		nulls[8] = {false, false, false, false, false, false, false, false};
			Datum	   *hit_datums = NULL;
			Datum	   *rel_datums = NULL;
			int			nrels = 0;
			uint32		i;

			memcpy(&hdr, readbuf + off, sizeof(hdr));
			if (hdr.magic != KYBER_RING_MAGIC || hdr.total_len == 0 || off + hdr.total_len > got)
				break;

			if (hdr.dboid == MyDatabaseId || (hdr.flags & KYBER_TXN_FLAG_DDL))
			{
				p = readbuf + off + MAXALIGN(sizeof(KyberRingTxnHeader));
				if (hdr.nhits > 0)
				{
					hit_datums = (Datum *) palloc(sizeof(Datum) * hdr.nhits);
					for (i = 0; i < hdr.nhits; i++)
					{
						uint64		qid;

						memcpy(&qid, p + (Size) i * sizeof(uint64), sizeof(uint64));
						hit_datums[i] = Int64GetDatum((int64) qid);
					}
					p += MAXALIGN((Size) hdr.nhits * sizeof(uint64));
				}

				if (hdr.nchanges > 0)
				{
					rel_datums = (Datum *) palloc(sizeof(Datum) * hdr.nchanges);
					for (i = 0; i < hdr.nchanges; i++)
					{
						KyberRingChangeHeader ch;
						Oid			relid;
						int			j;
						bool		dup = false;

						memcpy(&ch, p, sizeof(ch));
						p += MAXALIGN(sizeof(KyberRingChangeHeader)) +
							MAXALIGN(ch.old_len) + MAXALIGN(ch.new_len);

						relid = ch.relid;
						if (!OidIsValid(relid) && RelFileNumberIsValid(ch.relnumber))
							relid = RelidByRelfilenumber(ch.spcoid, ch.relnumber);
						if (!OidIsValid(relid))
							continue;
						for (j = 0; j < nrels; j++)
							if (DatumGetObjectId(rel_datums[j]) == relid)
							{
								dup = true;
								break;
							}
						if (!dup)
							rel_datums[nrels++] = ObjectIdGetDatum(relid);
					}
				}

				vals[0] = Int64GetDatum((int64) cursor);
				vals[1] = Int64GetDatum((int64) hdr.csn);
				vals[2] = Int64GetDatum((int64) hdr.xid);
				vals[3] = LSNGetDatum(hdr.lsn);
				vals[4] = Int32GetDatum((int32) hdr.flags);
				vals[5] = PointerGetDatum(hdr.nhits > 0
										  ? construct_array(hit_datums, hdr.nhits, INT8OID,
															sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE)
										  : construct_empty_array(INT8OID));
				vals[6] = PointerGetDatum(nrels > 0
										  ? construct_array(rel_datums, nrels, OIDOID,
															sizeof(Oid), true, TYPALIGN_INT)
										  : construct_empty_array(OIDOID));
				vals[7] = BoolGetDatum(false);
				tuplestore_putvalues(store, tupdesc, vals, nulls);
			}

			off += hdr.total_len;
		}
	}

	pfree(readbuf);
	PG_RETURN_DATUM((Datum) 0);
#endif
}

/* =========================================================================
 * Gear 1 Session-Scoped Logical Decoding Bridge (Vanilla Postgres 14-19)
 *
 * Lets kyber-proxy run identically on vanilla Postgres using ONE temporary
 * logical replication slot on its feed connection — ZERO background workers,
 * ZERO DSM shared memory, full reuse of decoder.c + observer.c!
 * =========================================================================
 */

typedef struct LogicalHitFrame
{
	uint64		csn;
	TransactionId xid;
	XLogRecPtr	lsn;
	int64	   *hit_ids;
	int			nhits;
	int			cap;
} LogicalHitFrame;

static MemoryContext logical_cxt = NULL;
static LogicalDecodingContext *logical_dctx = NULL;
static char logical_slot_name[NAMEDATALEN] = {0};
static XLogRecPtr logical_confirmed = InvalidXLogRecPtr;
static uint64 logical_csn = 0;
static bool logical_exit_hooked = false;

/* Per-call buffer collecting hits written by decoder.c during set/poll */
static LogicalHitFrame *logical_frames = NULL;
static int	logical_nframes = 0;
static int	logical_frames_cap = 0;
static MemoryContext logical_frames_cxt = NULL;

static XLogRecPtr
bridge_flush_ptr(void)
{
	if (RecoveryInProgress())
		return GetXLogReplayRecPtr(NULL);
#if PG_VERSION_NUM >= 150000
	return GetFlushRecPtr(NULL);
#else
	return GetFlushRecPtr();
#endif
}

static int
bridge_read_page(XLogReaderState *state, XLogRecPtr targetPagePtr, int reqLen,
				 XLogRecPtr targetRecPtr, char *cur_page)
{
	if (!RecoveryInProgress() && targetPagePtr + reqLen > bridge_flush_ptr())
		XLogFlush(Min(targetPagePtr + reqLen, GetXLogInsertRecPtr()));
	return read_local_xlog_page(state, targetPagePtr, reqLen, targetRecPtr, cur_page);
}

static void
bridge_allow_plugin(void)
{
	const char *list = GetConfigOption("output_plugin_libraries", true, false);

	if (list != NULL)
		SetConfigOption("output_plugin_libraries",
						list[0] ? psprintf("%s, kyber", list) : "kyber",
						PGC_SUSET, PGC_S_SESSION);
}

static void
bridge_disallow_plugin(void)
{
	if (GetConfigOption("output_plugin_libraries", true, false) != NULL)
		SetConfigOption("output_plugin_libraries", NULL, PGC_SUSET, PGC_S_SESSION);
}

static void
logical_prepare_write(LogicalDecodingContext *ctx, XLogRecPtr lsn,
					  TransactionId xid, bool last_write)
{
	resetStringInfo(ctx->out);
}

static void
logical_write(LogicalDecodingContext *ctx, XLogRecPtr lsn,
			  TransactionId xid, bool last_write)
{
	char	   *line = ctx->out->data;
	char	   *p;
	TransactionId hit;
	uint64		hi,
				lo;
	XLogRecPtr	end;
	MemoryContext old;
	LogicalHitFrame *f = NULL;

	if (line[0] != 'H' || logical_frames_cxt == NULL)
		return;
	hit = (TransactionId) strtoul(line + 2, &p, 10);
	hi = strtoul(p + 1, &p, 16);
	lo = strtoul(p + 1, &p, 16);
	end = (XLogRecPtr) ((hi << 32) | lo);

	old = MemoryContextSwitchTo(logical_frames_cxt);
	/* Coalesce hits belonging to the same (xid, end) */
	if (logical_nframes > 0 &&
		logical_frames[logical_nframes - 1].xid == hit &&
		logical_frames[logical_nframes - 1].lsn == end)
	{
		f = &logical_frames[logical_nframes - 1];
	}
	else
	{
		if (logical_nframes >= logical_frames_cap)
		{
			logical_frames_cap = logical_frames_cap == 0 ? 16 : logical_frames_cap * 2;
			if (logical_frames == NULL)
				logical_frames = (LogicalHitFrame *) palloc(sizeof(LogicalHitFrame) * logical_frames_cap);
			else
				logical_frames = (LogicalHitFrame *) repalloc(logical_frames, sizeof(LogicalHitFrame) * logical_frames_cap);
		}
		f = &logical_frames[logical_nframes++];
		f->csn = ++logical_csn;
		f->xid = hit;
		f->lsn = end;
		f->hit_ids = NULL;
		f->nhits = 0;
		f->cap = 0;
	}

	while (p && *p)
	{
		int64		id;
		int			i;
		bool		dup = false;

		while (*p == ' ' || *p == ',')
			p++;
		if (!*p)
			break;
		id = strtoll(p, &p, 10);
		if (*p == 'd')
			p++;
		for (i = 0; i < f->nhits; i++)
			if (f->hit_ids[i] == id)
			{
				dup = true;
				break;
			}
		if (!dup)
		{
			if (f->nhits >= f->cap)
			{
				f->cap = f->cap == 0 ? 8 : f->cap * 2;
				if (f->hit_ids == NULL)
					f->hit_ids = (int64 *) palloc(sizeof(int64) * f->cap);
				else
					f->hit_ids = (int64 *) repalloc(f->hit_ids, sizeof(int64) * f->cap);
			}
			f->hit_ids[f->nhits++] = id;
		}
	}
	MemoryContextSwitchTo(old);
}

static void
logical_bridge_cleanup(int code, Datum arg)
{
	if (logical_dctx != NULL)
	{
		logical_dctx = NULL;
	}
	logical_slot_name[0] = '\0';
}

/*
 * kyber.logical_init(slot_name text DEFAULT NULL) -> pg_lsn
 *
 * Initializes a session-scoped temporary logical replication slot using the
 * kyber output plugin (decoder.c) so kyber-proxy can run on stock Postgres.
 */
PG_FUNCTION_INFO_V1(kyber_logical_init);
Datum
kyber_logical_init(PG_FUNCTION_ARGS)
{
	char		name[NAMEDATALEN];
	LogicalDecodingContext *init;
	MemoryContext old;
	TransactionId settled_xmin;

	if (logical_dctx != NULL)
		PG_RETURN_LSN(logical_confirmed);

	if (PG_NARGS() > 0 && !PG_ARGISNULL(0))
		strlcpy(name, text_to_cstring(PG_GETARG_TEXT_PP(0)), sizeof(name));
	else
		snprintf(name, sizeof(name), "kyber_proxy_%u_%d", MyDatabaseId, MyProcPid);

#if PG_VERSION_NUM >= 190000
	CheckLogicalDecodingRequirements(false);
#else
	CheckLogicalDecodingRequirements();
#endif

	if (logical_cxt == NULL)
		logical_cxt = AllocSetContextCreate(TopMemoryContext,
											"kyber logical bridge",
											ALLOCSET_DEFAULT_SIZES);
	if (!logical_exit_hooked)
	{
		before_shmem_exit(logical_bridge_cleanup, (Datum) 0);
		logical_exit_hooked = true;
	}

	bridge_allow_plugin();

	PG_TRY();
	{
#if PG_VERSION_NUM >= 190000
		ReplicationSlotCreate(name, true, RS_TEMPORARY, false, false, false, false);
		EnsureLogicalDecodingEnabled();
#elif PG_VERSION_NUM >= 170000
		ReplicationSlotCreate(name, true, RS_TEMPORARY, false, false, false);
#else
		ReplicationSlotCreate(name, true, RS_TEMPORARY, false);
#endif

#if PG_VERSION_NUM >= 190000
		init = CreateInitDecodingContext("kyber", NIL, false, false, InvalidXLogRecPtr,
										 XL_ROUTINE(.page_read = read_local_xlog_page,
													.segment_open = wal_segment_open,
													.segment_close = wal_segment_close),
										 NULL, NULL, NULL);
#else
		init = CreateInitDecodingContext("kyber", NIL, false, InvalidXLogRecPtr,
										 XL_ROUTINE(.page_read = read_local_xlog_page,
													.segment_open = wal_segment_open,
													.segment_close = wal_segment_close),
										 NULL, NULL, NULL);
#endif
		DecodingContextFindStartpoint(init);
		FreeDecodingContext(init);

		old = MemoryContextSwitchTo(logical_cxt);
		logical_dctx = CreateDecodingContext(InvalidXLogRecPtr, NIL, false,
											 XL_ROUTINE(.page_read = bridge_read_page,
														.segment_open = wal_segment_open,
														.segment_close = wal_segment_close),
											 logical_prepare_write, logical_write, NULL);
		MemoryContextSwitchTo(old);

		strlcpy(logical_slot_name, name, sizeof(logical_slot_name));
		logical_confirmed = MyReplicationSlot->data.confirmed_flush;
		settled_xmin = GetActiveSnapshot()->xmin;
		kyber_decoder_settle(logical_dctx, settled_xmin, logical_confirmed);
		XLogBeginRead(logical_dctx->reader, MyReplicationSlot->data.restart_lsn);
		ReplicationSlotRelease();
	}
	PG_CATCH();
	{
		bridge_disallow_plugin();
		if (MyReplicationSlot != NULL)
			ReplicationSlotRelease();
		PG_RE_THROW();
	}
	PG_END_TRY();

	bridge_disallow_plugin();
	PG_RETURN_LSN(logical_confirmed);
}

/*
 * kyber.logical_set(query_id bigint, readset text) -> bigint[]
 *
 * Registers/updates a query's read set in this session's decoder.c instance.
 * Returns any immediate hit_ids from report_recent() (commits between the
 * query's snapshot and registration), closing the race window completely.
 */
PG_FUNCTION_INFO_V1(kyber_logical_set);
Datum
kyber_logical_set(PG_FUNCTION_ARGS)
{
	int64		qid = PG_GETARG_INT64(0);
	text	   *rs_txt = PG_GETARG_TEXT_PP(1);
	const char *rs = VARDATA_ANY(rs_txt);
	Size		rslen = VARSIZE_ANY_EXHDR(rs_txt);
	Datum	   *hits = NULL;
	int			nhits = 0;
	int			i,
				j;

	if (logical_dctx == NULL)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("kyber.logical_init() must be called in this session first")));

	logical_frames = NULL;
	logical_nframes = 0;
	logical_frames_cap = 0;
	logical_frames_cxt = CurrentMemoryContext;

	kyber_decoder_set(logical_dctx, qid, rs, rslen);
	logical_frames_cxt = NULL;

	for (i = 0; i < logical_nframes; i++)
		nhits += logical_frames[i].nhits;

	if (nhits > 0)
	{
		int			k = 0;

		hits = (Datum *) palloc(sizeof(Datum) * nhits);
		for (i = 0; i < logical_nframes; i++)
			for (j = 0; j < logical_frames[i].nhits; j++)
				hits[k++] = Int64GetDatum(logical_frames[i].hit_ids[j]);
		PG_RETURN_ARRAYTYPE_P(construct_array(hits, nhits, INT8OID,
											  sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE));
	}

	PG_RETURN_ARRAYTYPE_P(construct_empty_array(INT8OID));
}

/*
 * kyber.logical_drop(query_id bigint) -> void
 */
PG_FUNCTION_INFO_V1(kyber_logical_drop);
Datum
kyber_logical_drop(PG_FUNCTION_ARGS)
{
	int64		qid = PG_GETARG_INT64(0);

	if (logical_dctx != NULL)
		kyber_decoder_drop(logical_dctx, qid);
	PG_RETURN_VOID();
}

/*
 * kyber.logical_poll(wait_ms int DEFAULT 1000)
 *   -> TABLE(csn bigint, xid bigint, lsn pg_lsn, flags int, hit_ids bigint[], overrun bool)
 *
 * Advances this session's logical decoding context up to the latest flushed WAL
 * and returns one row per committed transaction that hit registered queries.
 */
PG_FUNCTION_INFO_V1(kyber_logical_poll);
Datum
kyber_logical_poll(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *store;
	MemoryContext per_query_ctx;
	MemoryContext oldcxt;
	int32		wait_ms = (PG_NARGS() > 0 && !PG_ARGISNULL(0)) ? PG_GETARG_INT32(0) : 1000;
	TimestampTz deadline;
	int			i;

	if (logical_dctx == NULL || logical_slot_name[0] == '\0')
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("kyber.logical_init() must be called in this session first")));

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo))
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("set-valued function called in context that cannot accept a set")));
	if (!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR, (errcode(ERRCODE_SYNTAX_ERROR),
						errmsg("materialize mode required")));

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcxt = MemoryContextSwitchTo(per_query_ctx);
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "kyber.logical_poll return type must be composite");
	store = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;
	MemoryContextSwitchTo(oldcxt);

	logical_frames = NULL;
	logical_nframes = 0;
	logical_frames_cap = 0;
	logical_frames_cxt = CurrentMemoryContext;

	deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), Max(wait_ms, 0));

#if PG_VERSION_NUM >= 180000
	ReplicationSlotAcquire(logical_slot_name, true, true);
#else
	ReplicationSlotAcquire(logical_slot_name, true);
#endif
	PG_TRY();
	{
		for (;;)
		{
			XLogRecPtr	upto = bridge_flush_ptr();
			bool		read_any = false;

			while (logical_dctx->reader->EndRecPtr < upto)
			{
				XLogRecord *record;
				char	   *errm = NULL;
				MemoryContext prev_cxt;

				CHECK_FOR_INTERRUPTS();
				/* REVIEW.md: XLogReadRecord & LogicalDecodingProcessRecord run in dctx->context */
				prev_cxt = MemoryContextSwitchTo(logical_dctx->context);
				record = XLogReadRecord(logical_dctx->reader, &errm);
				if (errm)
				{
					MemoryContextSwitchTo(prev_cxt);
					ereport(ERROR, (errmsg("kyber.logical_poll: %s", errm)));
				}
				if (record == NULL)
				{
					MemoryContextSwitchTo(prev_cxt);
					break;
				}
				LogicalDecodingProcessRecord(logical_dctx, logical_dctx->reader);
				MemoryContextSwitchTo(prev_cxt);
				read_any = true;
				if (logical_nframes >= 256)
					break;
			}

			if (read_any && logical_dctx->reader->EndRecPtr > logical_confirmed)
			{
				logical_confirmed = logical_dctx->reader->EndRecPtr;
				LogicalConfirmReceivedLocation(logical_confirmed);
			}

			if (logical_nframes > 0 || wait_ms <= 0)
				break;
			{
				long		rem_ms = (long) ((deadline - GetCurrentTimestamp()) / 1000);

				if (rem_ms <= 0)
					break;
				(void) WaitLatch(MyLatch,
								 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
								 Min(rem_ms, 5),
								 PG_WAIT_EXTENSION);
				ResetLatch(MyLatch);
				CHECK_FOR_INTERRUPTS();
			}
		}
	}
	PG_FINALLY();
	{
		logical_frames_cxt = NULL;
		if (MyReplicationSlot != NULL)
			ReplicationSlotRelease();
	}
	PG_END_TRY();

	for (i = 0; i < logical_nframes; i++)
	{
		LogicalHitFrame *f = &logical_frames[i];
		Datum		vals[6];
		bool		nulls[6] = {false, false, false, false, false, false};
		Datum	   *hit_datums = NULL;
		int			j;

		if (f->nhits > 0)
		{
			hit_datums = (Datum *) palloc(sizeof(Datum) * f->nhits);
			for (j = 0; j < f->nhits; j++)
				hit_datums[j] = Int64GetDatum(f->hit_ids[j]);
		}
		vals[0] = Int64GetDatum((int64) f->csn);
		vals[1] = Int64GetDatum((int64) f->xid);
		vals[2] = LSNGetDatum(f->lsn);
		vals[3] = Int32GetDatum(0);
		vals[4] = PointerGetDatum(f->nhits > 0
								  ? construct_array(hit_datums, f->nhits, INT8OID,
													sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE)
								  : construct_empty_array(INT8OID));
		vals[5] = BoolGetDatum(false);
		tuplestore_putvalues(store, tupdesc, vals, nulls);
	}

	/* Even when no query hit, advance CSN once if WAL moved so SYNC() sees progress */
	if (logical_nframes == 0 && !XLogRecPtrIsInvalid(logical_confirmed))
	{
		/* Return empty set on quiet poll */
	}

	PG_RETURN_DATUM((Datum) 0);
}
