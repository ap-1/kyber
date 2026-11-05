/*
 * kyber's entry point, and its version:
 *
 *   kyber.version() -> text
 *
 * The other SQL functions are the worker's (worker.c).
 */
#include "postgres.h"

#include "fmgr.h"
#include "utils/builtins.h"
#include "utils/guc.h"

#include "kyber.h"

PG_MODULE_MAGIC;

#define PGKYBER_VERSION "0.1.0"

void		_PG_init(void);

/* The most rows a live query's result may have inside the server; 0 for no limit. */
int			kyber_max_result_rows = 10000;

/* Whether this server runs a worker for live queries: off, a server preloads kyber and refuses them. */
bool		kyber_worker_enabled = true;

void
_PG_init(void)
{
	/* Superuser-only: a role may not raise its own limit, so it bounds what one subscriber holds in the worker. */
	DefineCustomIntVariable("kyber.max_result_rows",
							"The most rows a live query's result may have inside the server; 0 for no limit.",
							"A subscription keeps the limit in force when it subscribed; a result with more rows ends it with an error.",
							&kyber_max_result_rows, 10000, 0, PG_INT32_MAX, PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("kyber.worker",
							 "Whether live queries run inside this server.",
							 "Off, kyber.subscribe refuses, and a worker running ends: preload kyber on a primary and a standby, and turn this off on the primary, so that live queries run only on the standby.",
							 &kyber_worker_enabled, true, PGC_SIGHUP, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("kyber.delivery_memory",
							"The most results waiting to be read may hold in shared memory, across the server.",
							"It grows on use, from nothing. A channel may hold a quarter of it; a client that falls further behind is told, and subscribes again. A result larger than this is refused. Its area maps at most twice this, when fragmented.",
							&kyber_delivery_memory, 64, 8, MAX_KILOBYTES / 1024, PGC_SIGHUP, GUC_UNIT_MB, NULL, NULL, NULL);
	kyber_observer_init();
	kyber_worker_init();
}

PG_FUNCTION_INFO_V1(kyber_version);
Datum
kyber_version(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(PGKYBER_VERSION));
}
