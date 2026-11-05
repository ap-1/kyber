/*
 * Bugs on purpose, to show the sanitized server catches each kind: canary.sh expects a report from
 * every one of these. Never installed anywhere else.
 */
#include "postgres.h"
#include "fmgr.h"
#include "utils/memutils.h"

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(canary_use_after_pfree);
Datum
canary_use_after_pfree(PG_FUNCTION_ARGS)
{
	volatile char *p = palloc(128);
	char		c;

	pfree((void *) p);
	c = p[16];
	PG_RETURN_INT32(c);
}

PG_FUNCTION_INFO_V1(canary_past_chunk);
Datum
canary_past_chunk(PG_FUNCTION_ARGS)
{
	volatile char *p = palloc(64);
	volatile char *q = palloc(64);

	p[64 + 8] = 1;				/* the header of the next chunk */
	PG_RETURN_INT32(q != NULL);
}

PG_FUNCTION_INFO_V1(canary_freed_context);
Datum
canary_freed_context(PG_FUNCTION_ARGS)
{
	MemoryContext cxt = AllocSetContextCreate(CurrentMemoryContext, "canary", ALLOCSET_SMALL_SIZES);
	volatile char *p = MemoryContextAlloc(cxt, 32);
	char		c;

	MemoryContextReset(cxt);
	c = p[0];
	MemoryContextDelete(cxt);
	PG_RETURN_INT32(c);
}

PG_FUNCTION_INFO_V1(canary_assert);
Datum
canary_assert(PG_FUNCTION_ARGS)
{
	Assert(PG_NARGS() == 99);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(canary_undefined);
Datum
canary_undefined(PG_FUNCTION_ARGS)
{
	volatile int shift = 40;

	PG_RETURN_INT32(1 << shift);
}
