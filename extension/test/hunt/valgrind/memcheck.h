/*
 * Postgres's memory contexts tell Valgrind which bytes of their blocks are live (utils/memdebug.h,
 * built with -DUSE_VALGRIND). This header takes the place of Valgrind's and tells AddressSanitizer
 * instead, so that a read of a freed palloc chunk or a chunk's header is reported at the read,
 * which AddressSanitizer alone cannot see inside a context's malloc'ed block.
 */
#ifndef KYBER_HUNT_MEMCHECK_H
#define KYBER_HUNT_MEMCHECK_H

#include <sanitizer/asan_interface.h>

#define RUNNING_ON_VALGRIND 0
#define VALGRIND_MAKE_MEM_NOACCESS(addr, size) __asan_poison_memory_region((const void *) (addr), (size))
#define VALGRIND_MAKE_MEM_DEFINED(addr, size) __asan_unpoison_memory_region((const void *) (addr), (size))
#define VALGRIND_MAKE_MEM_UNDEFINED(addr, size) __asan_unpoison_memory_region((const void *) (addr), (size))
#define VALGRIND_CHECK_MEM_IS_DEFINED(addr, size) do {} while (0)
#define VALGRIND_CHECK_VALUE_IS_DEFINED(value) do {} while (0)
#define VALGRIND_CREATE_MEMPOOL(context, redzones, zeroed) do {} while (0)
#define VALGRIND_DESTROY_MEMPOOL(context) do {} while (0)
#define VALGRIND_MEMPOOL_ALLOC(context, addr, size) __asan_unpoison_memory_region((const void *) (addr), (size))
#define VALGRIND_MEMPOOL_FREE(context, addr) do {} while (0)
#define VALGRIND_MEMPOOL_CHANGE(context, optr, nptr, size) __asan_unpoison_memory_region((const void *) (nptr), (size))
#define VALGRIND_MEMPOOL_TRIM(context, addr, size) do {} while (0)
#define VALGRIND_CREATE_BLOCK(addr, size, desc) 0
#define VALGRIND_DISCARD(id) do {} while (0)
#define VALGRIND_PRINTF(...) do {} while (0)
#define VALGRIND_PRINTF_BACKTRACE(...) do {} while (0)
#define VALGRIND_COUNT_ERRORS 0
#define VALGRIND_DISABLE_ERROR_REPORTING do {} while (0)
#define VALGRIND_ENABLE_ERROR_REPORTING do {} while (0)

#endif
