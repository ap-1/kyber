"""Live queries for synchronous code: the async client on an event loop of its own, in a thread."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable, Hashable, Iterator, Mapping, Sequence
from typing import Any, Generic, TypeVar

from psycopg_pool import AsyncConnectionPool, ConnectionPool

from ._live import AsyncLive, Delivery, LiveQuery, RowFactory, tuple_row

Row = TypeVar("Row")
T = TypeVar("T")


class SyncLiveQuery(Generic[Row]):
    """A live query, for synchronous code: its rows now, kept current by every commit that changes them.

    Iterate it for each ``Delivery``, which blocks until the next arrives.
    """

    def __init__(self, live: Live, inner: LiveQuery[Row]) -> None:
        self._live = live
        self._inner = inner

    @property
    def rows(self) -> list[Row]:
        return self._inner.rows

    @property
    def columns(self) -> list[str]:
        return self._inner.columns

    def __iter__(self) -> Iterator[Delivery[Row]]:
        return self

    def __next__(self) -> Delivery[Row]:
        try:
            return self._live._call(self._inner.__anext__())
        except StopAsyncIteration:
            raise StopIteration from None

    def __enter__(self) -> SyncLiveQuery[Row]:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._live._call(self._inner.close())

    def sync(self, timeout: float = 10.0) -> None:
        """Returns once ``rows`` reflects every transaction committed before the call."""
        self._live._call(self._inner.sync(timeout))

    def await_txid(self, txid: str | int, timeout: float = 10.0) -> None:
        """Returns once ``rows`` reflects the transaction ``txid``, as ``pg_current_xact_id()::text`` prints it."""
        self._live._call(self._inner.await_txid(txid, timeout))


class Live:
    """Live queries for synchronous code, on the database a psycopg_pool ``ConnectionPool`` (or a conninfo string) names.

    The live queries start on a small async pool of their own, to the same database with the same keyword
    arguments, and are read on an event loop in a thread, which ``close()`` ends.
    """

    def __init__(self, pool: ConnectionPool | str, *, max_size: int = 4) -> None:
        conninfo = pool if isinstance(pool, str) else pool.conninfo
        kwargs = {} if isinstance(pool, str) else dict(pool.kwargs or {})
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name="kybersql live", daemon=True)
        self._thread.start()

        async def start() -> tuple[AsyncConnectionPool, AsyncLive]:
            p = AsyncConnectionPool(conninfo, kwargs=kwargs, min_size=1, max_size=max_size, open=False)
            await p.open()
            return p, AsyncLive(p)

        self._pool, self._live = self._call(start())

    def _call(self, coro: Any) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result()

    def __enter__(self) -> Live:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @property
    def channel(self) -> int:
        return self._live.channel

    def watch(
        self,
        query: Any,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        key: str | Sequence[str] | Callable[[Any], Hashable] | None = None,
        row_factory: RowFactory = tuple_row,
        as_role: str | None = None,
        settings: Mapping[str, str] | None = None,
    ) -> SyncLiveQuery[Any]:
        """Makes ``query`` live, and returns once its first result is in, as ``AsyncLive.watch`` does."""
        inner = self._call(self._live.watch(query, params, key=key, row_factory=row_factory, as_role=as_role, settings=settings))
        return SyncLiveQuery(self, inner)

    def close(self) -> None:
        """Ends every live query, the pool they started on, and the thread that reads them."""
        if not self._thread.is_alive():
            return

        async def stop() -> None:
            await self._live.close()
            await self._pool.close()

        self._call(stop())
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()
        self._loop.close()
