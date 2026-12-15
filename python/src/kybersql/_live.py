"""Live queries on a psycopg 3 pool, through the kyber extension (docs/protocol.md).

One channel per ``AsyncLive``: each live query is one ``kyber.subscribe`` on a pool connection, and one
connection of its own waits in ``kyber.next`` for every result's edits, which the reader applies.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

import psycopg
from psycopg import errors
from psycopg.adapt import Loader
from psycopg.pq import Format
from psycopg_pool import AsyncConnectionPool

from ._diff import diff
from ._query import statement
from ._reader import Item, Reader
from ._settings import session_settings

log = logging.getLogger("kybersql")

Row = TypeVar("Row")
RowFactory = Callable[[Sequence[str]], Callable[[Sequence[Any]], Any]]

#: How long a body for a subscription not known yet waits for the kyber.subscribe calls in flight.
_MAKING_WAIT = 5.0
#: How long a live query keeps trying to start while the server has no room for its request.
_RETRY_FOR = 10.0
_WARN_EVERY = 60.0
_NOT_INSTALLED = "Live queries need the kyber extension, which this database does not have: install its files on the server, then CREATE EXTENSION kyber."


class LiveError(Exception):
    """A live query that ended, with the reason. ``code`` is Postgres's SQLSTATE where it gave one."""

    def __init__(self, message: str, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


def tuple_row(names: Sequence[str]) -> Callable[[Sequence[Any]], tuple[Any, ...]]:
    """Rows as tuples, psycopg's default."""
    return tuple


def dict_row(names: Sequence[str]) -> Callable[[Sequence[Any]], dict[str, Any]]:
    """Rows as dicts by column name."""
    return lambda values: dict(zip(names, values))


def class_row(cls: Callable[..., Row]) -> RowFactory:
    """Rows as instances of ``cls``, its keyword arguments the columns."""
    return lambda names: lambda values: cls(**dict(zip(names, values)))


@dataclass(frozen=True)
class Added(Generic[Row]):
    """A row that joined the result, at ``new_index``."""

    row: Row
    new_index: int


@dataclass(frozen=True)
class Changed(Generic[Row]):
    """A row of the result that changed, ``previous`` before it, moved from ``old_index`` to ``new_index``."""

    row: Row
    previous: Row
    old_index: int
    new_index: int


@dataclass(frozen=True)
class Removed(Generic[Row]):
    """A row that left the result, from ``old_index``."""

    row: Row
    old_index: int


@dataclass(frozen=True)
class Delivery(Generic[Row]):
    """The events that turn the last result into ``rows``, each index counted as if the events before it had been applied.

    ``txids`` names the committed transactions this result is the first to show. ``resynced`` says the
    result was made again (the worker restarted, the lease was lost, or a body went astray), and the
    events turn what was delivered last into the new result.
    """

    events: list[Added[Row] | Changed[Row] | Removed[Row]]
    rows: list[Row]
    txids: list[str]
    resynced: bool


def _parse_lsn(text: str) -> int:
    hi, lo = text.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def _transient(e: BaseException) -> bool:
    return isinstance(e, (psycopg.OperationalError, errors.AdminShutdown, errors.CannotConnectNow)) and not isinstance(e, errors.InsufficientPrivilege)


class _Columns:
    """How one result's columns decode: a loader per column, from the pool's adapters."""

    def __init__(self, names: list[str], loaders: list[Loader], encoding: str) -> None:
        self.names = names
        self.loaders = loaders
        self.encoding = encoding

    def decode(self, row: Sequence[str | None]) -> list[Any]:
        return [None if v is None else load.load(v.encode(self.encoding)) for v, load in zip(row, self.loaders)]


class LiveQuery(Generic[Row]):
    """A live query: its rows now, kept current by every commit that changes them.

    Iterate it for each ``Delivery``. ``rows`` is the result as of the last delivery.
    """

    def __init__(self, live: AsyncLive, statement: str, params: list[str | None] | None, *, key: Any, row_factory: RowFactory, as_role: str | None, settings: Mapping[str, str] | None) -> None:
        self._live = live
        self.statement = statement
        self._params = params
        self._key = key
        self._row_factory = row_factory
        self._as_role = as_role
        self._settings = dict(settings or {})
        self.id: str | None = None
        self.rows: list[Row] = []
        self.columns: list[str] = []
        #: The rows as last delivered, which ``rows`` is a copy of for the user to keep, or to change.
        self._current: list[Row] = []
        #: Whether ``_replace`` may deliver the next result: False, True, or None for not worked out yet.
        self._fast: bool | None = False
        self._ids: list[Hashable] = []
        self._sigs: list[tuple[str | None, ...]] = []
        self._by_sig: dict[tuple[str | None, ...], tuple[list[Any], Row]] = {}
        self._cols: _Columns | None = None
        self._cols_of: list[tuple[str, int]] | None = None
        self._queue: asyncio.Queue[Delivery[Row] | BaseException] = asyncio.Queue()
        self._first: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._named: set[str] = set()
        self.started = False
        self.resync = False
        self.closed = False
        self.error: BaseException | None = None
        self.repairs = 0
        self._warned = -_WARN_EVERY

    # What the user calls.

    def __aiter__(self) -> LiveQuery[Row]:
        return self

    async def __anext__(self) -> Delivery[Row]:
        if self.closed and self._queue.empty():
            raise StopAsyncIteration
        got = await self._queue.get()
        if isinstance(got, StopAsyncIteration):
            raise StopAsyncIteration
        if isinstance(got, BaseException):
            raise got
        return got

    async def __aenter__(self) -> LiveQuery[Row]:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self._queue.put_nowait(StopAsyncIteration())
        await self._live._unsubscribe(self)

    async def sync(self, timeout: float = 10.0) -> None:
        """Resolves once ``rows`` reflects every transaction committed before the call."""
        await self._live._sync(self, timeout)

    async def await_txid(self, txid: str | int, timeout: float = 10.0) -> None:
        """Resolves once ``rows`` reflects the transaction ``txid``, as ``pg_current_xact_id()::text`` prints it."""
        await self._live._await_txid(self, str(txid), timeout)

    # What the client calls.

    def _identity(self, values: list[Any], row: Row, sig: tuple[str | None, ...]) -> Hashable:
        key = self._key
        if key is None:
            return sig
        if callable(key):
            return key(row)
        names = (key,) if isinstance(key, str) else tuple(key)
        idx = [self.columns.index(n) for n in names]
        picked = tuple(sig[i] for i in idx)
        return picked[0] if len(picked) == 1 else picked

    def _fail(self, e: BaseException) -> None:
        if self.error is not None or self.closed:
            return
        self.error = e
        if not self._first.done():
            self._first.set_exception(e)
            self._first.exception()
        else:
            self._queue.put_nowait(e)

    def _deliver(self, rows_text: list[list[str | None]], cols: list[tuple[str, int]], columns: _Columns, txids: list[str]) -> None:
        self._fast = False
        if columns is not self._cols:
            self._cols = columns
            self.columns = columns.names
            self._by_sig = {}
        make = self._row_factory(self.columns)
        sigs = [tuple(r) for r in rows_text]
        values: list[list[Any]] = []
        rows: list[Row] = []
        by_sig: dict[tuple[str | None, ...], tuple[list[Any], Row]] = {}
        for sig, text in zip(sigs, rows_text):
            # A row this result held before is the same row: decoded once.
            got = self._by_sig.get(sig) or by_sig.get(sig)
            if got is None:
                v = columns.decode(text)
                got = (v, make(v))
            by_sig[sig] = got
            values.append(got[0])
            rows.append(got[1])
        try:
            ids = [self._identity(v, r, s) for v, r, s in zip(values, rows, sigs)]
        except Exception as e:  # a key that raises ends this live query
            self._fail(LiveError(f"The live query's key raised: {e!r}"))
            return
        resynced = self.resync
        self.resync = False
        if not self.started:
            self._named.clear()
        self._named.update(txids)
        if not self.started:
            self.started = True
            self._keep(rows, ids, sigs, by_sig)
            self._first.set_result(None)
            return
        events: list[Added[Row] | Changed[Row] | Removed[Row]] = []
        for e in diff(self._ids, self._sigs, ids, sigs):
            if e.kind == "removed":
                events.append(Removed(self.rows[e.old_index], e.index))
            elif e.kind == "added":
                events.append(Added(rows[e.new_index], e.index))
            else:
                events.append(Changed(rows[e.new_index], self.rows[e.old_index], e.from_, e.index))
        self._keep(rows, ids, sigs, by_sig)
        if events or resynced or txids:
            self._queue.put_nowait(Delivery(events, rows, list(txids), resynced))

    def _keep(self, rows: list[Row], ids: list[Hashable], sigs: list[tuple[str | None, ...]], by_sig: dict[tuple[str | None, ...], tuple[list[Any], Row]]) -> None:
        self.rows, self._current, self._ids, self._sigs, self._by_sig = rows, rows.copy(), ids, sigs, by_sig
        # Replacements in place skip the diff where a row's identity is the text of one column, and nothing of the user's makes rows.
        builtin = self._row_factory is tuple_row or self._row_factory is dict_row
        self._fast = None if builtin and type(self._key) is str and self._key in self.columns else False

    def _replace(self, item: Item) -> bool:
        """Delivers a result that only replaced rows in place, each keeping its key, as ``_deliver`` would, decoding only those rows.

        Returns False, having changed nothing, wherever the two might differ: then ``_deliver`` delivers it.
        """
        slots = item.slots
        columns = self._cols
        if not slots or self._fast is False or self.resync or columns is None:
            return False
        count = len(self._current)
        # The reader's rows are these with some replaced; and an event reads ``rows`` at its index, which a list the user
        # shortened can lack: the full diff then fails as it always has, before changing anything.
        if len(item.rows) != count or len(self.rows) != count:
            return False
        if self._fast is None:
            # Unique keys make each row's text unique, so a replaced row's cache entry is its own to drop.
            self._fast = len(set(self._ids)) == count
            if not self._fast:
                return False
        col = self.columns.index(self._key)
        sigs = []
        for i in slots:
            text = item.rows[i]
            sig = tuple(text)
            # A row whose key or width changed, or whose content is as before, is the full diff's to read.
            if len(sig) != len(self.columns) or sig[col] != self._ids[i] or sig in self._by_sig:
                return False
            sigs.append(sig)
        make = self._row_factory(self.columns)
        made = []
        for i in slots:
            values = columns.decode(item.rows[i])
            made.append((values, make(values)))
        events: list[Added[Row] | Changed[Row] | Removed[Row]] = []
        for i, sig, got in zip(slots, sigs, made):
            events.append(Changed(got[1], self.rows[i], i, i))
            del self._by_sig[self._sigs[i]]
            self._by_sig[sig] = got
            self._sigs[i] = sig
            self._current[i] = got[1]
        self.rows = self._current.copy()
        self._named.update(item.txids)
        self._queue.put_nowait(Delivery(events, self.rows, list(item.txids), False))
        return True

    def _warn(self, message: str) -> None:
        now = time.monotonic()
        if now - self._warned < _WARN_EVERY:
            return
        self._warned = now
        text = " ".join(self.statement.split())
        log.warning("A live query (%s): %s", text if len(text) <= 80 else text[:79] + "…", message)


class AsyncLive:
    """Live queries on a psycopg_pool ``AsyncConnectionPool``: its connections start them, and one connection of its own reads their results.

    The pool's connections must reach a database with the kyber extension.
    """

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool
        #: This client's channel: a random 63-bit number its results are written under.
        self.channel = secrets.randbits(63) or 1
        self._reader = Reader()
        self._epoch = "0"
        self._told = 0
        self._by_id: dict[str, LiveQuery[Any]] = {}
        self._making: set[asyncio.Task[None]] = set()
        self._tasks: set[asyncio.Task[Any]] = set()
        self._listening: asyncio.Task[None] | None = None
        self._conn: psycopg.AsyncConnection[Any] | None = None
        self._apply_lock = asyncio.Lock()
        self._loaders: dict[int, Loader] = {}
        self._settings: list[str] | None = None
        self._encoding = "utf-8"
        self._stopped = False
        self.reading = True
        #: The tests' fault: while set to an unset event, the listener waits on it before each read.
        self._hold: asyncio.Event | None = None

    async def __aenter__(self) -> AsyncLive:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def watch(
        self,
        query: Any,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        *,
        key: str | Sequence[str] | Callable[[Any], Hashable] | None = None,
        row_factory: RowFactory = tuple_row,
        as_role: str | None = None,
        settings: Mapping[str, str] | None = None,
    ) -> LiveQuery[Any]:
        """Makes ``query`` live, and returns once its first result is in.

        ``query`` is SQL with psycopg's placeholders, ``%s`` or ``%(name)s``, a Django QuerySet, or a SQLAlchemy statement. ``key`` names the column or columns
        that identify a row, or is a function of the row, so that an update reads as a change; without it
        a row is its whole content. ``as_role`` runs the query as that role, which the connection's role
        may ``SET ROLE`` to, with ``settings`` over its own, under its privileges and row-level security.
        """
        text, values = statement(query, params)
        q: LiveQuery[Any] = LiveQuery(self, text, values, key=key, row_factory=row_factory, as_role=as_role, settings=settings)
        self._stopped = False
        await self._subscribe_tracked(q)
        try:
            await q._first
        except BaseException:
            await q.close()
            raise
        return q

    async def close(self) -> None:
        """Ends every live query and the connection that reads them."""
        self._stopped = True
        for q in list(self._by_id.values()):
            q.closed = True
            q._queue.put_nowait(StopAsyncIteration())
        ids = list(self._by_id)
        self._by_id.clear()
        if ids:
            try:
                async with self._pool.connection() as conn:
                    for i in ids:
                        await conn.execute("select kyber.unsubscribe(%s::int8)", [i])
            except psycopg.Error:
                pass
        if self._listening:
            self._listening.cancel()
        for t in list(self._tasks):
            t.cancel()
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    # Starting and ending.

    def _spawn(self, coro: Any) -> asyncio.Task[Any]:
        t = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)
        return t

    async def _subscribe_tracked(self, q: LiveQuery[Any]) -> None:
        task = asyncio.get_running_loop().create_task(self._subscribe(q))
        self._making.add(task)
        try:
            await task
        finally:
            self._making.discard(task)

    async def _session(self, conn: psycopg.AsyncConnection[Any]) -> list[str]:
        """The settings a live query runs under: the connection's zone, its startup options, and its DateStyle, as the server reports them."""
        if self._settings is None:
            info = conn.info
            options = next((o.val.decode() for o in conn.pgconn.info if o.keyword == b"options" and o.val), "")
            out: dict[str, str] = {"TimeZone": info.parameter_status("TimeZone") or "UTC"}
            out.update(session_settings(options))
            date_style = info.parameter_status("DateStyle")
            if date_style:
                out["DateStyle"] = date_style
            self._settings = [x for kv in out.items() for x in kv]
            self._encoding = info.encoding
        return self._settings

    async def _subscribe(self, q: LiveQuery[Any]) -> None:
        deadline = time.monotonic() + _RETRY_FOR
        while True:
            try:
                async with self._pool.connection() as conn:
                    settings = list(await self._session(conn))
                    for k, v in q._settings.items():
                        settings += [k, v]
                    args: list[Any] = [self.channel, q.statement]
                    if q._params is None:
                        params_sql = "null"
                    else:
                        # Each parameter bound in its own type, and made text by Postgres under this session's settings, which the worker reads it under.
                        params_sql = "array[" + ", ".join("%s::text" for _ in q._params) + "]::text[]" if q._params else "'{}'::text[]"
                        args += q._params
                    args += [settings, q._as_role]
                    cur = await conn.execute(
                        f"select id::text, epoch::text, lease::text from kyber.subscribe(%s::int8, %s::text, {params_sql}, %s::text[], quote_ident(%s)::regrole)",
                        args,
                    )
                    row = await cur.fetchone()
                    await conn.commit()
                break
            except (errors.UndefinedFunction, errors.InvalidSchemaName) as e:
                installed = await self._installed()
                q._fail(LiveError(_NOT_INSTALLED if not installed else str(e), e.sqlstate))
                return
            except psycopg.Error as e:
                no_room = e.sqlstate == "53200"
                if (no_room or _transient(e)) and not q.closed and time.monotonic() < deadline:
                    await asyncio.sleep(0.2)
                    continue
                q._fail(LiveError(str(e).strip(), e.sqlstate))
                return
        assert row is not None
        sub_id, epoch, lease = row
        # Made with a worker another has since replaced: made again with the new one.
        if self._epoch != "0" and int(epoch) < int(self._epoch):
            q.resync = True
            return await self._subscribe(q)
        self._adopt(epoch)
        # Made under a lease its channel has since lost: dropped for certain, and made again.
        if int(lease) < self._told:
            await self._drop(sub_id)
            if q.closed:
                return
            q.resync = True
            return await self._subscribe(q)
        # Under a newer lease than those this client holds: theirs were lost.
        self._expired(int(lease))
        self._by_id[sub_id] = q
        q.id = sub_id
        if q.closed:
            await self._unsubscribe(q)
            return
        if self._listening is None or self._listening.done():
            self._listening = asyncio.get_running_loop().create_task(self._listen())

    async def _installed(self) -> bool:
        try:
            async with self._pool.connection() as conn:
                cur = await conn.execute("select 1 from pg_extension where extname = 'kyber'")
                return (await cur.fetchone()) is not None
        except psycopg.Error:
            return True

    async def _drop(self, sub_id: str) -> None:
        try:
            async with self._pool.connection() as conn:
                await conn.execute("select kyber.unsubscribe(%s::int8)", [sub_id])
        except psycopg.Error:
            pass

    async def _unsubscribe(self, q: LiveQuery[Any]) -> None:
        sub_id = q.id
        if sub_id is None:
            return
        q.id = None
        self._by_id.pop(sub_id, None)
        self._reader.forget(sub_id)
        await self._drop(sub_id)

    def _adopt(self, epoch: str) -> None:
        """A new worker: what the last one queued is gone, so this client reads from the beginning and makes every query again."""
        if epoch == self._epoch:
            return
        again = list(self._by_id.values()) if self._epoch != "0" else []
        self._epoch = epoch
        self._told = 0
        self._reader.reset()
        self._by_id.clear()
        for q in again:
            q.id = None
            q.resync = True
            self._spawn(self._subscribe_tracked(q))

    def _expired(self, told: int) -> bool:
        """Whether this names a lease newer than any this client had heard of: every subscription it holds was lost, and is made again."""
        if told <= self._told:
            return False
        self._told = told
        self._reader.drop_partial()
        held = list(self._by_id.items())
        self._by_id.clear()
        for sub_id, q in held:
            q.id = None
            q.resync = True
            self._reader.forget(sub_id)

            async def again(sub_id: str = sub_id, q: LiveQuery[Any] = q) -> None:
                await self._drop(sub_id)
                await self._subscribe_tracked(q)

            self._spawn(again())
        return True

    def _repair(self, q: LiveQuery[Any]) -> None:
        """A subscription whose rows, as rebuilt, are not the worker's: made again, its new whole result delivered as a resync."""
        sub_id = q.id
        if sub_id is None:
            return
        q.repairs += 1
        q.resync = True
        q.id = None
        self._by_id.pop(sub_id, None)
        self._reader.forget(sub_id)

        async def again() -> None:
            await self._drop(sub_id)
            await self._subscribe_tracked(q)

        self._spawn(again())

    # Reading.

    async def _listen(self) -> None:
        while not self._stopped and self._by_id:
            try:
                if self._hold is not None:
                    await self._hold.wait()
                if self._conn is None or self._conn.closed:
                    kwargs = dict(self._pool.kwargs or {})
                    kwargs["autocommit"] = True
                    kwargs.setdefault("application_name", "kybersql live")
                    self._conn = await psycopg.AsyncConnection.connect(self._pool.conninfo, **kwargs)
                epoch = self._epoch
                cur = await self._conn.execute(
                    "select seq::text, sub::text, body from kyber.next(%s::int8, %s::int8, %s::int4, %s::int8)",
                    [self.channel, self._reader.after, 5000 if self.reading else 250, epoch],
                )
                rows = await cur.fetchall()
                self.reading = True
                await self._apply(rows, epoch)
            except asyncio.CancelledError:
                raise
            except psycopg.Error as e:
                if self._stopped:
                    break
                if not _transient(e):
                    err = LiveError(f"The live query cannot read its results: {str(e).strip()}", e.sqlstate)
                    for q in list(self._by_id.values()):
                        q._fail(err)
                    self._by_id.clear()
                    break
                self.reading = False
                if self._conn is not None:
                    await self._conn.close()
                    self._conn = None
                await asyncio.sleep(0.2)
            except Exception as e:
                # Anything else is this client's own fault: every live query it serves would go stale in silence, so each ends with it.
                err = LiveError(f"The live query's reader failed: {e!r}")
                for q in list(self._by_id.values()):
                    q._fail(err)
                self._by_id.clear()
                break
        self._listening = None

    async def _loaders_for(self, cols: list[tuple[str, int]]) -> _Columns:
        """Each column's text loader, from the pool's adapters. A type the database created decodes as its base type, or as text."""
        missing = [oid for _, oid in cols if oid not in self._loaders]
        if missing:
            async with self._pool.connection() as conn:
                adapters = conn.adapters
                unknown = []
                for oid in missing:
                    cls = adapters.get_loader(oid, Format.TEXT)
                    if cls is None:
                        unknown.append(oid)
                    else:
                        self._loaders[oid] = cls(oid, conn)
                if unknown:
                    cur = await conn.execute("select oid::int8, typtype::text, typbasetype::int8 from pg_type where oid = any(%s::oid[])", [unknown])
                    found = {r[0]: r for r in await cur.fetchall()}
                    for oid in unknown:
                        base = found.get(oid, (oid, "", 0))[2] if found.get(oid, (0, "", 0))[1] == "d" else 0
                        cls = adapters.get_loader(base, Format.TEXT) if base else None
                        cls = cls or adapters.get_loader(0, Format.TEXT)
                        assert cls is not None
                        self._loaders[oid] = cls(oid, conn)
                await conn.commit()
        return _Columns([n for n, _ in cols], [self._loaders[oid] for _, oid in cols], self._encoding)

    async def _apply(self, rows: list[tuple[str, str, str]], epoch: str) -> list[Item]:
        async with self._apply_lock:
            if epoch != self._epoch:
                return []
            # The worker can write a subscription's first body before this client reads the reply to the kyber.subscribe that made it.
            if self._making and any(sub not in ("0", "-1", "-2") and sub not in self._by_id for _, sub, _ in rows):
                await asyncio.wait(list(self._making), timeout=_MAKING_WAIT)
            items = self._reader.read(rows)
            columns: dict[str, _Columns] = {}
            for item in items:
                if item.kind == "result" and item.whole:
                    columns[item.sub] = await self._loaders_for(item.cols)
            for item in items:
                if epoch != self._epoch:
                    break
                self._receive(item, columns)
            return items

    def _receive(self, item: Item, columns: dict[str, _Columns]) -> None:
        if item.kind == "position":
            return
        if item.kind == "notice":
            body = item.body
            if body.get("expired") is True:
                if str(body.get("epoch")) == self._epoch:
                    self._expired(int(body["told"]))
            elif body.get("waiting"):
                w = body["waiting"]
                log.warning("A live query has waited %s s for its worker's slot, which waits for %s.", round(w.get("seconds", 0)), w.get("for"))
            elif isinstance(body.get("failed"), str):
                err = LiveError(f"kyber's worker could not start: {body['failed']}")
                for q in list(self._by_id.values()):
                    q._fail(err)
                self._by_id.clear()
            else:
                self._adopt(str(body.get("epoch", "0")))
            return
        q = self._by_id.get(item.sub)
        if q is None:
            return
        if item.kind == "warning":
            q._warn(str(item.body.get("warning", {}).get("message", "")))
        elif item.kind == "error":
            self._by_id.pop(item.sub, None)
            q.id = None
            q._fail(LiveError(item.body["error"], item.body.get("code")))
        elif item.kind == "repair":
            self._repair(q)
        elif item.kind == "mismatch":
            self._by_id.pop(item.sub, None)
            q.id = None
            q._fail(LiveError("The digest of the live query's whole result is never the worker's: this client does not read its values as the worker wrote them."))
        elif item.kind == "result":
            cols = columns.get(item.sub) or q._cols
            assert cols is not None
            if not q._replace(item):
                q._deliver(item.rows, item.cols, cols, item.txids)

    # Catching up.

    async def _position(self) -> int:
        async with self._pool.connection() as conn:
            cur = await conn.execute("select kyber.position()::text")
            row = await cur.fetchone()
            await conn.commit()
        assert row is not None
        return _parse_lsn(row[0])

    async def _wait(self, target: int, seconds: float, q: LiveQuery[Any]) -> bool:
        """Waits in kyber.next until the worker passes ``target`` for this subscription, applying what it returns."""
        async with self._pool.connection() as conn:
            await conn.set_autocommit(True)
            try:
                epoch = self._epoch
                hi, lo = target >> 32, target & 0xFFFFFFFF
                cur = await conn.execute(
                    "select seq::text, sub::text, body from kyber.next(%s::int8, %s::int8, %s::int4, %s::int8, %s::pg_lsn, %s::int8)",
                    [self.channel, self._reader.after, max(1, round(seconds * 1000)), epoch, f"{hi:X}/{lo:X}", q.id],
                )
                rows = await cur.fetchall()
            finally:
                await conn.set_autocommit(False)
        await self._apply(rows, epoch)
        if not rows or rows[-1][1] != "-1" or epoch != self._epoch:
            return False
        last = json.loads(rows[-1][2])
        if self._expired(int(last["told"])):
            return False
        return _parse_lsn(last["processed"]) >= target

    async def _sync(self, q: LiveQuery[Any], timeout: float) -> None:
        deadline = time.monotonic() + timeout
        target = await self._position()
        reached = False
        while True:
            if q.error is not None:
                raise q.error
            if q.closed:
                raise LiveError("The live query closed before it caught up")
            left = deadline - time.monotonic()
            current = q.started and not q.resync and q.id is not None
            if current and reached:
                return
            if left <= 0:
                raise LiveError(f"The live query did not catch up within {timeout} s")
            if current:
                reached = await self._wait(target, min(left, 5.0), q)
            else:
                reached = False
                await asyncio.sleep(min(left, 0.05))

    async def _await_txid(self, q: LiveQuery[Any], txid: str, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while True:
            if txid in q._named:
                return
            async with self._pool.connection() as conn:
                cur = await conn.execute("select pg_xact_status(%s::xid8)", [txid])
                row = await cur.fetchone()
                await conn.commit()
            status = row[0] if row else None
            if status == "committed":
                return await self._sync(q, max(0.001, deadline - time.monotonic()))
            if status == "aborted":
                raise LiveError(f"Transaction {txid} rolled back")
            if status is None:
                raise LiveError(f"The server no longer knows whether transaction {txid} committed")
            if time.monotonic() >= deadline:
                raise LiveError(f"Transaction {txid} did not commit within {timeout} s")
            await asyncio.sleep(0.02)
