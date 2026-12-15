"""Live queries against a server with kyber, in databases these tests make and drop (kyber_test_python, kyber_test_python_bare).

KYBER_TEST_PG names the server; without it these skip.
"""

from __future__ import annotations

import asyncio
import datetime
import decimal
import json
import os
import uuid
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from psycopg_pool import AsyncConnectionPool

import kybersql
from kybersql import Added, Changed, LiveError, Removed

SERVER = os.environ.get("KYBER_TEST_PG")
pytestmark = pytest.mark.skipif(not SERVER, reason="KYBER_TEST_PG names a server with kyber installed")


def url_of(db: str) -> str:
    u = urlsplit(SERVER or "")
    return urlunsplit(u._replace(path=f"/{db}"))


def drop(admin: psycopg.Connection, db: str) -> None:
    # The worker holds the database's slot for a few seconds after its last subscription.
    for _ in range(240):
        try:
            admin.execute(f"drop database if exists {db} with (force)")
            return
        except psycopg.errors.ObjectInUse:
            import time

            time.sleep(0.5)
    raise RuntimeError(f"{db} is still in use")


@pytest.fixture(scope="module")
def db():
    with psycopg.connect(SERVER, autocommit=True) as admin:
        drop(admin, "kyber_test_python")
        admin.execute("create database kyber_test_python")
        with psycopg.connect(url_of("kyber_test_python"), autocommit=True) as c:
            c.execute("create extension kyber")
        yield url_of("kyber_test_python")
        drop(admin, "kyber_test_python")


def run(coro, timeout: float = 120):
    return asyncio.run(asyncio.wait_for(coro, timeout))


async def execute(url: str, *statements: str) -> None:
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as c:
        for s in statements:
            await c.execute(s)


async def drain(q) -> list:
    """Every delivery queued so far, after the live query has caught up."""
    await q.sync()
    out = []
    while not q._queue.empty():
        out.append(await anext(q))
    return out


def test_first_result_then_keyed_events(db):
    async def go():
        await execute(db, "create table todos (id int primary key, owner text, title text)", "insert into todos values (1, 'ada', 'Write the docs')")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            todos = await live.watch("select id, title from todos where owner = %s order by id", ["ada"], key="id", row_factory=kybersql.dict_row)
            assert todos.rows == [{"id": 1, "title": "Write the docs"}]
            events = []
            # Commits close together can arrive as one result: each is read before the next, so that each is its own.
            for write in (
                "insert into todos values (2, 'ada', 'Ship it')",
                "update todos set title = 'Write the quickstart' where id = 1",
                "insert into todos values (3, 'bob', 'Not for ada')",
                "delete from todos where id = 2",
            ):
                await execute(db, write)
                events += [e for d in await drain(todos) for e in d.events]
            assert events == [
                Added({"id": 2, "title": "Ship it"}, 1),
                Changed({"id": 1, "title": "Write the quickstart"}, {"id": 1, "title": "Write the docs"}, 0, 0),
                Removed({"id": 2, "title": "Ship it"}, 1),
            ]
            assert todos.rows == [{"id": 1, "title": "Write the quickstart"}]

    run(go())


def test_without_a_key_an_update_is_a_removal_and_an_addition(db):
    async def go():
        await execute(db, "create table plain (id int primary key, v text)", "insert into plain values (1, 'a'), (2, 'b')")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select id, v from plain order by id")
            await execute(db, "update plain set v = 'B' where id = 2")
            (d,) = await drain(q)
            assert d.events == [Removed((2, "b"), 1), Added((2, "B"), 1)]

    run(go())


def test_a_rollback_and_a_write_out_of_reach_deliver_nothing(db):
    async def go():
        await execute(db, "create table quiet (id int primary key, owner text)", "insert into quiet values (1, 'ada')")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select id from quiet where owner = %(owner)s order by id", {"owner": "ada"}, key="id")
            async with await psycopg.AsyncConnection.connect(db) as c:
                await c.execute("insert into quiet values (2, 'ada')")
                await c.rollback()
            await execute(db, "insert into quiet values (3, 'bob')")
            assert [d for d in await drain(q) if d.events] == []
            assert q.rows == [(1,)]

    run(go())


def test_a_query_no_commit_can_track_is_refused_with_the_reason(db):
    async def go():
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            with pytest.raises(LiveError) as e:
                await live.watch("select now()")
            assert e.value.code == "0A000"
            assert "now()" in str(e.value)

    run(go())


def test_values_decode_as_psycopg_decodes_them(db):
    async def go():
        await execute(
            db,
            "create type mood as enum ('ok', 'great')",
            "create domain positive as int check (value > 0)",
            "create table types (id int primary key, big int8, n numeric, b bool, j jsonb, a int[], u uuid, d date, t timestamptz, raw bytea, m mood, p positive, nothing text)",
            "insert into types values (1, 9007199254740993, 1.50, true, '{\"x\": [1, 2]}', '{1,2,3}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2026-12-13', '2026-12-13 10:00:00+00', '\\x00ff', 'great', 7, null)",
        )
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select big, n, b, j, a, u, d, t, raw, m, p, nothing from types", row_factory=kybersql.dict_row)
            async with pool.connection() as conn:
                direct = await (await conn.execute("select big, n, b, j, a, u, d, t, raw, m, p, nothing from types")).fetchone()
            (row,) = q.rows
            assert row == {
                "big": 9007199254740993,
                "n": decimal.Decimal("1.50"),
                "b": True,
                "j": {"x": [1, 2]},
                "a": [1, 2, 3],
                "u": uuid.UUID("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
                "d": datetime.date(2026, 12, 13),
                "t": datetime.datetime(2026, 12, 13, 10, 0, tzinfo=datetime.timezone.utc),
                "raw": b"\x00\xff",
                "m": "great",
                "p": 7,
                "nothing": None,
            }
            assert tuple(row.values()) == tuple(direct)

    run(go())


def test_a_query_runs_as_its_role_under_row_level_security(db):
    async def go():
        await execute(
            db,
            "create table notes (id int primary key, owner text, body text)",
            "insert into notes values (1, 'ada', 'mine'), (2, 'bob', 'theirs')",
            "alter table notes enable row level security",
            "drop role if exists kyber_test_python_reader",
            "create role kyber_test_python_reader",
            "grant select on notes to kyber_test_python_reader",
            "create policy own on notes using (owner = current_setting('app.user', true))",
        )
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            ada = await live.watch("select id, body from notes order by id", as_role="kyber_test_python_reader", settings={"app.user": "ada"}, key="id")
            bob = await live.watch("select id, body from notes order by id", as_role="kyber_test_python_reader", settings={"app.user": "bob"}, key="id")
            assert ada.rows == [(1, "mine")]
            assert bob.rows == [(2, "theirs")]
            await execute(db, "insert into notes values (3, 'ada', 'also mine')")
            assert [e for d in await drain(ada) for e in d.events] == [Added((3, "also mine"), 1)]
            assert [d for d in await drain(bob) if d.events] == []
        await execute(db, "drop table notes", "drop role kyber_test_python_reader")

    run(go())


def test_two_watches_of_one_query_each_get_every_change(db):
    async def go():
        await execute(db, "create table shared (id int primary key)", "insert into shared values (1)")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            a = await live.watch("select id from shared order by id", key="id")
            b = await live.watch("select id from shared order by id", key="id")
            await execute(db, "insert into shared values (2)")
            for q in (a, b):
                assert [e for d in await drain(q) for e in d.events] == [Added((2,), 1)]

    run(go())


def test_await_txid_waits_for_a_transaction_to_show(db):
    async def go():
        await execute(db, "create table awaited (id int primary key)")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select id from awaited order by id", key="id")
            async with await psycopg.AsyncConnection.connect(db) as c:
                await c.execute("insert into awaited values (1)")
                (txid,) = await (await c.execute("select pg_current_xact_id()::text")).fetchone()
                await c.commit()
            await q.await_txid(txid)
            assert q.rows == [(1,)]
            async with await psycopg.AsyncConnection.connect(db) as c:
                await c.execute("insert into awaited values (2)")
                (gone,) = await (await c.execute("select pg_current_xact_id()::text")).fetchone()
                await c.rollback()
            with pytest.raises(LiveError, match="rolled back"):
                await q.await_txid(gone)

    run(go())


def test_a_body_gone_astray_repairs_and_delivers_a_resync(db):
    async def go():
        await execute(db, "create table astray (id int primary key, v int)", "insert into astray values (1, 0)")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select id, v from astray order by id", key="id")
            read = live._reader.read
            dropped = []

            def lossy(rows):
                # The first edits read in are acknowledged and never applied, as a body lost on its way would be.
                rows = list(rows)
                for i, r in enumerate(rows):
                    if not dropped and '"edits"' in r[2]:
                        dropped.append(r)
                        rows[i] = (r[0], r[1], '{"warning":{"kind":"slow","ms":0,"message":"lost"}}')
                return read(rows)

            live._reader.read = lossy
            await execute(db, "update astray set v = 1 where id = 1")
            await q.sync()
            await execute(db, "update astray set v = 2 where id = 1")
            for _ in range(100):
                if q.repairs and not q.resync and q.id is not None:
                    break
                await asyncio.sleep(0.05)
            deliveries = await drain(q)
            assert dropped and q.repairs == 1
            assert any(d.resynced for d in deliveries)
            assert q.rows == [(1, 2)]

    run(go())


def test_a_lost_lease_makes_every_query_again(db):
    """A client that stops reading for longer than a lease, with a body waiting, loses its subscriptions, and makes them again when it reads."""

    async def go():
        await execute(db, "create table leased (id int primary key)", "insert into leased values (1)")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select id from leased order by id", key="id")
            before = q.id
            live._hold = asyncio.Event()
            await asyncio.sleep(6)  # the listener's read in flight returns, and the next waits on the hold
            await execute(db, "insert into leased values (2)")
            await asyncio.sleep(70)
            told = live._told
            live._hold.set()
            for _ in range(200):
                if live._told > told and q.id is not None and q.rows == [(1,), (2,)]:
                    break
                await asyncio.sleep(0.05)
            assert live._told > told
            assert q.id not in (None, before)
            assert q.rows == [(1,), (2,)]

    run(go())


def test_a_worker_restart_makes_every_query_again(db):
    async def go():
        await execute(db, "create table restarted (id int primary key)", "insert into restarted values (1)")
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            q = await live.watch("select id from restarted order by id", key="id")
            epoch = live._epoch
            async with await psycopg.AsyncConnection.connect(db, autocommit=True) as c:
                (server,) = await (await c.execute("select kyber.server()")).fetchone()
                await c.execute("select pg_terminate_backend(%s)", [json.loads(server)["worker"]])
            await execute(db, "insert into restarted values (2)")
            for _ in range(200):
                if live._epoch != epoch and q.id is not None and q.rows == [(1,), (2,)]:
                    break
                await asyncio.sleep(0.05)
            assert live._epoch != epoch
            assert q.rows == [(1,), (2,)]

    run(go())


def test_a_database_without_the_extension_says_what_to_do():
    async def go():
        with psycopg.connect(SERVER, autocommit=True) as admin:
            drop(admin, "kyber_test_python_bare")
            admin.execute("create database kyber_test_python_bare")
        try:
            async with AsyncConnectionPool(url_of("kyber_test_python_bare"), open=False) as pool, kybersql.AsyncLive(pool) as live:
                with pytest.raises(LiveError, match="CREATE EXTENSION kyber"):
                    await live.watch("select 1")
        finally:
            with psycopg.connect(SERVER, autocommit=True) as admin:
                drop(admin, "kyber_test_python_bare")

    run(go())


def test_updates_in_place_take_the_shortcut_and_every_delivery_matches_a_fresh_read(db, monkeypatch):
    """A tuple and a dict query keyed by a column take LiveQuery._replace for updates that keep each row's key and place; one keyed by a function, and one with no key, never do. Each rebuilds its rows from its events, and each result matches the table."""

    async def go():
        await execute(db, "create table ranked (id int primary key, v int not null, rank int not null)", "insert into ranked select i, 0, i from generate_series(1, 120) i")
        statement = "select id, v from ranked order by rank, id"
        taken: dict[int, list[bool]] = {}
        replace = kybersql.LiveQuery._replace

        def spy(self, item):
            got = replace(self, item)
            if item.slots:
                taken.setdefault(id(self), []).append(got)
            return got

        monkeypatch.setattr(kybersql.LiveQuery, "_replace", spy)
        async with AsyncConnectionPool(db, open=False) as pool, kybersql.AsyncLive(pool) as live:
            queries = [
                await live.watch(statement, key="id"),
                await live.watch(statement, key="id", row_factory=kybersql.dict_row),
                await live.watch(statement, key=lambda row: row[0]),
                await live.watch(statement),
            ]
            shown = [list(q.rows) for q in queries]
            first = [(q.rows, list(q.rows)) for q in queries]
            kept = []
            async with await psycopg.AsyncConnection.connect(db, autocommit=True) as c:
                for i in range(150):
                    j = (i * 37) % 100 + 1
                    async with c.transaction():
                        if i % 9 == 0:
                            await c.execute("update ranked set rank = rank + 500 where id = %s", [j])
                        elif i % 13 == 0:
                            await c.execute("update ranked set id = id + 1000, v = v + 1 where id = %s", [j])
                        elif i % 17 == 0:
                            await c.execute("delete from ranked where id = %s", [j])
                            await c.execute("insert into ranked values (%s, 0, %s)", [2000 + i, j])
                        await c.execute("update ranked set v = v + 1 where id between %s and %s", [j, j + i % 8])
                        (txid,) = await (await c.execute("select pg_current_xact_id()::text")).fetchone()
                    expected = await (await c.execute(statement)).fetchall()
                    for k, q in enumerate(queries):
                        await q.await_txid(txid)
                        while not q._queue.empty():
                            d = await anext(q)
                            kept.append((d, list(d.rows), [dict(r) if isinstance(r, dict) else r for r in d.rows]))
                            for e in d.events:
                                if isinstance(e, Added):
                                    shown[k].insert(e.new_index, e.row)
                                elif isinstance(e, Removed):
                                    assert shown[k].pop(e.old_index) == e.row
                                else:
                                    assert shown[k].pop(e.old_index) == e.previous
                                    shown[k].insert(e.new_index, e.row)
                            assert shown[k] == d.rows
                        rows = [tuple(r.values()) if isinstance(r, dict) else r for r in q.rows]
                        assert rows == expected, (i, k)
                        assert txid in q._named
            fast, dicts, keyed, plain = (taken.get(id(q), []) for q in queries)
            assert sum(fast) > 50 and sum(dicts) == sum(fast) and not any(keyed) and not any(plain)
            assert not all(fast)  # a reorder, a key changed or a row in or out takes the full diff
            # Lists the client delivered are as they were delivered.
            for rows, copy in first:
                assert rows == copy
            for d, refs, copy in kept:
                assert all(a is b for a, b in zip(d.rows, refs)) and d.rows == copy
            assert not any(q.repairs for q in queries)

    run(go())
