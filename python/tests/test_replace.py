"""A result that only replaced rows in place, each keeping its key, skips the full diff (``LiveQuery._replace``).

Every live query here is played twice from one seeded script of results, user edits and reads: once as the
client runs, and once with the reader applying every edit in turn and every result going through ``_deliver``.
What a user could see has to be the same: each event, each list of rows, which row objects those share, the
caches, the transactions named and every error. No server.
"""

from __future__ import annotations

import asyncio
import json
import random
from dataclasses import fields
from typing import Any

import pytest

import kybersql
from kybersql import Changed
from kybersql import _reader as reader_module
from kybersql._digest import Digest
from kybersql._live import LiveQuery, _Columns
from kybersql._reader import Reader, _slots

COLUMNS = [("id", 23), ("v", 23), ("note", 25)]


class Int:
    def load(self, data: bytes) -> int:
        return int(data)


class Text:
    def load(self, data: bytes) -> str:
        return data.decode()


def columns_of(cols: list[tuple[str, int]]) -> _Columns:
    # A new one for every whole result, as AsyncLive makes them.
    return _Columns([n for n, _ in cols], [Int() if oid == 23 else Text() for _, oid in cols], "utf-8")


class Record:
    """A class_row target that takes any columns."""

    def __init__(self, **values: Any) -> None:
        self.values = values

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Record) and self.values == other.values

    def __repr__(self) -> str:
        return f"Record({self.values!r})"


FACTORIES = {
    "tuple": kybersql.tuple_row,
    "dict": kybersql.dict_row,
    "class": kybersql.class_row(Record),
    "own": lambda names: list,
}
FIRST = {"tuple": lambda r: r[0], "dict": lambda r: r["id"], "class": lambda r: r.values["id"], "own": lambda r: r[0]}
KEYS = ["id", ("id",), ("id", "v"), "callable", None]


def query(factory: str, key: Any) -> LiveQuery[Any]:
    return LiveQuery(None, "select id, v, note", None, key=FIRST[factory] if key == "callable" else key, row_factory=FACTORIES[factory], as_role=None, settings=None)  # type: ignore[arg-type]


class Repair(Exception):
    """An index out of range, which the reader repairs."""


def apply(rows: list[list[Any]], edits: list[Any]) -> list[list[Any]]:
    """The edits applied one by one, as the reader applies any it cannot read as replacements in place."""
    rows = list(rows)
    for edit in edits:
        op, i = edit[0], edit[1]
        if op == "r":
            if not 0 <= i < len(rows):
                raise Repair
            rows.pop(i)
        elif op == "a":
            if not 0 <= i <= len(rows):
                raise Repair
            rows.insert(i, list(edit[2]))
        else:
            if not (0 <= i < len(rows) and 0 <= edit[2] < len(rows)):
                raise Repair
            rows.insert(edit[2], rows.pop(i))
    return rows


def in_place(slots: list[int], new: dict[int, list[Any]]) -> list[Any]:
    """An update as the worker writes it: the rows removed from the last, then added back from the first."""
    return [["r", i] for i in sorted(slots, reverse=True)] + [["a", i, new[i]] for i in sorted(slots)]


def script(seed: int, steps: int) -> list[tuple[Any, ...]]:
    """Results for one live query as the worker could write them, with what its user does between them."""
    rng = random.Random(seed)
    cols = list(COLUMNS)
    width = len(cols)
    fresh = iter(range(1000, 10**9))

    def row(key: str | None) -> list[str | None]:
        return [key, str(rng.randrange(6)), rng.choice(["a", "b", "é", None])][:width] + [str(rng.randrange(9)) for _ in range(width - 3)]

    rows = [row(str(i)) for i in range(rng.randrange(0, 40))]
    sub, n, out = 1, 1, []
    out.append(("body", str(sub), {"cols": cols, "rows": rows, "n": 1, "txids": ["1"]}))

    def whole(again: str) -> None:
        nonlocal sub, n, rows, cols, width
        sub, n = sub + 1, 1
        if rng.random() < 0.3:
            # The query's columns changed: one more, or one fewer, but never its key.
            cols = cols + [(f"c{len(cols)}", 23)] if len(cols) == 3 or rng.random() < 0.5 else cols[:-1]
            width = len(cols)
            rows = [r[:width] + [str(rng.randrange(9)) for _ in range(width - len(r))] for r in rows]
        if rng.random() < 0.5:
            rng.shuffle(rows)
        out.append((again,))
        out.append(("body", str(sub), {"cols": cols, "rows": rows, "n": 1, "txids": [str(next(fresh))]}))

    for step in range(steps):
        r = rng.random()
        edits: list[Any] = []
        keys = [x[0] for x in rows]
        repeated = [i for i, k in enumerate(keys) if keys.index(k) != i]
        if r < 0.03:
            whole("restart")
            continue
        if r < 0.05 and rows:
            # A body gone astray: the reader repairs, and the query is made again.
            if rng.random() < 0.5:
                bad = {"edits": [], "n": n + 2, "txids": []}
            else:
                bad = {"edits": in_place([0], {0: row(rows[0][0])}), "n": n + 1, "txids": [], "digest": "0:0:0:0"}
            out.append(("body", str(sub), bad))
            whole("repaired")
            continue
        if r < 0.09:
            what = rng.choice(["set", "set", "set", "append", "pop", "copy"])
            out.append(("user", what, rng.randrange(max(1, len(rows)))))
            continue
        if r < 0.14:
            out.append(("read",))
            continue
        if r < 0.66 and rows:
            if repeated and rng.random() < 0.5:
                # A row whose key repeats: new content under that key, or a key of its own again, after which the shortcut can return.
                i = repeated[rng.randrange(len(repeated))]
                edits = in_place([i], {i: row(rows[i][0] if rng.random() < 0.4 else str(next(fresh)))})
            else:
                slots = sorted(rng.sample(range(len(rows)), rng.randint(1, min(8, len(rows)))))
                new = {}
                for i in slots:
                    old = rows[i]
                    again = row(old[0])
                    while again == old:
                        again = row(old[0])
                    new[i] = again
                twist = rng.random()
                if twist < 0.05:
                    new[slots[0]] = list(rows[slots[0]])  # one row as it was
                elif twist < 0.10:
                    new[slots[0]][0] = str(next(fresh))  # one key changed
                elif twist < 0.13 and len(rows) > 1:
                    other = rng.choice([j for j in range(len(rows)) if j != slots[0]])
                    new[slots[0]][0] = rows[other][0]  # a key another row has
                elif twist < 0.15 and len(rows) > 1:
                    other = rng.choice([j for j in range(len(rows)) if j != slots[0]])
                    new[slots[0]] = list(rows[other])  # a row another row is
                elif twist < 0.17:
                    new[slots[0]][0] = None  # a null key
                edits = in_place(slots, new)
                order = rng.random()
                if order < 0.08 and len(slots) > 1:
                    edits = [e for i in slots for e in (["r", i], ["a", i, new[i]])]  # each pair in turn
                elif order < 0.14 and len(slots) > 1:
                    edits = [["r", i] for i in slots] + [["a", i, new[i]] for i in slots]  # removals rising
                elif order < 0.18 and len(slots) > 1:
                    edits = edits[: len(slots)] + edits[len(slots) :][::-1]  # additions falling
                elif order < 0.22 and len(slots) > 1:
                    edits = edits[: len(slots)][::-1] + edits[len(slots) :][::-1]  # removals rising, additions falling
                elif order < 0.28:
                    # Also a row in or out, or one moved.
                    extra = rng.choice(["a", "r", "m"])
                    if extra == "a":
                        edits.append(["a", rng.randrange(len(rows) + 1), row(str(next(fresh)))])
                    elif extra == "r":
                        edits.append(["r", rng.randrange(len(rows))])
                    else:
                        edits.append(["m", rng.randrange(len(rows)), rng.randrange(len(rows))])
        elif r < 0.72 and rows:
            edits = [["m", rng.randrange(len(rows)), rng.randrange(len(rows))]]
        elif r < 0.80 and rows:
            edits = [["r", rng.randrange(len(rows))]]
        elif r < 0.90:
            edits = [["a", rng.randrange(len(rows) + 1), row(str(next(fresh)))]]
        elif r < 0.995:
            edits = []
        elif rows:
            # A malformed edit: the reader takes it as it always has, or fails as it always has.
            i = rng.randrange(len(rows))
            again = row(rows[i][0])
            edits = rng.choice(
                [
                    [["r", True], ["a", 1, row(rows[1][0])]] if len(rows) > 1 else [["r", 0], ["a", 0, again]],
                    [["r", float(i)], ["a", float(i), again]],
                    [["r", str(i)], ["a", str(i), again]],
                    [["r", i, "more"], ["a", i, again]],
                    [["r", i], ["a", i, again, "more"]],
                    [["r", i], ["a", i, "".join(v or "" for v in again)]],
                    [["r", i], ["a", i, again[:-1]]],
                    [["r", i], ["a", i, [int(again[1]), *again[1:]]]],
                    [["r", i], ["a", i]],
                    [["r", i], {"a": i}],
                    [["r", i], ["a", -1, again]],
                    [["r", i], ["a", len(rows) + 1, again]],
                ]
            )
        n += 1
        txids = [str(next(fresh)) for _ in range(rng.choice([0, 1, 1, 2]))]
        body: dict[str, Any] = {"edits": edits, "n": n, "txids": txids}
        try:
            after = apply(rows, edits)
        except Repair:
            out.append(("body", str(sub), body))
            whole("repaired")
            continue
        except Exception:
            out.append(("body", str(sub), body))  # what this does is the reader's to say, and the run ends
            return out
        rows = after
        try:
            body["digest"] = Digest.of(rows).text(rows)
        except Exception:
            pass
        out.append(("body", str(sub), body))
    out.append(("read",))
    return out


class Seen:
    """Each object a run shows, numbered by first sight, so that two runs can be compared by which objects they share."""

    def __init__(self) -> None:
        self.ids: dict[int, int] = {}
        self.keep: list[Any] = []

    def __call__(self, obj: Any) -> tuple[int, str]:
        n = self.ids.get(id(obj))
        if n is None:
            n = self.ids[id(obj)] = len(self.keep)
            self.keep.append(obj)
        return n, repr(obj)


def play(steps: list[tuple[Any, ...]], factory: str, key: Any, fast: bool) -> tuple[list[Any], int]:
    """Everything the live query showed, step by step, and how many results took the shortcut."""

    async def go() -> tuple[list[Any], int]:
        q = query(factory, key)
        reader = Reader()
        see = Seen()
        seq, taken = 0, 0
        out: list[Any] = []
        delivered: list[tuple[Any, list[tuple[int, str]]]] = []
        touched: set[int] = set()

        def state() -> tuple[Any, ...]:
            return (
                [see(r) for r in q.rows],
                [see(r) for r in q._current],
                list(q._ids),
                list(q._sigs),
                sorted(((sig, repr(v), see(r)) for sig, (v, r) in q._by_sig.items()), key=repr),
                sorted(q._named),
                q.resync,
                q.started,
                q.repairs,
                repr(q.error),
                q._queue.qsize(),
            )

        async def read() -> None:
            while not q._queue.empty():
                try:
                    d = await anext(q)
                except Exception as e:  # what _fail queued
                    out.append(("raised", repr(e)))
                    continue
                events = [(type(e).__name__, *[see(getattr(e, f.name)) if f.name in ("row", "previous") else repr(getattr(e, f.name)) for f in fields(e)]) for e in d.events]
                rows = [see(r) for r in d.rows]
                delivered.append((d, rows))
                out.append(("delivery", events, rows, list(d.txids), d.resynced, d.rows is q.rows))

        for action in steps:
            if action[0] == "body":
                _, sub, body = action
                seq += 1
                try:
                    items = reader.read([(str(seq), sub, json.dumps(body))])
                    for item in items:
                        if item.kind == "repair":
                            q.repairs += 1
                            q.resync = True
                        elif item.kind == "result":
                            cols = columns_of(item.cols) if item.whole else q._cols
                            assert cols is not None
                            if fast and q._replace(item):
                                taken += 1
                            else:
                                q._deliver(item.rows, item.cols, cols, item.txids)
                        else:
                            out.append(("item", item.kind))
                except Exception as e:
                    # AsyncLive ends every live query on its reader's failure: nothing after it is read.
                    out.append(("failed", type(e).__name__, str(e)))
                    break
            elif action[0] in ("restart", "repaired"):
                if action[0] == "restart":
                    reader.reset()
                    seq = 0
                q.resync = True
            elif action[0] == "user":
                _, what, i = action
                if not q.started:
                    continue
                touched.add(id(q.rows))
                if what == "set" and q.rows:
                    q.rows[i % len(q.rows)] = FACTORIES[factory](q.columns)([-1] * len(q.columns))
                elif what == "append":
                    q.rows.append(FACTORIES[factory](q.columns)([-2] * len(q.columns)))
                elif what == "pop" and q.rows:
                    q.rows.pop()
                elif what == "copy":
                    q.rows = list(q.rows)
            else:
                await read()
            out.append(state())
            assert len(q._by_sig) <= len(q._current) or not q.started
        await read()
        # A list once delivered is never changed by the client: only by its user.
        for d, rows in delivered:
            if id(d.rows) not in touched:
                assert [see(r) for r in d.rows] == rows
        return out, taken

    return asyncio.run(go())


def stock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reader_module, "_slots", lambda edits, count: None)


@pytest.mark.parametrize("key", KEYS, ids=repr)
@pytest.mark.parametrize("factory", list(FACTORIES))
def test_a_replacement_in_place_delivers_what_the_full_diff_does(factory, key, monkeypatch):
    scripts = [script(seed, 220) for seed in range(12)]
    played = [play(s, factory, key, fast=True) for s in scripts]
    with monkeypatch.context() as m:
        stock(m)
        expected = [play(s, factory, key, fast=False)[0] for s in scripts]
    for seed, ((got, _), want) in enumerate(zip(played, expected)):
        assert len(got) == len(want), seed
        for step, (a, b) in enumerate(zip(got, want)):
            assert a == b, (seed, step)
    taken = sum(t for _, t in played)
    if key == "id" and factory in ("tuple", "dict"):
        assert taken > 300
    else:
        assert taken == 0


@pytest.mark.parametrize(
    ("edits", "count", "slots"),
    [
        ([["r", 0], ["a", 0, ["1"]]], 1, [0]),
        ([["r", 7], ["r", 3], ["r", 1], ["a", 1, ["a"]], ["a", 3, ["b"]], ["a", 7, ["c"]]], 8, [1, 3, 7]),
        ([], 4, None),
        ([["r", 0]], 4, None),
        ([["r", 1], ["a", 1, ["a"]], ["r", 2]], 4, None),
        ([["r", 1], ["a", 1, ["a"]], ["r", 2], ["a", 2, ["b"]]], 4, None),
        ([["r", 1], ["r", 2], ["a", 1, ["a"]], ["a", 2, ["b"]]], 4, None),
        ([["r", 2], ["r", 1], ["a", 2, ["a"]], ["a", 1, ["b"]]], 4, None),
        ([["r", 2], ["r", 2], ["a", 2, ["a"]], ["a", 2, ["b"]]], 4, None),
        ([["r", 1], ["a", 2, ["a"]]], 4, None),
        ([["r", 4], ["a", 4, ["a"]]], 4, None),
        ([["r", -1], ["a", -1, ["a"]]], 4, None),
        ([["r", True], ["a", True, ["a"]]], 4, None),
        ([["r", True], ["a", 1, ["a"]]], 4, None),
        ([["r", 1], ["a", True, ["a"]]], 4, None),
        ([["r", 1.0], ["a", 1.0, ["a"]]], 4, None),
        ([["r", "1"], ["a", "1", ["a"]]], 4, None),
        ([["r", 1, "x"], ["a", 1, ["a"]]], 4, None),
        ([["r", 1], ["a", 1, ["a"], "x"]], 4, None),
        ([["r", 1], ["a", 1, "a"]], 4, None),
        ([["r", 1], ["a", 1]], 4, None),
        ([["r", 1], ["m", 1, 1]], 4, None),
        ([["r", 1], {"a": 1}], 4, None),
        ([("r", 1), ("a", 1, ["a"])], 4, None),
    ],
)
def test_only_replacements_in_place_read_as_slots(edits, count, slots):
    assert _slots(edits, count) == slots


def raw(n: int) -> list[list[str]]:
    return [[str(i), "0", "x"] for i in range(n)]


def test_previous_is_the_public_rows_and_an_edit_to_them_is_not_kept():
    async def go():
        for factory in ("tuple", "dict"):
            q, reader, cols = query(factory, "id"), Reader(), columns_of(COLUMNS)
            make = FACTORIES[factory](cols.names)
            (item,) = reader.read([("1", "1", json.dumps({"cols": COLUMNS, "rows": raw(20), "n": 1}))])
            q._deliver(item.rows, item.cols, cols, item.txids)
            first = q.rows
            q.rows[3] = make([3, -7, "mine"])
            q.rows[4] = make([4, -9, "mine"])
            (item,) = reader.read([("2", "1", json.dumps({"edits": [["r", 3], ["a", 3, ["3", "1", "x"]]], "n": 2, "txids": ["9"]}))])
            assert q._replace(item)
            d = await anext(q)
            assert d.events == [Changed(make([3, 1, "x"]), make([3, -7, "mine"]), 3, 3)]
            assert d.rows is q.rows and d.rows is not first and d.txids == ["9"] and not d.resynced
            assert d.rows[4] == make([4, 0, "x"])
            assert first[3] == make([3, -7, "mine"]) and first[4] == make([4, -9, "mine"])
            # Rows the replacement kept are the same objects; the user's own were never the client's.
            assert all(d.rows[i] is first[i] for i in range(20) if i not in (3, 4))

    asyncio.run(go())


def test_a_backlog_of_replacements_keeps_every_list_and_a_bounded_cache():
    async def go():
        for factory in ("tuple", "dict"):
            q, reader, cols = query(factory, "id"), Reader(), columns_of(COLUMNS)
            make = FACTORIES[factory](cols.names)
            count = 1024
            (item,) = reader.read([("1", "1", json.dumps({"cols": COLUMNS, "rows": raw(count), "n": 1}))])
            q._deliver(item.rows, item.cols, cols, item.txids)
            first = q.rows
            current = list(first)
            backlog = []
            for n in range(2, 3002):
                i = (n * 359) % count
                (item,) = reader.read([(str(n), "1", json.dumps({"edits": [["r", i], ["a", i, [str(i), str(n), "x"]]], "n": n, "txids": [str(n)]}))])
                assert q._replace(item)
                previous, current[i] = current[i], make([i, n, "x"])
                backlog.append((q.rows, list(q.rows), Changed(current[i], previous, i, i), str(n)))
                if len(backlog) == 100:
                    for rows, copy, event, txid in backlog:
                        d = await anext(q)
                        assert d.rows is rows and d.events == [event] and d.txids == [txid]
                        assert all(a is b for a, b in zip(d.rows, copy))
                    backlog = []
            assert q.rows == current and q._queue.empty()
            assert len(q._by_sig) == count and len(q._sigs) == count and len(q._current) == count
            assert first == [make([i, 0, "x"]) for i in range(count)]
            assert q._named == {str(n) for n in range(2, 3002)}

    asyncio.run(go())


def first_result(factory: str, cols: list[tuple[str, int]], rows: list[list[Any]]) -> tuple[LiveQuery[Any], Reader, _Columns]:
    q, reader, columns = query(factory, "id"), Reader(), columns_of(cols)
    (item,) = reader.read([("1", "1", json.dumps({"cols": cols, "rows": rows, "n": 1}))])
    q._deliver(item.rows, item.cols, columns, item.txids)
    return q, reader, columns


def edits_item(reader: Reader, n: int, edits: list[Any]) -> Any:
    (item,) = reader.read([(str(n), "1", json.dumps({"edits": edits, "n": n, "txids": [str(n)]}))])
    assert item.kind == "result" and item.slots
    return item


def test_a_repeated_key_takes_the_full_diff_and_keeps_the_cache_of_a_repeated_row():
    async def go():
        q, reader, cols = first_result("tuple", COLUMNS, [["1", "0", "x"], ["1", "0", "x"], ["2", "0", "x"]])
        twin = q.rows[0]
        item = edits_item(reader, 2, [["r", 1], ["a", 1, ["1", "5", "x"]]])
        assert not q._replace(item)
        q._deliver(item.rows, item.cols, cols, item.txids)
        d = await anext(q)
        assert d.events == [Changed((1, 5, "x"), (1, 0, "x"), 1, 1)]
        assert q._by_sig[("1", "0", "x")][1] is twin and q.rows[0] is twin
        # Once the key is its own again, the next replacement takes the shortcut.
        item = edits_item(reader, 3, [["r", 1], ["a", 1, ["3", "5", "x"]]])
        assert not q._replace(item)
        q._deliver(item.rows, item.cols, cols, item.txids)
        item = edits_item(reader, 4, [["r", 1], ["a", 1, ["3", "6", "x"]]])
        assert q._replace(item)

    asyncio.run(go())


def test_a_resync_is_delivered_as_one_even_with_replacements_in_place():
    async def go():
        q, reader, cols = first_result("dict", COLUMNS, raw(4))
        q.resync = True
        item = edits_item(reader, 2, [["r", 2], ["a", 2, ["2", "1", "x"]]])
        assert not q._replace(item)
        q._deliver(item.rows, item.cols, cols, item.txids)
        d = await anext(q)
        assert d.resynced and d.events == [Changed({"id": 2, "v": 1, "note": "x"}, {"id": 2, "v": 0, "note": "x"}, 2, 2)]

    asyncio.run(go())


def test_a_row_too_narrow_for_its_key_fails_the_query_as_before():
    async def go():
        q, reader, cols = first_result("tuple", [("v", 23), ("id", 23)], [["0", "0"], ["0", "1"]])
        item = edits_item(reader, 2, [["r", 1], ["a", 1, ["5"]]])
        assert not q._replace(item)
        q._deliver(item.rows, item.cols, cols, item.txids)
        with pytest.raises(kybersql.LiveError, match="key raised"):
            await anext(q)

    asyncio.run(go())


def test_a_public_list_the_user_shortened_fails_as_before_and_changes_nothing():
    async def go():
        q, reader, cols = first_result("tuple", COLUMNS, raw(4))
        q.rows.pop()
        state = (list(q._current), list(q._sigs), dict(q._by_sig))
        item = edits_item(reader, 2, [["r", 3], ["r", 0], ["a", 0, ["0", "1", "x"]], ["a", 3, ["3", "1", "x"]]])
        assert not q._replace(item)
        with pytest.raises(IndexError):
            q._deliver(item.rows, item.cols, cols, item.txids)
        assert (q._current, q._sigs, q._by_sig) == state and q._queue.empty()

    asyncio.run(go())
