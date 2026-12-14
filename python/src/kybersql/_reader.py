"""What ``kyber.next`` returns, read as docs/protocol.md says: no I/O, so the conformance vectors replay it.

The reader acknowledges by ``after``, holds each publication until its last body, expands aliases,
applies each subscription's edits to the rows it holds, and checks every delivery number and digest.
What it cannot apply it reports as a repair. Leases and epochs are the caller's.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from ._digest import Digest

Text = list["str | None"]

#: How many times a whole result may differ from its digest in a row before the live query ends.
WHOLE_MISMATCHES = 3


@dataclass
class Item:
    """One thing a read brought, in order.

    ``kind`` is ``result`` (a subscription's rows, whole), ``error``, ``warning``, ``notice`` (sub 0),
    ``position`` (sub -1), ``repair`` (the subscription's rows can no longer be trusted: make it again),
    or ``mismatch`` (a whole result whose digest kept differing: end it).
    """

    kind: str
    sub: str
    body: dict[str, Any] = field(default_factory=dict)
    rows: list[Text] = field(default_factory=list)
    cols: list[tuple[str, int]] = field(default_factory=list)
    txids: list[str] = field(default_factory=list)
    whole: bool = False


@dataclass
class _Held:
    rows: list[Text]
    cols: list[tuple[str, int]]
    n: int | None
    digest: Digest


class Reader:
    def __init__(self) -> None:
        self.after = 0
        self._partial: list[tuple[int, str, dict[str, Any]]] = []
        self._held: dict[str, _Held] = {}
        self._broken: set[str] = set()
        self._mismatches: dict[str, int] = {}

    def reset(self) -> None:
        """A new worker: its numbers start over, and it holds none of what this reader held."""
        self.after = 0
        self._partial = []
        self._held.clear()
        self._broken.clear()
        self._mismatches.clear()

    def drop_partial(self) -> None:
        """A lost lease: the publication being read is of subscriptions now gone."""
        self._partial = []

    def forget(self, sub: str) -> None:
        self._held.pop(sub, None)
        self._broken.discard(sub)
        self._mismatches.pop(sub, None)

    def pending(self) -> int:
        return len(self._partial)

    def read(self, rows: Iterable[Sequence[str]]) -> list[Item]:
        fresh = [(int(seq), str(sub), text) for seq, sub, text in rows if sub in ("0", "-1") or int(seq) > self.after]
        bodies: list[tuple[int, str, dict[str, Any]]] = []
        for seq, sub, text in fresh:
            body = json.loads(text)
            if sub != "-2":
                bodies.append((seq, sub, body))
                continue
            # "<seq> <sub>:<n> <sub>:<n>;<seq> …": each subscription gets the body at <seq>, under its own number.
            at = len(bodies)
            for run in body["same"].split(";"):
                same, *subs = run.split(" ")
                for each in subs:
                    alias_sub, n = each.split(":")
                    bodies.append((seq, alias_sub, {"same": same, "n": int(n), "continues": True}))
            if len(bodies) > at and body.get("continues") is not True:
                del bodies[-1][2]["continues"]
        for i, (seq, sub, alias) in enumerate(bodies):
            if not isinstance(alias.get("same"), str):
                continue
            same = int(alias["same"])
            named = next((json.loads(t) for s, x, t in fresh if s == same and x != "-2"), None)
            if named is None:
                named = next((copy.deepcopy(b) for s, _, b in self._partial if s == same and "same" not in b), None)
            cont = {"continues": True} if alias.get("continues") is True else {}
            if named is None:
                bodies[i] = (seq, sub, {"lost": True, **cont})
                continue
            named.pop("continues", None)
            bodies[i] = (seq, sub, {**named, "n": alias["n"], **cont})

        out: list[Item] = []
        for seq, sub, body in bodies:
            if sub == "-1":
                out.append(Item("position", sub, body))
                continue
            if sub == "0":
                out.append(Item("notice", sub, body))
                continue
            # A publication can span several reads: acknowledged page by page, applied once its last body has come.
            self.after = seq
            self._partial.append((seq, sub, body))
            if body.get("continues") is True:
                continue
            publication, self._partial = self._partial, []
            for _, s, b in publication:
                b = {k: v for k, v in b.items() if k != "continues"}
                out.extend(self._receive(s, b))
        return out

    def _repair(self, sub: str) -> list[Item]:
        self._held.pop(sub, None)
        self._broken.add(sub)
        return [Item("repair", sub)]

    def _receive(self, sub: str, body: dict[str, Any]) -> list[Item]:
        if body.get("warning"):
            return [Item("warning", sub, body)]
        if isinstance(body.get("error"), str):
            self.forget(sub)
            return [Item("error", sub, body)]
        if body.get("lost") is True:
            return [] if sub in self._broken else self._repair(sub)
        n = body.get("n") if isinstance(body.get("n"), int) else None
        txids = list(body.get("txids") or [])
        if isinstance(body.get("cols"), list):
            # A whole result: what came before it no longer matters, whatever its number.
            self._broken.discard(sub)
            rows = [list(r) for r in body["rows"]]
            held = _Held(rows, [(c[0], c[1]) for c in body["cols"]], n, Digest.of(rows))
            whole = True
        elif isinstance(body.get("edits"), list):
            if sub in self._broken:
                return []
            last = self._held.get(sub)
            if last is None or (n is not None and last.n is not None and n != last.n + 1):
                return self._repair(sub)
            rows = list(last.rows)
            digest = last.digest.copy()
            for edit in body["edits"]:
                op, i = edit[0], edit[1]
                if op == "r":
                    if not 0 <= i < len(rows):
                        return self._repair(sub)
                    digest.toggle(rows.pop(i))
                elif op == "a":
                    if not 0 <= i <= len(rows):
                        return self._repair(sub)
                    rows.insert(i, list(edit[2]))
                    digest.toggle(edit[2])
                else:
                    to = edit[2]
                    if not (0 <= i < len(rows) and 0 <= to < len(rows)):
                        return self._repair(sub)
                    rows.insert(to, rows.pop(i))
            held = _Held(rows, last.cols, n, digest)
            whole = False
        else:
            return []
        if isinstance(body.get("digest"), str) and held.digest.text(held.rows) != body["digest"]:
            if whole:
                count = self._mismatches.get(sub, 0) + 1
                self._mismatches[sub] = count
                if count >= WHOLE_MISMATCHES:
                    self.forget(sub)
                    return [Item("mismatch", sub)]
            return self._repair(sub)
        self._mismatches.pop(sub, None)
        self._held[sub] = held
        return [Item("result", sub, body, rows=held.rows, cols=held.cols, txids=txids, whole=whole)]
