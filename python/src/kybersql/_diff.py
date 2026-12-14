"""The events between two results, as kybersql's diff gives them (kybersql/src/diff.ts).

Rows match by identity: the caller's key, or else the row's whole content. Identities that repeat are
told apart by their occurrence. Each index is into the list as the events before it left it, and as
few rows move as can: the longest run already in its new order stays.
"""

from __future__ import annotations

from collections.abc import Hashable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class Edit:
    kind: str  # "added", "removed" or "changed"
    index: int
    old_index: int = -1
    new_index: int = -1
    #: For a change, where the row was in the list as the events before it left it.
    from_: int = -1
    #: For a row that moved, whether its content is as it was.
    same: bool = False


def _occurrences(ids: Sequence[Hashable]) -> list[tuple[Hashable, int]]:
    seen: dict[Hashable, int] = {}
    out = []
    for i in ids:
        n = seen.get(i, 0)
        seen[i] = n + 1
        out.append((i, n))
    return out


def _rising(seq: Sequence[int]) -> list[bool]:
    """Which of these distinct numbers are in one longest rising run."""
    tails: list[int] = []
    prev = [-1] * len(seq)
    for i, v in enumerate(seq):
        lo, hi = 0, len(tails)
        while lo < hi:
            mid = (lo + hi) >> 1
            if seq[tails[mid]] < v:
                lo = mid + 1
            else:
                hi = mid
        if lo > 0:
            prev[i] = tails[lo - 1]
        if lo == len(tails):
            tails.append(i)
        else:
            tails[lo] = i
    kept = [False] * len(seq)
    i = tails[-1] if tails else -1
    while i >= 0:
        kept[i] = True
        i = prev[i]
    return kept


def diff(old_ids: Sequence[Hashable], old_sigs: Sequence[Hashable], new_ids: Sequence[Hashable], new_sigs: Sequence[Hashable]) -> list[Edit]:
    before = _occurrences(old_ids)
    after = _occurrences(new_ids)
    in_new = {ident: i for i, ident in enumerate(after)}

    edits: list[Edit] = []
    # Removals from the end, so each index is still the old one.
    for i in range(len(before) - 1, -1, -1):
        if before[i] not in in_new:
            edits.append(Edit("removed", i, old_index=i))
    # The list as it stands, each surviving row by its new position, and each new position's old one.
    cur: list[int] = []
    old_of = [-1] * len(after)
    for o, ident in enumerate(before):
        at = in_new.get(ident)
        if at is None:
            continue
        cur.append(at)
        old_of[at] = o
    placed = [False] * len(after)
    for i, stays in enumerate(_rising(cur)):
        placed[cur[i]] = stays
    moved = [False] * len(after)

    for i in range(len(after)):
        if old_of[i] < 0:
            cur.insert(i, i)
            placed[i] = True
            edits.append(Edit("added", i, new_index=i))
            continue
        if not placed[i]:
            # A row that moves, met at its new position: it comes here from wherever it is.
            placed[i] = True
            if cur[i] != i:
                j = cur.index(i, i + 1)
                del cur[j]
                cur.insert(i, i)
                edits.append(Edit("changed", i, old_index=old_of[i], new_index=i, from_=j, same=old_sigs[old_of[i]] == new_sigs[i]))
                continue
        # A row that stays, with rows before it that belong later: each goes to its place among the rows placed.
        while cur[i] != i:
            other = cur.pop(i)
            to = i
            while to < len(cur) and not (placed[cur[to]] and cur[to] > other):
                to += 1
            cur.insert(to, other)
            placed[other] = True
            moved[other] = True
            edits.append(Edit("changed", to, old_index=old_of[other], new_index=other, from_=i, same=old_sigs[old_of[other]] == new_sigs[other]))
        if not moved[i] and old_sigs[old_of[i]] != new_sigs[i]:
            edits.append(Edit("changed", i, old_index=old_of[i], new_index=i, from_=i))
    return edits
