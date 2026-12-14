"""The digest the worker writes with every result, which a client checks the rows it rebuilt against.

``<rows>:<xor>:<first>:<last>``: the row count, then in 16 hexadecimal digits the XOR of every row's
hash, the first row's and the last's (0 for none). A row's hash is FNV-1a 64 over its values in order,
each as its UTF-8 length in four bytes, little-endian, and its bytes; a NULL is the length 0xFFFFFFFF
alone. docs/protocol.md, "Checking each result".
"""

from __future__ import annotations

from collections.abc import Sequence

_OFFSET = 0xCBF29CE484222325
_PRIME = 0x100000001B3
_MASK = (1 << 64) - 1
_NULL = (0xFFFFFFFF).to_bytes(4, "little")

Row = Sequence["str | None"]


def row_hash(row: Row) -> int:
    h = _OFFSET
    for value in row:
        if value is None:
            data = _NULL
        else:
            raw = value.encode("utf-8")
            data = len(raw).to_bytes(4, "little") + raw
        for b in data:
            h = ((h ^ b) * _PRIME) & _MASK
    return h


class Digest:
    """The XOR of a result's row hashes, kept as rows are added and removed."""

    __slots__ = ("xor",)

    def __init__(self, xor: int = 0) -> None:
        self.xor = xor

    @classmethod
    def of(cls, rows: Sequence[Row]) -> Digest:
        d = cls()
        for row in rows:
            d.toggle(row)
        return d

    def toggle(self, row: Row) -> None:
        """Adds a row, or takes it out: XOR is its own inverse."""
        self.xor ^= row_hash(row)

    def copy(self) -> Digest:
        return Digest(self.xor)

    def text(self, rows: Sequence[Row]) -> str:
        """The digest of ``rows``, whose XOR this holds, as the worker writes it."""
        first = row_hash(rows[0]) if rows else 0
        last = row_hash(rows[-1]) if rows else 0
        return f"{len(rows)}:{self.xor:016x}:{first:016x}:{last:016x}"
