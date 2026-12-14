"""psycopg's placeholders as the server's: ``%s`` and ``%(name)s`` become ``$1``, ``$2``, as psycopg itself sends them."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

_PLACEHOLDER = re.compile(r"%(?:\(([^)]+)\))?(.)|%$", re.DOTALL)


def convert(query: str, params: Sequence[Any] | Mapping[str, Any] | None) -> tuple[str, list[Any]]:
    """The query with numbered placeholders, and its parameters in their order.

    With no parameters, the query goes as it is, ``%`` and all, as psycopg sends it.
    """
    if params is None:
        return query, []
    named = isinstance(params, Mapping)
    order: list[Any] = []
    numbers: dict[str, int] = {}
    seen_positional = False
    seen_named = False

    def place(m: re.Match[str]) -> str:
        nonlocal seen_positional, seen_named
        name, kind = m.group(1), m.group(2)
        if kind == "%" and name is None:
            return "%"
        if kind not in ("s", "b", "t"):
            raise ValueError(f"Only %s, %b, %t and %(name)s are placeholders, and the query has {m.group(0)!r}: write a literal % as %%")
        if name is None:
            seen_positional = True
            if named:
                raise TypeError("The query has %s placeholders, and its parameters are a mapping")
            order.append(len(order))
            return f"${len(order)}"
        seen_named = True
        if not named:
            raise TypeError("The query has %(name)s placeholders, and its parameters are a sequence")
        if name not in numbers:
            order.append(name)
            numbers[name] = len(order)
        return f"${numbers[name]}"

    text = _PLACEHOLDER.sub(place, query)
    if seen_positional and seen_named:
        raise TypeError("A query takes %s or %(name)s placeholders, not both")
    if named:
        missing = [k for k in order if k not in params]
        if missing:
            raise KeyError(f"No parameter named {missing[0]!r}")
        values = [params[k] for k in order]  # type: ignore[index]
    else:
        if len(order) != len(params):  # type: ignore[arg-type]
            raise TypeError(f"The query has {len(order)} placeholders and {len(params)} parameters")  # type: ignore[arg-type]
        values = list(params)  # type: ignore[arg-type]
    return text, values


def statement(query: Any, params: Sequence[Any] | Mapping[str, Any] | None) -> tuple[str, list[Any] | None]:
    """The SQL and parameters of what ``watch`` was given: SQL text, a Django QuerySet, or a SQLAlchemy statement.

    Parameters are None only where SQL text came with none, which goes as it is.
    """
    if isinstance(query, str):
        text, values = convert(query, params)
        return text, values if params is not None else None
    inner = getattr(query, "query", None)
    if inner is not None and hasattr(inner, "sql_with_params"):
        # A Django QuerySet: its compiler's SQL, with psycopg's placeholders and literal % doubled.
        if params is not None:
            raise TypeError("A QuerySet carries its own parameters")
        sql, values = inner.sql_with_params()
        return convert(sql, list(values))
    if hasattr(query, "compile"):
        # A SQLAlchemy statement, compiled for psycopg: %(name)s placeholders, literal % doubled, IN lists expanded.
        if params is not None:
            raise TypeError("A SQLAlchemy statement carries its own parameters")
        from sqlalchemy.dialects.postgresql import psycopg as dialect

        compiled = query.compile(dialect=dialect.dialect(), compile_kwargs={"render_postcompile": True})
        return convert(str(compiled), dict(compiled.params))
    raise TypeError(f"A live query is SQL text, a Django QuerySet or a SQLAlchemy statement, not {type(query).__name__}")
