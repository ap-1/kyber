"""The settings a connection's startup gives a live query, which runs in the worker under them (kybersql/src/options.ts)."""

from __future__ import annotations

from collections.abc import Mapping

#: Startup parameters that are no session's settings, or that the worker takes care of itself.
_NOT_SETTINGS = {"application_name", "client_encoding", "database", "options", "replication", "role", "session_authorization", "user"}


def _not_setting(name: str) -> bool:
    lower = name.lower()
    return lower in _NOT_SETTINGS or lower.startswith("kyber.")


def session_settings(options: str, params: Mapping[str, str] | None = None) -> dict[str, str]:
    """What libpq's ``options`` sets, as ``-c name=value`` or ``--name=value``, then any other startup parameters."""
    out: dict[str, str] = {}
    words: list[str] = []
    word: str | None = None
    i = 0
    while i < len(options):
        c = options[i]
        if c.isspace():
            if word is not None:
                words.append(word)
            word = None
        else:
            if c == "\\" and i + 1 < len(options):
                i += 1
                c = options[i]
            word = (word or "") + c
        i += 1
    if word is not None:
        words.append(word)
    i = 0
    while i < len(words):
        w = words[i]
        # A word that is no switch sets nothing in Postgres: it is for something in front of the server.
        if not w.startswith("-"):
            i += 1
            continue
        if w == "-c":
            i += 1
            w = "--" + (words[i] if i < len(words) else "")
        elif w.startswith("-c"):
            w = "--" + w[2:]
        eq = w.find("=")
        if not w.startswith("--") or eq < 0:
            raise ValueError(f'A live query cannot take the connection\'s option "{words[i]}", which is not -c name=value')
        name = w[2:eq].replace("-", "_")
        if not _not_setting(name):
            out[name] = w[eq + 1 :]
        i += 1
    for k, v in (params or {}).items():
        if not _not_setting(k):
            out[k] = v
    return out
