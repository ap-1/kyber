"""The conformance vectors in conformance/ hold for this client: the digest, the events between two lists,
the settings a connection's options give, and the recorded channel replayed through the client's own reader."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from kybersql._diff import diff
from kybersql._digest import Digest
from kybersql._reader import Reader
from kybersql._settings import session_settings

VECTORS = Path(__file__).resolve().parents[2] / "conformance"


def load(name: str):
    return json.loads((VECTORS / name).read_text())


@pytest.mark.parametrize("case", load("digest.json"), ids=lambda c: c["case"])
def test_digest(case):
    assert Digest.of(case["rows"]).text(case["rows"]) == case["digest"]


@pytest.mark.parametrize("case", load("diff.json"), ids=lambda c: c["case"])
def test_diff(case):
    events = [
        {k: v for k, v in (("kind", e.kind), ("index", e.index), ("from", e.from_), ("oldIndex", e.old_index), ("newIndex", e.new_index), ("same", e.same or -1)) if v != -1}
        for e in diff(case["old_ids"], case["old_sigs"], case["new_ids"], case["new_sigs"])
    ]
    assert events == case["events"]


@pytest.mark.parametrize("case", load("settings.json"), ids=lambda c: c["options"] or "(none)")
def test_settings(case):
    if case.get("error"):
        with pytest.raises(ValueError):
            session_settings(case["options"])
    else:
        assert session_settings(case["options"]) == case["settings"]


def test_session_replay():
    session = load("session.json")
    reader = Reader()
    by_id = {s["id"]: s["name"] for s in session["subscriptions"]}
    held: dict[str, list] = {}
    ended: dict[str, str] = {}
    for read in session["reads"]:
        for item in reader.read(read):
            assert item.kind not in ("notice", "repair"), item
            if item.kind == "position":
                continue
            name = by_id[item.sub]
            if item.kind == "error":
                ended[name] = item.body["code"]
            elif item.kind == "result":
                held[name] = item.rows
    assert reader.pending() == 0, "every publication ended"
    for name, final in session["final"].items():
        if "error" in final:
            assert ended[name] == final["error"], name
        else:
            assert held[name] == final["rows"], name


def test_a_lost_body_repairs():
    """A body dropped from the recording breaks the next edit's number, and the subscription repairs rather than delivering a wrong result."""
    session = load("session.json")
    reads = [list(r) for r in session["reads"]]
    first_edits = next((i, j) for i, r in enumerate(reads) for j, row in enumerate(r) if '"edits"' in row[2] and row[1] != "-2")
    i, j = first_edits
    victim = reads[i][j][1]
    del reads[i][j]
    reader = Reader()
    repaired = set()
    for read in reads:
        for item in reader.read(read):
            if item.kind == "repair":
                repaired.add(item.sub)
    assert victim in repaired
