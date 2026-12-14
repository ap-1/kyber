#!/usr/bin/env python3
"""Checks that every function of a patched Postgres's heapam.c that writes a row's change tells the commit ring of it.

    scripts/check-core-hooks.py <Postgres source directory, with patches/postgres-18-kyber-core.patch applied>

The ring hands the worker each commit's rows as the heapam functions that wrote them staged them, so a function that
writes or takes back a row and stages nothing leaves the worker a commit that is not the one Postgres made. A function
writes a row's change if it logs an insert, a delete or a multi-insert, or calls log_heap_update, as redo replays them:
heap_abort_speculative logs a delete for an upsert's insert it takes back, and staged nothing until it was found.
"""
import re
import sys

WRITES = re.compile(r"\b(XLOG_HEAP_INSERT|XLOG_HEAP_DELETE|XLOG_HEAP2_MULTI_INSERT)\b|\blog_heap_update\(")
KNOWN = {"heap_insert", "heap_multi_insert", "heap_delete", "heap_update", "heap_abort_speculative"}

lines = open(f"{sys.argv[1]}/src/backend/access/heap/heapam.c").read().split("\n")
bodies: dict[str, str] = {}
name = None
for i, line in enumerate(lines):
    m = re.match(r"^([A-Za-z_]\w*)\(", line)
    if m:
        name = m.group(1)
    elif line == "{" and name is not None:
        end = lines.index("}", i)
        bodies[name] = "\n".join(lines[i : end + 1])
        name = None

writers = {f for f, body in bodies.items() if WRITES.search(body)}
if not KNOWN <= writers:
    sys.exit(f"check-core-hooks: heapam.c's functions were not read as expected: no write found in {sorted(KNOWN - writers)}")
silent = sorted(f for f in writers if "KyberRingRecord" not in bodies[f])
if silent:
    sys.exit(f"check-core-hooks: these heapam.c functions write a row's change and stage nothing for the commit ring: {', '.join(silent)}")
print(f"check-core-hooks: {len(writers)} heapam.c functions write a row's change, each staged for the commit ring: {', '.join(sorted(writers))}")
