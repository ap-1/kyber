#!/usr/bin/env bash
# Every tool at each size and write rate, one fresh cluster per run, one JSON line per run.
#   bench/compare/matrix.sh <postgres bin> <port> <out.jsonl> [tools...]
set -euo pipefail
BIN="${1:?postgres bin directory}"; PORT="${2:?a free port}"; OUT="${3:?output file}"; shift 3
TOOLS="${*:-none poll notify kyber electric hasura supabase zero}"
# A run that dies leaves its container: remove any before each run.
clean() { docker ps -aq --filter label=kyber-bench | xargs -r docker rm -f > /dev/null; }
cd "$(dirname "$0")"
for subs in ${SUBSCRIBERS:-100 1000}; do
  for rate in ${RATES:-20 200}; do
    for tool in $TOOLS; do
      clean
      echo "== $tool subscribers=$subs rate=$rate" >&2
      timeout 900 node run.ts --tool "$tool" --subscribers "$subs" --rate "$rate" --seconds "${SECONDS_EACH:-20}" --bin "$BIN" --port "$PORT" >> "$OUT" || echo "{\"tool\":\"$tool\",\"subscribers\":$subs,\"rate\":$rate,\"failed\":true}" >> "$OUT"
    done
  done
done
