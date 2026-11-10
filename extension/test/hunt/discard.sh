#!/usr/bin/env bash
# The worker with every catalog cache discarded at every chance (debug_discard_caches = 1, which only a build with assertions has): a pointer kept across an invalidation is read after it is freed, and a plan or tuple descriptor kept too long is seen at once. The setting is the server's: the worker takes none from its own role, whose login settings it undoes, and runs each query under its subscriber's role's, so a role's setting would discard nothing in it. It slows every process some fifty times, so the fuzzer runs few rounds.
#
#   extension/test/hunt/discard.sh <bin directory of a build with assertions> <free port> <results directory> [seeds, 6]
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
bin="$1"; port="$2"; results="$3"; seeds="${4:-6}"
mkdir -p "$results"; results="$(cd "$results" && pwd)"
export LANG=en_US.UTF-8
"$root/scripts/cluster.sh" stop "$port" > /dev/null 2>&1
KYBER_PRELOAD=1 "$root/scripts/cluster.sh" start "$bin" "$port" > /dev/null 2>&1
psql_() { "$bin/psql" -h /tmp -p "$port" -U postgres -d postgres -X -q "$@"; }
log="/tmp/kyber-cluster-$port.log"
# A second superuser for the clients and the writes; the worker logs in as the first.
psql_ -c "create role fz_admin superuser login" -c "create extension kyber" -c "alter system set fsync = off" -c "alter system set kyber.rerun_timeout = 0" -c "alter system set kyber.rerun_max_share = 100" -c "alter system set kyber.delta_check_seconds = 1" -c "alter system set debug_discard_caches = 1" -c "select pg_reload_conf()" > /dev/null
url="postgres://fz_admin@127.0.0.1:$port/postgres"
fail=0
for flags in "--ddl" "--chaos"; do
  name="fuzz${flags/--/-}"
  if env -u NODE_COMPAT nub "$here/fuzz.ts" --url "$url" --seed 1 --seeds "$seeds" --rounds 3 --queries 12 --writers 2 --sync-timeout 900000 $flags --log "$log" --out "$results/$name" --max-failures 20 > "$results/$name.log" 2>&1; then echo "$name pass"; else echo "$name FAIL, see $results/$name.log"; fail=1; fi
  grep -hE "seeds from|left behind" "$results/$name.log" | cut -c1-120
done
if env -u NODE_COMPAT nub "$here/delta.ts" --url "$url" --wait 600000 --only '^(int4|text|jsonb|timestamptz|numeric|toast|generated.*)$' --out "$results/delta.json" > "$results/delta.log" 2>&1; then echo "delta pass"; else echo "delta FAIL, see $results/delta.log"; fail=1; fi
tail -1 "$results/delta.log" | cut -c1-200
psql_ -Atc "select kyber.server()" | cut -c1-400
cp "$log" "$results/server.log"
if grep -E "TRAP:|terminated by signal (6|10|11)|PANIC" "$log" | cut -c1-200 | head -5 | grep .; then fail=1; fi
"$root/scripts/cluster.sh" stop "$port" > /dev/null 2>&1
exit "$fail"
