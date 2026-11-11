#!/usr/bin/env bash
# The worker with every catalog cache discarded at every chance (debug_discard_caches = 1, which only a build with assertions has): a pointer kept across an invalidation is read after it is freed, and a plan or tuple descriptor kept too long is seen at once. The setting is the server's: the worker takes none from its own role, whose login settings it undoes, and runs each query under its subscriber's role's, so a role's setting would discard nothing in it. It slows every process some fifty times, so the fuzzer runs few rounds.
#
#   extension/test/hunt/discard.sh <bin directory of a build with assertions> <free port> <results directory> [seeds, 6]
#
# DISCARD_ONLY names the parts to run, as a regular expression over fuzz-ddl, fuzz-chaos and delta; DISCARD_SEED (1) is the fuzzers' first seed. Six seeds of one fuzzer take some five hours on a CI runner, so CI runs each part, and halves of the seeds, on a machine of its own.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
bin="$1"; port="$2"; results="$3"; seeds="${4:-6}"
first="${DISCARD_SEED:-1}"
want() { [ -z "${DISCARD_ONLY:-}" ] || [[ "$1" =~ $DISCARD_ONLY ]]; }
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
# That the worker discards: a live query reads the setting where it runs. Without this a run tests nothing and says so with a pass, as this script did while the setting was its role's (f4d3e54 until 9be4731).
sleep 2
sub="$(psql_ -At -F ' ' -c "select id, epoch from kyber.subscribe(7, \$\$select current_setting('debug_discard_caches') as d\$\$)" 2>&1)"
seen="$(psql_ -At -c "select body from kyber.next(7, 0, 600000, ${sub#* }) where sub > 0 limit 1" 2>&1)"
psql_ -c "select kyber.unsubscribe(${sub%% *})" > /dev/null 2>&1
case "$seen" in
  *'"1"'*) echo "the worker discards its caches: $seen" | cut -c1-200 ;;
  *) echo "the worker does not discard its caches, or ran no live query: $sub / $seen" | cut -c1-400; cp "$log" "$results/server.log"; "$root/scripts/cluster.sh" stop "$port" > /dev/null 2>&1; exit 1 ;;
esac
for flags in "--ddl" "--chaos"; do
  name="fuzz${flags/--/-}"
  want "$name" || continue
  if env -u NODE_COMPAT nub "$here/fuzz.ts" --url "$url" --seed "$first" --seeds "$seeds" --rounds 3 --queries 12 --writers 2 --sync-timeout 900000 $flags --log "$log" --out "$results/$name" --max-failures 20 > "$results/$name.log" 2>&1; then echo "$name pass"; else echo "$name FAIL, see $results/$name.log"; fail=1; fi
  grep -hE "seeds from|left behind" "$results/$name.log" | cut -c1-120
done
# The delta oracle fails a run in which no change took the path, and with every cache gone at every chance the path never holds a classification: here every change is a run, compared with a fresh one, and only a comparison that fails, or an error, is a finding.
if want delta; then
  if env -u NODE_COMPAT nub "$here/delta.ts" --url "$url" --wait 600000 --only '^(int4|text|jsonb|timestamptz|numeric|toast|generated.*)$' --out "$results/delta.json" > "$results/delta.log" 2>&1; then echo "delta pass"
  elif tail -1 "$results/delta.log" | grep -qE ' compared with a run, 0 changes on the path, 0 failed;'; then echo "delta pass: every change ran, none on the path"
  else echo "delta FAIL, see $results/delta.log"; fail=1; fi
  tail -1 "$results/delta.log" | cut -c1-200
fi
psql_ -Atc "select kyber.server()" | cut -c1-400
cp "$log" "$results/server.log"
if grep -E "TRAP:|terminated by signal (6|10|11)|PANIC" "$log" | cut -c1-200 | head -5 | grep .; then fail=1; fi
"$root/scripts/cluster.sh" stop "$port" > /dev/null 2>&1
exit "$fail"
