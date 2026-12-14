#!/usr/bin/env bash
# Everything the hunt runs, on one Postgres version, from nothing: the sanitized server, the canaries that show it
# catches what it should, Kyber's own suites on it, the regression corpus, hostile inputs, the soak and the fuzzer.
# See README.md here for what each part does and does not prove.
#
#   extension/test/hunt/hunt.sh <version> <work directory> <free port> [results directory]
#
# HUNT_SOAK_SECONDS (300), HUNT_LEAK_ROUNDS (12), HUNT_FUZZ_SEEDS (20), HUNT_FUZZ_ROUNDS (10) and HUNT_HISTORY_SEEDS (as many as HUNT_FUZZ_SEEDS) set how long it runs. HUNT_NO_PRELOAD=1 runs it all on a
# server that does not preload kyber. HUNT_FUZZ_SEED (1) is the first seed of the fuzz part, to run a stretch of seeds again. HUNT_SETTINGS adds server
# settings, as name=value separated by ;, set with ALTER SYSTEM before the server's restart. HUNT_CORPUS_COMPARE=0 runs the corpus
# without holding each live result against a fresh run. Exits nonzero on any finding.
set -uo pipefail
version="${1:?a Postgres version, as 18.6}"
work="${2:?a work directory}"
port="${3:?a free port}"
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
mkdir -p "$work"
work="$(cd "$work" && pwd)"
results="${4:-$work/results-$version}"
mkdir -p "$results"
# A hunt writes constantly: under ~/Documents, macOS's file-change monitoring follows every write and the whole machine slows. Cluster data, results, tablespaces and regression output all belong outside it.
case "$work/" in "$HOME/Documents/"*) echo "the work directory is under ~/Documents: use one under /tmp" >&2; exit 2 ;; esac
case "$results/" in "$HOME/Documents/"*) echo "the results directory is under ~/Documents: use one under /tmp" >&2; exit 2 ;; esac
mkdir -p "$work/tmp"
export TMPDIR="$work/tmp"
export KYBER_HUNT_SANITIZER_LOG="/tmp/kyber-hunt-$port"
. "$here/env.sh"
export LANG=en_US.UTF-8
rm -f "$KYBER_HUNT_SANITIZER_LOG".*
bin="$("$here/build-postgres.sh" "$version" "$work")" || { echo "the server did not build: see $work/build-$version"; exit 2; }
fail=0
step() { printf '%s %s\n' "$(date +%H:%M:%S)" "$1" | tee -a "$results/summary.txt"; }
# HUNT_MAX_LOAD holds the next part back while the machine's one-minute load is above it.
hold() {
  [ -n "${HUNT_MAX_LOAD:-}" ] || return 0
  while [ "$(uptime | sed -E 's/.*load averages?: *([0-9]+).*/\1/')" -gt "$HUNT_MAX_LOAD" ]; do /bin/sleep 30; done
}
# HUNT_ONLY names the parts to run, as a regular expression, for a part to run again. HUNT_SKIP names parts to leave out.
wanted() {
  { [ -z "${HUNT_ONLY:-}" ] || [[ "$1" =~ $HUNT_ONLY ]]; } && ! { [ -n "${HUNT_SKIP:-}" ] && [[ "$1" =~ $HUNT_SKIP ]]; }
}
check() { # name, then the command: its output goes to <name>.log
  local name="$1"; shift
  wanted "$name" || return 0
  hold
  step "$name"
  if "$@" > "$results/$name.log" 2>&1; then echo "  pass" | tee -a "$results/summary.txt"; else echo "  FAIL, see $results/$name.log" | tee -a "$results/summary.txt"; fail=1; fi
}
nub_() { env -u NODE_COMPAT nub "$@"; }

check canaries "$here/canary.sh" "$bin" "$((port + 1))"
"$here/install.sh" "$bin" "$work/ext-$version" > /dev/null
(cd "$root/kybersql" && env -u NODE_COMPAT nub install > /dev/null 2>&1)
"$root/scripts/cluster.sh" stop "$port" > /dev/null 2>&1
if [ -n "${HUNT_NO_PRELOAD:-}" ]; then "$root/scripts/cluster.sh" start "$bin" "$port" > /dev/null 2>&1; else KYBER_PRELOAD=1 "$root/scripts/cluster.sh" start "$bin" "$port" > /dev/null 2>&1; fi
psql_() { "$bin/psql" -h /tmp -p "$port" -U postgres -d postgres -X -q "$@"; }
psql_ -c "alter system set fsync = off" -c "alter system set full_page_writes = off" -c "alter system set max_wal_size = '4GB'" -c "alter system set max_prepared_transactions = 10" -c "alter system set kyber.rerun_timeout = 30000"
# Probation, off by default, holds each statement's first changes on the delta path against runs at the same snapshot: the hunt's detector of a wrong built result (report.ts). In postgresql.conf, so that a part's ALTER SYSTEM RESET of it comes back here.
echo "kyber.delta_probation = 64" >> "/tmp/kyber-cluster-$port/postgresql.conf"
IFS=';' read -ra settings <<< "${HUNT_SETTINGS:-}"
for setting in ${settings[@]+"${settings[@]}"}; do
  name="$(printf '%s' "${setting%%=*}" | tr -d ' ')"
  [ -n "$name" ] || continue
  value="$(printf '%s' "${setting#*=}" | sed -E 's/^ +//; s/ +$//')"
  psql_ -c "alter system set $name = '$value'" || { echo "HUNT_SETTINGS: $setting is not a setting this server takes"; exit 2; }
done
"$bin/pg_ctl" -D "/tmp/kyber-cluster-$port" -o "-p $port -k /tmp" -l "/tmp/kyber-cluster-$port.log" -w restart > /dev/null
psql_ -c "create extension kyber"
log="/tmp/kyber-cluster-$port.log"
url="postgres://postgres@127.0.0.1:$port/postgres"

check regress make -C "$work/ext-$version" installcheck PG_CONFIG="$bin/pg_config" PGPORT="$port" PGHOST=/tmp PGUSER=postgres
if wanted driver; then
  hold
  step "driver suite, with the oracle"
  if (cd "$root/kybersql" && KYBER_TEST_PG="$url" KYBER_TEST_PG_LOG="$log" KYBER_ORACLE=3 nub_ run test) > "$results/driver.log" 2>&1; then echo "  pass" | tee -a "$results/summary.txt"; else echo "  FAIL, see $results/driver.log" | tee -a "$results/summary.txt"; fail=1; fi
fi
corpus=(--bin "$bin" --port "$port" --log "$log" --source "$work/src/postgresql-$version" --libdir "$work/build-$version/src/test/regress" --contrib)
[ "${HUNT_CORPUS_COMPARE:-1}" = 0 ] || corpus+=(--compare)
check corpus nub_ "$here/corpus.ts" "${corpus[@]}" --out "$results/corpus"
check corpus-untemp nub_ "$here/corpus.ts" "${corpus[@]}" --untemp --out "$results/corpus-untemp"
check hostile nub_ "$here/hostile.ts" --bin "$bin" --port "$port" --log "$log" --out "$results/hostile.md" --big
check delta nub_ "$here/delta.ts" --url "$url" --bin "$bin" --out "$results/delta.json"
check soak env SOAK_PG="$url" SOAK_SECONDS="${HUNT_SOAK_SECONDS:-300}" KYBERSQL="$root/kybersql/test/reference/index.ts" env -u NODE_COMPAT nub "$here/soak.ts"
check leak env KYBERSQL="$root/kybersql/test/reference/index.ts" LEAK_PG="$url" LEAK_LOG="$log" env -u NODE_COMPAT nub "$here/leak.ts" --rounds "${HUNT_LEAK_ROUNDS:-12}" --warmup 3 --sanitized --out "$results/leak.json"
check fuzz nub_ "$here/fuzz.ts" --url "$url" --seed "${HUNT_FUZZ_SEED:-1}" --seeds "${HUNT_FUZZ_SEEDS:-20}" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --ddl --log "$log" --out "$results/fuzz"
check fuzz-chaos nub_ "$here/fuzz.ts" --url "$url" --seed 1000 --seeds "${HUNT_FUZZ_SEEDS:-20}" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --chaos --log "$log" --out "$results/fuzz-chaos"
check fuzz-loss-windows nub_ "$here/fuzz.ts" --url "$url" --seed 5000 --seeds "$(( ${HUNT_FUZZ_SEEDS:-20} / 2 + 1 ))" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --ddl --chaos --loss-windows --log "$log" --out "$results/fuzz-loss-windows"
check fuzz-expiry nub_ "$here/fuzz.ts" --url "$url" --seed 6000 --seeds "$(( ${HUNT_FUZZ_SEEDS:-20} / 2 + 1 ))" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --ddl --chaos --expiry --log "$log" --out "$results/fuzz-expiry"
# Every delivered state against the history of commits, from one writer, and against what a state must hold alone, from four: in each
# mode, crash last, since it restarts the server. Each mode sets what it needs and resets it.
history() { # oracle
  local n=0 mode
  for mode in plain streaming chaos prepared held overflow crash; do
    nub_ "$here/history.ts" --url "$url" --oracle "$1" --mode "$mode" --seed 1 --seeds "${HUNT_HISTORY_SEEDS:-${HUNT_FUZZ_SEEDS:-20}}" --log "$log" --out "$results/history-$1-$mode" || { echo "history failed: $1, $mode"; n=$((n + 1)); }
    for _ in $(seq 1 120); do "$bin/pg_isready" -q -h /tmp -p "$port" -U postgres && break; sleep 1; done
  done
  echo "history $1: $n of 7 modes failed"
  [ "$n" = 0 ]
}
check history-serial history serial
check history-invariants history invariants

# Every transaction streamed as it is written, its changes reaching the plugin before its commit does.
if [ "${version%%.*}" -ge 16 ] 2> /dev/null || [ "${version:0:2}" = 19 ]; then
  psql_ -c "alter system set debug_logical_replication_streaming = immediate" -c "select pg_reload_conf()" > /dev/null
  check fuzz-streaming nub_ "$here/fuzz.ts" --url "$url" --seed 4000 --seeds "$(( ${HUNT_FUZZ_SEEDS:-20} / 2 + 1 ))" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --ddl --log "$log" --out "$results/fuzz-streaming"
  psql_ -c "alter system reset debug_logical_replication_streaming" -c "select pg_reload_conf()" > /dev/null
fi
# The delta path's own fuzzers: keyed probes across table layouts, and the shapes a probe reaches beyond one table. Each seed makes a database of its own.
delta_fuzz() { # first seed, seeds, rounds
  local n=0
  for seed in $(seq "$1" $(( $1 + $2 - 1 ))); do
    for shape in table partitioned view function call own; do
      FUZZ_PG="$url" FUZZ_SHAPE="$shape" env -u NODE_COMPAT nub "$root/kybersql/bench/delta-fuzz.ts" "$seed" "$3" || { echo "delta fuzz failed: seed $seed, $shape"; n=$((n + 1)); }
    done
    FUZZ_PG="$url" env -u NODE_COMPAT nub "$root/kybersql/bench/probe-fuzz.ts" "$seed" "$3" || { echo "probe fuzz failed: seed $seed"; n=$((n + 1)); }
  done
  echo "delta and probe fuzz: $2 seeds from $1, $n failed"
  [ "$n" = 0 ]
}
check delta-fuzz delta_fuzz 1 "${HUNT_DELTA_SEEDS:-10}" 20
# The same, streamed: before 16 by the smallest logical_decoding_work_mem, which streams every transaction past 64 kB.
if [ "${version%%.*}" -ge 16 ] 2> /dev/null || [ "${version:0:2}" = 19 ]; then
  psql_ -c "alter system set debug_logical_replication_streaming = immediate" -c "select pg_reload_conf()" > /dev/null
else
  psql_ -c "alter system set logical_decoding_work_mem = '64kB'" -c "select pg_reload_conf()" > /dev/null
  check fuzz-streaming nub_ "$here/fuzz.ts" --url "$url" --seed 4000 --seeds "$(( ${HUNT_FUZZ_SEEDS:-20} / 2 + 1 ))" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --ddl --log "$log" --out "$results/fuzz-streaming"
fi
check delta-fuzz-streaming delta_fuzz 100 "$(( ${HUNT_DELTA_SEEDS:-10} / 2 + 1 ))" 20
psql_ -c "alter system reset debug_logical_replication_streaming" -c "alter system reset logical_decoding_work_mem" -c "select pg_reload_conf()" > /dev/null 2>&1
check fuzz-crash nub_ "$here/fuzz.ts" --url "$url" --seed 2000 --seeds "$(( ${HUNT_FUZZ_SEEDS:-20} / 2 + 1 ))" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --crash --chaos --out "$results/fuzz-crash"
for _ in $(seq 1 120); do "$bin/pg_isready" -q -h /tmp -p "$port" -U postgres && break; sleep 1; done
# Every limit tight, so that bursts cross them: a query they end is told, and the rest go on.
psql_ -c "alter system set kyber.max_worker_memory = '16MB'" -c "alter system set kyber.delivery_memory = '8MB'" -c "alter system set kyber.max_result_rows = 200" -c "alter system set kyber.rerun_max_share = 50" -c "select pg_reload_conf()" > /dev/null
check fuzz-limits nub_ "$here/fuzz.ts" --url "$url" --seed 3000 --seeds "$(( ${HUNT_FUZZ_SEEDS:-20} / 2 + 1 ))" --rounds "${HUNT_FUZZ_ROUNDS:-10}" --ddl --log "$log" --out "$results/fuzz-limits"
psql_ -c "alter system reset kyber.max_worker_memory" -c "alter system reset kyber.delivery_memory" -c "alter system reset kyber.max_result_rows" -c "alter system reset kyber.rerun_max_share" -c "select pg_reload_conf()" > /dev/null
case "$version" in
  14*|15*) ;;
  *) check standby "$here/standby.sh" "$bin" "$((port + 2))" "$results/standby" "$(( ${HUNT_FUZZ_SEEDS:-20} / 5 + 1 ))" ;;
esac

step "the server's log and the sanitizers, over the whole run"
cat > "$results/scan.ts" <<SCAN
import { scanServer } from "$here/report.ts";
const s = scanServer("$log", 0);
console.log(JSON.stringify({ assertions: s.traps.length, abnormal: s.signals.filter((x) => !/signal 9/.test(x)).length, killedOnPurpose: s.signals.filter((x) => /signal 9/.test(x)).length, sanitizerReports: s.sanitizer.length, ubsanInPostgres: s.ubsanCore, probationFailures: s.probation.length, checkMismatches: s.mismatches.length, first: [...s.traps, ...s.sanitizer, ...s.probation, ...s.mismatches].slice(0, 5) }, null, 1));
process.exit(s.traps.length + s.sanitizer.length + s.probation.length + s.mismatches.length ? 1 : 0);
SCAN
nub_ "$results/scan.ts" | tee -a "$results/summary.txt" || fail=1
# The server's log goes with the results: the next run on this port starts a new one.
cp "$log" "$results/server.log" 2>/dev/null
"$root/scripts/cluster.sh" stop "$port" > /dev/null 2>&1
step "done: $([ "$fail" = 0 ] && echo no findings || echo FINDINGS)"
exit "$fail"
