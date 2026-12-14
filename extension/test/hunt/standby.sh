#!/usr/bin/env bash
# Live queries on a standby under chaos: a primary and a standby, or a chain of two, with recovery conflicts turned up, the fuzzer on the last of them, its worker terminated and cancelled, and the standby promoted under writes.
#
#   extension/test/hunt/standby.sh <bin directory> <port base> <results directory> [seeds per run, 4]
#
# Each run is a new set of servers, on ports from the base, from Postgres 16 on. Exits nonzero on any finding.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
bin="$1"; base="$2"; results="$3"; seeds="${4:-4}"
mkdir -p "$results"; results="$(cd "$results" && pwd)"
export LANG=en_US.UTF-8
export KYBER_HUNT_SANITIZER_LOG="/tmp/kyber-hunt-sb$base"
# A finding is a report written by this run: an earlier run's on the same ports would fail it.
rm -f "$KYBER_HUNT_SANITIZER_LOG".*
. "$here/env.sh"
fail=0
start() { "$bin/pg_ctl" -D "$1" -o "-p $2 -k /tmp" -l "$1.log" -w start > /dev/null; }
stop_all() { for d in "$@"; do "$bin/pg_ctl" -D "$d" -m immediate stop > /dev/null 2>&1; rm -rf "$d" "$d.log"; done; }
conf() { for line in "${@:2}"; do echo "$line" >> "$1/postgresql.conf"; done; }
run() { # name, chain length, then fuzz's flags
  local name="$1" chain="$2"; shift 2
  if [ -n "${STANDBY_ONLY:-}" ] && ! [[ "$name" =~ $STANDBY_ONLY ]]; then return; fi
  local root; root="$(mktemp -d)"
  local p="$root/primary" a="$root/a" b="$root/b" last pa=$((base + 1)) pb=$((base + 2)) pc=$((base + 3)) lastport
  "$bin/initdb" -D "$p" -U postgres --auth=trust -E UTF8 --locale=C > /dev/null
  conf "$p" "port = $pa" "wal_level = logical" "max_wal_senders = 20" "max_replication_slots = 20" "fsync = off" "full_page_writes = on" "hot_standby_feedback = off" "max_connections = 200"
  start "$p" "$pa"
  "$bin/psql" -h /tmp -p "$pa" -U postgres -d postgres -X -qc "create extension kyber"
  "$bin/pg_basebackup" -h /tmp -p "$pa" -U postgres -D "$a" -R -X stream
  conf "$a" "port = $pb" "shared_preload_libraries = 'kyber'" "hot_standby = on" "max_standby_streaming_delay = 0" "hot_standby_feedback = off" "max_connections = 200"
  start "$a" "$pb"
  last="$a"; lastport="$pb"
  if [ "$chain" = 2 ]; then
    "$bin/pg_basebackup" -h /tmp -p "$pb" -U postgres -D "$b" -R -X stream
    conf "$b" "port = $pc" "max_standby_streaming_delay = 0"
    start "$b" "$pc"
    last="$b"; lastport="$pc"
  fi
  printf '%s %s\n' "$(date +%H:%M:%S)" "$name"
  if env -u NODE_COMPAT nub "$here/fuzz.ts" --url "postgres://postgres@127.0.0.1:$pa/postgres" --standby "postgres://postgres@127.0.0.1:$lastport/postgres" --log "$last.log" --out "$results/$name" --seed "$((RANDOM + 5000))" --seeds "$seeds" --rounds 6 --max-failures 20 "$@" > "$results/$name.log" 2>&1; then echo "  pass"; else echo "  FAIL, see $results/$name.log"; fail=1; fi
  grep -hE "seeds from|left behind" "$results/$name.log" | cut -c1-120
  for l in "$p.log" "$a.log" "$b.log"; do
    [ -f "$l" ] || continue
    cp "$l" "$results/$name-$(basename "$l")"
    if grep -E "TRAP:|terminated by signal (6|10|11)|PANIC" "$l" | head -3; then fail=1; fi
  done
  stop_all "$p" "$a" "$b"
  rm -rf "$root"
}
run chaos 1 --chaos
run ddl 1 --ddl
run promote 1 --chaos --promote
run promote-ddl 1 --ddl --promote
run chain 2 --chaos
run chain-promote 2 --promote
cat "$KYBER_HUNT_SANITIZER_LOG".* 2>/dev/null | grep -E "ERROR: AddressSanitizer|runtime error" | cut -c1-160 | sort | uniq -c | head
ls "$KYBER_HUNT_SANITIZER_LOG".* > /dev/null 2>&1 && fail=1
exit "$fail"
