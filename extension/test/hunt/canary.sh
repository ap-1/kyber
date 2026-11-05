#!/usr/bin/env bash
# Shows that the server catches what it is built to catch: each bug in canary/ must be reported.
#   extension/test/hunt/canary.sh <bin directory of a sanitized Postgres> <free port>
# Starts and removes a throwaway cluster of its own. Exits nonzero when a bug goes unreported.
set -uo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
bin="$1"; port="$2"
export KYBER_HUNT_SANITIZER_LOG="/tmp/kyber-hunt-canary-$port"
. "$here/env.sh"
build="$(mktemp -d)"; cp "$here"/canary/* "$build/"
make -s -C "$build" PG_CONFIG="$bin/pg_config" 2>&1 | grep -E "error" ; make -s -C "$build" install PG_CONFIG="$bin/pg_config" > /dev/null 2>&1 || exit 2
data="$(mktemp -d)/data"
LANG=en_US.UTF-8 "$bin/initdb" -D "$data" -U postgres --auth=trust -E UTF8 --locale=C > /dev/null
LANG=en_US.UTF-8 "$bin/pg_ctl" -D "$data" -o "-p $port -k /tmp" -l "$data.log" -w start > /dev/null
psql() { "$bin/psql" -h /tmp -p "$port" -U postgres -d postgres -X -q "$@"; }
fail=0
for f in use_after_pfree past_chunk freed_context assert undefined; do
  rm -f "$KYBER_HUNT_SANITIZER_LOG".*
  size=$(wc -c < "$data.log")
  psql -c "create or replace function canary_$f() returns text as '\$libdir/hunt_canary', 'canary_$f' language c" -c "select canary_$f()" > /dev/null 2>&1
  for _ in 1 2 3 4 5 6 7 8 9 10; do "$bin/pg_isready" -q -h /tmp -p "$port" && break; /bin/sleep 1; done
  report="$(cat "$KYBER_HUNT_SANITIZER_LOG".* 2>/dev/null | grep -E -m1 'ERROR: AddressSanitizer|runtime error' | cut -c1-110)"
  trap_line="$(tail -c +$((size + 1)) "$data.log" | grep -E -m1 'TRAP:' | cut -c1-110)"
  if [ -n "$report$trap_line" ]; then echo "caught  $f: $report$trap_line"; else echo "MISSED  $f"; fail=1; fi
done
"$bin/pg_ctl" -D "$data" -m immediate stop > /dev/null 2>&1
rm -rf "$(dirname "$data")" "$build" "$KYBER_HUNT_SANITIZER_LOG".*
exit $fail
