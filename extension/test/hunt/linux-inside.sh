#!/usr/bin/env bash
# Runs inside linux.sh's container: the checkout is read-only at /kyber, the work directory is /work.
set -uo pipefail
here=/kyber/extension/test/hunt
root=/kyber
version="$HUNT_VERSION"; what="$HUNT_WHAT"; port=57900
export LANG=C.UTF-8
export KYBER_HUNT_SANITIZER_LOG=/tmp/kyber-hunt; . "$here/env.sh"
# Postgres's own stack check and the JIT's code need room; ASLR's high-entropy mmap breaks old sanitizer runtimes.
ulimit -s 16384 || true
results="/work/results-linux-$HUNT_KIND-$version"; mkdir -p "$results"
if [ "$HUNT_KIND" = sanitized ]; then
  bin="$("$here/build-postgres.sh" "$version" /work)" || { tail -20 "/work/build-$version/make.log"; exit 2; }
  source="/work/src/postgresql-$version"
  jit="jit = off"
  libdir="/work/build-$version/src/test/regress"
else
  bin="/usr/lib/postgresql/$version/bin"
  # The image's minor version: the suite's source is the one from the same major line.
  source="$(ls -d /work/src/postgresql-"$version".* | head -1)"
  jit="jit = on
jit_above_cost = 0
jit_inline_above_cost = 0
jit_optimize_above_cost = 0"
  libdir=/nonexistent
  # No bitcode for the extension: a server's JIT inlines Postgres's own, which is what this run is for.
  export KYBER_HUNT_MAKE="with_llvm=no"
fi
as_postgres=()
if [ "$(id -u)" = 0 ]; then as_postgres=(su postgres -s /bin/bash -c); fi
fail=0
run() { local name="$1"; shift; echo "== $name"; if "$@" > "$results/$name.log" 2>&1; then echo "pass"; else echo "FAIL"; tail -25 "$results/$name.log" | cut -c1-220; fail=1; fi; }
want() { [ "$what" = all ] || [[ " $what " == *" $1 "* ]]; }
want canary && [ "$HUNT_KIND" = sanitized ] && run canaries "$here/canary.sh" "$bin" 57950
"$here/install.sh" "$bin" "/tmp/ext" > /dev/null || exit 2
data=/tmp/hunt-data; rm -rf "$data"; mkdir -p "$data"; chmod 777 /work "$results" 2>/dev/null
[ "$(id -u)" = 0 ] && chown -R postgres "$data" "$results" /tmp/ext
pg() { if [ "$(id -u)" = 0 ]; then su postgres -s /bin/bash -c "$(printf '%q ' "$@")"; else "$@"; fi; }
pg env LANG=C.UTF-8 "$bin/initdb" -D "$data" -U postgres --auth=trust -E UTF8 --locale=C > /dev/null
cat >> "$data/postgresql.conf" <<CONF
wal_level = logical
max_replication_slots = 40
max_wal_senders = 40
max_connections = 200
${HUNT_NO_PRELOAD:+#}shared_preload_libraries = 'kyber'
fsync = off
full_page_writes = off
max_wal_size = 4GB
max_prepared_transactions = 10
$jit
CONF
printf 'host all kyber_scram 127.0.0.1/32 scram-sha-256\nhost all kyber_md5 127.0.0.1/32 md5\n' | cat - "$data/pg_hba.conf" > "$data/h" && mv "$data/h" "$data/pg_hba.conf"
[ "$(id -u)" = 0 ] && chown postgres "$data"/*
log="$results/server.log"; touch "$log"; chmod 666 "$log"
pg "$bin/pg_ctl" -D "$data" -o "-p $port -k /tmp" -l "$log" -w start > /dev/null
psql_() { "$bin/psql" -h /tmp -p "$port" -U postgres -d postgres -X -q "$@"; }
psql_ -c "create extension kyber" -c "set password_encryption='scram-sha-256'" -c "create role kyber_scram login password 'secret'" -c "set password_encryption='md5'" -c "create role kyber_md5 login password 'secret'" 2>/dev/null
psql_ -Atc "select version()"
psql_ -Atc "explain (analyze, timing off) select sum(g) from generate_series(1,10) g" | grep -E "^JIT|Functions" | head -2
url="postgres://postgres@127.0.0.1:$port/postgres"
n() { node --experimental-strip-types --no-warnings "$@"; }
if want suites; then
  run regress make -C /tmp/ext installcheck PG_CONFIG="$bin/pg_config" PGPORT="$port" PGHOST=/tmp PGUSER=postgres
  run driver bash -c "cd /kyber/kybersql && KYBER_TEST_PG='$url' KYBER_ORACLE=2 node --experimental-strip-types --no-warnings --test --test-force-exit --test-concurrency=1 'test/**/*.test.ts'"
fi
want corpus && run corpus n "$here/corpus.ts" --bin "$bin" --port "$port" --log "$log" --source "$source" --libdir "$libdir" --contrib --out "$results/corpus"
want hostile && run hostile n "$here/hostile.ts" --bin "$bin" --port "$port" --log "$log" --out "$results/hostile.md"
want fuzz && run fuzz n "$here/fuzz.ts" --url "$url" --seed 1 --seeds "${HUNT_FUZZ_SEEDS:-8}" --rounds 6 --ddl --log "$log" --out "$results/fuzz"
want chaos && run fuzz-chaos n "$here/fuzz.ts" --url "$url" --seed 1000 --seeds "${HUNT_FUZZ_SEEDS:-8}" --rounds 6 --chaos --log "$log" --out "$results/fuzz-chaos"
cp /tmp/kyber-hunt.* "$results/" 2>/dev/null
pg "$bin/pg_ctl" -D "$data" -m fast stop > /dev/null 2>&1
echo "traps: $(grep -c TRAP: "$results/server.log"), abnormal exits: $(grep -cE 'terminated by signal' "$results/server.log"), sanitizer files: $(ls "$results"/kyber-hunt.* 2>/dev/null | wc -l)"
exit "$fail"
