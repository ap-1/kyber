#!/usr/bin/env bash
# postgres.js's own test suite (its `npm test`: tests/unit, tests/index.js, tests/simulate.js), at the version kybersql/package.json pins, run on kybersql's default export, on two throwaway clusters it deletes.
#
#   kybersql/test/postgres-js/run.sh [--stock] [--out <dir>] <port>
#
# The servers take <port> and <port>+1. --stock runs postgres.js itself. tests/unit imports postgres.js's files and always runs them; so do 29 of startup.js's 31 tests (`open` from src/startup.js).
# Knobs: PG_BIN (default `pg_config --bindir`), PHASES (default "unit integration simulate"), SIM_RUNS (default 2000), FILTER (a test name substring), TIMEOUT_UNIT, TIMEOUT_INTEGRATION, TIMEOUT_SIMULATE (seconds: 300, 1500, 2400).
# Needs git, coreutils `timeout`, openssl, node, and `nub install` in kybersql/. The source is a shallow clone in ${XDG_CACHE_HOME:-$HOME/.cache}/kyber/postgres-js-<version>, with suite.patch applied: the ports from PGPORT and PGPORT2, the two tests that start a child process loading POSTGRES_JS, and a JSON line per test from tests/test.js.
# Noise with the stock client too, all three timing: at a load average near 500 on 10 cores, copy.js:172 timed out in 4 of 4 runs (draining its 1 GB COPY took 16-17 s, psql's own included; it passed at a load of 15), connection.js:874 failed 1 of 4 and connection.js:1502 2 of 4. Rerun any of them with FILTER before calling it a failure.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
stock=""
out=""
port=""
while [ $# -gt 0 ]; do
  case "$1" in
    --stock) stock=1; shift ;;
    --out) out="${2:?--out needs a directory}"; shift 2 ;;
    -*) echo "unknown option $1" >&2; exit 2 ;;
    *) port="$1"; shift ;;
  esac
done
[ -n "$port" ] || { echo "usage: $0 [--stock] [--out <dir>] <port>" >&2; exit 2; }
[[ "$port" =~ ^[0-9]+$ ]] && [ "$port" -ge 1024 ] && [ "$port" -lt 65535 ] || { echo "not a port: $port" >&2; exit 2; }
port2=$((port + 1))
for p in "$port" "$port2"; do
  [ "$p" != 5432 ] || { echo "never 5432" >&2; exit 2; }
  if lsof -nP -iTCP:"$p" -sTCP:LISTEN > /dev/null 2>&1; then echo "port $p is in use" >&2; exit 2; fi
done
timeout_bin="$(command -v timeout || command -v gtimeout || true)"
[ -n "$timeout_bin" ] || { echo "needs coreutils timeout" >&2; exit 2; }
bin="${PG_BIN:-$(pg_config --bindir)}"
[ -x "$bin/pg_ctl" ] || { echo "no pg_ctl in $bin" >&2; exit 2; }
[ -d "$here/../../node_modules/postgres" ] || { echo "run nub install in kybersql/ first" >&2; exit 2; }

version="$(node -e 'console.log(require(process.argv[1]).dependencies.postgres)' "$here/../../package.json")"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "kybersql/package.json pins postgres as $version, not an exact version" >&2; exit 2; }
src="${XDG_CACHE_HOME:-$HOME/.cache}/kyber/postgres-js-$version"
if [ ! -d "$src/.git" ]; then
  mkdir -p "$(dirname "$src")"
  git clone -q --depth 1 --branch "v$version" https://github.com/porsager/postgres "$src" 2> /dev/null \
    || { rm -rf "$src"; echo "could not clone postgres.js v$version" >&2; exit 2; }
fi
[ "$(git -C "$src" rev-parse HEAD)" = "$(git -C "$src" rev-parse "v$version^{commit}" 2> /dev/null)" ] \
  || { echo "$src is not at v$version: delete it" >&2; exit 2; }
if git -C "$src" diff --quiet; then git -C "$src" apply "$here/suite.patch"; fi
git -C "$src" diff | cmp -s - "$here/suite.patch" || { echo "$src has changes other than suite.patch: delete it" >&2; exit 2; }

if [ -n "$stock" ]; then label=stock; module=""; else label=kybersql; module="$here/kybersql.mjs"; fi
if [ -n "$out" ]; then mkdir -p "$out"; out="$(cd "$out" && pwd)"; else out="$(mktemp -d)"; fi
log="$out/$label.log"
txt="$out/$label.txt"
cl="$(mktemp -d /tmp/kyber-postgres-js.XXXXXX)"
sock="$cl/s"
work="$cl/work"
mkdir -p "$sock" "$work"

stop() {
  for d in primary secondary; do
    if [ -f "$cl/$d/postmaster.pid" ]; then "$bin/pg_ctl" -D "$cl/$d" -m immediate stop > /dev/null 2>&1 || true; fi
  done
  rm -rf "$cl"
}
trap stop EXIT
trap 'exit 130' INT TERM

{
  echo "# postgres.js $version suite on $label, $(date)"
  echo "# $("$bin/postgres" --version), node $(node --version), ports $port and $port2"
  echo "# POSTGRES_JS=${module:-(unset)}, phases ${PHASES:-unit integration simulate}, SIM_RUNS=${SIM_RUNS:-2000}${FILTER:+, FILTER=$FILTER}"
} | tee "$log"

# The primary as postgres.js's tests/setup.sh and CI make it; the second server as CI's postgres image on 5433.
"$bin/initdb" -D "$cl/primary" -U postgres --auth=trust -E UTF8 --locale=C >> "$log" 2>&1
cp "$src/tests/pg_hba.conf" "$cl/primary/pg_hba.conf"
openssl req -new -x509 -nodes -days 30 -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost" -addext "basicConstraints=critical,CA:TRUE" \
  -keyout "$cl/primary/server.key" -out "$cl/primary/server.crt" > /dev/null 2>&1
chmod 600 "$cl/primary/server.key"
cat >> "$cl/primary/postgresql.conf" <<EOF
port = $port
listen_addresses = 'localhost'
unix_socket_directories = '$sock'
ssl = on
ssl_cert_file = 'server.crt'
ssl_key_file = 'server.key'
wal_level = logical
max_prepared_transactions = 100
max_connections = 200
EOF
"$bin/initdb" -D "$cl/secondary" -U postgres --auth=trust -E UTF8 --locale=C >> "$log" 2>&1
cat >> "$cl/secondary/postgresql.conf" <<EOF
port = $port2
listen_addresses = 'localhost'
unix_socket_directories = '$sock'
EOF
"$bin/pg_ctl" -D "$cl/primary" -l "$cl/primary.log" -w start > /dev/null
"$bin/pg_ctl" -D "$cl/secondary" -l "$cl/secondary.log" -w start > /dev/null

# Nothing of this shell's PG* or the suite's own knobs reaches it.
base=(env -u NODE_COMPAT -u PGHOST -u PGPORT -u PGUSER -u PGUSERNAME -u PGDATABASE -u PGPASSWORD
  -u PGSSLMODE -u PGSSL -u PGAPPNAME -u PGTARGETSESSIONATTRS -u PGCHANNELBINDING -u PGOPTIONS -u PGSOCKET
  -u POOLER_PORT -u PREPARE -u INFER -u SEED -u SCENARIO -u RUNS -u MODULE -u GLOBALS -u WIRE -u MAXFAIL
  -u POSTGRES_JS -u PGJS_REPORT
  PATH="$bin:$PATH" PGPASSFILE="$cl/no-pgpass" TMPDIR="$work")

phase() {
  local name="$1" limit="$2" started=$SECONDS rc=0
  shift 2
  echo "" >> "$log"
  echo "## $name: $*" >> "$log"
  (cd "$src" && "${base[@]}" PGJS_REPORT="$work/$name.jsonl" "$@" "$timeout_bin" -s TERM -k 15 "$limit" node "${args[@]}") > "$work/$name.log" 2>&1 || rc=$?
  cat "$work/$name.log" >> "$log"
  echo "## $name exited $rc after $((SECONDS - started))s" >> "$log"
  node "$here/report.mjs" "$name" "$work/$name.jsonl" "$work/$name.log" "$rc" >> "$txt"
}

: > "$txt"
for p in ${PHASES:-unit integration simulate}; do
  case "$p" in
    unit)
      args=(tests/unit ${FILTER:+"$FILTER"})
      phase unit "${TIMEOUT_UNIT:-300}" PGUSER=postgres ;;
    integration)
      args=(tests/index.js ${FILTER:+"$FILTER"})
      phase integration "${TIMEOUT_INTEGRATION:-1500}" PGHOST=localhost PGPORT="$port" PGPORT2="$port2" \
        PGUSER=postgres PGSOCKET="$sock" ${module:+POSTGRES_JS="$module"} ;;
    simulate)
      args=(tests/simulate.js)
      phase simulate "${TIMEOUT_SIMULATE:-2400}" RUNS="${SIM_RUNS:-2000}" ${module:+MODULE="$module"} ;;
    *) echo "unknown phase $p" >&2; exit 2 ;;
  esac
done

{
  echo ""
  for p in ${PHASES:-unit integration simulate}; do
    echo "$p: $(grep -c "^PASS \[$p\]" "$txt" || true) passed, $(grep -c "^FAIL \[$p\]" "$txt" || true) failed"
  done
  grep '^FAIL' "$txt" || true
  echo "results: $out"
} | tee -a "$log"
! grep -q '^FAIL' "$txt"
