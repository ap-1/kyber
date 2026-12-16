#!/usr/bin/env bash
set -euo pipefail

# Reproducible, single-service isolated self-hosted benchmark suite for Kyber.
# Runs one database service at a time on a shared Docker bridge network so no
# background engine competes for CPU or WAL decoding during another system's trial.
# Every service (including self-hosted Convex) starts from a fresh identical data
# snapshot on every trial.
#
# Usage:
#   ./benchmarks/run-self-hosted.sh <output-dir> [rounds=5] [isolated=100] [paced_sec=4] [rooms=1000] [renames=100]
#
# Environment overrides:
#   WORKLOADS  Space-separated subset of: leaderboard rooms wire multiwriter overhead notify
#              (default: "leaderboard rooms wire multiwriter overhead notify")
#   WIRE_ROUNDS=3  WIRE_WRITES=50  MULTI_ROUNDS=3  OVERHEAD_ROUNDS=3  NOTIFY_ROUNDS=3
#
# Modes tested per round (rotated order):
#   Server-maintained live queries: kyber, convex
#   Postgres row-change feeds:      changes (Supabase Postgres Changes), broadcast (Supabase Broadcast trigger)

OUT_DIR="${1:?Usage: $0 <output-dir> [rounds] [isolated] [paced_sec] [rooms] [renames]}"
ROUNDS="${2:-${ROUNDS:-5}}"
ISO_COUNT="${3:-100}"
PACED_SEC="${4:-4}"
ROOMS_N="${5:-1000}"
RENAMES_N="${6:-100}"
WORKLOADS="${WORKLOADS:-leaderboard rooms wire multiwriter overhead notify}"
WIRE_ROUNDS="${WIRE_ROUNDS:-3}"
WIRE_WRITES="${WIRE_WRITES:-50}"
MULTI_ROUNDS="${MULTI_ROUNDS:-3}"
OVERHEAD_ROUNDS="${OVERHEAD_ROUNDS:-3}"
NOTIFY_ROUNDS="${NOTIFY_ROUNDS:-3}"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NET="kyber-bench-net"
PG_KYBER_IMG="kyber-bench-pg-kyber:pg18"
PG_SUPA_IMG="kyber-bench-pg-supa:pg18"
CLIENT_IMG="kyber-bench-client:node26"
CONVEX_IMG="${CONVEX_IMG:-ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7}"
REALTIME_IMG="${REALTIME_IMG:-public.ecr.aws/supabase/realtime@sha256:35e99d3f1cbba5aa5585e8ac3cf70ecc54909ee4aee0626effed93c60fb41439}"

mkdir -p "$OUT_DIR/raw"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"
EMPTY_CTX="$(mktemp -d)"
CX_SEED_TAR="$(mktemp "${TMPDIR:-/tmp}/bench-cx-seed.XXXXXX.tar")"

stop_all() {
  docker rm -fv bench-pg-kyber bench-pg-supa bench-rt bench-cx >/dev/null 2>&1 || true
}
cleanup() {
  stop_all
  docker volume rm bench-cx-data bench-pg-supa-data >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$EMPTY_CTX" "$CX_SEED_TAR"
}
trap cleanup EXIT

wait_for() {
  local label="$1" retries="$2" delay="$3"
  shift 3
  for _ in $(seq 1 "$retries"); do
    if "$@"; then return 0; fi
    sleep "$delay"
  done
  echo "Timed out waiting for $label" >&2
  exit 1
}

echo "=== Building isolated benchmark images ==="
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

# 1. Postgres 18 + Kyber extension built from this checkout
docker build -q -t "$PG_KYBER_IMG" -f - "$REPO_ROOT/extension" <<'DOCKER'
FROM postgres:18
RUN apt-get update -qq && apt-get install -y --no-install-recommends make gcc libc6-dev postgresql-server-dev-18 && rm -rf /var/lib/apt/lists/*
COPY . /src
RUN make -C /src clean && make -C /src -j4 with_llvm=no && make -C /src install with_llvm=no && rm -rf /src
DOCKER

# 2. Plain Postgres 18 + wal2json (NO Kyber extension loaded; minimal build context)
docker build -q -t "$PG_SUPA_IMG" -f - "$EMPTY_CTX" <<'DOCKER'
FROM postgres:18
RUN apt-get update -qq && apt-get install -y --no-install-recommends postgresql-18-wal2json && rm -rf /var/lib/apt/lists/*
DOCKER

# 3. Node 26 client container with kybersql and benchmark dependencies installed
docker build -q -t "$CLIENT_IMG" -f - "$REPO_ROOT/kybersql" <<'DOCKER'
FROM node:26-slim
WORKDIR /app/kybersql
COPY package.json ./
RUN npm install --omit=dev --ignore-scripts --no-audit --no-fund
COPY src ./src
COPY bench/rooms/package.json ./bench/rooms/
WORKDIR /app/kybersql/bench/rooms
RUN npm install --ignore-scripts --no-audit --no-fund
COPY bench/rooms ./
DOCKER

NEEDS_COMPETITORS=0
for w in $WORKLOADS; do
  case "$w" in
    leaderboard|rooms|wire|multiwriter) NEEDS_COMPETITORS=1 ;;
  esac
done

if [ "$NEEDS_COMPETITORS" = "1" ]; then
  echo "=== Pulling Convex and Supabase Realtime images ==="
  docker pull -q "$CONVEX_IMG" >/dev/null
  docker pull -q "$REALTIME_IMG" >/dev/null
fi

# Verify Kyber Postgres settings once and record exact host/image environment
stop_all
docker run -d --name bench-pg-kyber --network "$NET" \
  -e POSTGRES_HOST_AUTH_METHOD=trust \
  "$PG_KYBER_IMG" \
  -c shared_preload_libraries=kyber \
  -c wal_level=logical \
  -c max_replication_slots=16 \
  -c max_wal_senders=16 \
  -c fsync=on \
  -c synchronous_commit=on >/dev/null
wait_for "kyber postgres" 40 0.5 docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1
docker exec bench-pg-kyber psql -U postgres -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS kyber;" >/dev/null
KYBER_READ_AHEAD="$(docker exec bench-pg-kyber psql -U postgres -tAc "SHOW kyber.read_ahead;")"
KYBER_FSYNC="$(docker exec bench-pg-kyber psql -U postgres -tAc "SHOW fsync;")"
KYBER_SYNC_COMMIT="$(docker exec bench-pg-kyber psql -U postgres -tAc "SHOW synchronous_commit;")"
stop_all

PG_VER="$(docker run --rm "$PG_KYBER_IMG" postgres --version)"
NODE_VER="$(docker run --rm "$CLIENT_IMG" node -v)"
CONVEX_DIGEST="$(docker image inspect --format='{{index .RepoDigests 0}}' "$CONVEX_IMG" 2>/dev/null || true)"
CONVEX_DIGEST="${CONVEX_DIGEST:-$CONVEX_IMG}"
REALTIME_DIGEST="$(docker image inspect --format='{{index .RepoDigests 0}}' "$REALTIME_IMG" 2>/dev/null || true)"
REALTIME_DIGEST="${REALTIME_DIGEST:-$REALTIME_IMG}"
GIT_SHA="${KYBER_GIT_SHA:-${GIT_SHA:-$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)}}"
CPU_MODEL="$(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')"
CPU_COUNT="$(nproc)"
MEM_TOTAL="$(free -h | awk '/Mem:/{print $2}')"

cat > "$OUT_DIR/env.json" <<JSON
{
  "measuredAt": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "gitSha": "$GIT_SHA",
  "cpuModel": "$CPU_MODEL",
  "cpus": $CPU_COUNT,
  "memory": "$MEM_TOTAL",
  "kernel": "$(uname -srm)",
  "postgres": "$PG_VER",
  "kyberSettings": {
    "readAhead": "$KYBER_READ_AHEAD",
    "fsync": "$KYBER_FSYNC",
    "synchronousCommit": "$KYBER_SYNC_COMMIT"
  },
  "node": "$NODE_VER",
  "convexImage": "$CONVEX_DIGEST",
  "realtimeImage": "$REALTIME_DIGEST",
  "rounds": $ROUNDS,
  "isolatedCount": $ISO_COUNT,
  "pacedSeconds": $PACED_SEC,
  "rooms": $ROOMS_N,
  "renames": $RENAMES_N
}
JSON
cat "$OUT_DIR/env.json"

if [ "$NEEDS_COMPETITORS" = "1" ]; then
  # Prepare Convex functions once, snapshot /convex/data into a clean tarball,
  # and restore a fresh copy before every single Convex trial so storage state
  # never accumulates across trials.
  echo "=== Initializing Convex functions and snapshotting clean data volume ==="
  stop_all
  docker volume rm bench-cx-data >/dev/null 2>&1 || true
  docker volume create bench-cx-data >/dev/null
  docker run -d --name bench-cx --network "$NET" -v bench-cx-data:/convex/data "$CONVEX_IMG" >/dev/null
  wait_for "convex init" 40 1 docker run --rm --network "$NET" "$CLIENT_IMG" \
    node -e 'fetch("http://bench-cx:3210/version").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'
  CX_ADMIN_KEY="$(docker exec bench-cx ./generate_admin_key.sh | tail -n 1 | tr -d '\r\n')"
  docker run --rm --network "$NET" \
    -e CONVEX_SELF_HOSTED_URL=http://bench-cx:3210 \
    -e CONVEX_SELF_HOSTED_ADMIN_KEY="$CX_ADMIN_KEY" \
    "$CLIENT_IMG" \
    ./node_modules/.bin/convex deploy --typecheck disable --codegen disable -y
  docker stop -t 15 bench-cx >/dev/null
  docker rm bench-cx >/dev/null
  docker run --rm -v bench-cx-data:/convex/data:ro "$PG_SUPA_IMG" tar -C /convex/data -cf - . > "$CX_SEED_TAR"
  docker volume rm bench-cx-data >/dev/null 2>&1 || true
fi

# Shared Realtime secrets (disposable local benchmark only)
API_JWT_SECRET="$(openssl rand -hex 32)"
METRICS_JWT_SECRET="$(openssl rand -hex 32)"
SECRET_KEY_BASE="$(openssl rand -hex 64)"
DB_ENC_KEY="$(openssl rand -hex 8)"
DB_ENC_KEY_GCM="$(openssl rand -hex 16)"
DB_PASSWORD="$(openssl rand -hex 16)"
SUPABASE_ANON_KEY="$(docker run --rm -e API_JWT_SECRET="$API_JWT_SECRET" "$CLIENT_IMG" node --input-type=module -e '
import { createHmac } from "node:crypto";
const enc = (x) => Buffer.from(JSON.stringify(x)).toString("base64url");
const body = enc({ alg: "HS256", typ: "JWT" }) + "." + enc({ role: "anon", exp: Math.floor(Date.now() / 1000) + 86400 });
console.log(body + "." + createHmac("sha256", process.env.API_JWT_SECRET).update(body).digest("base64url"));
')"

start_service() {
  local mode="$1"
  stop_all
  sleep 1
  if [ "$mode" = "kyber" ]; then
    docker run -d --name bench-pg-kyber --network "$NET" \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      "$PG_KYBER_IMG" \
      -c shared_preload_libraries=kyber \
      -c wal_level=logical \
      -c max_connections=200 \
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null
    wait_for "kyber postgres" 40 0.5 docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1
    docker exec bench-pg-kyber psql -U postgres -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS kyber;" >/dev/null
  elif [ "$mode" = "plain-replica" ]; then
    docker run -d --name bench-pg-kyber --network "$NET" \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      "$PG_SUPA_IMG" \
      -c wal_level=replica \
      -c max_connections=200 \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null
    wait_for "plain replica postgres" 40 0.5 docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1
  elif [ "$mode" = "plain-logical" ]; then
    docker run -d --name bench-pg-kyber --network "$NET" \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      "$PG_SUPA_IMG" \
      -c wal_level=logical \
      -c max_connections=200 \
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null
    wait_for "plain logical postgres" 40 0.5 docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1
  elif [ "$mode" = "convex" ]; then
    docker volume rm bench-cx-data >/dev/null 2>&1 || true
    docker volume create bench-cx-data >/dev/null
    docker run --rm -i -v bench-cx-data:/convex/data "$PG_SUPA_IMG" tar -C /convex/data -xf - < "$CX_SEED_TAR"
    docker run -d --name bench-cx --network "$NET" -v bench-cx-data:/convex/data "$CONVEX_IMG" >/dev/null
    wait_for "convex backend" 40 0.5 docker run --rm --network "$NET" "$CLIENT_IMG" \
      node -e 'fetch("http://bench-cx:3210/version").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'
  else
    # changes: clean plain Postgres 18 + wal2json + Supabase Realtime
    docker run -d --name bench-pg-supa --network "$NET" \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      "$PG_SUPA_IMG" \
      -c wal_level=logical \
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c output_plugin_libraries=wal2json,pgoutput \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null
    wait_for "supabase postgres" 40 0.5 docker exec bench-pg-supa pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1
    docker exec -i bench-pg-supa psql -U postgres -v ON_ERROR_STOP=1 >/dev/null <<SQL
CREATE ROLE supabase_admin WITH SUPERUSER LOGIN PASSWORD '$DB_PASSWORD';
CREATE ROLE anon NOLOGIN;
CREATE ROLE authenticated NOLOGIN;
CREATE ROLE service_role NOLOGIN;
CREATE ROLE dashboard_user NOLOGIN;
CREATE SCHEMA _realtime AUTHORIZATION supabase_admin;
CREATE SCHEMA realtime AUTHORIZATION supabase_admin;
CREATE PUBLICATION supabase_realtime;
ALTER PUBLICATION supabase_realtime OWNER TO supabase_admin;
GRANT USAGE ON SCHEMA public TO anon, authenticated, service_role;
SQL
    docker run -d --name bench-rt --network "$NET" --network-alias 127.bench \
      -e DB_HOST=bench-pg-supa \
      -e DB_PORT=5432 \
      -e DB_USER=supabase_admin \
      -e DB_NAME=postgres \
      -e DB_PASSWORD="$DB_PASSWORD" \
      -e DB_SSL=false \
      -e DB_AFTER_CONNECT_QUERY='SET search_path TO _realtime' \
      -e APP_NAME=realtime \
      -e API_JWT_SECRET="$API_JWT_SECRET" \
      -e METRICS_JWT_SECRET="$METRICS_JWT_SECRET" \
      -e SECRET_KEY_BASE="$SECRET_KEY_BASE" \
      -e DB_ENC_KEY="$DB_ENC_KEY" \
      -e DB_ENC_KEY_GCM="$DB_ENC_KEY_GCM" \
      -e DB_ENC_WRITE_GCM=true \
      -e PORT=4000 \
      -e SEED_SELF_HOST=true \
      -e SELF_HOST_TENANT_NAME=127 \
      -e REGION=us-east-1 \
      -e DNS_NODES="''" \
      -e ERL_AFLAGS='-proto_dist inet_tcp' \
      -e RUN_JANITOR=true \
      "$REALTIME_IMG" >/dev/null
    wait_for "supabase realtime" 60 1 docker run --rm --network "$NET" "$CLIENT_IMG" \
      node -e 'fetch("http://127.bench:4000/healthcheck").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'
    docker exec bench-pg-supa psql -U postgres -v ON_ERROR_STOP=1 \
      -c "UPDATE _realtime.tenants SET max_events_per_second = 10000, max_bytes_per_second = 10000000;" >/dev/null
    # Ensure Realtime WebSocket accepts connections before measurement starts
    docker run --rm --network "$NET" \
      -e SUPABASE_ANON_KEY="$SUPABASE_ANON_KEY" \
      -e SUPABASE_REALTIME_URL="ws://127.bench:4000/socket" \
      "$CLIENT_IMG" node -e '
        const ws = new WebSocket(process.env.SUPABASE_REALTIME_URL + "/websocket?vsn=1.0.0&apikey=" + process.env.SUPABASE_ANON_KEY);
        ws.onopen = () => { ws.close(); process.exit(0); };
        ws.onerror = () => process.exit(1);
        setTimeout(() => process.exit(1), 15000).unref();
      '
  fi
}

run_client() {
  local mode="$1"
  shift
  local pg_url="postgres://postgres@bench-pg-kyber:5432/postgres"
  if [ "$mode" = "broadcast" ] || [ "$mode" = "changes" ]; then
    pg_url="postgres://postgres@bench-pg-supa:5432/postgres"
  fi
  docker run --rm --network "$NET" \
    -e BENCH_NO_SERIAL=1 \
    -e BENCH_WRITERS="${BENCH_WRITERS:-1}" \
    -e KYBER_BENCH_PG="$pg_url" \
    -e CONVEX_BENCH_URL="http://bench-cx:3210" \
    -e SUPABASE_REALTIME_URL="ws://127.bench:4000/socket" \
    -e SUPABASE_ANON_KEY="$SUPABASE_ANON_KEY" \
    "$CLIENT_IMG" "$@"
}

MODE_ORDERS=(
  "kyber convex changes broadcast"
  "convex changes broadcast kyber"
  "changes broadcast kyber convex"
  "broadcast kyber convex changes"
  "kyber broadcast convex changes"
)
RATE_ORDERS=(
  "60,120,240,480,960,1920"
  "1920,960,480,240,120,60"
  "120,480,60,1920,960,240"
  "960,60,1920,240,120,480"
  "480,240,960,120,60,1920"
)

if [[ " $WORKLOADS " == *" leaderboard "* ]]; then
  : > "$OUT_DIR/leaderboard.jsonl"
  echo "=== Workload 1: Top-10 leaderboard ($ROUNDS rotated rounds) ==="
  for r in $(seq 1 "$ROUNDS"); do
    idx=$(( (r - 1) % 5 ))
    rates="${RATE_ORDERS[$idx]}"
    for mode in ${MODE_ORDERS[$idx]}; do
      echo "[leaderboard r=$r mode=$mode rates=$rates] load=$(cut -d' ' -f1-3 /proc/loadavg)"
      start_service "$mode"
      out="$OUT_DIR/raw/race-r${r}-${mode}.json"
      run_client "$mode" node race.mjs "$mode" "$ISO_COUNT" "$PACED_SEC" "$rates" > "$out"
      cat "$out" >> "$OUT_DIR/leaderboard.jsonl"
      stop_all
    done
  done
fi

if [[ " $WORKLOADS " == *" rooms "* ]]; then
  : > "$OUT_DIR/rooms.jsonl"
  echo "=== Workload 2: Chat join across $ROOMS_N rooms ($ROUNDS rotated rounds) ==="
  for r in $(seq 1 "$ROUNDS"); do
    idx=$(( (r - 1) % 5 ))
    for mode in ${MODE_ORDERS[$idx]}; do
      echo "[rooms r=$r mode=$mode] load=$(cut -d' ' -f1-3 /proc/loadavg)"
      start_service "$mode"
      out="$OUT_DIR/raw/rooms-r${r}-${mode}.json"
      run_client "$mode" node run.mjs "$mode" "$ROOMS_N" "$RENAMES_N" > "$out"
      cat "$out" >> "$OUT_DIR/rooms.jsonl"
      stop_all
    done
  done
fi

if [[ " $WORKLOADS " == *" wire "* ]]; then
  : > "$OUT_DIR/wire.jsonl"
  echo "=== Workload 3: Wire bandwidth (20/100/1000 demote + 1000 rename, $WIRE_ROUNDS rotated rounds) ==="
  for spec in "20:demote" "100:demote" "1000:demote" "1000:rename"; do
    size="${spec%%:*}"
    op="${spec##*:}"
    for r in $(seq 1 "$WIRE_ROUNDS"); do
      idx=$(( (r - 1) % 5 ))
      for mode in ${MODE_ORDERS[$idx]}; do
        echo "[wire r=$r size=$size op=$op mode=$mode] load=$(cut -d' ' -f1-3 /proc/loadavg)"
        start_service "$mode"
        out="$OUT_DIR/raw/wire-r${r}-${size}-${op}-${mode}.json"
        run_client "$mode" node leaderboard.mjs "$mode" "$size" "$WIRE_WRITES" "$op" > "$out"
        cat "$out" >> "$OUT_DIR/wire.jsonl"
        stop_all
      done
    done
  done
fi

if [[ " $WORKLOADS " == *" multiwriter "* ]]; then
  : > "$OUT_DIR/multiwriter.jsonl"
  echo "=== Workload 4: Multi-writer concurrency (8 writers, $MULTI_ROUNDS rotated rounds) ==="
  MULTI_ORDERS=(
    "kyber convex changes broadcast"
    "convex broadcast kyber changes"
    "broadcast changes convex kyber"
  )
  MULTI_RATES=("240,480,960,1920" "1920,960,480,240" "480,1920,240,960")
  for r in $(seq 1 "$MULTI_ROUNDS"); do
    idx=$(( (r - 1) % 3 ))
    rates="${MULTI_RATES[$idx]}"
    for mode in ${MULTI_ORDERS[$idx]}; do
      echo "[multiwriter r=$r mode=$mode rates=$rates] load=$(cut -d' ' -f1-3 /proc/loadavg)"
      start_service "$mode"
      out="$OUT_DIR/raw/multi-r${r}-${mode}.json"
      BENCH_WRITERS=8 run_client "$mode" node race.mjs "$mode" 20 "$PACED_SEC" "$rates" > "$out"
      cat "$out" >> "$OUT_DIR/multiwriter.jsonl"
      stop_all
    done
  done
fi

if [[ " $WORKLOADS " == *" overhead "* ]]; then
  : > "$OUT_DIR/overhead.jsonl"
  echo "=== Workload 5: Unwatched-table Postgres write overhead ($OVERHEAD_ROUNDS rotated rounds) ==="
  OVH_ORDERS=(
    "plain-replica plain-logical kyber-idle kyber-1000"
    "plain-logical kyber-idle kyber-1000 plain-replica"
    "kyber-idle kyber-1000 plain-replica plain-logical"
  )
  for r in $(seq 1 "$OVERHEAD_ROUNDS"); do
    idx=$(( (r - 1) % 3 ))
    for label in ${OVH_ORDERS[$idx]}; do
      echo "[overhead r=$r label=$label] load=$(cut -d' ' -f1-3 /proc/loadavg)"
      case "$label" in
        plain-replica) start_service plain-replica ;;
        plain-logical) start_service plain-logical ;;
        kyber-*)       start_service kyber ;;
      esac
      out="$OUT_DIR/raw/overhead-r${r}-${label}.json"
      run_client kyber node overhead.mjs "$label" 200 1000 4 > "$out"
      cat "$out" >> "$OUT_DIR/overhead.jsonl"
      stop_all
    done
  done
fi

if [[ " $WORKLOADS " == *" notify "* ]]; then
  : > "$OUT_DIR/notify.jsonl"
  echo "=== Workload 6: Postgres LISTEN/NOTIFY vs. Kyber concurrent writes ($NOTIFY_ROUNDS rotated rounds) ==="
  CW_ORDERS=(
    "plain notify kyber"
    "notify kyber plain"
    "kyber plain notify"
  )
  CW_CONC_ORDERS=(
    "1,8,32,64"
    "64,32,8,1"
    "8,64,1,32"
  )
  for r in $(seq 1 "$NOTIFY_ROUNDS"); do
    idx=$(( (r - 1) % 3 ))
    concs="${CW_CONC_ORDERS[$idx]}"
    for mode in ${CW_ORDERS[$idx]}; do
      echo "[notify concurrent r=$r mode=$mode concs=$concs] load=$(cut -d' ' -f1-3 /proc/loadavg)"
      if [ "$mode" = "kyber" ]; then start_service kyber; else start_service plain-replica; fi
      out="$OUT_DIR/raw/notify-cw-r${r}-${mode}.json"
      run_client kyber node notify-compare.mjs "$mode" "$concs" 4000 > "$out"
      cat "$out" >> "$OUT_DIR/notify.jsonl"
      stop_all
    done
  done
fi

echo "=== Summaries ==="
if [ -s "$OUT_DIR/leaderboard.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node speed-summary.mjs < "$OUT_DIR/leaderboard.jsonl"; fi
if [ -s "$OUT_DIR/rooms.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node summary.mjs < "$OUT_DIR/rooms.jsonl"; fi
if [ -s "$OUT_DIR/wire.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node wire-summary.mjs < "$OUT_DIR/wire.jsonl"; fi
if [ -s "$OUT_DIR/multiwriter.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node speed-summary.mjs < "$OUT_DIR/multiwriter.jsonl"; fi
if [ -s "$OUT_DIR/notify.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node notify-summary.mjs < "$OUT_DIR/notify.jsonl"; fi
