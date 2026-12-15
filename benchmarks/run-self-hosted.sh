#!/usr/bin/env bash
set -euo pipefail

# Reproducible, single-service isolated self-hosted benchmark suite for Kyber.
# Runs one database service at a time on a shared Docker bridge network so no
# background engine competes for CPU or WAL decoding during another system's trial.
#
# Usage:
#   ./benchmarks/run-self-hosted.sh <output-dir> [rounds=5] [isolated=100] [paced_sec=4] [rooms=1000] [renames=100]
#
# Modes tested per round (rotated order):
#   Server-maintained live queries: kyber, convex
#   Postgres table change feed:     changes (Supabase Postgres Changes + refetch/join)

OUT_DIR="${1:?Usage: $0 <output-dir> [rounds] [isolated] [paced_sec] [rooms] [renames]}"
ROUNDS="${2:-5}"
ISO_COUNT="${3:-100}"
PACED_SEC="${4:-4}"
ROOMS_N="${5:-1000}"
RENAMES_N="${6:-100}"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NET="kyber-bench-net"
PG_KYBER_IMG="kyber-bench-pg-kyber:pg18"
PG_SUPA_IMG="kyber-bench-pg-supa:pg18"
CLIENT_IMG="kyber-bench-client:node26"
CONVEX_IMG="${CONVEX_IMG:-ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7}"
REALTIME_IMG="${REALTIME_IMG:-public.ecr.aws/supabase/realtime:v2.143.4}"

mkdir -p "$OUT_DIR/raw"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"

stop_all() {
  docker rm -fv bench-pg-kyber bench-pg-supa bench-rt bench-cx >/dev/null 2>&1 || true
}
cleanup() {
  stop_all
  docker volume rm bench-cx-data bench-pg-supa-data >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "=== Building isolated benchmark images ==="
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

# 1. Postgres 18 + Kyber extension built from this checkout
docker build -q -t "$PG_KYBER_IMG" -f - "$REPO_ROOT/extension" <<'DOCKER'
FROM postgres:18
RUN apt-get update -qq && apt-get install -y --no-install-recommends make gcc libc6-dev postgresql-server-dev-18 && rm -rf /var/lib/apt/lists/*
COPY . /src
RUN make -C /src clean && make -C /src -j4 with_llvm=no && make -C /src install with_llvm=no && rm -rf /src
DOCKER

# 2. Plain Postgres 18 + wal2json (NO Kyber extension loaded)
docker build -q -t "$PG_SUPA_IMG" -f - "$REPO_ROOT" <<'DOCKER'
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

echo "=== Pulling Convex and Supabase Realtime images ==="
docker pull -q "$CONVEX_IMG" >/dev/null
docker pull -q "$REALTIME_IMG" >/dev/null

# Record exact host and image environment
PG_VER="$(docker run --rm "$PG_KYBER_IMG" postgres --version)"
NODE_VER="$(docker run --rm "$CLIENT_IMG" node -v)"
CONVEX_DIGEST="$(docker image inspect --format='{{index .RepoDigests 0}}' "$CONVEX_IMG" 2>/dev/null || echo "$CONVEX_IMG")"
REALTIME_DIGEST="$(docker image inspect --format='{{index .RepoDigests 0}}' "$REALTIME_IMG" 2>/dev/null || echo "$REALTIME_IMG")"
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

# Prepare Convex volume once and deploy functions, then stop container
echo "=== Initializing Convex functions once ==="
stop_all
docker volume rm bench-cx-data >/dev/null 2>&1 || true
docker volume create bench-cx-data >/dev/null
docker run -d --name bench-cx --network "$NET" -v bench-cx-data:/convex/data "$CONVEX_IMG" >/dev/null
for i in $(seq 1 40); do
  if docker run --rm --network "$NET" "$CLIENT_IMG" node -e 'fetch("http://bench-cx:3210/version").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'; then
    break
  fi
  sleep 1
done
CX_ADMIN_KEY="$(docker exec bench-cx ./generate_admin_key.sh | tail -n 1 | tr -d '\r\n')"
docker run --rm --network "$NET" \
  -e CONVEX_SELF_HOSTED_URL=http://bench-cx:3210 \
  -e CONVEX_SELF_HOSTED_ADMIN_KEY="$CX_ADMIN_KEY" \
  "$CLIENT_IMG" \
  ./node_modules/.bin/convex deploy --typecheck disable --codegen disable -y
stop_all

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
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null
    for i in $(seq 1 40); do
      docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
      sleep 0.5
    done
    docker exec bench-pg-kyber psql -U postgres -v ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS kyber;" >/dev/null
  elif [ "$mode" = "convex" ]; then
    docker run -d --name bench-cx --network "$NET" -v bench-cx-data:/convex/data "$CONVEX_IMG" >/dev/null
    for i in $(seq 1 40); do
      if docker run --rm --network "$NET" "$CLIENT_IMG" node -e 'fetch("http://bench-cx:3210/version").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'; then
        break
      fi
      sleep 0.5
    done
  else
    # broadcast or changes: clean plain Postgres 18 + wal2json + Supabase Realtime
    docker run -d --name bench-pg-supa --network "$NET" \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      "$PG_SUPA_IMG" \
      -c wal_level=logical \
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c output_plugin_libraries=wal2json \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null
    for i in $(seq 1 40); do
      docker exec bench-pg-supa pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break
      sleep 0.5
    done
    docker exec -i bench-pg-supa psql -U postgres -v ON_ERROR_STOP=1 >/dev/null <<SQL
CREATE ROLE supabase_admin WITH SUPERUSER LOGIN PASSWORD '$DB_PASSWORD';
CREATE ROLE anon NOLOGIN;
CREATE ROLE authenticated NOLOGIN;
CREATE ROLE service_role NOLOGIN;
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
    for i in $(seq 1 60); do
      if docker run --rm --network "$NET" "$CLIENT_IMG" node -e 'fetch("http://127.bench:4000/healthcheck").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'; then
        break
      fi
      sleep 1
    done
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
    -e KYBER_BENCH_PG="$pg_url" \
    -e CONVEX_BENCH_URL="http://bench-cx:3210" \
    -e SUPABASE_REALTIME_URL="ws://127.bench:4000/socket" \
    -e SUPABASE_ANON_KEY="$SUPABASE_ANON_KEY" \
    "$CLIENT_IMG" "$@"
}

MODE_ORDERS=(
  "kyber convex changes"
  "convex changes kyber"
  "changes kyber convex"
  "kyber changes convex"
  "convex kyber changes"
)
RATE_ORDERS=(
  "60,120,240,480,960,1920"
  "1920,960,480,240,120,60"
  "120,480,60,1920,960,240"
  "960,60,1920,240,120,480"
  "480,240,960,120,60,1920"
)

: > "$OUT_DIR/leaderboard.jsonl"
: > "$OUT_DIR/rooms.jsonl"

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

echo "=== Summaries ==="
docker run --rm -i "$CLIENT_IMG" node speed-summary.mjs < "$OUT_DIR/leaderboard.jsonl"
docker run --rm -i "$CLIENT_IMG" node summary.mjs < "$OUT_DIR/rooms.jsonl"
