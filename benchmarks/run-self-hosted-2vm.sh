#!/usr/bin/env bash
set -euo pipefail

# Dedicated two-VM isolated self-hosted benchmark suite for Kyber.
# Runs the Node 26 benchmark client on this VM and runs ONE database service
# container at a time on a separate identical DB VM over the private VPC so no
# self-hosted engine shares CPU with the benchmark client or another database.
# Every service (including self-hosted Convex) starts from a fresh identical
# data snapshot before every trial.
#
# Usage:
#   DB_IP=<db-internal-ip> DB_SSH="ssh -i <key> bench@<db-internal-ip>" \
#     ./benchmarks/run-self-hosted-2vm.sh <output-dir> [rounds=5] [isolated=100] [paced_sec=4] [rooms=1000] [renames=100]
#
# Environment overrides:
#   WORKLOADS     Space-separated subset of: leaderboard rooms wire multiwriter
#   WIRE_ROUNDS=3  WIRE_WRITES=25  MULTI_ROUNDS=3
#   MULTI_RATES   Default: "240,480,960,1920,2880,3840"

OUT_DIR="${1:?Usage: $0 <output-dir> [rounds] [isolated] [paced_sec] [rooms] [renames]}"
ROUNDS="${2:-${ROUNDS:-5}}"
ISO_COUNT="${3:-100}"
PACED_SEC="${4:-4}"
ROOMS_N="${5:-1000}"
RENAMES_N="${6:-100}"
WORKLOADS="${WORKLOADS:-leaderboard rooms wire multiwriter}"
WIRE_ROUNDS="${WIRE_ROUNDS:-3}"
WIRE_WRITES="${WIRE_WRITES:-25}"
MULTI_ROUNDS="${MULTI_ROUNDS:-3}"

DB_IP="${DB_IP:?Set DB_IP to the DB VM private VPC IP}"
DB_SSH="${DB_SSH:?Set DB_SSH to the SSH command reaching the DB VM}"
read -r -a SSH_CMD <<< "$DB_SSH"

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NET="kyber-bench-net"
PG_KYBER_IMG="kyber-bench-pg-kyber:pg18"
PG_SUPA_IMG="kyber-bench-pg-supa:pg18"
CLIENT_IMG="kyber-bench-client:node26"
CONVEX_IMG="${CONVEX_IMG:-ghcr.io/convex/convex-backend@sha256:3f80ac31cae019a7bf7cd638bf4c2b046e3f0f1038fe673c1e7679c1a43577f7}"
REALTIME_IMG="${REALTIME_IMG:-public.ecr.aws/supabase/realtime@sha256:35e99d3f1cbba5aa5585e8ac3cf70ecc54909ee4aee0626effed93c60fb41439}"

mkdir -p "$OUT_DIR/raw"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"

db_exec() {
  "${SSH_CMD[@]}" "$@" </dev/null
}

db_exec_stdin() {
  "${SSH_CMD[@]}" "$@"
}

stop_all() {
  db_exec "sudo docker rm -fv bench-pg-kyber bench-pg-supa bench-rt bench-cx >/dev/null 2>&1 || true"
}

cleanup() {
  stop_all || true
  db_exec "sudo docker volume rm bench-cx-data >/dev/null 2>&1 || true; sudo rm -f /tmp/bench-cx-seed.tar || true" || true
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

echo "=== Ensuring client image and DB network ==="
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

db_exec "sudo docker network inspect $NET >/dev/null 2>&1 || sudo docker network create $NET >/dev/null"

# Verify Kyber Postgres settings once on DB VM (--network host avoids docker-proxy overhead)
stop_all
db_exec "sudo docker run -d --name bench-pg-kyber --network host \
  -e POSTGRES_HOST_AUTH_METHOD=trust \
  $PG_KYBER_IMG \
  -c listen_addresses=${DB_IP},127.0.0.1 \
  -c shared_preload_libraries=kyber \
  -c wal_level=logical \
  -c max_replication_slots=16 \
  -c max_wal_senders=16 \
  -c fsync=on \
  -c synchronous_commit=on >/dev/null"
wait_for "kyber postgres" 40 0.5 db_exec "sudo docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1"
db_exec "sudo docker exec bench-pg-kyber psql -U postgres -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION IF NOT EXISTS kyber;' >/dev/null"
KYBER_READ_AHEAD="$(db_exec "sudo docker exec bench-pg-kyber psql -U postgres -tAc 'SHOW kyber.read_ahead;'")"
KYBER_FSYNC="$(db_exec "sudo docker exec bench-pg-kyber psql -U postgres -tAc 'SHOW fsync;'")"
KYBER_SYNC_COMMIT="$(db_exec "sudo docker exec bench-pg-kyber psql -U postgres -tAc 'SHOW synchronous_commit;'")"

VPC_RTT_JSON="$(docker run --rm "$CLIENT_IMG" node --input-type=module -e '
import net from "node:net";
import { performance } from "node:perf_hooks";
const host = process.argv[1];
const times = [];
for (let i = 0; i < 50; i++) {
  const t = await new Promise((res, rej) => {
    const s = performance.now();
    const sock = net.connect({ host, port: 5432, timeout: 5000 });
    sock.once("connect", () => { const dt = performance.now() - s; sock.destroy(); res(dt); });
    sock.once("error", rej);
    sock.once("timeout", () => { sock.destroy(); rej(new Error("timeout")); });
  });
  times.push(t);
  await new Promise((r) => setTimeout(r, 15));
}
times.sort((a, b) => a - b);
const p = (q) => times[Math.min(times.length - 1, Math.ceil(q * times.length) - 1)];
console.log(JSON.stringify({ samples: times.length, minMs: +times[0].toFixed(2), p50Ms: +p(0.5).toFixed(2), p95Ms: +p(0.95).toFixed(2) }));
' "$DB_IP")"
stop_all

PG_VER="$(db_exec "sudo docker run --rm $PG_KYBER_IMG postgres --version")"
NODE_VER="$(docker run --rm "$CLIENT_IMG" node -v)"
CONVEX_DIGEST="$(db_exec "sudo docker image inspect --format='{{index .RepoDigests 0}}' $CONVEX_IMG 2>/dev/null || echo $CONVEX_IMG")"
REALTIME_DIGEST="$(db_exec "sudo docker image inspect --format='{{index .RepoDigests 0}}' $REALTIME_IMG 2>/dev/null || echo $REALTIME_IMG")"
GIT_SHA="${KYBER_GIT_SHA:-${GIT_SHA:-$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)}}"
CLIENT_CPU="$(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2); print $2; exit}')"
CLIENT_CPUS="$(nproc)"
CLIENT_MEM="$(free -h | awk '/Mem:/{print $2}')"
DB_CPU="$(db_exec "lscpu | awk -F: '/Model name/{gsub(/^ +/,\"\",\$2); print \$2; exit}'")"
DB_CPUS="$(db_exec "nproc")"
DB_MEM="$(db_exec "free -h | awk '/Mem:/{print \$2}'")"

cat > "$OUT_DIR/env.json" <<JSON
{
  "measuredAt": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "topology": "two-vm-dedicated-db",
  "gitSha": "$GIT_SHA",
  "cpuModel": "$DB_CPU",
  "cpus": $DB_CPUS,
  "memory": "$DB_MEM",
  "clientMachine": {
    "cpuModel": "$CLIENT_CPU",
    "cpus": $CLIENT_CPUS,
    "memory": "$CLIENT_MEM",
    "kernel": "$(uname -srm)"
  },
  "dbMachine": {
    "cpuModel": "$DB_CPU",
    "cpus": $DB_CPUS,
    "memory": "$DB_MEM",
    "kernel": "$(db_exec 'uname -srm')"
  },
  "vpcTcpRtt": $VPC_RTT_JSON,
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

echo "=== Initializing Convex functions and snapshotting clean data volume on DB VM ==="
stop_all
db_exec "sudo docker volume rm bench-cx-data >/dev/null 2>&1 || true; sudo docker volume create bench-cx-data >/dev/null"
db_exec "sudo docker run -d --name bench-cx --network host -v bench-cx-data:/convex/data $CONVEX_IMG >/dev/null"
wait_for "convex init" 40 1 docker run --rm "$CLIENT_IMG" \
  node -e "fetch('http://${DB_IP}:3210/version').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
CX_ADMIN_KEY="$(db_exec "sudo docker exec bench-cx ./generate_admin_key.sh | tail -n 1 | tr -d '\r\n'")"
docker run --rm \
  -e CONVEX_SELF_HOSTED_URL="http://${DB_IP}:3210" \
  -e CONVEX_SELF_HOSTED_ADMIN_KEY="$CX_ADMIN_KEY" \
  "$CLIENT_IMG" \
  ./node_modules/.bin/convex deploy --typecheck disable --codegen disable -y
db_exec "sudo docker stop -t 15 bench-cx >/dev/null && sudo docker rm bench-cx >/dev/null"
db_exec "sudo docker run --rm -v bench-cx-data:/convex/data:ro $PG_SUPA_IMG tar -C /convex/data -cf - . > /tmp/bench-cx-seed.tar"
db_exec "sudo docker volume rm bench-cx-data >/dev/null 2>&1 || true"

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
    db_exec "sudo docker run -d --name bench-pg-kyber --network host \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      $PG_KYBER_IMG \
      -c listen_addresses=${DB_IP},127.0.0.1 \
      -c shared_preload_libraries=kyber \
      -c wal_level=logical \
      -c max_connections=200 \
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null"
    wait_for "kyber postgres" 40 0.5 db_exec "sudo docker exec bench-pg-kyber pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1"
    db_exec "sudo docker exec bench-pg-kyber psql -U postgres -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION IF NOT EXISTS kyber;' >/dev/null"
  elif [ "$mode" = "convex" ]; then
    db_exec "sudo docker volume rm bench-cx-data >/dev/null 2>&1 || true; sudo docker volume create bench-cx-data >/dev/null; sudo docker run --rm -i -v bench-cx-data:/convex/data $PG_SUPA_IMG tar -C /convex/data -xf - < /tmp/bench-cx-seed.tar; sudo docker run -d --name bench-cx --network host -v bench-cx-data:/convex/data $CONVEX_IMG >/dev/null"
    wait_for "convex backend" 40 0.5 docker run --rm "$CLIENT_IMG" \
      node -e "fetch('http://${DB_IP}:3210/version').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
  else
    db_exec "sudo docker run -d --name bench-pg-supa --network host \
      -e POSTGRES_HOST_AUTH_METHOD=trust \
      $PG_SUPA_IMG \
      -c listen_addresses=${DB_IP},127.0.0.1 \
      -c wal_level=logical \
      -c max_connections=200 \
      -c max_replication_slots=16 \
      -c max_wal_senders=16 \
      -c output_plugin_libraries=wal2json,pgoutput \
      -c fsync=on \
      -c synchronous_commit=on >/dev/null"
    wait_for "supabase postgres" 40 0.5 db_exec "sudo docker exec bench-pg-supa pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1"
    db_exec_stdin "sudo docker exec -i bench-pg-supa psql -U postgres -v ON_ERROR_STOP=1 >/dev/null" <<SQL
CREATE ROLE supabase_admin WITH SUPERUSER LOGIN PASSWORD '${DB_PASSWORD}';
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
    db_exec "sudo docker run -d --name bench-rt --network host \
      -e DB_HOST=127.0.0.1 \
      -e DB_PORT=5432 \
      -e DB_USER=supabase_admin \
      -e DB_NAME=postgres \
      -e DB_PASSWORD='${DB_PASSWORD}' \
      -e DB_SSL=false \
      -e DB_AFTER_CONNECT_QUERY='SET search_path TO _realtime' \
      -e APP_NAME=realtime \
      -e API_JWT_SECRET='${API_JWT_SECRET}' \
      -e METRICS_JWT_SECRET='${METRICS_JWT_SECRET}' \
      -e SECRET_KEY_BASE='${SECRET_KEY_BASE}' \
      -e DB_ENC_KEY='${DB_ENC_KEY}' \
      -e DB_ENC_KEY_GCM='${DB_ENC_KEY_GCM}' \
      -e DB_ENC_WRITE_GCM=true \
      -e PORT=4000 \
      -e SEED_SELF_HOST=true \
      -e SELF_HOST_TENANT_NAME=db \
      -e REGION=us-east-1 \
      -e DNS_NODES=\"''\" \
      -e ERL_AFLAGS='-proto_dist inet_tcp' \
      -e RUN_JANITOR=true \
      $REALTIME_IMG >/dev/null"
    wait_for "supabase realtime" 60 1 docker run --rm --add-host "db.bench:${DB_IP}" "$CLIENT_IMG" \
      node -e 'fetch("http://db.bench:4000/healthcheck").then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))'
    db_exec "sudo docker exec bench-pg-supa psql -U postgres -v ON_ERROR_STOP=1 -c 'UPDATE _realtime.tenants SET max_events_per_second = 10000, max_bytes_per_second = 10000000;' >/dev/null"
    docker run --rm --add-host "db.bench:${DB_IP}" \
      -e SUPABASE_ANON_KEY="$SUPABASE_ANON_KEY" \
      -e SUPABASE_REALTIME_URL="ws://db.bench:4000/socket" \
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
  docker run --rm --network host --add-host "db.bench:${DB_IP}" \
    -e BENCH_NO_SERIAL=1 \
    -e BENCH_WRITERS="${BENCH_WRITERS:-1}" \
    -e BENCH_MAX_PENDING="${BENCH_MAX_PENDING:-64}" \
    -e KYBER_BENCH_PG="postgres://postgres@${DB_IP}:5432/postgres" \
    -e CONVEX_BENCH_URL="http://${DB_IP}:3210" \
    -e SUPABASE_REALTIME_URL="ws://db.bench:4000/socket" \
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
  echo "=== Workload 1: Top-10 leaderboard ($ROUNDS rotated rounds, dedicated DB VM) ==="
  for r in $(seq 1 "$ROUNDS"); do
    idx=$(( (r - 1) % 5 ))
    rates="${RATE_ORDERS[$idx]}"
    for mode in ${MODE_ORDERS[$idx]}; do
      echo "[leaderboard r=$r mode=$mode rates=$rates] client_load=$(cut -d' ' -f1-3 /proc/loadavg)"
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
  echo "=== Workload 2: Chat join across $ROOMS_N rooms ($ROUNDS rotated rounds, dedicated DB VM) ==="
  for r in $(seq 1 "$ROUNDS"); do
    idx=$(( (r - 1) % 5 ))
    for mode in ${MODE_ORDERS[$idx]}; do
      echo "[rooms r=$r mode=$mode] client_load=$(cut -d' ' -f1-3 /proc/loadavg)"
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
  echo "=== Workload 3: Wire bandwidth (20/100/1000 demote + 1000 rename, $WIRE_ROUNDS rotated rounds, dedicated DB VM) ==="
  for spec in "20:demote" "100:demote" "1000:demote" "1000:rename"; do
    size="${spec%%:*}"
    op="${spec##*:}"
    for r in $(seq 1 "$WIRE_ROUNDS"); do
      idx=$(( (r - 1) % 5 ))
      for mode in ${MODE_ORDERS[$idx]}; do
        echo "[wire r=$r size=$size op=$op mode=$mode] client_load=$(cut -d' ' -f1-3 /proc/loadavg)"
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
  echo "=== Workload 4: Multi-writer concurrency (8 writers, $MULTI_ROUNDS rotated rounds, dedicated DB VM) ==="
  MULTI_ORDERS=(
    "kyber convex changes broadcast"
    "convex broadcast kyber changes"
    "broadcast changes convex kyber"
  )
  MULTI_RATES=(
    "${MULTI_RATES_1:-240,480,960,1920}"
    "${MULTI_RATES_2:-1920,960,480,240}"
    "${MULTI_RATES_3:-480,1920,240,960}"
  )
  for r in $(seq 1 "$MULTI_ROUNDS"); do
    idx=$(( (r - 1) % 3 ))
    rates="${MULTI_RATES[$idx]}"
    for mode in ${MULTI_ORDERS[$idx]}; do
      echo "[multiwriter r=$r mode=$mode rates=$rates] client_load=$(cut -d' ' -f1-3 /proc/loadavg)"
      start_service "$mode"
      out="$OUT_DIR/raw/multi-r${r}-${mode}.json"
      BENCH_WRITERS=8 run_client "$mode" node race.mjs "$mode" 20 "$PACED_SEC" "$rates" > "$out"
      cat "$out" >> "$OUT_DIR/multiwriter.jsonl"
      stop_all
    done
  done
fi

echo "=== Summaries ==="
if [ -s "$OUT_DIR/leaderboard.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node speed-summary.mjs < "$OUT_DIR/leaderboard.jsonl"; fi
if [ -s "$OUT_DIR/rooms.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node summary.mjs < "$OUT_DIR/rooms.jsonl"; fi
if [ -s "$OUT_DIR/wire.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node wire-summary.mjs < "$OUT_DIR/wire.jsonl"; fi
if [ -s "$OUT_DIR/multiwriter.jsonl" ]; then docker run --rm -i "$CLIENT_IMG" node speed-summary.mjs < "$OUT_DIR/multiwriter.jsonl"; fi
