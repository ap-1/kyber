#!/usr/bin/env bash
# Runs the hosted comparison suite (Kyber cloud VM, Neon Realtime, Cloud
# Firestore, Convex Cloud, and Hosted Supabase Postgres Changes) from one
# client machine over TLS, rotating system and rate order across rounds.
#
# Configure any subset of targets via environment variables:
#   KYBER_HOSTED_PG          Postgres URL (with sslmode=require or verify-full)
#   NEON_HOSTED_PG           Neon DIRECT Postgres URL (pooled=false, sslmode=require)
#   NEON_REALTIME_URL        Neon Realtime endpoint URL
#   NEON_REALTIME_SECRET     Neon Realtime branch secret
#   CONVEX_BENCH_URL         Convex Cloud production deployment URL
#   SUPABASE_HOSTED_PG       Supabase Postgres URL (session pooler port 5432 or direct IPv6)
#   SUPABASE_REALTIME_URL    Supabase Realtime WebSocket URL (wss://<ref>.supabase.co/realtime/v1)
#   SUPABASE_ANON_KEY        Supabase project anon JWT
#   FIRESTORE_BENCH_PROJECT  GCP/Firebase project ID (with GOOGLE_APPLICATION_CREDENTIALS set)
#
# Optional workload selection:
#   WORKLOADS="leaderboard rooms wire multiwriter"   (default: "leaderboard rooms")
#
# Usage:
#   ./benchmarks/run-hosted.sh [out-dir]
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$ROOT/bench-hosted-out}"
mkdir -p "$OUT"
OUT="$(cd "$OUT" && pwd)"

ROUNDS="${ROUNDS:-5}"
COUNT="${COUNT:-100}"
SECONDS_PER_RATE="${SECONDS_PER_RATE:-4}"
RATES_STR="${RATES:-60 120 240 480 960 1920}"
ROOMS="${ROOMS:-1000}"
ROOMS_WRITES="${ROOMS_WRITES:-100}"
WIRE_ROUNDS="${WIRE_ROUNDS:-3}"
WIRE_WRITES="${WIRE_WRITES:-50}"
MULTI_ROUNDS="${MULTI_ROUNDS:-3}"
MULTI_WRITERS="${MULTI_WRITERS:-8}"
MULTI_RATES_STR="${MULTI_RATES:-240 480 960 1920}"
WORKLOADS="${WORKLOADS:-leaderboard rooms}"

read -r -a ALL_RATES <<< "$RATES_STR"
read -r -a ALL_MULTI_RATES <<< "$MULTI_RATES_STR"

if [ -n "${SYSTEMS:-}" ]; then
  read -r -a ACTIVE_SYSTEMS <<< "$SYSTEMS"
else
  ACTIVE_SYSTEMS=()
  [ -n "${KYBER_HOSTED_PG:-}" ] && ACTIVE_SYSTEMS+=(kyber)
  [ -n "${NEON_HOSTED_PG:-}" ] && [ -n "${NEON_REALTIME_URL:-}" ] && [ -n "${NEON_REALTIME_SECRET:-}" ] && ACTIVE_SYSTEMS+=(neon)
  [ -n "${FIRESTORE_BENCH_PROJECT:-}" ] && ACTIVE_SYSTEMS+=(firestore)
  [ -n "${CONVEX_BENCH_URL:-}" ] && ACTIVE_SYSTEMS+=(convex)
  [ -n "${SUPABASE_HOSTED_PG:-}" ] && [ -n "${SUPABASE_REALTIME_URL:-}" ] && [ -n "${SUPABASE_ANON_KEY:-}" ] && ACTIVE_SYSTEMS+=(changes)
fi

if [ "${#ACTIVE_SYSTEMS[@]}" -eq 0 ]; then
  echo "No targets configured. Set env vars for at least one backend." >&2
  exit 1
fi

if [[ " ${ACTIVE_SYSTEMS[*]} " == *" neon "* ]] && [ "${ALLOW_NEON_POOLER:-0}" != "1" ]; then
  if [[ "$NEON_HOSTED_PG" == *"-pooler."* ]]; then
    echo "Refusing pooled NEON_HOSTED_PG (-pooler). Use the direct Neon connection URL (pooled=false) or set ALLOW_NEON_POOLER=1." >&2
    exit 1
  fi
fi

if [[ " ${ACTIVE_SYSTEMS[*]} " == *" changes "* ]]; then
  echo "==> Ensuring Supabase Realtime wal2json slot is active"
  node - "$ROOT" <<'NODE'
const [root] = process.argv.slice(2);
const { default: postgres } = await import(root + "/kybersql/src/index.ts");
const { feed } = await import(root + "/kybersql/bench/rooms/postgres.mjs");
const sql = postgres(process.env.SUPABASE_HOSTED_PG, { max: 1, onnotice: () => {} });
await sql.unsafe("create table if not exists public.bench_rt_anchor(id int primary key)");
await sql.unsafe("alter table public.bench_rt_anchor disable row level security");
await sql.unsafe("grant select on public.bench_rt_anchor to anon");
try { await sql.unsafe("alter publication supabase_realtime add table public.bench_rt_anchor"); } catch {}
const wake = await feed("changes", "bench_rt_anchor_wake", "bench_rt_anchor", () => {}, () => {});
let active = false;
try {
  for (let i = 0; i < 45; i++) {
    const slots = await sql`select slot_name from pg_replication_slots where plugin = 'wal2json' and active`;
    if (slots.length) {
      console.log("    wal2json slot active:", slots[0].slot_name);
      active = true;
      break;
    }
    await new Promise((r) => setTimeout(r, 2000));
  }
} finally {
  wake.close();
  await sql.end();
}
if (!active) throw new Error("Timed out waiting for active Supabase wal2json slot");
NODE
  cleanup_anchor() {
    node - "$ROOT" <<'NODE' || true
const [root] = process.argv.slice(2);
const { default: postgres } = await import(root + "/kybersql/src/index.ts");
const sql = postgres(process.env.SUPABASE_HOSTED_PG, { max: 1, onnotice: () => {} });
await sql.unsafe("drop table if exists public.bench_rt_anchor");
await sql.end();
NODE
  }
  trap cleanup_anchor EXIT
fi

echo "==> Measuring TCP RTT and verifying server settings"
node - "$OUT/env-hosted.json" "$ROOT" "${ACTIVE_SYSTEMS[*]}" <<'NODE'
import { execSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import { performance } from "node:perf_hooks";

const [outPath, root, sysList] = process.argv.slice(2);
const systems = sysList.split(" ").filter(Boolean);
const { default: postgres } = await import(root + "/kybersql/src/index.ts");

function probeTcp(host, port, samples = 50) {
  return new Promise((resolve) => {
    const times = [];
    let i = 0;
    const next = () => {
      if (i++ >= samples) {
        times.sort((a, b) => a - b);
        const p = (q) => times[Math.min(times.length - 1, Math.ceil(q * times.length) - 1)];
        return resolve({
          port, samples: times.length,
          minMs: Number(times[0]?.toFixed(2) ?? 0),
          p50Ms: Number((p(0.5) ?? 0).toFixed(2)),
          p95Ms: Number((p(0.95) ?? 0).toFixed(2)),
        });
      }
      const start = performance.now();
      const sock = net.connect({ host, port, timeout: 5000 });
      sock.once("connect", () => {
        times.push(performance.now() - start);
        sock.destroy();
        setTimeout(next, 15);
      });
      sock.once("error", () => { sock.destroy(); setTimeout(next, 15); });
      sock.once("timeout", () => { sock.destroy(); setTimeout(next, 15); });
    };
    next();
  });
}

const rtts = {};
const serverInfo = {};
if (systems.includes("kyber") && process.env.KYBER_HOSTED_PG) {
  const u = new URL(process.env.KYBER_HOSTED_PG);
  rtts.kyberPostgres = await probeTcp(u.hostname, Number(u.port || 5432));
  const sql = postgres(process.env.KYBER_HOSTED_PG, { max: 1, onnotice: () => {} });
  const [row] = await sql.unsafe(
    "select version(), current_setting('ssl') as ssl, current_setting('kyber.read_ahead') as read_ahead, current_setting('fsync') as fsync, current_setting('synchronous_commit') as sync_commit",
  );
  await sql.end();
  serverInfo.kyber = row;
}
if (systems.includes("neon") && process.env.NEON_HOSTED_PG && process.env.NEON_REALTIME_URL) {
  const uPg = new URL(process.env.NEON_HOSTED_PG);
  const uRt = new URL(process.env.NEON_REALTIME_URL);
  rtts.neonPostgres = await probeTcp(uPg.hostname, Number(uPg.port || 5432));
  rtts.neonRealtime = await probeTcp(uRt.hostname, Number(uRt.port || 443));
  const sql = postgres(process.env.NEON_HOSTED_PG, { max: 1, onnotice: () => {} });
  const [row] = await sql.unsafe("select version(), current_setting('ssl') as ssl");
  await sql.end();
  serverInfo.neon = { ...row, pooled: uPg.hostname.includes("-pooler.") };
}
if (systems.includes("convex") && process.env.CONVEX_BENCH_URL) {
  const u = new URL(process.env.CONVEX_BENCH_URL);
  rtts.convexCloud = await probeTcp(u.hostname, Number(u.port || 443));
}
if (systems.includes("changes") && process.env.SUPABASE_HOSTED_PG && process.env.SUPABASE_REALTIME_URL) {
  const uPg = new URL(process.env.SUPABASE_HOSTED_PG);
  const uRt = new URL(process.env.SUPABASE_REALTIME_URL);
  rtts.supabasePostgres = await probeTcp(uPg.hostname, Number(uPg.port || 5432));
  rtts.supabaseRealtime = await probeTcp(uRt.hostname, Number(uRt.port || 443));
  const sql = postgres(process.env.SUPABASE_HOSTED_PG, { max: 1, onnotice: () => {} });
  const [row] = await sql.unsafe("select version()");
  await sql.end();
  serverInfo.changes = row;
}
if (systems.includes("firestore")) {
  rtts.firestore = await probeTcp("firestore.googleapis.com", 443);
}

let gitSha = process.env.KYBER_GIT_SHA || "";
if (!gitSha) {
  try {
    gitSha = execSync("git rev-parse HEAD", { cwd: root, encoding: "utf8" }).trim();
  } catch {
    gitSha = "unknown";
  }
}

const env = {
  measuredAt: new Date().toISOString(),
  gitSha,
  node: process.version,
  platform: os.platform(),
  release: os.release(),
  arch: os.arch(),
  cpuModel: os.cpus()[0]?.model,
  vcpus: os.cpus().length,
  memGiB: Number((os.totalmem() / (1024 ** 3)).toFixed(2)),
  systems,
  serverInfo,
  tcpRtt: rtts,
};
writeFileSync(outPath, JSON.stringify(env, null, 2) + "\n");
console.log(JSON.stringify(env, null, 2));
NODE

rotate() {
  local shift="$1"; shift
  local arr=("$@")
  local n="${#arr[@]}"
  local out=()
  for ((i = 0; i < n; i++)); do
    out+=("${arr[$(((i + shift) % n))]}")
  done
  printf '%s\n' "${out[@]}"
}

run_one() {
  local workload="$1" sys="$2" arg1="$3" arg2="$4" outfile="$5"
  local tmp="$OUT/.last.json"
  rm -f "$tmp"
  local pg_env=()
  case "$sys" in
    kyber)     pg_env=(KYBER_BENCH_PG="$KYBER_HOSTED_PG") ;;
    neon)      pg_env=(KYBER_BENCH_PG="$NEON_HOSTED_PG") ;;
    changes)   pg_env=(KYBER_BENCH_PG="$SUPABASE_HOSTED_PG") ;;
    convex|firestore) pg_env=() ;;
    *) echo "Unknown system: $sys" >&2; exit 1 ;;
  esac
  case "$workload" in
    leaderboard)
      env "${pg_env[@]}" BENCH_NO_SERIAL=1 BENCH_WRITERS=1 \
        node "$ROOT/kybersql/bench/rooms/race.mjs" "$sys" "$COUNT" "$SECONDS_PER_RATE" "$arg1" > "$tmp"
      ;;
    multiwriter)
      env "${pg_env[@]}" BENCH_NO_SERIAL=1 BENCH_WRITERS="$MULTI_WRITERS" \
        node "$ROOT/kybersql/bench/rooms/race.mjs" "$sys" 20 "$SECONDS_PER_RATE" "$arg1" > "$tmp"
      ;;
    rooms)
      env "${pg_env[@]}" \
        node "$ROOT/kybersql/bench/rooms/run.mjs" "$sys" "$ROOMS" "$ROOMS_WRITES" > "$tmp"
      ;;
    wire)
      env "${pg_env[@]}" \
        node "$ROOT/kybersql/bench/rooms/leaderboard.mjs" "$sys" "$arg1" "$WIRE_WRITES" "$arg2" > "$tmp"
      ;;
    *)
      echo "Unknown workload: $workload" >&2
      exit 1
      ;;
  esac
  cat "$tmp" >> "$outfile"
  rm -f "$tmp"
}

if [[ " $WORKLOADS " == *" leaderboard "* ]]; then
  LB_OUT="$OUT/leaderboard-hosted.jsonl"
  : > "$LB_OUT"
  for ((r = 0; r < ROUNDS; r++)); do
    mapfile -t ORDER < <(rotate "$r" "${ACTIVE_SYSTEMS[@]}")
    mapfile -t RORDER < <(rotate "$r" "${ALL_RATES[@]}")
    RATES_CSV="$(IFS=,; echo "${RORDER[*]}")"
    echo "==> Leaderboard round $((r + 1))/$ROUNDS: order=(${ORDER[*]}) rates=($RATES_CSV)"
    for sys in "${ORDER[@]}"; do
      echo "    -> $sys"
      run_one leaderboard "$sys" "$RATES_CSV" "" "$LB_OUT"
    done
  done
fi

if [[ " $WORKLOADS " == *" rooms "* ]]; then
  RM_OUT="$OUT/rooms-hosted.jsonl"
  : > "$RM_OUT"
  for ((r = 0; r < ROUNDS; r++)); do
    mapfile -t ORDER < <(rotate "$r" "${ACTIVE_SYSTEMS[@]}")
    echo "==> Rooms round $((r + 1))/$ROUNDS: order=(${ORDER[*]})"
    for sys in "${ORDER[@]}"; do
      echo "    -> $sys"
      run_one rooms "$sys" "" "" "$RM_OUT"
    done
  done
fi

if [[ " $WORKLOADS " == *" wire "* ]]; then
  WIRE_OUT="$OUT/wire-hosted.jsonl"
  : > "$WIRE_OUT"
  for spec in "20:demote" "100:demote" "1000:demote" "1000:rename"; do
    size="${spec%%:*}"
    op="${spec##*:}"
    for ((r = 0; r < WIRE_ROUNDS; r++)); do
      mapfile -t ORDER < <(rotate "$r" "${ACTIVE_SYSTEMS[@]}")
      echo "==> Wire size=$size op=$op round $((r + 1))/$WIRE_ROUNDS: order=(${ORDER[*]})"
      for sys in "${ORDER[@]}"; do
        echo "    -> $sys"
        run_one wire "$sys" "$size" "$op" "$WIRE_OUT"
      done
    done
  done
fi

if [[ " $WORKLOADS " == *" multiwriter "* ]]; then
  MW_OUT="$OUT/multiwriter-hosted.jsonl"
  : > "$MW_OUT"
  for ((r = 0; r < MULTI_ROUNDS; r++)); do
    mapfile -t ORDER < <(rotate "$r" "${ACTIVE_SYSTEMS[@]}")
    mapfile -t RORDER < <(rotate "$r" "${ALL_MULTI_RATES[@]}")
    RATES_CSV="$(IFS=,; echo "${RORDER[*]}")"
    echo "==> Multi-writer ($MULTI_WRITERS writers) round $((r + 1))/$MULTI_ROUNDS: order=(${ORDER[*]}) rates=($RATES_CSV)"
    for sys in "${ORDER[@]}"; do
      echo "    -> $sys"
      run_one multiwriter "$sys" "$RATES_CSV" "" "$MW_OUT"
    done
  done
fi

echo "==> Done. Summaries:"
if [ -s "$OUT/leaderboard-hosted.jsonl" ]; then node "$ROOT/kybersql/bench/rooms/speed-summary.mjs" < "$OUT/leaderboard-hosted.jsonl"; fi
if [ -s "$OUT/rooms-hosted.jsonl" ]; then node "$ROOT/kybersql/bench/rooms/summary.mjs" < "$OUT/rooms-hosted.jsonl"; fi
if [ -s "$OUT/wire-hosted.jsonl" ]; then node "$ROOT/kybersql/bench/rooms/wire-summary.mjs" < "$OUT/wire-hosted.jsonl"; fi
if [ -s "$OUT/multiwriter-hosted.jsonl" ]; then node "$ROOT/kybersql/bench/rooms/speed-summary.mjs" < "$OUT/multiwriter-hosted.jsonl"; fi
