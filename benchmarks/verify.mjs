#!/usr/bin/env node
// Zero-dependency offline verifier for benchmarks/README.md.
// Recomputes every table cell directly from benchmarks/data/*.jsonl.gz and
// env*.json, checks raw sample invariants (monotonic timestamps, full sample
// counts, round rotation, and zero spurious updates), and exits nonzero on any
// discrepancy.
//
// Usage:
//   node benchmarks/verify.mjs
import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import { freshFrames } from "../kybersql/bench/rooms/refresh.mjs";
import { percentiles } from "../kybersql/bench/rooms/workload.mjs";

const BENCH_DIR = dirname(fileURLToPath(import.meta.url));
const DATA_DIR = join(BENCH_DIR, "data");
const README_PATH = join(BENCH_DIR, "README.md");

function readJsonlGz(filename) {
  const full = join(DATA_DIR, filename);
  assert.ok(existsSync(full), `Missing archive: ${filename}`);
  const text = gunzipSync(readFileSync(full)).toString("utf8");
  return text.split("\n").filter((l) => l.trim()).map((l) => JSON.parse(l));
}

function readJson(filename) {
  const full = join(DATA_DIR, filename);
  assert.ok(existsSync(full), `Missing metadata: ${filename}`);
  return JSON.parse(readFileSync(full, "utf8"));
}

function checkRotation(rows, expectedSystems, label) {
  const n = expectedSystems.length;
  assert.equal(rows.length % n, 0, `${label}: line count ${rows.length} not divisible by ${n}`);
  const rounds = rows.length / n;
  const want = [...expectedSystems].sort().join(",");
  for (let r = 0; r < rounds; r++) {
    const slice = rows.slice(r * n, (r + 1) * n).map((x) => x.mode ?? x.label);
    assert.equal([...slice].sort().join(","), want, `${label} round ${r + 1}: missing/duplicate system (${slice.join(",")})`);
  }
  return rounds;
}

function summarizeLeaderboard(rows, expectedSystems, label, { expectedIso = 100, checkRot = true } = {}) {
  const rounds = checkRot ? checkRotation(rows, expectedSystems, label) : rows.length;
  const groups = new Map();
  for (const row of rows) {
    const w = row.writers ?? 1;
    if (row.mode !== "changes" && w === 1) {
      assert.equal(row.repeated, 0, `${label} ${row.mode}: expected 0 repeated snapshots, got ${row.repeated}`);
    }
    for (const t of row.trials) {
      if (t.kind === "serial") continue;
      const key = `${t.kind}:${w}:${t.rate ?? "iso"}:${row.mode}`;
      if (!groups.has(key)) {
        groups.set(key, {
          mode: row.mode, w, kind: t.kind, rate: t.rate, offered: 0, writes: 0, duration: 0,
          seconds: 0, frames: 0, send: [], write: [], reply: [], gaps: [], runs: [],
        });
      }
      const g = groups.get(key);
      assert.ok(t.samples.length > 0 && t.samples.length <= t.offered, `${label}: invalid sample count`);
      assert.ok(t.samples.at(-1).seen !== null, `${label}: final write not delivered`);
      const seen = t.samples.filter((s) => s.seen !== null);
      for (const s of seen) {
        assert.ok(s.seen >= s.sent && s.ack >= s.sent, `${label}: non-monotonic timestamp`);
      }
      if (t.kind === "isolated") {
        assert.equal(seen.length, expectedIso, `${label} ${row.mode}: expected ${expectedIso} isolated writes`);
        g.runs.push(percentiles(seen.map((s) => s.seen - s.sent)).p50.toFixed(2));
      } else {
        const sec = t.offered / t.rate;
        const frames = freshFrames(t.samples, t.start, sec);
        g.frames += frames;
        g.seconds += sec;
        g.runs.push((frames / sec).toFixed(1));
        const byArrival = [...seen].sort((a, b) => a.seen - b.seen);
        for (let i = 1; i < byArrival.length; i++) g.gaps.push(byArrival[i].seen - byArrival[i - 1].seen);
      }
      g.offered += t.offered;
      g.writes += t.samples.length;
      g.duration += t.duration;
      g.send.push(...seen.map((s) => s.seen - s.sent));
      g.write.push(...t.samples.map((s) => s.ack - s.sent));
      g.reply.push(...seen.map((s) => s.seen - s.ack));
    }
  }
  return { rounds, groups };
}

function summarizeRooms(rows, expectedSystems, label) {
  const rounds = checkRotation(rows, expectedSystems, label);
  const byMode = new Map();
  for (const r of rows) {
    assert.equal(r.rooms, 1000, `${label}: expected 1000 rooms`);
    assert.equal(r.samples.length, r.writes, `${label}: sample count mismatch`);
    assert.equal(r.extraSnapshots, 0, `${label} ${r.mode}: expected 0 extra snapshots, got ${r.extraSnapshots}`);
    if (!byMode.has(r.mode)) byMode.set(r.mode, { send: [], write: [], ack: [], runs: [] });
    const g = byMode.get(r.mode);
    const runSend = [];
    for (const s of r.samples) {
      assert.equal(new Set(s.arrivals.map((a) => a.room)).size, 3, `${label}: expected 3 distinct rooms`);
      g.send.push(s.fromSend);
      g.write.push(s.ack - s.sent);
      g.ack.push(s.fromAck);
      runSend.push(s.fromSend);
    }
    g.runs.push(percentiles(runSend).p50.toFixed(2));
  }
  return { rounds, byMode };
}

function summarizeWire(rows, expectedSystems, label) {
  const bySpec = new Map();
  for (const r of rows) {
    const spec = `${r.operation ?? "demote"}:${r.size}`;
    if (!bySpec.has(spec)) bySpec.set(spec, []);
    bySpec.get(spec).push(r);
  }
  const byKey = new Map();
  for (const [spec, list] of bySpec) {
    checkRotation(list, expectedSystems, `${label} (${spec})`);
    for (const r of list) {
      assert.ok(r.writes > 0 && r.samples.length === r.writes && r.received > 0);
      assert.equal(r.repeats ?? 0, 0, `${label} ${r.mode}: unexpected repeats`);
      const k = `${spec}:${r.mode}`;
      if (!byKey.has(k)) byKey.set(k, { writes: 0, received: 0, send: [] });
      const g = byKey.get(k);
      g.writes += r.writes;
      g.received += r.received;
      for (const s of r.samples) g.send.push(s.fromSend);
    }
  }
  return byKey;
}

function summarizeOverhead(rows, label) {
  const labels = ["plain-replica", "plain-logical", "kyber-idle", "kyber-1000"];
  const rounds = checkRotation(rows, labels, label);
  const byLabel = new Map();
  for (const r of rows) {
    if (r.label === "kyber-1000") {
      assert.equal(r.activeQueries, 1000);
      assert.equal(r.spuriousNotifications, 0, `${label}: expected 0 spurious notifications`);
    }
    if (!byLabel.has(r.label)) byLabel.set(r.label, { isoP50: [], isoP95: [], susRate: [], susP50: [] });
    const g = byLabel.get(r.label);
    g.isoP50.push(r.isolated.p50);
    g.isoP95.push(r.isolated.p95);
    g.susRate.push(r.sustained.writesPerSec);
    g.susP50.push(r.sustained.p50);
  }
  return { rounds, byLabel };
}

function summarizeNotify(rows, label) {
  const modes = ["plain", "notify", "kyber"];
  const rounds = checkRotation(rows, modes, label);
  const byKey = new Map();
  for (const r of rows) {
    assert.equal(r.workload, "concurrent", `${label}: unexpected workload ${r.workload}`);
    assert.equal(r.fsync, "on", `${label}: expected fsync=on`);
    assert.equal(r.synchronous_commit, "on", `${label}: expected synchronous_commit=on`);
    if (r.mode === "kyber") {
      assert.equal(r.wal_level, "logical", `${label}: expected wal_level=logical for kyber`);
      assert.equal(r.hasKyber, true, `${label}: expected kyber extension installed`);
    } else {
      assert.equal(r.wal_level, "replica", `${label}: expected wal_level=replica for ${r.mode}`);
      assert.equal(r.hasKyber, false, `${label}: expected stock Postgres without kyber for ${r.mode}`);
    }
    assert.deepEqual([...r.order].sort((a, b) => a - b), [1, 8, 32, 64], `${label}: missing concurrency level`);
    for (const e of r.results) {
      assert.ok(e.ops > 0 && e.writesPerSec > 0, `${label}: invalid ops`);
      if (r.mode === "notify") {
        assert.equal(e.notifications, e.ops, `${label}: expected 100% drained notifications`);
      } else if (r.mode === "kyber") {
        assert.equal(e.activeQueries, 1000, `${label}: expected 1,000 active live queries`);
        assert.ok(e.deliveries > 0, `${label}: expected active Kyber deliveries`);
      }
      const key = `${e.concurrency}:${r.mode}`;
      if (!byKey.has(key)) byKey.set(key, { wps: [], p50: [], p95: [] });
      const g = byKey.get(key);
      g.wps.push(e.writesPerSec);
      g.p50.push(e.commitLatency.p50);
      g.p95.push(e.commitLatency.p95);
    }
  }
  return { rounds, byKey };
}

// Parse every Markdown table grouped under its heading path (preserving multiple tables per heading).
function parseMarkdownTables(md) {
  const lines = md.split("\n");
  let h2 = "";
  let h3 = "";
  const tables = new Map();
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    if (line.startsWith("## ")) { h2 = line.slice(3).trim(); h3 = ""; i++; continue; }
    if (line.startsWith("### ")) { h3 = line.slice(4).trim(); i++; continue; }
    if (line.startsWith("| ") && lines[i + 1]?.startsWith("| ---")) {
      const headers = line.split("|").slice(1, -1).map((c) => c.trim());
      i += 2;
      const rows = [];
      while (i < lines.length && lines[i].startsWith("| ")) {
        const cells = lines[i].split("|").slice(1, -1).map((c) => c.trim().replaceAll("**", ""));
        rows.push(Object.fromEntries(headers.map((h, idx) => [h, cells[idx]])));
        i++;
      }
      const key = h3 ? `${h2} > ${h3}` : h2;
      if (!tables.has(key)) tables.set(key, []);
      tables.get(key).push({ headers, rows });
      continue;
    }
    i++;
  }
  return tables;
}

const MODE_LABELS = {
  kyber: /^Kyber/,
  neon: /^Neon Realtime/,
  firestore: /^Cloud Firestore/,
  convex: /^Convex/,
  changes: /^(Hosted )?Supabase( Postgres Changes)?(\s*\(|$)/,
  broadcast: /^Supabase Broadcast/,
};

function findRow(rows, mode, extraFilter = () => true) {
  const re = MODE_LABELS[mode];
  const found = rows.find((r) => re.test(r.System ?? r.Endpoint ?? "") && extraFilter(r));
  assert.ok(found, `Missing table row for mode=${mode}`);
  return found;
}

const fmt = (n, d = 2) => n.toFixed(d);
const fmtInt = (n) => Math.round(n).toLocaleString("en-US");
const fmtNum = (n, d = 1) => {
  const [whole, frac] = n.toFixed(d).split(".");
  const withCommas = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return frac !== undefined ? `${withCommas}.${frac}` : withCommas;
};

let cellsChecked = 0;
function eq(actual, expected, ctx) {
  assert.equal(actual, expected, `Table mismatch at ${ctx}: README has "${actual}", raw data gives "${expected}"`);
  cellsChecked++;
}

function verifyPivotedAndDetails(sectionTables, groups, systems, rates, w, tag) {
  assert.equal(sectionTables.length, 3, `${tag}: expected 3 tables (delivered %, latency, details), got ${sectionTables.length}`);
  const [tPct, tLat, tDetails] = sectionTables;
  for (const mode of systems) {
    const rb = findRow(tPct.rows, mode);
    const rl = findRow(tLat.rows, mode);
    for (const rate of rates) {
      const col = `${fmtInt(rate)}/s`;
      const g = groups.get(`paced:${w}:${rate}:${mode}`);
      eq(rb[col], `${fmtNum(100 * g.send.length / g.offered, 1)}%`, `${tag} delivered% ${mode} ${col}`);
      eq(rl[col], fmtNum(percentiles(g.send).p50, 2), `${tag} latency ${mode} ${col}`);
      const rd = findRow(tDetails.rows, mode, (r) => r["Scheduled/s"] === fmtInt(rate));
      eq(rd["Writes sent"], `${Math.round(100 * g.writes / g.offered)}%`, `${tag} details ${rate} ${mode} sent%`);
      eq(rd["Updates/s"], fmtNum(g.send.length * 1000 / g.duration, 1), `${tag} details ${rate} ${mode} rate`);
      eq(rd["Median from send (ms)"], fmtNum(percentiles(g.send).p50, 2), `${tag} details ${rate} ${mode} p50`);
      eq(rd["Reply to result (ms)"], fmtNum(percentiles(g.reply).p50, 2), `${tag} details ${rate} ${mode} reply`);
      eq(rd["Median gap (ms)"], fmtNum(percentiles(g.gaps).p50, 2), `${tag} details ${rate} ${mode} gap`);
    }
  }
}

function highestMeeting(groups, mode, w, rates, pctThreshold) {
  let best = null;
  for (const rate of rates) {
    const g = groups.get(`paced:${w}:${rate}:${mode}`);
    if ((100 * g.send.length / g.offered) >= pctThreshold) best = rate;
  }
  if (best === null) return `< ${fmtInt(rates[0])}/s`;
  if (best === rates.at(-1)) {
    const g = groups.get(`paced:${w}:${best}:${mode}`);
    if (pctThreshold === 50 && (100 * g.send.length / g.offered) >= 50) return `> ${fmtInt(best)}/s`;
  }
  return `${fmtInt(best)}/s`;
}

const tables = parseMarkdownTables(readFileSync(README_PATH, "utf8"));
const envHosted = readJson("env-hosted.json");
const envSh = readJson("env.json");
assert.equal(envSh.kyberSettings.readAhead, "on");
assert.equal(envSh.kyberSettings.fsync, "on");
assert.equal(envSh.kyberSettings.synchronousCommit, "on");
assert.equal(envSh.topology, "two-vm-dedicated-db");
assert.ok(envSh.vpcTcpRtt?.p50Ms > 0, "Missing self-hosted VPC RTT");
assert.equal(envHosted.rotatedFiveWayRun.serverInfo.neon.pooled, false);

// 1. Self-hosted leaderboard + rooms
const shSystems = ["kyber", "convex", "changes", "broadcast"];
const shRates = [60, 120, 240, 480, 960, 1920];
const shLb = summarizeLeaderboard(readJsonlGz("leaderboard-self-hosted.jsonl.gz"), shSystems, "self-hosted leaderboard");
for (const mode of shSystems) {
  const g = shLb.groups.get(`isolated:1:iso:${mode}`);
  const row = findRow(tables.get("Self-hosted leaderboard > One write at a time")[0].rows, mode);
  eq(row["Median (ms)"], fmt(percentiles(g.send).p50), `SH iso ${mode} median`);
  eq(row["p95 (ms)"], fmt(percentiles(g.send).p95), `SH iso ${mode} p95`);
  eq(row["Write reply (ms)"], fmt(percentiles(g.write).p50), `SH iso ${mode} write`);
  eq(row["Reply to board (ms)"], fmt(percentiles(g.reply).p50), `SH iso ${mode} reply`);
}
verifyPivotedAndDetails(tables.get("Self-hosted leaderboard > Writes on a schedule"), shLb.groups, shSystems, shRates, 1, "SH scheduled");
for (const mode of shSystems) {
  const g = shLb.groups.get(`paced:1:60:${mode}`);
  const row = findRow(tables.get("Self-hosted leaderboard > 60 Hz delivery")[0].rows, mode);
  eq(row["60 Hz intervals hit"], `${fmt(100 * g.frames / (g.seconds * 60), 1)}%`, `SH 60Hz ${mode} pct`);
  eq(row["Updates/s"], fmt(g.frames / g.seconds, 1), `SH 60Hz ${mode}`);
}

const shRm = summarizeRooms(readJsonlGz("rooms-self-hosted.jsonl.gz"), shSystems, "self-hosted rooms");
for (const mode of shSystems) {
  const g = shRm.byMode.get(mode);
  const row = findRow(tables.get("Self-hosted 1,000-room join > Warm renames")[0].rows, mode);
  eq(row["Median (ms)"], fmt(percentiles(g.send).p50), `SH rooms ${mode} p50`);
  eq(row["p95 (ms)"], fmt(percentiles(g.send).p95), `SH rooms ${mode} p95`);
  eq(row["p99 (ms)"], fmt(percentiles(g.send).p99), `SH rooms ${mode} p99`);
  eq(row["Write reply (ms)"], fmt(percentiles(g.write).p50), `SH rooms ${mode} write`);
  eq(row["Reply to last room (ms)"], fmt(percentiles(g.ack).p50), `SH rooms ${mode} ack`);
}

// 2. Hosted leaderboard + rooms
const hoSystems = ["kyber", "neon", "firestore", "convex", "changes"];
const hoLb = summarizeLeaderboard(readJsonlGz("leaderboard-hosted.jsonl.gz"), hoSystems, "hosted leaderboard");
const rttMap = {
  kyber: envHosted.rotatedFiveWayRun.tcpRtt.kyberPostgres.p50Ms,
  neon: envHosted.rotatedFiveWayRun.tcpRtt.neonRealtime.p50Ms,
  firestore: envHosted.rotatedFiveWayRun.tcpRtt.firestore.p50Ms,
  convex: envHosted.rotatedFiveWayRun.tcpRtt.convexCloud.p50Ms,
  changes: envHosted.rotatedFiveWayRun.tcpRtt.supabaseRealtime.p50Ms,
};
for (const mode of hoSystems) {
  const g = hoLb.groups.get(`isolated:1:iso:${mode}`);
  const row = findRow(tables.get("Hosted leaderboard > One write at a time")[0].rows, mode);
  eq(row["TCP RTT (ms)"], fmt(rttMap[mode]), `HO iso ${mode} rtt`);
  eq(row["Median (ms)"], fmt(percentiles(g.send).p50), `HO iso ${mode} median`);
  eq(row["p95 (ms)"], fmt(percentiles(g.send).p95), `HO iso ${mode} p95`);
  eq(row["Write reply (ms)"], fmt(percentiles(g.write).p50), `HO iso ${mode} write`);
  eq(row["Reply to board (ms)"], fmt(percentiles(g.reply).p50), `HO iso ${mode} reply`);
}
verifyPivotedAndDetails(tables.get("Hosted leaderboard > Writes on a schedule"), hoLb.groups, hoSystems, shRates, 1, "HO scheduled");
for (const mode of hoSystems) {
  const g = hoLb.groups.get(`paced:1:60:${mode}`);
  const row = findRow(tables.get("Hosted leaderboard > 60 Hz delivery")[0].rows, mode);
  eq(row["60 Hz intervals hit"], `${fmt(100 * g.frames / (g.seconds * 60), 1)}%`, `HO 60Hz ${mode} pct`);
  eq(row["Updates/s"], fmt(g.frames / g.seconds, 1), `HO 60Hz ${mode}`);
}

const hoRm = summarizeRooms(readJsonlGz("rooms-hosted.jsonl.gz"), hoSystems, "hosted rooms");
for (const mode of hoSystems) {
  const g = hoRm.byMode.get(mode);
  const row = findRow(tables.get("Hosted 1,000-room join")[0].rows, mode);
  eq(row["Median (ms)"], fmt(percentiles(g.send).p50), `HO rooms ${mode} p50`);
  eq(row["p95 (ms)"], fmt(percentiles(g.send).p95), `HO rooms ${mode} p95`);
  eq(row["p99 (ms)"], fmt(percentiles(g.send).p99), `HO rooms ${mode} p99`);
  eq(row["Write reply (ms)"], fmt(percentiles(g.write).p50), `HO rooms ${mode} write`);
  eq(row["Reply to last room (ms)"], fmt(percentiles(g.ack).p50), `HO rooms ${mode} ack`);
}

// 3. Multi-writer concurrency (8 writers)
const mwRates = [240, 480, 960, 1920];
const hoMwSystems = ["kyber", "neon", "firestore", "convex", "changes"];
const hoMw = summarizeLeaderboard(readJsonlGz("multiwriter-hosted.jsonl.gz"), hoMwSystems, "hosted multiwriter", { expectedIso: 20 });
verifyPivotedAndDetails(tables.get("Multi-writer concurrency > Hosted (8 concurrent writers)"), hoMw.groups, hoMwSystems, mwRates, 8, "HO 8w");

const shMwSystems = ["kyber", "convex", "changes", "broadcast"];
const shMw = summarizeLeaderboard(readJsonlGz("multiwriter-self-hosted.jsonl.gz"), shMwSystems, "self-hosted multiwriter", { expectedIso: 20 });
verifyPivotedAndDetails(tables.get("Multi-writer concurrency > Self-hosted (8 concurrent writers)"), shMw.groups, shMwSystems, mwRates, 8, "SH 8w");

// 4. Delivery ceilings (uniform 60..1920/s sweeps + Kyber saturation ramps)
for (const mode of hoSystems) {
  const row = findRow(tables.get("Delivery ceilings > Hosted Northern Virginia ceilings")[0].rows, mode);
  eq(row["≥99% delivered"], highestMeeting(hoLb.groups, mode, 1, shRates, 99), `HO ceiling 99 ${mode}`);
  eq(row["≥95% delivered"], highestMeeting(hoLb.groups, mode, 1, shRates, 95), `HO ceiling 95 ${mode}`);
  eq(row["≥50% delivered"], highestMeeting(hoLb.groups, mode, 1, shRates, 50), `HO ceiling 50 ${mode}`);
}
for (const mode of shSystems) {
  const row = findRow(tables.get("Delivery ceilings > Self-hosted ceilings")[0].rows, mode);
  eq(row["≥99% delivered"], highestMeeting(shLb.groups, mode, 1, shRates, 99), `SH ceiling 99 ${mode}`);
  eq(row["≥95% delivered"], highestMeeting(shLb.groups, mode, 1, shRates, 95), `SH ceiling 95 ${mode}`);
  eq(row["≥50% delivered"], highestMeeting(shLb.groups, mode, 1, shRates, 50), `SH ceiling 50 ${mode}`);
}

const rampHo = summarizeLeaderboard(readJsonlGz("ceiling-hosted-kyber.jsonl.gz"), ["kyber"], "hosted kyber ramp", { expectedIso: 10, checkRot: false });
const rampSh = summarizeLeaderboard(readJsonlGz("ceiling-self-hosted.jsonl.gz"), ["kyber"], "self-hosted kyber ramp", { expectedIso: 10, checkRot: false });
const [tRampMat, tRampDet] = tables.get("Delivery ceilings > Kyber saturation ramp");
const rampSpecs = [
  { label: "Hosted TLS (1 writer)", groups: rampHo.groups, w: 1, rates: [960, 1440, 1920, 2880, 3840] },
  { label: "Hosted TLS (8 writers)", groups: rampHo.groups, w: 8, rates: [960, 1440, 1920, 2880, 3840, 5760, 7680] },
  { label: "Self-hosted (1 writer)", groups: rampSh.groups, w: 1, rates: [480, 960, 1440, 1920, 2880, 3840] },
  { label: "Self-hosted (8 writers)", groups: rampSh.groups, w: 8, rates: [480, 960, 1440, 1920, 2880, 3840, 5760, 7680] },
];
for (const spec of rampSpecs) {
  const rm = tRampMat.rows.find((r) => r["Deployment & writers"] === spec.label);
  assert.ok(rm, `Missing ramp matrix row: ${spec.label}`);
  for (const rate of spec.rates) {
    const col = `${fmtInt(rate)}/s`;
    const g = spec.groups.get(`paced:${spec.w}:${rate}:kyber`);
    const deliv = `${fmtNum(100 * g.send.length / g.offered, 1)}%`;
    eq(rm[col], deliv, `ramp matrix ${spec.label} ${col}`);
    const rd = tRampDet.rows.find((r) => r["Deployment & writers"] === spec.label && r["Offered/s"] === fmtInt(rate));
    assert.ok(rd, `Missing ramp detail row: ${spec.label} ${rate}`);
    eq(rd["Writes sent"], `${Math.round(100 * g.writes / g.offered)}%`, `ramp det ${spec.label} ${rate} sent`);
    eq(rd["Delivered %"], deliv, `ramp det ${spec.label} ${rate} deliv`);
    eq(rd["Updates/s"], fmtNum(g.send.length * 1000 / g.duration, 1), `ramp det ${spec.label} ${rate} bps`);
    eq(rd["Median from send (ms)"], fmtNum(percentiles(g.send).p50, 2), `ramp det ${spec.label} ${rate} p50`);
    eq(rd["Reply to result (ms)"], fmtNum(percentiles(g.reply).p50, 2), `ramp det ${spec.label} ${rate} reply`);
  }
}

// 5. Wire bandwidth (hosted + self-hosted)
const hoWire = summarizeWire(readJsonlGz("wire-hosted.jsonl.gz"), hoSystems, "hosted wire");
for (const mode of hoSystems) {
  const row = findRow(tables.get("Wire bandwidth > Hosted (TLS)")[0].rows, mode);
  eq(row["20 rows (B/change)"], fmtNum(hoWire.get(`demote:20:${mode}`).received / hoWire.get(`demote:20:${mode}`).writes, 1), `HO wire 20 ${mode}`);
  eq(row["100 rows (B/change)"], fmtNum(hoWire.get(`demote:100:${mode}`).received / hoWire.get(`demote:100:${mode}`).writes, 1), `HO wire 100 ${mode}`);
  eq(row["1,000 rows demote (B/change)"], fmtNum(hoWire.get(`demote:1000:${mode}`).received / hoWire.get(`demote:1000:${mode}`).writes, 1), `HO wire 1000d ${mode}`);
  eq(row["1,000 rows rename (B/change)"], fmtNum(hoWire.get(`rename:1000:${mode}`).received / hoWire.get(`rename:1000:${mode}`).writes, 1), `HO wire 1000r ${mode}`);
  eq(row["1,000-row demote p50 (ms)"], fmtNum(percentiles(hoWire.get(`demote:1000:${mode}`).send).p50, 2), `HO wire 1000d p50 ${mode}`);
}

const shWire = summarizeWire(readJsonlGz("wire-self-hosted.jsonl.gz"), shSystems, "self-hosted wire");
for (const mode of shSystems) {
  const row = findRow(tables.get("Wire bandwidth > Self-hosted (plain TCP/WS)")[0].rows, mode);
  eq(row["20 rows (B/change)"], fmtNum(shWire.get(`demote:20:${mode}`).received / shWire.get(`demote:20:${mode}`).writes, 1), `SH wire 20 ${mode}`);
  eq(row["100 rows (B/change)"], fmtNum(shWire.get(`demote:100:${mode}`).received / shWire.get(`demote:100:${mode}`).writes, 1), `SH wire 100 ${mode}`);
  eq(row["1,000 rows demote (B/change)"], fmtNum(shWire.get(`demote:1000:${mode}`).received / shWire.get(`demote:1000:${mode}`).writes, 1), `SH wire 1000d ${mode}`);
  eq(row["1,000 rows rename (B/change)"], fmtNum(shWire.get(`rename:1000:${mode}`).received / shWire.get(`rename:1000:${mode}`).writes, 1), `SH wire 1000r ${mode}`);
  eq(row["1,000-row demote p50 (ms)"], fmtNum(percentiles(shWire.get(`demote:1000:${mode}`).send).p50, 2), `SH wire 1000d p50 ${mode}`);
}

// 6. Unwatched-table Postgres overhead
const ovh = summarizeOverhead(readJsonlGz("overhead-self-hosted.jsonl.gz"), "self-hosted overhead");
const tOvh = tables.get("Unwatched-table Postgres overhead")[0].rows;
const ovhMap = {
  "plain-replica": /Plain Postgres.*replica/,
  "plain-logical": /Plain Postgres.*logical/,
  "kyber-idle": /Kyber preloaded, 0 live/,
  "kyber-1000": /Kyber preloaded, 1,000 live/,
};
for (const [k, re] of Object.entries(ovhMap)) {
  const g = ovh.byLabel.get(k);
  const row = tOvh.find((r) => re.test(r.Configuration ?? ""));
  assert.ok(row, `Missing overhead row for ${k}`);
  eq(row["Isolated p50 (ms)"], fmt(percentiles(g.isoP50).p50), `overhead ${k} iso p50`);
  eq(row["Isolated p95 (ms)"], fmt(percentiles(g.isoP95).p50), `overhead ${k} iso p95`);
  eq(row["Sustained writes/s"], fmtNum(percentiles(g.susRate).p50, 1), `overhead ${k} sus rate`);
  eq(row["Sustained p50 (ms)"], fmt(percentiles(g.susP50).p50), `overhead ${k} sus p50`);
}

// 7. Postgres LISTEN/NOTIFY concurrency
const nfy = summarizeNotify(readJsonlGz("notify-self-hosted.jsonl.gz"), "self-hosted notify");
const nfyTables = tables.get("Postgres LISTEN/NOTIFY concurrency");
assert.equal(nfyTables.length, 3, `Expected 3 LISTEN/NOTIFY tables, got ${nfyTables.length}`);
const [tNfyWps, tNfyLat, tNfyDet] = nfyTables;
const nfyMap = {
  plain: /^Plain Postgres/,
  kyber: /^Kyber/,
  notify: /^Bare `NOTIFY`/,
};
for (const [mode, re] of Object.entries(nfyMap)) {
  const rw = tNfyWps.rows.find((r) => re.test(r.Configuration ?? ""));
  const rl = tNfyLat.rows.find((r) => re.test(r.Configuration ?? ""));
  assert.ok(rw && rl, `Missing LISTEN/NOTIFY pivoted row for ${mode}`);
  for (const c of [1, 8, 32, 64]) {
    const col = c === 1 ? "1 writer" : `${c} writers`;
    const g = nfy.byKey.get(`${c}:${mode}`);
    eq(rw[col], fmtInt(percentiles(g.wps).p50), `notify wps ${mode} ${col}`);
    eq(rl[col], fmt(percentiles(g.p50).p50), `notify p50 ${mode} ${col}`);
    const rd = tNfyDet.rows.find((r) => r.Writers === String(c) && re.test(r.Configuration ?? ""));
    assert.ok(rd, `Missing LISTEN/NOTIFY detail row for ${c} ${mode}`);
    eq(rd["Writes/s"], fmtInt(percentiles(g.wps).p50), `notify det wps ${c} ${mode}`);
    eq(rd["Commit p50 (ms)"], fmt(percentiles(g.p50).p50), `notify det p50 ${c} ${mode}`);
    eq(rd["Commit p95 (ms)"], fmt(percentiles(g.p95).p50), `notify det p95 ${c} ${mode}`);
  }
}

// 8. Supabase Broadcast with query refetch (self-hosted two-VM supplement)
const envBref = readJson("env-broadcast-refetch.json");
assert.equal(envBref.topology, "two-vm-dedicated-db");
assert.ok(envBref.vpcTcpRtt?.p50Ms > 0, "Missing Broadcast-refetch VPC RTT");

const brefMw = summarizeLeaderboard(
  readJsonlGz("broadcast-refetch-multiwriter.jsonl.gz"),
  ["broadcast-refetch"],
  "broadcast-refetch multiwriter",
  { expectedIso: 20 },
);
const tBrefMw = tables.get("Supabase Broadcast with query refetch > Top-10 leaderboard (8 concurrent writers)")[0].rows;
for (const rate of mwRates) {
  const g = brefMw.groups.get(`paced:8:${rate}:broadcast-refetch`);
  const row = tBrefMw.find((r) => r["Offered/s"] === fmtInt(rate));
  assert.ok(row, `Missing broadcast-refetch row for ${rate}`);
  eq(row["Writes sent"], `${Math.round(100 * g.writes / g.offered)}%`, `bref mw ${rate} sent`);
  eq(row["Delivered %"], `${fmtNum(100 * g.send.length / g.offered, 1)}%`, `bref mw ${rate} deliv`);
  eq(row["Updates/s"], fmtNum(g.send.length * 1000 / g.duration, 1), `bref mw ${rate} ups`);
  eq(row["Median from send (ms)"], fmtNum(percentiles(g.send).p50, 2), `bref mw ${rate} p50`);
  eq(row["Reply to result (ms)"], fmtNum(percentiles(g.reply).p50, 2), `bref mw ${rate} reply`);
  eq(row["Median gap (ms)"], fmtNum(percentiles(g.gaps).p50, 2), `bref mw ${rate} gap`);
}

const brefRmRaw = readJsonlGz("broadcast-refetch-rooms.jsonl.gz");
const brefRmByMode = new Map();
for (const r of brefRmRaw) {
  assert.equal(r.rooms, 1000, "bref rooms: expected 1000 rooms");
  assert.equal(r.samples.length, r.writes, "bref rooms: sample count mismatch");
  assert.equal(r.extraSnapshots, 0, `bref rooms ${r.mode}: unexpected extra snapshots`);
  if (!brefRmByMode.has(r.mode)) brefRmByMode.set(r.mode, { send: [], write: [], ack: [] });
  const g = brefRmByMode.get(r.mode);
  for (const s of r.samples) {
    assert.equal(new Set(s.arrivals.map((a) => a.room)).size, 3, "bref rooms: expected 3 distinct rooms");
    g.send.push(s.fromSend);
    g.write.push(s.ack - s.sent);
    g.ack.push(s.fromAck);
  }
}
const [tBrefRm, tBrefWire] = tables.get("Supabase Broadcast with query refetch > 1,000-room join and 1,000-row wire bandwidth");
for (const [mode, label] of [
  ["broadcast-refetch-routed", "1,000-room join (SQL-routed, 3 rooms)"],
  ["broadcast-refetch-all", "1,000-room join (refetch all 1,000 rooms)"],
]) {
  const g = brefRmByMode.get(mode);
  const row = tBrefRm.rows.find((r) => r.Workload === label);
  assert.ok(row, `Missing broadcast-refetch rooms row: ${label}`);
  eq(row.Samples, String(g.send.length), `bref rooms ${mode} samples`);
  eq(row["Median (ms)"], fmt(percentiles(g.send).p50), `bref rooms ${mode} p50`);
  eq(row["p95 (ms)"], fmt(percentiles(g.send).p95), `bref rooms ${mode} p95`);
  eq(row["Write reply (ms)"], fmt(percentiles(g.write).p50), `bref rooms ${mode} write`);
  eq(row["Reply to result (ms)"], fmt(percentiles(g.ack).p50), `bref rooms ${mode} ack`);
}

const brefWireRaw = readJsonlGz("broadcast-refetch-wire.jsonl.gz");
for (const [op, label] of [["demote", "1,000-row demote"], ["rename", "1,000-row rename"]]) {
  const rs = brefWireRaw.filter((r) => (r.operation ?? "demote") === op && r.size === 1000 && r.mode === "refetch");
  assert.ok(rs.length > 0, `Missing broadcast-refetch wire runs for ${op}`);
  let writes = 0;
  let received = 0;
  const send = [];
  for (const r of rs) {
    assert.equal(r.samples.length, r.writes, `bref wire ${op}: sample mismatch`);
    assert.equal(r.repeats ?? 0, 0, `bref wire ${op}: unexpected repeats`);
    writes += r.writes;
    received += r.received;
    for (const s of r.samples) send.push(s.fromSend);
  }
  const row = tBrefWire.rows.find((r) => r.Operation === label);
  assert.ok(row, `Missing broadcast-refetch wire row: ${label}`);
  eq(row.Writes, String(writes), `bref wire ${op} writes`);
  eq(row["Bytes per change"], fmtNum(received / writes, 1), `bref wire ${op} bytes`);
  eq(row["Median (ms)"], fmtNum(percentiles(send).p50, 2), `bref wire ${op} p50`);
  eq(row["p95 (ms)"], fmtNum(percentiles(send).p95, 2), `bref wire ${op} p95`);
}

// 9. Hosted RTT table
const tRtt = tables.get("Reproduction > Hosted environment")[0].rows;
const rttRows = [
  ["Kyber VM (Postgres TLS)", "kyberPostgres"],
  ["Cloud Firestore (gRPC/TLS)", "firestore"],
  ["Convex Cloud (WSS)", "convexCloud"],
  ["Supabase Realtime (WSS)", "supabaseRealtime"],
  ["Neon Realtime (WSS)", "neonRealtime"],
  ["Supabase Postgres (session pooler)", "supabasePostgres"],
  ["Neon Postgres (direct)", "neonPostgres"],
];
for (const [label, key] of rttRows) {
  const row = tRtt.find((r) => r.Endpoint === label);
  assert.ok(row, `Missing RTT row: ${label}`);
  const r5 = envHosted.rotatedFiveWayRun.tcpRtt[key];
  eq(row["5-way sweep median / p95 (ms)"], `${fmt(r5.p50Ms)} / ${fmt(r5.p95Ms)}`, `RTT 5-way ${key}`);
  const rmw = envHosted.multiWriterRun.tcpRtt[key];
  eq(row["8-writer sweep median / p95 (ms)"], rmw ? `${fmt(rmw.p50Ms)} / ${fmt(rmw.p95Ms)}` : "—", `RTT 8w ${key}`);
}

const totalTables = [...tables.values()].reduce((sum, list) => sum + list.length, 0);
console.log(`PASS: verified ${cellsChecked} table cells across ${totalTables} tables and all raw archive invariants.`);
