// Reproducible benchmarks for the Kyber whitepaper (/whitepaper):
//   1. matching: Read-set matching CPU per unrelated commit across 500..10,000 live queries
//                (`SELECT id, title FROM items WHERE owner = $1 ORDER BY id`, text hash index vs.
//                 fallback operator scan list via a text domain).
//   2. delta:    Worker CPU per single-row update across 50..1,000 rows per live query
//                (`kyber.delta_path = on` keyed probes vs. `kyber.delta_path = off` full reruns).
//   3. wire:     TCP socket bytes received per matching single-row update across 50..1,000 rows
//                (Kyber row-level diff via `kyber.next()` vs. full-result SQL refetch).
//
// Usage:
//   KYBER_BENCH_PG=postgres://postgres@127.0.0.1:56488/postgres node kybersql/bench/whitepaper.ts
//   KYBER_BENCH_PG=... node kybersql/bench/whitepaper.ts --only matching,wire --out results.json
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import net from "node:net";
import { parseArgs } from "node:util";
import postgres from "postgres";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    only: { type: "string" },
    out: { type: "string" },
  },
});

const url = args.url ?? process.env.KYBER_BENCH_PG;
if (!url) throw new Error("Pass --url or set KYBER_BENCH_PG to a database with kyber created and preloaded");

const enabled = new Set(
  (args.only ?? "matching,delta,wire")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean),
);

const sql = postgres(url, { max: 16, onnotice: () => {} });

/** Process CPU time in nanoseconds: proc_pidinfo * mach_timebase_info on macOS, /proc/<pid>/stat on Linux. */
function cpuNs(pid: number): number {
  if (process.platform === "darwin") {
    const out = execFileSync("python3", [
      "-c",
      `import ctypes, sys
class TB(ctypes.Structure): _fields_ = [("n", ctypes.c_uint32), ("d", ctypes.c_uint32)]
class TI(ctypes.Structure): _fields_ = [("u", ctypes.c_uint64 * 6), ("i", ctypes.c_int32 * 12)]
lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
tb, ti = TB(), TI()
lib.mach_timebase_info(ctypes.byref(tb))
r = lib.proc_pidinfo(int(sys.argv[1]), 4, 0, ctypes.byref(ti), ctypes.sizeof(ti))
assert r == 96, f"proc_pidinfo failed: {r}"
print(int((ti.u[2] + ti.u[3]) * tb.n / tb.d))`,
      String(pid),
    ])
      .toString()
      .trim();
    return Number(out);
  }
  const out = execFileSync("python3", [
    "-c",
    `import os, sys
parts = open(f"/proc/{sys.argv[1]}/stat").read().rsplit(")", 1)[1].split()
ticks = int(parts[11]) + int(parts[12])
print(int(ticks * 1e9 / os.sysconf("SC_CLK_TCK")))`,
    String(pid),
  ])
    .toString()
    .trim();
  return Number(out);
}

function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)]!;
}

async function server() {
  const rows = await sql<{ s: string }[]>`SELECT kyber.server() AS s`;
  return JSON.parse(rows[0]!.s);
}

async function waitForLsn(channel: string, after: string, epoch: string, targetLsn: string): Promise<string> {
  let cur = after;
  for (let i = 0; i < 60; i++) {
    const rows = await sql.unsafe<{ seq: string }[]>(
      "SELECT seq::text FROM kyber.next($1, $2, $3, $4, $5::pg_lsn)",
      [channel, cur, "2000", epoch, targetLsn],
    );
    if (rows.length > 0) cur = rows[rows.length - 1]!.seq;
    const st = await server();
    const [{ ok }] = await sql<{ ok: boolean }[]>`SELECT ${st.processed}::pg_lsn >= ${targetLsn}::pg_lsn AS ok`;
    if (ok && rows.length === 0) break;
  }
  return cur;
}

async function drainChannel(channel: string, after: string, epoch: string): Promise<string> {
  let cur = after;
  while (true) {
    const rows = await sql.unsafe<{ seq: string }[]>(
      "SELECT seq::text FROM kyber.next($1, $2, $3, $4)",
      [channel, cur, "80", epoch],
    );
    if (rows.length === 0) break;
    cur = rows[rows.length - 1]!.seq;
  }
  return cur;
}

async function setConfig(k: string, v: string) {
  await sql.unsafe(`ALTER SYSTEM SET ${k} = ${v}`);
  await sql`SELECT pg_reload_conf()`;
  await new Promise((r) => setTimeout(r, 150));
}

async function benchMatching() {
  console.error("\n=== 1. Read-set matching CPU vs. active live queries (single-column WHERE owner = $1) ===");
  await setConfig("kyber.pass_gap_ms", "0");
  await setConfig("kyber.delta_scrub_share", "0");
  await setConfig("kyber.delta_check_seconds", "0");

  await sql.unsafe("DROP TABLE IF EXISTS wp_match_hash, wp_match_scan CASCADE");
  await sql.unsafe("DROP DOMAIN IF EXISTS wp_owner_scan CASCADE");
  // Same text bytes and texteq operator, but domain types stay on the linear fallback scan list.
  await sql.unsafe("CREATE DOMAIN wp_owner_scan AS text");
  await sql.unsafe("CREATE TABLE wp_match_hash (id int PRIMARY KEY, owner text NOT NULL, title text NOT NULL)");
  await sql.unsafe("CREATE INDEX ON wp_match_hash (owner)");
  await sql.unsafe("CREATE TABLE wp_match_scan (id int PRIMARY KEY, owner wp_owner_scan NOT NULL, title text NOT NULL)");
  await sql.unsafe("CREATE INDEX ON wp_match_scan (owner)");

  const ns = [500, 2000, 4000, 6000, 8000, 10000];
  await sql.unsafe("INSERT INTO wp_match_hash SELECT g, 'u' || g, 'item ' || g FROM generate_series(1, 10000) g");
  await sql.unsafe("INSERT INTO wp_match_hash VALUES (999999, 'unrelated', 'seed')");
  await sql.unsafe(
    "INSERT INTO wp_match_scan SELECT g, ('u' || g)::wp_owner_scan, 'item ' || g FROM generate_series(1, 10000) g",
  );
  await sql.unsafe("INSERT INTO wp_match_scan VALUES (999999, 'unrelated'::wp_owner_scan, 'seed')");
  await sql.unsafe("VACUUM ANALYZE wp_match_hash, wp_match_scan");

  const points = [];
  for (const n of ns) {
    const row: Record<string, unknown> = { queries: n };
    for (const mode of ["hash", "scan"] as const) {
      const tbl = mode === "hash" ? "wp_match_hash" : "wp_match_scan";
      const q = `SELECT id, title FROM ${tbl} WHERE owner = $1 ORDER BY id`;
      const channel = String(Math.floor(Math.random() * 2 ** 48) + 1);
      const ids: string[] = [];
      let epoch = "";

      for (let base = 1; base <= n; base += 200) {
        const batch = [];
        for (let i = base; i < Math.min(base + 200, n + 1); i++) {
          batch.push(
            sql.unsafe<{ id: string; epoch: string }[]>(
              "SELECT id::text, epoch::text FROM kyber.subscribe($1, $2, ARRAY[$3]::text[])",
              [channel, q, `u${i}`],
            ),
          );
        }
        const res = await Promise.all(batch);
        for (const [r] of res) {
          ids.push(r!.id);
          epoch = r!.epoch;
        }
      }

      let after = "0";
      for (let i = 0; i < 60; i++) {
        after = await drainChannel(channel, after, epoch);
        const st = await server();
        if (st.queries >= n && st.pending === 0) break;
        await new Promise((r) => setTimeout(r, 150));
      }

      for (let i = 0; i < 30; i++) {
        await sql.unsafe(`UPDATE ${tbl} SET title = $1 WHERE id = 999999`, [`w${i}`]);
      }
      const [{ pos: warmLsn }] = await sql<{ pos: string }[]>`SELECT kyber.position()::text AS pos`;
      after = await waitForLsn(channel, after, epoch, warmLsn);

      const trials: number[] = [];
      let checksPerWrite = 0;
      const writes = 250;
      for (let trial = 0; trial < 3; trial++) {
        const st0 = await server();
        if (st0.coarse > 0) throw new Error(`Unexpected coarse queries (${st0.coarse}) in mode ${mode}`);
        const c0 = cpuNs(st0.worker);
        for (let i = 0; i < writes; i++) {
          await sql.unsafe(`UPDATE ${tbl} SET title = $1 WHERE id = 999999`, [`t${n}_${trial}_${i}`]);
        }
        const [{ pos: endLsn }] = await sql<{ pos: string }[]>`SELECT kyber.position()::text AS pos`;
        after = await waitForLsn(channel, after, epoch, endLsn);
        const st1 = await server();
        const c1 = cpuNs(st1.worker);
        trials.push(Math.round(((c1 - c0) / 1e6 / writes) * 1000) / 1000);
        checksPerWrite = Math.round(((st1.checks - st0.checks) / writes) * 10) / 10;
      }

      const med = median(trials);
      row[`${mode}Ms`] = med;
      row[`${mode}Trials`] = trials;
      row[`${mode}Checks`] = checksPerWrite;
      console.error(`  N=${n} ${mode}: median ${med} ms/write (trials=${JSON.stringify(trials)}, checks=${checksPerWrite})`);

      for (let base = 0; base < ids.length; base += 200) {
        await Promise.all(ids.slice(base, base + 200).map((id) => sql.unsafe("SELECT kyber.unsubscribe($1)", [id])));
      }
      for (let i = 0; i < 40; i++) {
        const st = await server();
        if (st.queries === 0) break;
        await new Promise((r) => setTimeout(r, 100));
      }
    }
    points.push(row);
  }

  await sql.unsafe("DROP TABLE IF EXISTS wp_match_hash, wp_match_scan CASCADE");
  await sql.unsafe("DROP DOMAIN IF EXISTS wp_owner_scan CASCADE");
  return {
    sql: "SELECT id, title FROM items WHERE owner = $1 ORDER BY id;",
    points,
  };
}

async function benchDelta() {
  console.error("\n=== 2. Single-row update CPU vs. result-set size (delta path on vs. off) ===");
  await setConfig("kyber.pass_gap_ms", "0");
  await setConfig("kyber.delta_scrub_share", "0");
  await setConfig("kyber.delta_check_seconds", "0");

  const sizes = [50, 200, 400, 600, 800, 1000];
  const owners = 20;
  const points = [];

  for (const r of sizes) {
    await sql.unsafe("DROP TABLE IF EXISTS wp_delta_items");
    await sql.unsafe("CREATE TABLE wp_delta_items (id int PRIMARY KEY, owner int NOT NULL, title text NOT NULL)");
    await sql.unsafe("CREATE INDEX ON wp_delta_items (owner, id)");
    await sql.unsafe(
      `INSERT INTO wp_delta_items SELECT g, (g - 1) / ${r}, 'Investigate logical replication slot wakeup latency #' || lpad(g::text, 6, '0') FROM generate_series(1, ${owners * r}) g`,
    );
    await sql.unsafe("VACUUM ANALYZE wp_delta_items");

    const q = "SELECT id, title FROM wp_delta_items WHERE owner = $1 ORDER BY id";
    const row: Record<string, unknown> = { rows: r };

    for (const mode of ["rerun", "probe"] as const) {
      await setConfig("kyber.delta_path", mode === "probe" ? "on" : "off");
      const channel = String(Math.floor(Math.random() * 2 ** 48) + 1);
      const ids: string[] = [];
      let epoch = "";

      for (let o = 0; o < owners; o++) {
        const [sub] = await sql.unsafe<{ id: string; epoch: string }[]>(
          "SELECT id::text, epoch::text FROM kyber.subscribe($1, $2, ARRAY[$3]::text[])",
          [channel, q, String(o)],
        );
        ids.push(sub!.id);
        epoch = sub!.epoch;
      }

      let after = "0";
      for (let i = 0; i < 40; i++) {
        after = await drainChannel(channel, after, epoch);
        const st = await server();
        if (st.queries >= owners && st.pending === 0) break;
        await new Promise((t) => setTimeout(t, 100));
      }

      const warmRounds = mode === "probe" ? 8 : 3;
      for (let round = 0; round < warmRounds; round++) {
        for (let o = 0; o < owners; o++) {
          const id = o * r + 1 + (round % r);
          await sql`UPDATE wp_delta_items SET title = ${`Warmup title round ${round} owner ${o}`} WHERE id = ${id}`;
        }
        const [{ pos }] = await sql<{ pos: string }[]>`SELECT kyber.position()::text AS pos`;
        after = await waitForLsn(channel, after, epoch, pos);
      }

      const trials: number[] = [];
      for (let trial = 0; trial < 3; trial++) {
        const st0 = await server();
        const c0 = cpuNs(st0.worker);
        for (let round = 0; round < 10; round++) {
          for (let o = 0; o < owners; o++) {
            const id = o * r + 1 + ((trial * 10 + round + 3) % r);
            await sql`UPDATE wp_delta_items SET title = ${`Updated task title trial ${trial} round ${round} owner ${o}`} WHERE id = ${id}`;
          }
          const [{ pos }] = await sql<{ pos: string }[]>`SELECT kyber.position()::text AS pos`;
          after = await waitForLsn(channel, after, epoch, pos);
        }
        const st1 = await server();
        const c1 = cpuNs(st1.worker);
        const expectedWrites = 10 * owners;
        if (mode === "probe") {
          const deltas = st1.deltas - st0.deltas;
          const reruns = st1.reruns - st0.reruns;
          if (reruns !== 0 || deltas !== expectedWrites) {
            throw new Error(
              `Expected ${expectedWrites} delta probes and 0 reruns at R=${r} trial=${trial}, got deltas=${deltas}, reruns=${reruns}`,
            );
          }
        } else {
          const reruns = st1.reruns - st0.reruns;
          if (reruns !== expectedWrites) {
            throw new Error(`Expected ${expectedWrites} full reruns at R=${r} trial=${trial}, got reruns=${reruns}`);
          }
        }
        trials.push(Math.round(((c1 - c0) / 1000 / expectedWrites) * 10) / 10);
      }

      row[`${mode}Us`] = median(trials);
      row[`${mode}Trials`] = trials;
      console.error(`  R=${r} ${mode}: median ${row[`${mode}Us`]} us/write (trials=${JSON.stringify(trials)})`);

      for (const id of ids) await sql.unsafe("SELECT kyber.unsubscribe($1)", [id]);
      for (let i = 0; i < 40; i++) {
        const st = await server();
        if (st.queries === 0) break;
        await new Promise((t) => setTimeout(t, 100));
      }
    }
    points.push(row);
  }
  await setConfig("kyber.delta_path", "on");
  await sql.unsafe("DROP TABLE IF EXISTS wp_delta_items");
  return {
    sql: "SELECT id, title FROM items WHERE owner = $1 ORDER BY id;",
    points,
  };
}

/** Exact TCP socket bytes received per matching single-row update: full-result refetch vs. Kyber row diff. */
async function benchWire() {
  console.error("\n=== 3. Wire bytes per matching update vs. result-set size (full refetch vs. Kyber row diff) ===");
  await setConfig("kyber.pass_gap_ms", "0");

  const sizes = [50, 200, 400, 600, 800, 1000];
  const updatesPerSize = 20;
  const points = [];

  for (const r of sizes) {
    await sql.unsafe("DROP TABLE IF EXISTS wp_wire_items");
    await sql.unsafe("CREATE TABLE wp_wire_items (id int PRIMARY KEY, owner int NOT NULL, title text NOT NULL)");
    await sql.unsafe("CREATE INDEX ON wp_wire_items (owner, id)");
    // Realistic ~60-byte task titles matching benchDelta
    await sql.unsafe(
      `INSERT INTO wp_wire_items SELECT g, 1, 'Investigate logical replication slot wakeup latency #' || lpad(g::text, 6, '0') FROM generate_series(1, ${r}) g`,
    );
    await sql.unsafe("VACUUM ANALYZE wp_wire_items");

    const q = "SELECT id, title FROM wp_wire_items WHERE owner = $1 ORDER BY id";

    // A) Measure full-result SQL refetch over a counted Postgres TCP socket (what polling / LISTEN+refetch transfers)
    let refetchReceived = 0;
    const refetchConn = postgres(url, {
      max: 1,
      onnotice: () => {},
      socket: (o: { path?: string }, host: string, port: number) => {
        const s = o.path ? net.connect(o.path) : net.connect(port, host);
        s.on("data", (d: Buffer) => (refetchReceived += d.length));
        return new Promise((resolve, reject) => s.once("connect", () => resolve(s as never)).once("error", reject));
      },
    });
    // Warm up prepared statement / connection
    await refetchConn.unsafe(q, [1]);
    const refetchStart = refetchReceived;
    for (let i = 0; i < updatesPerSize; i++) {
      const id = 1 + (i % r);
      await sql`UPDATE wp_wire_items SET title = ${`Investigate logical replication slot wakeup latency #${String(i).padStart(6, "0")}`} WHERE id = ${id}`;
      await refetchConn.unsafe(q, [1]);
    }
    const refetchBytesPerUpdate = Math.round((refetchReceived - refetchStart) / updatesPerSize);
    await refetchConn.end();

    // B) Measure Kyber row-level diff over an identical counted Postgres TCP socket
    let kyberReceived = 0;
    const kyberConn = postgres(url, {
      max: 1,
      onnotice: () => {},
      socket: (o: { path?: string }, host: string, port: number) => {
        const s = o.path ? net.connect(o.path) : net.connect(port, host);
        s.on("data", (d: Buffer) => (kyberReceived += d.length));
        return new Promise((resolve, reject) => s.once("connect", () => resolve(s as never)).once("error", reject));
      },
    });
    const channel = String(Math.floor(Math.random() * 2 ** 48) + 1);
    const [sub] = await sql.unsafe<{ id: string; epoch: string }[]>(
      "SELECT id::text, epoch::text FROM kyber.subscribe($1, $2, ARRAY['1']::text[])",
      [channel, q],
    );
    let after = "0";
    let gotInitial = false;
    const readOnce = async (targetLsn?: string) => {
      const rows = targetLsn
        ? await kyberConn.unsafe<{ seq: string; sub: string; body: string }[]>(
            "SELECT seq::text, sub::text, body FROM kyber.next($1, $2, $3, $4, $5::pg_lsn)",
            [channel, after, "2000", sub!.epoch, targetLsn],
          )
        : await kyberConn.unsafe<{ seq: string; sub: string; body: string }[]>(
            "SELECT seq::text, sub::text, body FROM kyber.next($1, $2, $3, $4)",
            [channel, after, "200", sub!.epoch],
          );
      for (const row of rows) {
        after = row.seq;
        if (row.sub === sub!.id) gotInitial = true;
      }
      return rows.length;
    };
    while (!gotInitial) await readOnce();

    const kyberStart = kyberReceived;
    for (let i = 0; i < updatesPerSize; i++) {
      const id = 1 + (i % r);
      await sql`UPDATE wp_wire_items SET title = ${`Investigate logical replication slot wakeup latency #${String(1000 + i).padStart(6, "0")}`} WHERE id = ${id}`;
      const [{ pos }] = await sql<{ pos: string }[]>`SELECT kyber.position()::text AS pos`;
      let deliveries = 0;
      while (deliveries === 0) {
        deliveries += await readOnce(pos);
        const st = await server();
        const [{ ok }] = await sql<{ ok: boolean }[]>`SELECT ${st.processed}::pg_lsn >= ${pos}::pg_lsn AS ok`;
        if (ok && deliveries > 0) break;
      }
    }
    const kyberBytesPerUpdate = Math.round((kyberReceived - kyberStart) / updatesPerSize);
    await sql.unsafe("SELECT kyber.unsubscribe($1)", [sub!.id]);
    await kyberConn.end();

    const pt = {
      rows: r,
      refetchBytes: refetchBytesPerUpdate,
      refetchKb: Math.round((refetchBytesPerUpdate / 1024) * 100) / 100,
      kyberBytes: kyberBytesPerUpdate,
      kyberKb: Math.round((kyberBytesPerUpdate / 1024) * 100) / 100,
      ratio: Math.round((refetchBytesPerUpdate / kyberBytesPerUpdate) * 10) / 10,
    };
    points.push(pt);
    console.error(`  R=${r}: refetch=${pt.refetchKb} KB (${pt.refetchBytes} B) vs. Kyber=${pt.kyberKb} KB (${pt.kyberBytes} B) -> ${pt.ratio}x`);
  }

  await sql.unsafe("DROP TABLE IF EXISTS wp_wire_items");
  return {
    sql: "SELECT id, title FROM items WHERE owner = $1 ORDER BY id;",
    points,
  };
}

const [{ version }] = await sql<{ version: string }[]>`SELECT version()`;
const [{ kv }] = await sql<{ kv: string }[]>`SELECT kyber.version() AS kv`;

const results: Record<string, unknown> = {
  measuredAt: new Date().toISOString(),
  postgres: version,
  kyber: kv,
  machine: process.platform === "darwin" ? execFileSync("sysctl", ["-n", "machdep.cpu.brand_string"]).toString().trim() : process.arch,
};

try {
  if (enabled.has("matching")) results.matching = await benchMatching();
  if (enabled.has("delta")) results.delta = await benchDelta();
  if (enabled.has("wire")) results.wire = await benchWire();
} finally {
  await sql`ALTER SYSTEM RESET kyber.pass_gap_ms`;
  await sql`ALTER SYSTEM RESET kyber.delta_scrub_share`;
  await sql`ALTER SYSTEM RESET kyber.delta_check_seconds`;
  await sql`ALTER SYSTEM RESET kyber.delta_path`;
  await sql`SELECT pg_reload_conf()`;
  await sql.end();
}

if (args.out) writeFileSync(args.out, JSON.stringify(results, null, 2));
console.log(JSON.stringify(results, null, 2));
