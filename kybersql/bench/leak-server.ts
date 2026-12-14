// What a server preloading kyber holds outside its worker, over a long life: ordinary backends, the delivery area in shared memory, and files on disk. Each scenario runs in rounds and is measured after each, with a slope per operation fitted past a warm-up, the raw series in `--out`. A backend's memory is what pg_log_backend_memory_contexts says it holds, read from the server's log: RSS would count every shared buffer it touched.
//
//   node kybersql/bench/leak-server.ts --url <url> --log <server log> [--scenarios a,b] [--rounds 30] [--warmup 10] [--minutes <per scenario>] [--out <file.json>] [--standby <url> --standby-log <its log>]
//
// The url names a throwaway server with kyber preloaded: this makes and drops the database kyber_leak_server, kills backends, and with `disk-worker-dies` kills the worker. Run it on a small shared_buffers. `standby` needs --standby, a streaming standby of it with kyber preloaded and hot_standby_feedback on, and is skipped without it. Exits nonzero on a finding.
import { closeSync, openSync, readdirSync, readSync, statSync, writeFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { platform } from "node:os";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { Postgres } from "../test/reference/index.ts";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    log: { type: "string" },
    scenarios: { type: "string" },
    rounds: { type: "string", default: "30" },
    warmup: { type: "string", default: "10" },
    minutes: { type: "string", default: "0" },
    out: { type: "string" },
    standby: { type: "string" },
    "standby-log": { type: "string" },
    list: { type: "boolean", default: false },
  },
});
const DB = "kyber_leak_server";
const baseUrl = args.url ?? process.env.LEAK_PG ?? "";
const logFile = args.log ?? `/tmp/kyber-cluster-${baseUrl ? new URL(baseUrl).port : ""}.log`;
const say = (s: string) => console.log(`${new Date().toISOString().slice(11, 19)} ${s}`);
const kb = (n: number) => `${(n / 1024).toFixed(0)} kB`;
const lit = (a: string[]) => `{${a.map((v) => `"${v.replace(/(["\\])/g, "\\$1")}"`).join(",")}}`;

// --- Measuring ---

type Named = Record<string, number>;
/** A backend's contexts, as the server's log says them: all of it, and by name what is in use. */
async function contexts(admin: Postgres, pid: number, log = logFile): Promise<{ total: number; used: number; byName: Named } | null> {
  const from = statSync(log).size;
  const asked = await admin.query<{ ok: boolean }>("select pg_log_backend_memory_contexts($1) as ok", [pid]);
  if (!asked[0]?.ok) return null;
  const deadline = Date.now() + 60_000;
  const tag = `[${pid}]`;
  // The backend writes it at its next interrupt check: the caller's next statement, if it is idle.
  while (Date.now() < deadline) {
    await sleep(50);
    const to = statSync(log).size;
    const buf = Buffer.alloc(to - from);
    const fd = openSync(log, "r");
    readSync(fd, buf, 0, buf.length, from);
    closeSync(fd);
    const lines = buf.toString("utf8").split("\n").filter((l) => l.includes(tag));
    const grand = lines.map((l) => /Grand total: (\d+) bytes in \d+ blocks; \d+ free \(\d+ chunks\); (\d+) used/.exec(l)).find(Boolean);
    if (!grand) continue;
    const byName: Named = {};
    for (const line of lines) {
      const m = /level: \d+; (?:\d+ more child contexts containing|([^:]+):) \d+ total in \d+ blocks?; \d+ free \(\d+ chunks\); (\d+) used/.exec(line);
      if (m) byName[m[1] ?? "rest"] = (byName[m[1] ?? "rest"] ?? 0) + Number(m[2]);
    }
    return { total: Number(grand[1]), used: Number(grand[2]), byName };
  }
  return null;
}
const pidOf = async (c: Postgres) => (await c.query<{ pid: number }>("select pg_backend_pid() as pid"))[0]!.pid;
const server = async (c: Postgres) => JSON.parse(((await c.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0]!.s) as Record<string, number>;
const median = (a: number[]) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length ? s[Math.floor(s.length / 2)]! : 0;
};
function theilSen(xs: number[], ys: number[]): number {
  const slopes: number[] = [];
  for (let i = 0; i < xs.length; i++) for (let j = i + 1; j < xs.length; j++) if (xs[j]! > xs[i]!) slopes.push((ys[j]! - ys[i]!) / (xs[j]! - xs[i]!));
  return median(slopes);
}
/** The dsm a process maps, the delivery area among it and Postgres's main shared memory: macOS and Linux. */
function mapped(pid: number): number | null {
  try {
    if (platform() === "linux") {
      let bytes = 0;
      for (const m of execFileSync("sh", ["-c", `grep -E 'dev/(shm|zero)|SYSV|PostgreSQL' /proc/${pid}/maps`], { encoding: "utf8" }).split("\n")) {
        const r = /^([0-9a-f]+)-([0-9a-f]+)/.exec(m);
        if (r) bytes += Number.parseInt(r[2]!, 16) - Number.parseInt(r[1]!, 16);
      }
      return bytes;
    }
    const text = execFileSync("vmmap", ["--summary", "-forkCorpse", String(pid)], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024, stdio: ["ignore", "pipe", "ignore"] });
    const shm = /^shared memory\s+(\S+)/m.exec(text);
    if (!shm) return 0;
    const u = /^([\d.]+)([KMGT]?)$/.exec(shm[1]!);
    return u ? Number(u[1]) * { "": 1, K: 1024, M: 1024 ** 2, G: 1024 ** 3, T: 1024 ** 4 }[u[2] as "K"]! : null;
  } catch {
    return null;
  }
}
function dirStats(dir: string): { files: number; bytes: number } {
  let files = 0;
  let bytes = 0;
  const walk = (d: string) => {
    let names: string[];
    try {
      names = readdirSync(d);
    } catch {
      return;
    }
    for (const n of names) {
      try {
        const s = statSync(`${d}/${n}`);
        if (s.isDirectory()) walk(`${d}/${n}`);
        else {
          files++;
          bytes += s.size;
        }
      } catch {
        // Gone since it was listed.
      }
    }
  };
  walk(dir);
  return { files, bytes };
}

// --- Scenarios ---

type Sample = { round: number; ops: number; seconds: number; value: number; series: Record<string, number> };
type Ctx = { url: string; root: Postgres; admin: Postgres; data: string; next(): number; client(o?: Record<string, unknown>): Postgres };
type Scenario = {
  name: string;
  /** What a slope is fitted to, past which it is a finding: bytes per operation, and over the whole run. */
  perOp?: number;
  floor?: number;
  setup?(c: Ctx, st: any): Promise<void>;
  round(c: Ctx, st: any): Promise<number>;
  measure(c: Ctx, st: any): Promise<{ value: number; series: Record<string, number> } | null>;
  done?(c: Ctx, st: any): Promise<void>;
  /** A failure of the scenario itself, once it is over: a false eviction, a file left. */
  judge?(samples: Sample[], st: any): string | null | Promise<string | null>;
};
const channelOf = (() => {
  let n = BigInt(Date.now()) * 1000n;
  return () => String(n++);
})();
const backendMeasure = async (c: Ctx, st: any) => {
  // A statement of its own first, so that nothing of the round's is in its per-query memory.
  await st.b.query("select 1");
  const x = await contexts(c.admin, st.pid);
  if (!x) return null;
  return { value: x.used, series: { total: x.total, used: x.used, ...Object.fromEntries(Object.entries(x.byName).filter(([, v]) => v >= 4096)) } };
};
const backend = (name: string, setup: Scenario["setup"], round: Scenario["round"], perOp = 1): Scenario => ({
  name,
  perOp,
  floor: 64 * 1024,
  async setup(c, st) {
    st.b = c.client({ max: 1, applicationName: `leak ${name}` });
    st.pid = await pidOf(st.b);
    await setup?.(c, st);
  },
  round,
  measure: backendMeasure,
  async judge(_s: Sample[], st: any) {
    return (await pidOf(st.b)) === st.pid ? null : "the backend changed: the series is two processes'";
  },
} as unknown as Scenario);

const scenarios: Scenario[] = [
  backend(
    "backend-never-kyber",
    async (c) => {
      await c.admin.query("drop table if exists lk_plain");
      await c.admin.query("create table lk_plain (id int primary key, n int)");
      await c.admin.query("insert into lk_plain select g, 0 from generate_series(1, 100) g");
    },
    async (_c, st) => {
      // What a pooled backend of an app that never heard of kyber does, the observer's hook and the transaction callbacks in its way.
      for (let i = 0; i < 300; i++) {
        await st.b.query("select id, n from lk_plain where id = $1", [1 + (i % 100)]);
        await st.b.query("update lk_plain set n = n + 1 where id = $1", [1 + (i % 100)]);
      }
      await st.b.transaction(async (tx: any) => {
        for (let i = 0; i < 50; i++) await tx.query("select count(*) from lk_plain");
      });
      await st.b.transaction(async () => {
        throw new Error("rolled back");
      }).catch(() => {});
      await st.b.query("select 1 / 0").catch(() => {});
      return 653;
    },
    0.5,
  ),
  backend(
    "backend-never-kyber-prepare-false",
    async (c, st) => {
      await st.b.end();
      st.b = c.client({ max: 1, prepare: false, applicationName: "leak unnamed" });
      st.pid = await pidOf(st.b);
      await c.admin.query("drop table if exists lk_plain2");
      await c.admin.query("create table lk_plain2 (id int primary key, n int)");
      await c.admin.query("insert into lk_plain2 select g, 0 from generate_series(1, 100) g");
    },
    async (c, st) => {
      for (let i = 0; i < 300; i++) await st.b.query(`select id, n, ${c.next()} as x from lk_plain2 where id = $1`, [1 + (i % 100)]);
      return 300;
    },
    0.5,
  ),
  // A caller's always-new statements, named on its connection by default: postgres.js closes each past its thousandth there, which is what bounds this backend.
  backend(
    "backend-prepared-distinct",
    async (c) => {
      await c.admin.query("drop table if exists lk_named");
      await c.admin.query("create table lk_named (id int primary key, n int)");
      await c.admin.query("insert into lk_named select g, 0 from generate_series(1, 100) g");
    },
    async (c, st) => {
      for (let i = 0; i < 300; i++) await st.b.query(`select id, n, ${c.next()} as x from lk_named where id = $1`, [1 + (i % 100)]);
      return 300;
    },
    0.5,
  ),
  backend(
    "backend-next-loop",
    async (c, st) => {
      st.channel = channelOf();
      await c.admin.query("drop table if exists lk_next");
      await c.admin.query("create table lk_next (id int primary key, n int)");
      await c.admin.query("insert into lk_next values (1, 0)");
      const r = await st.b.query("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, null, null, null)", [st.channel, "select id, n from lk_next where id = 1"]);
      st.epoch = r[0].epoch;
      st.after = "0";
    },
    async (c, st) => {
      // Waiting for bodies, a call at a time, as a listener does for days, with a body to read in some of them.
      for (let i = 0; i < 100; i++) {
        if (i % 10 === 0) await c.admin.query("update lk_next set n = n + 1 where id = 1");
        const rows = await st.b.query("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int, $4::bigint)", [st.channel, st.after, 2, st.epoch]);
        for (const r of rows) if (BigInt(r.seq) > BigInt(st.after)) st.after = r.seq;
      }
      return 100;
    },
  ),
  backend(
    "backend-subscribe-unsubscribe",
    async (c, st) => {
      st.channel = channelOf();
      await c.admin.query("drop table if exists lk_sub");
      await c.admin.query("create table lk_sub (id int primary key, n int)");
      await c.admin.query("insert into lk_sub select g, 0 from generate_series(1, 20) g");
    },
    async (c, st) => {
      // Each a distinct text, parameters and settings, made and dropped; read now and then so that the channel's budget holds.
      let after = st.after ?? "0";
      for (let i = 0; i < 100; i++) {
        const n = c.next();
        const r = await st.b.query("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, $3::text[], $4::text[], null)", [st.channel, `select id, n, ${n} as x from lk_sub where id = $1`, lit([String(1 + (i % 20))]), lit(["app.who", String(n)])]);
        st.epoch = r[0].epoch;
        await st.b.query("select kyber.unsubscribe($1::bigint)", [r[0].id]);
      }
      const rows = await st.b.query("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int, $4::bigint)", [st.channel, after, 1, st.epoch]);
      for (const r of rows) if (BigInt(r.seq) > BigInt(after)) after = r.seq;
      st.after = after;
      return 200;
    },
  ),
  backend(
    "backend-calls-that-fail",
    async (c, st) => {
      st.channel = channelOf();
      await c.admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'lk_stranger') then create role lk_stranger nologin; end if; end $$");
      await c.admin.query("do $$ begin if not exists (select from pg_roles where rolname = 'lk_lesser') then create role lk_lesser nologin; end if; end $$");
      await c.admin.query("grant usage on schema kyber to lk_lesser");
    },
    async (_c, st) => {
      const ch = st.channel;
      let ops = 0;
      const fail = async (text: string, params: unknown[] = []) => {
        ops++;
        await st.b.query(text, params).catch(() => {});
      };
      for (let i = 0; i < 20; i++) {
        await fail("select * from kyber.subscribe(null, 'select 1', null, null, null)");
        await fail("select * from kyber.subscribe($1::bigint, null, null, null, null)", [ch]);
        await fail("select * from kyber.subscribe($1::bigint, 'select 1', null, null, 12345::regrole)", [ch]);
        await fail("select * from kyber.next(null, 0, 0, 0)");
        await fail("select * from kyber.next($1::bigint, 0, 0, 1)", [ch]);
        // A request made, then rolled back: its transaction's memory, and shared memory if it got that far.
        await st.b
          .transaction(async (tx: any) => {
            await tx.query("select * from kyber.subscribe($1::bigint, 'select 1 as a', null, null, null)", [ch]);
            await tx.query("select kyber.unsubscribe(1)");
            throw new Error("rolled back");
          })
          .catch(() => {});
        // Rolled back to a savepoint, then committed with one left.
        await st.b.transaction(async (tx: any) => {
          await tx.transaction(async (inner: any) => {
            await inner.query("select * from kyber.subscribe($1::bigint, 'select 2 as a', null, null, null)", [ch]);
            throw new Error("the savepoint rolls back");
          }).catch(() => {});
        });
        ops += 2;
      }
      return ops;
    },
  ),
  // Ephemeral state's writers: each holds what its transaction wrote in that transaction's memory, and hands it to shared memory at its commit.
  backend(
    "backend-tracked-writes",
    async (c, st) => {
      await c.admin.query("drop table if exists lk_tracked");
      await c.admin.query("create unlogged table lk_tracked (id int primary key, room int not null, n int not null, pad text)");
      await c.admin.query("insert into lk_tracked select g, g % 10, 0, null from generate_series(1, 200) g");
      await c.admin.query("select kyber.track('lk_tracked')");
      // A live query, so that the worker runs and the rows queue for it.
      st.r = c.client({ max: 1 });
      st.live = await st.r.watch("select id, n from lk_tracked where room = 1 order by id", []);
    },
    async (_c, st) => {
      let ops = 0;
      for (let i = 0; i < 200; i++, ops++) await st.b.query("insert into lk_tracked values ($1, $1 % 10, $2, null) on conflict (id) do update set n = excluded.n", [1 + (i % 200), i]);
      for (let i = 0; i < 20; i++, ops++)
        await st.b.transaction(async (tx: any) => {
          await tx.query("update lk_tracked set n = n + 1 where room = $1", [i % 10]);
          await tx.transaction(async (sp: any) => {
            await sp.query("update lk_tracked set n = n + 1 where room = $1", [(i + 1) % 10]);
            throw new Error("rolled back");
          }).catch(() => {});
        });
      // Out-of-line values, read in by the trigger, and a TRUNCATE.
      for (let i = 0; i < 20; i++, ops++) await st.b.query("update lk_tracked set pad = (select string_agg(md5(random()::text), '') from generate_series(1, 100)) where id = $1", [1 + i]);
      await st.b.query("update lk_tracked set pad = null where pad is not null");
      await st.b.transaction(async (tx: any) => {
        await tx.query("truncate lk_tracked");
        await tx.query("insert into lk_tracked select g, g % 10, 0, null from generate_series(1, 200) g");
      });
      await st.live.sync({ timeout: 60_000 });
      return ops + 2;
    },
    0.5,
  ),
  backend(
    "backend-loss-window-writes",
    async (c) => {
      await c.admin.query("drop table if exists lk_window");
      await c.admin.query("create table lk_window (id int primary key, n int not null)");
      await c.admin.query("insert into lk_window select g, 0 from generate_series(1, 200) g");
      await c.admin.query("select kyber.loss_window('lk_window', '5 ms')");
    },
    async (_c, st) => {
      for (let i = 0; i < 300; i++) await st.b.query("update lk_window set n = n + 1 where id = $1", [1 + (i % 200)]);
      return 300;
    },
    0.5,
  ),
  backend(
    "backend-coalesced-writes",
    async (c) => {
      await c.admin.query("drop table if exists lk_coalesced");
      await c.admin.query("create table lk_coalesced (id int primary key, n int not null, pad text)");
      await c.admin.query("select kyber.loss_window('lk_coalesced', '5 ms', coalesced => true)");
    },
    async (_c, st) => {
      let ops = 0;
      for (let i = 0; i < 200; i++, ops++) await st.b.query("insert into lk_coalesced values ($1, $2, null) on conflict (id) do update set n = excluded.n, pad = excluded.pad", [1 + (i % 100), i]);
      for (let i = 0; i < 20; i++, ops++) await st.b.query("delete from lk_coalesced where id = $1", [1 + i * 5]);
      // Several in one transaction, a savepoint's taken back, and a value stored out of line.
      for (let i = 0; i < 20; i++, ops++)
        await st.b.transaction(async (tx: any) => {
          await tx.query("insert into lk_coalesced values ($1, 1, (select string_agg(md5(random()::text), '') from generate_series(1, 100))) on conflict (id) do update set n = excluded.n, pad = excluded.pad", [1 + i]);
          await tx.transaction(async (sp: any) => {
            await sp.query("insert into lk_coalesced values ($1, 2, null) on conflict (id) do update set n = excluded.n, pad = excluded.pad", [2 + i]);
            throw new Error("rolled back");
          }).catch(() => {});
        });
      return ops;
    },
    0.5,
  ),
  {
    // Rows of tracked tables wait in shared memory for the worker, from many sessions at once, some rolled back: once each round is read, none waits.
    name: "shm-tracked",
    perOp: 64,
    floor: 4 * 1024 * 1024,
    async setup(c, st) {
      await c.admin.query("drop table if exists lk_shm_tracked");
      await c.admin.query("create unlogged table lk_shm_tracked (id int primary key, room int not null, pad text)");
      await c.admin.query("select kyber.track('lk_shm_tracked')");
      st.r = c.client({ max: 1 });
      st.live = await st.r.watch("select room, count(*)::int as n from lk_shm_tracked group by room order by room", []);
      st.w = c.client({ max: 16 });
    },
    async round(_c, st) {
      // Mixed sizes, from a few bytes to tens of kB a transaction.
      await Promise.all(
        Array.from({ length: 16 }, async (_, w) => {
          for (let i = 0; i < 25; i++) {
            const size = [1, 4, 40, 400][(w + i) % 4]!;
            await st.w.query("insert into lk_shm_tracked select g, g % 7, (select string_agg(md5(random()::text), '') from generate_series(1, $2::int)) from generate_series($1::int, $1::int + 3) g on conflict (id) do update set pad = excluded.pad", [w * 100 + (i % 20) * 4, size]);
            if (i % 5 === 4) await st.w.transaction(async (tx: any) => {
              await tx.query("delete from lk_shm_tracked where id between $1::int and $1::int + 99", [w * 100]);
              throw new Error("rolled back");
            }).catch(() => {});
          }
        }),
      );
      await st.live.sync({ timeout: 60_000 });
      return 16 * 25;
    },
    async measure(c, st) {
      const s = (await server(c.admin)) as any;
      // A moment for the worker to take what the last transactions queued.
      for (let i = 0; i < 50 && s.tracked?.waiting; i++) Object.assign(s, await server(c.admin));
      return { value: (mapped(s.worker) ?? 0) + (s.tracked?.waiting ?? 0), series: { mapped: mapped(s.worker) ?? 0, waiting: s.tracked?.waiting ?? 0, queued: s.tracked?.queued ?? 0, whole: s.tracked?.whole ?? 0 } };
    },
    judge: (samples) => (samples.some((x) => x.series.waiting! > 0) ? "rows waited in shared memory with nothing left to write" : null),
  },
  {
    // Coalesced writes wait in shared memory for the sweeper: once each round lands, none waits.
    name: "shm-coalesced",
    perOp: 64,
    floor: 4 * 1024 * 1024,
    async setup(c, st) {
      await c.admin.query("drop table if exists lk_shm_coalesced");
      await c.admin.query("create table lk_shm_coalesced (id int primary key, pad text)");
      await c.admin.query("select kyber.loss_window('lk_shm_coalesced', '5 ms', coalesced => true)");
      st.w = c.client({ max: 16 });
    },
    async round(c, st) {
      await Promise.all(
        Array.from({ length: 16 }, async (_, w) => {
          for (let i = 0; i < 25; i++) {
            const size = [1, 4, 40, 400][(w + i) % 4]!;
            await st.w.query("insert into lk_shm_coalesced select g, (select string_agg(md5(random()::text), '') from generate_series(1, $2::int)) from generate_series($1::int, $1::int + 3) g on conflict (id) do update set pad = excluded.pad", [w * 100 + (i % 20) * 4, size]);
          }
        }),
      );
      // How long the sweeper takes to land a round's writes, up to 10 s: a slow drain is a number, one that never ends a finding.
      const t0 = performance.now();
      for (let i = 0; i < 500; i++) {
        const s = (await server(c.admin)) as any;
        if (!s.coalesced?.waiting) break;
        await sleep(20);
      }
      st.drain = performance.now() - t0;
      return 16 * 25;
    },
    async measure(c, st) {
      const s = (await server(c.admin)) as any;
      const sweeper = s.expiry?.sweeper ?? 0;
      return { value: (sweeper ? (mapped(sweeper) ?? 0) : 0) + (s.coalesced?.waiting ?? 0), series: { mapped: sweeper ? (mapped(sweeper) ?? 0) : 0, waiting: s.coalesced?.waiting ?? 0, written: s.coalesced?.written ?? 0, dropped: s.coalesced?.dropped ?? 0, drain_ms: Math.round(st.drain ?? 0) } };
    },
    judge: (samples) => (samples.some((x) => x.series.waiting! > 0) ? "coalesced writes still waited with nothing left to write" : samples.some((x) => x.series.dropped! > 0) ? "coalesced writes were dropped" : null),
  },
  {
    // The sweeper itself, deleting rows as they expire, round after round, its pid the same throughout.
    name: "sweeper-expiry",
    perOp: 64,
    floor: 256 * 1024,
    async setup(c, st) {
      await c.admin.query("drop table if exists lk_expiring");
      await c.admin.query("create table lk_expiring (id int primary key, ends timestamptz not null, pad text)");
      await c.admin.query("create index on lk_expiring (ends)");
      await c.admin.query("select kyber.expiry('lk_expiring', 'ends')");
      // One row that outlives the run, so that the sweeper always has work and never ends.
      await c.admin.query("insert into lk_expiring values (0, now() + interval '1 day', null)");
      st.w = c.client({ max: 4 });
      st.r = c.client({ max: 1 });
      st.live = await st.r.watch("select count(*)::int as n from lk_expiring", []);
      st.n = 1;
    },
    async round(_c, st) {
      for (let i = 0; i < 10; i++) {
        await st.w.query("insert into lk_expiring select g, clock_timestamp() + interval '20 ms', case when g % 7 = 0 then (select string_agg(md5(random()::text), '') from generate_series(1, 50)) end from generate_series($1::int, $1::int + 49) g", [st.n]);
        st.n += 50;
      }
      for (let t = 0; t < 200; t++) {
        if (((await st.w.query("select count(*)::int as n from lk_expiring")) as { n: number }[])[0]!.n === 1) break;
        await sleep(25);
      }
      await st.live.sync({ timeout: 60_000 });
      return 500;
    },
    async measure(c, st) {
      const s = (await server(c.admin)) as any;
      const pid = s.expiry?.sweeper;
      if (!pid) return null;
      st.pids = (st.pids ?? new Set()).add(pid);
      const x = await contexts(c.admin, pid);
      if (!x) return null;
      return { value: x.used, series: { total: x.total, used: x.used, swept: s.expiry.swept, ...Object.fromEntries(Object.entries(x.byName).filter(([, v]) => v >= 4096)) } };
    },
    judge: (_s, st) => (st.pids?.size > 1 ? "the sweeper changed: the series is several processes'" : null),
  },
  {
    // Connections that end in the middle of a call, or in a transaction holding requests: nothing of theirs may stay in the area.
    name: "shm-connections-die",
    perOp: 16,
    floor: 1024 * 1024,
    async setup(c, st) {
      await c.admin.query("drop table if exists lk_die");
      await c.admin.query("create table lk_die (id int primary key, pad text)");
      await c.admin.query("insert into lk_die select g, repeat('x', 2000) from generate_series(1, 100) g");
      st.keep = c.client({ max: 1 });
      st.channel = channelOf();
      const r = await st.keep.query("select id::text, epoch::text from kyber.subscribe($1::bigint, 'select 1 as a', null, null, null)", [st.channel]);
      st.epoch = r[0].epoch;
      st.after = "0";
    },
    async round(c, st) {
      const victims = Array.from({ length: 8 }, (_, i) => new Postgres(c.url, { max: 1, applicationName: `lk_victim_${i}` }));
      const pids = await Promise.all(victims.map(pidOf));
      const calls = victims.map(async (v, i) => {
        const ch = channelOf();
        await v.query("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, null, null, null)", [ch, `select id, pad from lk_die where id <= ${1 + (i % 100)} order by id`]);
        // Half wait in kyber.next as it dies, half in a transaction with a request not committed.
        if (i % 2) await v.query("select * from kyber.next($1::bigint, 0, 60000, 0)", [ch]).catch(() => {});
        else await v.transaction(async (tx: any) => {
          await tx.query("select id::text, epoch::text from kyber.subscribe($1::bigint, 'select 1 as b', null, null, null)", [ch]);
          await tx.query("select pg_sleep(60)");
        }).catch(() => {});
      });
      await sleep(30);
      await c.admin.query("select pg_terminate_backend(p) from unnest($1::int[]) p", [lit(pids.map(String))]);
      await Promise.allSettled(calls);
      await Promise.allSettled(victims.map((v) => v.end()));
      await c.admin.query("update lk_die set pad = pad where id = 1");
      const rows = await st.keep.query("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int, $4::bigint)", [st.channel, st.after, 1, st.epoch]);
      for (const r of rows) if (BigInt(r.seq) > BigInt(st.after)) st.after = r.seq;
      return 8;
    },
    async measure(c, st) {
      const s = await server(c.admin);
      st.worker = s.worker;
      return { value: mapped(s.worker!) ?? 0, series: { undelivered: s.undelivered_bytes!, subscriptions: s.subscriptions!, evictions: s.evictions! } };
    },
  },
  {
    // Mixed sizes through one area for a long time, each reader keeping up, one holding near its share: if pieces of it pinned its segments, a body would find no room with plenty free, and evict someone who was keeping up.
    name: "shm-fragmentation",
    perOp: 1024,
    floor: 64 * 1024 * 1024,
    async setup(c, st) {
      await c.root.query("alter system set kyber.delivery_memory = '8MB'");
      await c.root.query("select pg_reload_conf()");
      await sleep(200);
      await c.admin.query("drop table if exists lk_frag");
      await c.admin.query("create table lk_frag (id int primary key, n int not null, pad text not null)");
      await c.admin.query("alter table lk_frag alter pad set storage external");
      // Sizes from a few bytes to a large part of a channel's 2 MB, so that bodies of every size class and whole pages interleave.
      const sizes = [10, 40, 100, 300, 1000, 3000, 10_000, 30_000, 60_000, 100_000, 300_000];
      st.sizes = sizes;
      await c.admin.query("insert into lk_frag select i, 0, repeat('z', s) from unnest($1::int[]) with ordinality as t(s, i)", [`{${sizes.join(",")}}`]);
      st.w = c.client({ max: 1 });
      st.readers = [] as { c: Postgres; channel: string; epoch: string; after: string; ids: string[]; stop?: boolean; run?: Promise<void>; bytes: number }[];
      for (let r = 0; r < 4; r++) {
        const client = c.client({ max: 1 });
        const channel = channelOf();
        const ids: string[] = [];
        let epoch = "0";
        for (let i = 1; i <= sizes.length; i++) {
          const s = await client.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, null, null, null)", [channel, `select id, n, pad from lk_frag where id = ${i} and ${r} = ${r}`]);
          ids.push(s[0]!.id);
          epoch = s[0]!.epoch;
        }
        const reader = { c: client, channel, epoch, after: "0", ids, bytes: 0 };
        st.readers.push(reader);
      }
      st.stopping = false;
      st.expired = 0;
      // Reader 0 reads a little late, holding up to its share; the others keep up.
      st.runs = st.readers.map(async (r: any, index: number) => {
        while (!st.stopping) {
          const rows = await r.c.query("select seq::text, sub::text, body from kyber.next($1::bigint, $2::bigint, $3::int, $4::bigint)", [r.channel, r.after, 200, r.epoch]).catch(() => []);
          for (const row of rows) {
            if (BigInt(row.seq) > BigInt(r.after)) r.after = row.seq;
            if (row.sub === "0" && row.body.includes('"expired"')) st.expired++;
          }
          if (index === 0) await sleep(40);
        }
      });
      st.before = await server(c.admin);
      st.logFrom = statSync(logFile).size;
    },
    async round(c, st) {
      let ops = 0;
      for (let i = 0; i < 30; i++) {
        // Any one row of any size, and now and then the largest few at once.
        await st.w.query("update lk_frag set n = n + 1 where id = $1", [1 + ((c.next() * 7) % st.sizes.length)]);
        ops++;
        if (i % 15 === 0) {
          await st.w.query("update lk_frag set n = n + 1 where id >= 9");
          ops += 3;
        }
        await sleep(20);
      }
      return ops;
    },
    async measure(c, st) {
      const s = await server(c.admin);
      return { value: mapped(s.worker!) ?? 0, series: { undelivered: s.undelivered_bytes!, evictions: s.evictions! - st.before.evictions, expired: st.expired, reruns: s.reruns! } };
    },
    async done(c, st) {
      st.stopping = true;
      await Promise.allSettled(st.runs);
      await c.root.query("alter system reset kyber.delivery_memory");
      await c.root.query("select pg_reload_conf()");
    },
    judge(samples, st) {
      // A channel past its 2 MB share fell behind in truth, by its queue less one body at most. Evicted holding less than that, it lost its lease for the area's sake.
      const to = statSync(logFile).size;
      const buf = Buffer.alloc(to - st.logFrom);
      const fd = openSync(logFile, "r");
      readSync(fd, buf, 0, buf.length, st.logFrom);
      closeSync(fd);
      const behind = [...buf.toString("utf8").matchAll(/fell behind by (\d+) bytes/g)].map((m) => Number(m[1]));
      const falsely = behind.filter((n) => n < 2 * 1024 * 1024 - 400_000);
      say(`[shm-fragmentation] ${behind.length} evictions, holding ${behind.slice(0, 20).join(", ")} bytes; ${samples.at(-1)?.series.expired ?? 0} told`);
      return falsely.length > 0 ? `${falsely.length} of ${behind.length} evictions held less than a channel's share: ${falsely.slice(0, 10).join(", ")} bytes` : null;
    },
  },
  {
    // The worst of it: channels that stop reading on every size class in turn, sparsely, while others fill the area and free it, so that a few small bodies keep every superblock. A reader that keeps up, taking large bodies, must never be the one evicted.
    name: "shm-fragmentation-worst",
    perOp: 1024 * 1024,
    floor: 256 * 1024 * 1024,
    async setup(c, st) {
      await c.root.query("alter system set kyber.delivery_memory = '8MB'");
      await c.root.query("select pg_reload_conf()");
      await sleep(200);
      await c.admin.query("drop table if exists lk_worst");
      await c.admin.query("create table lk_worst (id int primary key, n int not null, pad text not null)");
      await c.admin.query("alter table lk_worst alter pad set storage external");
      st.widths = [96, 160, 240, 400, 640, 1000, 1600, 2600, 4000, 6000];
      await c.admin.query("insert into lk_worst select i, 0, repeat('w', s) from unnest($1::int[]) with ordinality t(s, i)", [`{${st.widths.join(",")}}`]);
      await c.admin.query("insert into lk_worst select 100 + i, 0, repeat('w', s) from unnest($1::int[]) with ordinality t(s, i)", [`{${st.widths.join(",")}}`]);
      await c.admin.query("insert into lk_worst values (500, 0, repeat('B', 1500000))");
      st.w = c.client({ max: 2 });
      st.k = 0;
      const sub = async (x: any, text: string, params: string[] = []) => {
        const r = await x.c.query("select id::text, epoch::text from kyber.subscribe($1::bigint, $2, $3::text[], null, null)", [x.ch, text, lit(params)]);
        x.epoch = r[0].epoch;
      };
      st.sub = sub;
      st.read = async (x: any, ms: number) => {
        for (;;) {
          const rows = await x.c.query("select seq::text, sub::text, length(body) as l, left(body, 30) as head from kyber.next($1::bigint, $2::bigint, $3::int, $4::bigint)", [x.ch, x.after, ms, x.epoch]);
          for (const r of rows) if (BigInt(r.seq) > BigInt(x.after)) x.after = r.seq;
          if (rows.length < 1000) return rows;
        }
      };
      st.big = { c: c.client({ max: 1 }), ch: channelOf(), epoch: "0", after: "0" };
      await sub(st.big, "select id, n, pad from lk_worst where id = 500");
      st.lost = 0;
      st.large = 0;
      st.stopping = false;
      st.reader = (async () => {
        while (!st.stopping) {
          const rows = await st.big.c.query("select seq::text, sub::text, length(body) as l, left(body, 30) as head from kyber.next($1::bigint, $2::bigint, 200, $3::bigint)", [st.big.ch, st.big.after, st.big.epoch]);
          for (const r of rows) {
            if (BigInt(r.seq) > BigInt(st.big.after)) st.big.after = r.seq;
            if (r.l > 1_000_000) st.large++;
            if (r.head.includes('"expired"')) {
              st.lost++;
              await sub(st.big, "select id, n, pad from lk_worst where id = 500");
            }
          }
        }
      })();
      st.before = await server(c.admin);
    },
    async round(c, st) {
      const k = st.k++ % st.widths.length;
      const id = k + 1;
      const width = st.widths[k];
      const open = () => ({ c: new Postgres(c.url, { max: 1 }), ch: channelOf(), epoch: "0", after: "0" });
      const straggler = open();
      await st.sub(straggler, "select id, n, pad from lk_worst where id = $1", [String(100 + id)]);
      await st.read(straggler, 2000);
      const fast = [open(), open(), open(), open()];
      for (let i = 0; i < 4; i++) await st.sub(fast[i], "select id, n, pad, $1::int as who from lk_worst where id = $2", [String(i), String(id)]);
      for (const f of fast) await st.read(f, 2000);
      const body = width + 150;
      const bodies = Math.floor((1.8 * 1024 * 1024) / body);
      const every = Math.max(1, Math.floor(65536 / body / 5));
      for (let i = 0; i < bodies; i++) {
        await st.w.query("update lk_worst set n = n + 1 where id = $1", [id]);
        if (i % every === 0) await st.w.query("update lk_worst set n = n + 1 where id = $1", [100 + id]);
      }
      await sleep(300);
      for (const f of fast) await st.read(f, 50).catch(() => []);
      await st.w.query("update lk_worst set n = n + 1 where id = 500");
      await sleep(200);
      await Promise.allSettled(fast.map((f) => f.c.end()));
      // The straggler stays silent for its lease, as a paused process would.
      (st.stragglers ??= []).push(straggler.c);
      while (st.stragglers.length > 10) await st.stragglers.shift().end();
      return bodies;
    },
    async measure(c, st) {
      const s = await server(c.admin);
      return { value: mapped(s.worker!) ?? 0, series: { undelivered: s.undelivered_bytes!, evictions: s.evictions! - st.before.evictions, reader_evicted: st.lost, large_read: st.large } };
    },
    async done(c, st) {
      st.stopping = true;
      await st.reader.catch(() => {});
      await Promise.allSettled((st.stragglers ?? []).map((x: Postgres) => x.end()));
      await c.root.query("alter system reset kyber.delivery_memory");
      await c.root.query("select pg_reload_conf()");
    },
    judge(_samples, st) {
      return st.lost > 0 ? `the reader that kept up was evicted ${st.lost} times` : null;
    },
  },
  {
    // What decoding leaves on disk, with streamed transactions that commit and that abort: past a checkpoint, only what the slot still needs.
    name: "disk-streaming",
    perOp: 1024,
    floor: 16 * 1024 * 1024,
    async setup(c, st) {
      await c.root.query(`alter database ${DB} set logical_decoding_work_mem = '64kB'`);
      await c.admin.query("drop table if exists lk_disk");
      await c.admin.query("create table lk_disk (id int primary key, n int not null, pad text)");
      await c.admin.query("insert into lk_disk select g, 0, 'x' from generate_series(1, 100) g");
      st.w = c.client({ max: 2 });
      st.c = c.client({ max: 2 });
      st.lives = await Promise.all(Array.from({ length: 10 }, (_, i) => st.c.watch("select id, n from lk_disk where id = $1", [i + 1])));
      // A new worker, with that setting.
      await c.root.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${DB}' and application_name = 'kyber worker'`);
      await sleep(500);
      await Promise.allSettled(st.lives.map((l: any) => l.sync({ timeout: 300_000 })));
    },
    async round(c, st) {
      await st.w.query("insert into lk_disk select g, 0, repeat('r', 200) from generate_series(1000000, 1004000) g");
      await st.w.query("delete from lk_disk where id >= 1000000");
      await st.w.transaction(async (tx: any) => {
        await tx.query("insert into lk_disk select g, 0, repeat('r', 200) from generate_series(2000000, 2004000) g");
        throw new Error("abort");
      }).catch(() => {});
      await st.w.transaction(async (tx: any) => {
        for (let i = 0; i < 10; i++)
          await tx.transaction(async (sub: any) => {
            await sub.query("insert into lk_disk select g, 0, repeat('r', 200) from generate_series($1::int, $2::int) g", [3_000_000 + i * 1000, 3_000_000 + i * 1000 + 400]);
            if (i % 2) throw new Error("rollback");
          }).catch(() => {});
      });
      await st.w.query("delete from lk_disk where id >= 3000000");
      await st.w.query("vacuum lk_disk");
      await Promise.allSettled(st.lives.map((l: any) => l.sync({ timeout: 300_000 })));
      return 1;
    },
    async measure(c) {
      await c.root.query("checkpoint");
      const snaps = dirStats(`${c.data}/pg_logical/snapshots`);
      const slots = dirStats(`${c.data}/pg_replslot`);
      const stat = dirStats(`${c.data}/pg_stat_tmp`);
      const temp = dirStats(`${c.data}/base/pgsql_tmp`);
      const wal = dirStats(`${c.data}/pg_wal`);
      const mappings = dirStats(`${c.data}/pg_logical/mappings`);
      const streamed = (await c.root.query<{ n: number; spilled: number }>("select coalesce(sum(stream_txns), 0)::int as n, coalesce(sum(spill_txns), 0)::int as spilled from pg_stat_replication_slots"))[0]!;
      return { value: snaps.bytes + slots.bytes + stat.bytes + temp.bytes + mappings.bytes, series: { snapshots: snaps.files, snapshot_bytes: snaps.bytes, slot_files: slots.files, slot_bytes: slots.bytes, stat_bytes: stat.bytes, temp_files: temp.files, temp_bytes: temp.bytes, mapping_files: mappings.files, wal_files: wal.files, stream_txns: streamed.n, spill_txns: streamed.spilled } };
    },
    async done(c, st) {
      await Promise.allSettled(st.lives.map((l: any) => l.close()));
      await c.root.query(`alter database ${DB} reset logical_decoding_work_mem`);
    },
  },
  {
    // The worker killed with a transaction streamed and open: no spill or snapshot of its stays once a new worker takes over.
    name: "disk-worker-dies",
    perOp: 64 * 1024,
    floor: 16 * 1024 * 1024,
    async setup(c, st) {
      await c.admin.query("drop table if exists lk_wd");
      await c.admin.query("create table lk_wd (id int primary key, pad text)");
      await c.admin.query("insert into lk_wd select g, 'x' from generate_series(1, 20) g");
      st.w = c.client({ max: 2 });
      st.c = c.client({ max: 2 });
      st.live = await st.c.watch("select id, pad from lk_wd where id = $1", [1]);
    },
    async round(c, st) {
      const open = st.w.transaction(async (tx: any) => {
        await tx.query("insert into lk_wd select g, repeat('r', 500) from generate_series(1000000, 1050000) g");
        await sleep(300);
        throw new Error("abort");
      }).catch(() => {});
      await sleep(150);
      await c.root.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${DB}' and application_name = 'kyber worker'`);
      await open;
      await st.live.sync({ timeout: 300_000 }).catch(() => {});
      return 1;
    },
    async measure(c) {
      await c.root.query("checkpoint");
      const snaps = dirStats(`${c.data}/pg_logical/snapshots`);
      const slots = dirStats(`${c.data}/pg_replslot`);
      const temp = dirStats(`${c.data}/base/pgsql_tmp`);
      return { value: snaps.bytes + slots.bytes + temp.bytes, series: { snapshots: snaps.files, slot_files: slots.files, slot_bytes: slots.bytes, temp_files: temp.files } };
    },
    async done(_c, st) {
      await st.live.close();
    },
  },
  {
    // A worker on a standby takes no client's commit: what replay brings it reaches it, and its slot's files are its own.
    name: "standby",
    perOp: 1,
    floor: 256 * 1024,
    async setup(c, st) {
      st.standbyUrl = Object.assign(new URL(args.standby!), { pathname: `/${DB}` }).href;
      st.standbyData = "";
      st.w = c.client({ max: 2 });
      await st.w.query("drop table if exists lk_sb");
      await st.w.query("create table lk_sb (id int primary key, n int not null, pad text)");
      await st.w.query("insert into lk_sb select g, 0, 'x' from generate_series(1, 200) g");
      st.c = c.client({ max: 2, live: st.standbyUrl });
      st.s = new Postgres(st.standbyUrl, { max: 2 });
      for (let i = 0; i < 600; i++) {
        if (await st.s.query("select 1 from lk_sb limit 1").then(() => true, () => false)) break;
        await sleep(100);
      }
      st.lives = await Promise.all(Array.from({ length: 50 }, (_, i) => st.c.watch("select id, n from lk_sb where id = $1", [i + 1])));
      st.standbyData = (await st.s.query<{ d: string }>("select current_setting('data_directory') as d"))[0]!.d;
    },
    async round(c, st) {
      const lives = await Promise.all(Array.from({ length: 10 }, (_, i) => st.c.watch("select id, n, $2::int as x from lk_sb where id = $1", [i + 1, c.next()])));
      await Promise.all(lives.map((l: any) => l.close()));
      for (let i = 0; i < 20; i++) await st.w.query("update lk_sb set n = n + 1 where id = $1", [1 + (i % 50)]);
      await st.w.query("insert into lk_sb select g, 0, repeat('r', 200) from generate_series(1000000, 1002000) g");
      await st.w.query("delete from lk_sb where id >= 1000000");
      await Promise.allSettled(st.lives.map((l: any) => l.sync({ timeout: 300_000 })));
      return 30;
    },
    async measure(_c, st) {
      const s = await server(st.s);
      const x = args["standby-log"] ? await contexts(st.s, s.worker!, args["standby-log"]) : null;
      const snaps = dirStats(`${st.standbyData}/pg_logical/snapshots`);
      const slots = dirStats(`${st.standbyData}/pg_replslot`);
      const temp = dirStats(`${st.standbyData}/base/pgsql_tmp`);
      return { value: x ? x.used : s.memory!, series: { memory: s.memory!, undelivered: s.undelivered_bytes!, snapshots: snaps.files, slot_files: slots.files, slot_bytes: slots.bytes, temp_files: temp.files, worker: s.worker! } };
    },
    async done(_c, st) {
      await Promise.allSettled(st.lives.map((l: any) => l.close()));
      await st.s.end();
    },
  },
];

// --- Running ---

type Result = { name: string; rounds: number; ops: number; seconds: number; perOp: number; lastPerOp: number; first: number; last: number; finding: string | null; failures: string[]; samples: Sample[]; grew: Record<string, number> };

async function runOne(s: Scenario, base: Ctx): Promise<Result> {
  say(`[${s.name}] starting`);
  const started = performance.now();
  const clients: Postgres[] = [];
  let n = 0;
  const c: Ctx = {
    ...base,
    next: () => ++n,
    client: (o = {}) => {
      const p = new Postgres(base.url, o as never);
      clients.push(p);
      return p;
    },
  };
  const st: any = {};
  await s.setup?.(c, st);
  const warmup = Number(args.warmup);
  const rounds = Number(args.rounds);
  const until = Number(args.minutes) > 0 ? Date.now() + Number(args.minutes) * 60_000 : 0;
  const samples: Sample[] = [];
  const failures: string[] = [];
  let ops = 0;
  for (let round = 0; round < warmup + rounds || Date.now() < until; round++) {
    try {
      ops += await s.round(c, st);
    } catch (e) {
      failures.push(`round ${round}: ${String(e)}`);
    }
    const m = await s.measure(c, st).catch((e) => {
      failures.push(`measure ${round}: ${String(e)}`);
      return null;
    });
    if (m && round >= warmup) samples.push({ round, ops, seconds: Math.round((performance.now() - started) / 1000), value: m.value, series: m.series });
    if (round % 10 === 0 || round === warmup) say(`[${s.name}] round ${round + 1} ops=${ops} value=${m ? kb(m.value) : "n/a"} ${m ? JSON.stringify(Object.fromEntries(Object.entries(m.series).slice(0, 8))) : ""}`);
    if (samples.length >= 400) for (let i = samples.length - 1; i > 0; i -= 2) samples.splice(i, 1);
  }
  const xs = samples.map((x) => x.ops);
  const ys = samples.map((x) => x.value);
  const third = Math.max(2, Math.floor(samples.length / 3));
  const perOp = theilSen(xs, ys);
  const lastPerOp = theilSen(xs.slice(-third * 2), ys.slice(-third * 2));
  const first = median(ys.slice(0, third));
  const last = median(ys.slice(-third));
  const grew: Record<string, number> = {};
  if (samples.length >= 6) {
    const names = new Set(samples.flatMap((x) => Object.keys(x.series)));
    for (const k of names) {
      const d = median(samples.slice(-third).map((x) => x.series[k] ?? 0)) - median(samples.slice(0, third).map((x) => x.series[k] ?? 0));
      if (d !== 0) grew[k] = d;
    }
  }
  let finding: string | null = null;
  if (perOp > (s.perOp ?? 1) && lastPerOp > (s.perOp ?? 1) && last - first > (s.floor ?? 64 * 1024)) finding = `it grows ${perOp.toFixed(2)} B per op (${lastPerOp.toFixed(2)} in the last rounds), ${kb(last - first)} net`;
  const judged = await s.judge?.(samples, st);
  if (judged) finding = finding ? `${finding}; ${judged}` : judged;
  if (failures.length > samples.length / 3) finding = `${finding ? `${finding}; ` : ""}${failures.length} rounds failed; the first: ${failures[0]}`;
  await s.done?.(c, st).catch((e) => failures.push(`done: ${String(e)}`));
  await Promise.allSettled(clients.map((p) => p.end()));
  say(`[${s.name}] ${samples.length} rounds, ${ops} ops, ${Math.round((performance.now() - started) / 1000)} s; ${perOp.toFixed(3)} B/op (${lastPerOp.toFixed(3)} last), ${kb(first)} -> ${kb(last)}; moved: ${JSON.stringify(grew)}; ${failures.length} failed rounds${failures[0] ? `, the first: ${failures[0]}` : ""}`);
  if (finding) say(`[${s.name}] FINDING: ${finding}`);
  return { name: s.name, rounds: samples.length, ops, seconds: (performance.now() - started) / 1000, perOp, lastPerOp, first, last, finding, failures: failures.slice(0, 5), samples, grew };
}

if (args.list) {
  console.log(scenarios.map((s) => s.name).join("\n"));
  process.exit(0);
}
if (!baseUrl) throw new Error("--url or LEAK_PG names the server");
const root = new Postgres(baseUrl, { max: 2 });
await root.query(`drop database if exists ${DB} with (force)`);
await root.query(`create database ${DB}`);
const url = Object.assign(new URL(baseUrl), { pathname: `/${DB}` }).href;
const admin = new Postgres(url, { max: 4 });
await admin.query("create extension kyber");
await admin.query(`alter database ${DB} set kyber.rerun_max_share = 100`);
// A sentinel that keeps the worker from its idle exit.
const keep = new Postgres(url, { max: 2 });
await keep.query("create table lk_sentinel (id int primary key)");
const sentinel = await keep.watch("select id from lk_sentinel order by id", []);
const data = (await root.query<{ d: string }>("select current_setting('data_directory') as d"))[0]!.d;
const base: Ctx = { url, root, admin, data, next: () => 0, client: () => new Postgres(url) };
const wanted = args.scenarios ? args.scenarios.split(",") : scenarios.map((s) => s.name);
const results: Result[] = [];
for (const name of wanted) {
  const s = scenarios.find((x) => x.name === name);
  if (!s) throw new Error(`No scenario ${name}: ${scenarios.map((x) => x.name).join(", ")}`);
  if (name === "standby" && !args.standby) {
    say("[standby] skipped: it needs --standby");
    continue;
  }
  results.push(await runOne(s, base));
  if (args.out) writeFileSync(args.out, JSON.stringify(results, null, 1));
}
// Every client gone, every lease run out: nothing stays queued.
await sentinel.sync({ timeout: 300_000 }).catch(() => {});
let left = await server(admin);
for (const deadline = Date.now() + 90_000; left.undelivered_bytes! > 0 && Date.now() < deadline; left = await server(admin)) await sleep(1000);
say(`undelivered_bytes is ${left.undelivered_bytes} with every client gone, ${left.subscriptions} subscriptions, ${left.evictions} evictions in all`);
await sentinel.close();
await keep.end();
await admin.end();
await root.query(`drop database if exists ${DB} with (force)`);
await root.end();
const bad = results.filter((r) => r.finding);
if (left.undelivered_bytes! > 0) say(`FINDING: ${left.undelivered_bytes} undelivered bytes stayed in the area with every client gone`);
say(`${results.length} scenarios, ${bad.length} with findings${bad.length ? `: ${bad.map((r) => r.name).join(", ")}` : ""}`);
process.exit(bad.length || left.undelivered_bytes! > 0 ? 1 : 0);
