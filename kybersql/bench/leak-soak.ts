// Whether kybersql's own memory grows over a long life, and what each thing it holds costs. Each scenario runs in rounds that return to the same logical state, in one Node process, which forces a collection after each round and samples the heap, the memory outside it, and the handles that keep a process alive. Past a warm-up it fits a slope (Theil-Sen, per operation) to what the process holds, and the last rounds apart from the first, so that a linear leak, a cache that plateaus and noise read differently; the raw series goes to `--out`.
//
//   node --expose-gc kybersql/bench/leak-soak.ts --url <url> [--scenarios a,b] [--rounds 30] [--warmup 10] [--minutes <per scenario>] [--out <file.json>] [--snapshots <dir>] [--bin <postgres bin> --data <data dir>]
//
// The url names a throwaway server with kyber preloaded: this makes and drops the database kyber_leak_driver there, and `reconnect-restart` restarts the server (it needs --bin and --data, and is skipped without them). --minutes keeps each scenario going for that long, whatever --rounds says. With --snapshots, a scenario that finds growth writes two heap snapshots a round apart, and says which constructors grew between them. Exits nonzero on a finding.
//
// `costs` measures rather than judges: what a stalled reader holds per event, what a 10,000-row watch holds beyond a plain query's rows.
import { readFileSync, writeFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { getEventListeners } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import v8 from "node:v8";
import { Postgres, postgres, watchPages } from "../src/index.ts";
import type { LiveQuery } from "../src/index.ts";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    scenarios: { type: "string" },
    rounds: { type: "string", default: "30" },
    warmup: { type: "string", default: "10" },
    minutes: { type: "string", default: "0" },
    out: { type: "string" },
    snapshots: { type: "string" },
    bin: { type: "string" },
    data: { type: "string" },
    list: { type: "boolean", default: false },
  },
});
const collect = (globalThis as { gc?: () => void }).gc;
if (!collect) throw new Error("Run with node --expose-gc");
const DB = "kyber_leak_driver";
const baseUrl = args.url ?? process.env.LEAK_PG ?? "";
const say = (s: string) => console.log(`${new Date().toISOString().slice(11, 19)} ${s}`);
const kb = (n: number) => `${(n / 1024).toFixed(0)} kB`;
const LONG = 300_000;

// --- Measuring ---

type Sample = { round: number; ops: number; seconds: number; heap: number; external: number; buffers: number; rss: number; handles: number; extra?: Record<string, number> };

async function settle(): Promise<void> {
  for (let i = 0; i < 3; i++) {
    collect!();
    await new Promise((r) => setImmediate(r));
  }
}
const sample = async (round: number, ops: number, started: number, extra?: Record<string, number>): Promise<Sample> => {
  await settle();
  const m = process.memoryUsage();
  return { round, ops, seconds: Math.round((performance.now() - started) / 1000), heap: m.heapUsed, external: m.external, buffers: m.arrayBuffers, rss: m.rss, handles: process.getActiveResourcesInfo().length, ...(extra ? { extra } : {}) };
};
const median = (a: number[]) => {
  const s = [...a].sort((x, y) => x - y);
  return s.length ? s[Math.floor(s.length / 2)]! : 0;
};
function theilSen(xs: number[], ys: number[]): number {
  const slopes: number[] = [];
  for (let i = 0; i < xs.length; i++) for (let j = i + 1; j < xs.length; j++) if (xs[j]! > xs[i]!) slopes.push((ys[j]! - ys[i]!) / (xs[j]! - xs[i]!));
  return median(slopes);
}
type Fit = { perOp: number; lastPerOp: number; net: number; first: number; last: number };
function fit(samples: Sample[], value: (s: Sample) => number): Fit {
  const xs = samples.map((s) => s.ops);
  const ys = samples.map(value);
  const third = Math.max(2, Math.floor(samples.length / 3));
  const first = median(ys.slice(0, third));
  const last = median(ys.slice(-third));
  return { perOp: theilSen(xs, ys), lastPerOp: theilSen(xs.slice(-third * 2), ys.slice(-third * 2)), net: last - first, first, last };
}

/** Allocation sites a snapshot cannot name are named by constructor: self size and count per node name, from a snapshot's flat arrays. */
function byName(file: string): Map<string, { size: number; n: number }> {
  const snap = JSON.parse(readFileSync(file, "utf8")) as { snapshot: { meta: { node_fields: string[]; node_types: unknown[][] } }; nodes: number[]; strings: string[] };
  const fields = snap.snapshot.meta.node_fields;
  const width = fields.length;
  const type = fields.indexOf("type");
  const name = fields.indexOf("name");
  const self = fields.indexOf("self_size");
  const types = snap.snapshot.meta.node_types[type] as string[];
  const out = new Map<string, { size: number; n: number }>();
  for (let i = 0; i < snap.nodes.length; i += width) {
    const t = types[snap.nodes[i + type]!]!;
    const key = `${t}:${t === "string" || t === "concatenated string" || t === "sliced string" ? "" : snap.strings[snap.nodes[i + name]!]!.slice(0, 60)}`;
    const e = out.get(key) ?? { size: 0, n: 0 };
    e.size += snap.nodes[i + self]!;
    e.n++;
    out.set(key, e);
  }
  return out;
}
function diffSnapshots(a: string, b: string): string[] {
  const before = byName(a);
  const after = byName(b);
  const rows = [...after].map(([k, v]) => ({ k, size: v.size - (before.get(k)?.size ?? 0), n: v.n - (before.get(k)?.n ?? 0) }));
  rows.sort((x, y) => y.size - x.size);
  return rows.slice(0, 15).map((r) => `${r.k} ${kb(r.size)} (${r.n >= 0 ? "+" : ""}${r.n})`);
}

// --- Scenarios ---

type Ctx = { url: string; admin: Postgres; next(): number; client(o?: Record<string, unknown>): Postgres };
type Scenario = {
  name: string;
  /** What is held for a reason, in bytes per operation, and why: anything past it is a finding. */
  allowed?: { perOp: number; why: string };
  /** Below this growth over the whole run, nothing is called a finding: allocators step, and V8's code caches settle late. */
  floor?: number;
  setup?(c: Ctx, st: any): Promise<void>;
  round(c: Ctx, st: any): Promise<number>;
  done?(c: Ctx, st: any): Promise<void>;
  /** A number the scenario wants in the series. */
  extra?(st: any): Record<string, number>;
  needsServerControl?: boolean;
};

const table = async (c: Ctx, name: string, rows: number) => {
  await c.admin.query(`drop table if exists ${name}`);
  await c.admin.query(`create table ${name} (id int primary key, n int not null default 0, title text not null)`);
  await c.admin.query(`insert into ${name} select g, 0, 't' || g from generate_series(1, ${rows}) g`);
};
/** A Standard Query, fresh on each call to this: its decoders are objects of their own. */
const standardOne = (text: string) =>
  ({
    "~standard": {
      version: 1,
      vendor: "leak-soak",
      query: {
        dialect: "postgres",
        text,
        encode: (input: { id: number }) => [String(input.id)],
        decode: (rows: readonly (readonly (string | null)[])[]) => (rows[0] ? { id: Number(rows[0][0]), n: Number(rows[0][1]) } : null),
        columns: [
          { name: "id", decode: (x: string) => Number(x) },
          { name: "n", decode: (x: string) => Number(x) },
        ],
        output: (rows: readonly Record<string, unknown>[]) => rows[0] ?? null,
      },
    },
  }) as never;
const writes = async (w: Postgres, name: string, n: number, rows: number) => {
  for (let i = 0; i < n; i++) await w.query(`update ${name} set n = n + 1 where id = $1`, [1 + (i % rows)]);
};
/** A long-lived watch taking `perRound` single-row changes a round, however it reads them: what it holds must not follow the events. */
const longWatch = (name: string, rows: number, perRound: number, open: (c: Ctx, st: any, text: string) => Promise<LiveQuery<any>>, after?: (st: any) => number): Scenario => ({
  name,
  async setup(c, st) {
    st.t = name.replace(/\W/g, "_");
    await table(c, st.t, rows);
    st.w = c.client({ max: 2 });
    st.live = await open(c, st, `select id, n, title from ${st.t} order by id`);
  },
  async round(_c, st) {
    // A commit that changes every row: so many events a commit that a run reaches millions, and a value query has one row to change.
    for (let i = 0; i < perRound; i++) await st.w.query(`update ${st.t} set n = n + 1`);
    await st.live.sync({ timeout: LONG });
    return after ? after(st) : perRound * rows;
  },
  async done(_c, st) {
    await st.live.close();
    await st.reader;
    await st.sql?.end();
  },
});

const scenarios: Scenario[] = [
  {
    name: "page-churn",
    async setup(c, st) {
      await table(c, "lk_pages", 200);
      st.c = c.client({ max: 2 });
    },
    async round(_c, st) {
      const pages = await watchPages<{ id: number }>(5, ({ after, limit, watch }) =>
        st.c.watch("select id from lk_pages where id > $1 order by id limit $2", [after?.id ?? 0, limit], watch));
      try {
        await pages.loadMore();
        for (let i = 0; i < 36; i++) {
          if (!await pages.nextPage()) throw Error("page traversal stopped early");
        }
      } finally {
        await pages.close();
      }
      return 38;
    },
  },
  longWatch("watch-list-handlers", 100, 50, (c, st, text) => {
    st.seen = 0;
    return (st.c ??= c.client({ max: 2 })).watch(text, [], {
      key: (r: { id: number }) => r.id,
      onChanged: () => void st.seen++,
      onAdded: () => void st.seen++,
      onRemoved: () => void st.seen++,
      onValue: () => {},
    });
  }),
  longWatch("watch-value", 1, 500, (c, st) => {
    st.c ??= c.client({ max: 2 });
    return st.c.watch(standardOne(`select id, n from ${st.t} where id = $1`), { id: 1 } as never, {} as never) as never;
  }),
  longWatch("watch-iterator", 100, 50, async (c, st, text) => {
    st.c ??= c.client({ max: 2 });
    const live = await st.c.watch(text, [], { key: (r: { id: number }) => r.id });
    st.seen = 0;
    st.reader = (async () => {
      for await (const _ of live as AsyncIterable<unknown>) st.seen++;
    })();
    return live;
  }),
  longWatch("watch-batches", 100, 50, async (c, st, text) => {
    st.c ??= c.client({ max: 2 });
    const live: LiveQuery<any> = await st.c.watch(text, [], { key: (r: { id: number }) => r.id });
    st.seen = 0;
    st.reader = (async () => {
      for await (const _ of live.batches()) st.seen++;
    })();
    return live;
  }),
  {
    name: "churn-close",
    async setup(c, st) {
      await table(c, "lk_churn", 50);
      st.c = c.client({ max: 4 });
    },
    async round(c, st) {
      // Distinct parameters, then closed: a constant number live, and at the end of each batch none, so that the listener stops and starts as well.
      const lives = await Promise.all(Array.from({ length: 40 }, (_, i) => st.c.watch("select id, n from lk_churn where id = $1", [1 + ((c.next() + i) % 50)]) as Promise<LiveQuery<any>>));
      await Promise.all(lives.map((l) => l.close()));
      return 40;
    },
  },
  {
    name: "shared-join",
    async setup(c, st) {
      await table(c, "lk_shared", 20);
      st.c = c.client({ max: 4 });
      st.w = c.client({ max: 2 });
      // Held for the whole run, so that every handle of a round joins its subscription and catches up: what the subscription keeps for its handles must not follow them.
      st.anchor = await st.c.watch("select id, n from lk_shared order by id", [], { key: (r: { id: number }) => r.id });
    },
    async round(_c, st) {
      const lives = (await Promise.all(Array.from({ length: 40 }, () => st.c.watch("select id, n from lk_shared order by id", [], { key: (r: { id: number }) => r.id, onChanged() {} })))) as LiveQuery<any>[];
      await writes(st.w, "lk_shared", 5, 20);
      await Promise.all(lives.map((l) => l.sync({ timeout: LONG })));
      await Promise.all(lives.map((l) => l.close()));
      return 40;
    },
    async done(_c, st) {
      await st.anchor.close();
    },
  },
  {
    name: "shared-churn",
    async setup(c, st) {
      await table(c, "lk_shared_churn", 20);
      st.c = c.client({ max: 4 });
    },
    async round(_c, st) {
      // Forty handles of one statement, made together and closed together: one subscription made and let go each round.
      const lives = (await Promise.all(Array.from({ length: 40 }, () => st.c.watch("select id, n from lk_shared_churn order by id", [], { key: (r: { id: number }) => r.id })))) as LiveQuery<any>[];
      await Promise.all(lives.map((l) => l.close()));
      return 40;
    },
  },
  {
    name: "churn-using",
    async setup(c, st) {
      await table(c, "lk_using", 10);
      st.c = c.client({ max: 4 });
    },
    async round(_c, st) {
      for (let i = 0; i < 20; i++) {
        await using live = (await st.c.watch("select id, n from lk_using where id = $1", [1 + (i % 10)])) as LiveQuery<any>;
        await live.sync({ timeout: LONG }).catch(() => {});
      }
      return 20;
    },
  },
  {
    name: "churn-abort",
    async setup(c, st) {
      await table(c, "lk_abort", 10);
      st.c = c.client({ max: 4 });
    },
    async round(c, st) {
      // Aborted before it starts, as it starts, and after: each ends the live query, and no listener stays on the signal.
      const signal = new AbortController();
      const outcomes = await Promise.allSettled(
        Array.from({ length: 30 }, async (_, i) => {
          const a = new AbortController();
          if (i % 3 === 0) a.abort(new Error("before"));
          const opening: Promise<LiveQuery<any>> = st.c.watch("select id, n from lk_abort where id = $1", [1 + (c.next() % 10)], { signal: i % 3 === 1 ? a.signal : i % 3 === 2 ? signal.signal : a.signal });
          if (i % 3 === 1) setTimeout(() => a.abort(new Error("while")), i);
          return opening;
        }),
      );
      await sleep(1);
      signal.abort(new Error("after"));
      await Promise.allSettled(outcomes.map((o) => (o.status === "fulfilled" ? o.value.close() : undefined)));
      return 30;
    },
  },
  {
    name: "churn-refused",
    async setup(_c, st) {
      st.c = new Postgres(Object.assign(new URL(baseUrl), { pathname: `/${DB}` }).href, { max: 4 });
    },
    async round(c, st) {
      // Each fails where it fails: a parse, the observer, its first run.
      const texts = [`select from where ${c.next()}`, `select now() as t${c.next()}`, `select 1 / 0 as t${c.next()}`, `select * from no_such_${c.next()}`];
      await Promise.allSettled(texts.map((t) => (st.c as Postgres).watch(t, [])));
      return texts.length;
    },
    async done(_c, st) {
      await st.c.end();
    },
  },
  {
    // A result held, then an error from a later run: what the client rebuilt from the bodies must go with it.
    name: "fail-after-start",
    floor: 512 * 1024,
    async setup(c, st) {
      await c.admin.query("drop table if exists lk_fail");
      await c.admin.query("create table lk_fail (id int primary key, x int not null, pad text not null)");
      await c.admin.query("insert into lk_fail select g, 1, repeat('p', 200) from generate_series(1, 200) g");
      st.c = c.client({ max: 4 });
      st.w = c.client({ max: 1 });
    },
    async round(_c, st) {
      const lives: LiveQuery<any>[] = await Promise.all(Array.from({ length: 10 }, (_, i) => st.c.watch("select id, pad, 1 / x as v from lk_fail where id >= $1 order by id", [i]) as Promise<LiveQuery<any>>));
      await st.w.query("update lk_fail set x = 0 where id = 150");
      await Promise.allSettled(lives.map((l) => l.sync({ timeout: LONG })));
      await st.w.query("update lk_fail set x = 1 where id = 150");
      await Promise.all(lives.map((l) => l.close()));
      return 10;
    },
  },
  {
    name: "query-distinct-text",
    floor: 4 * 1024 * 1024,
    allowed: { perOp: 2000, why: "postgres.js keeps 2,000 statements' text and each connection 1,000 prepared, with a compiled row reader each; a run shorter than that many statements is still filling them" },
    async setup(c, st) {
      st.c = c.client({ max: 4 });
    },
    async round(c, st) {
      await Promise.all(Array.from({ length: 200 }, () => st.c.query(`select ${c.next()} as a, 'x' as b`)));
      return 200;
    },
    extra: () => ({}),
  },
  {
    name: "query-distinct-columns",
    floor: 4 * 1024 * 1024,
    allowed: { perOp: 4000, why: "kybersql's row builders keep a thousand shapes, then start over; postgres.js 2,000 statements" },
    async setup(c, st) {
      st.c = c.client({ max: 4 });
    },
    async round(c, st) {
      await Promise.all(Array.from({ length: 200 }, () => st.c.query(`select 1 as c${c.next()}`)));
      return 200;
    },
  },
  {
    name: "query-typed",
    async setup(c, st) {
      await table(c, "lk_typed", 10);
      st.c = c.client({ max: 4 });
    },
    async round(_c, st) {
      await Promise.all(Array.from({ length: 200 }, (_, i) => st.c.query(standardOne("select id, n from lk_typed where id = $1"), { id: 1 + (i % 10) })));
      return 200;
    },
  },
  {
    name: "query-errors",
    async setup(c, st) {
      st.c = c.client({ max: 4 });
    },
    async round(c, st) {
      await Promise.allSettled(
        Array.from({ length: 100 }, (_, i) =>
          i % 2 ? st.c.query("select 1 / $1::int", ["0"]) : st.c.query(`select * from no_such_table_${c.next() % 50}`),
        ),
      );
      return 100;
    },
  },
  {
    name: "transactions",
    async setup(c, st) {
      await table(c, "lk_tx", 10);
      st.c = c.client({ max: 4 });
    },
    async round(_c, st) {
      await Promise.allSettled(
        Array.from({ length: 40 }, async (_, i) => {
          await (st.c as Postgres).transaction(async (tx) => {
            await tx.query("update lk_tx set n = n + 1 where id = $1", [1 + (i % 10)]);
            await tx.transaction(async (inner) => {
              await inner.query("select 1");
              if (i % 3 === 0) throw new Error("the savepoint rolls back");
            }).catch(() => {});
            if (i % 5 === 0) throw new Error("the transaction rolls back");
          });
        }),
      );
      return 40;
    },
  },
  {
    // One signal for the process's life, across many calls: nothing may stay on it.
    name: "signal-shared",
    async setup(c, st) {
      st.c = c.client({ max: 4 });
      st.a = new AbortController();
    },
    async round(_c, st) {
      await Promise.all(Array.from({ length: 100 }, () => st.c.query("select 1 as a", [], { signal: st.a.signal })));
      const lives: LiveQuery<any>[] = await Promise.all(Array.from({ length: 10 }, (_, i) => st.c.watch("select $1::int as a", [i], { signal: st.a.signal })));
      await Promise.all(lives.map((l) => l.close()));
      const left = getEventListeners(st.a.signal, "abort").length;
      if (left !== 0) throw new Error(`${left} listeners stayed on the signal`);
      return 110;
    },
  },
  {
    name: "signal-aborted",
    async setup(c, st) {
      st.c = c.client({ max: 2 });
    },
    async round(_c, st) {
      await Promise.allSettled(
        Array.from({ length: 40 }, (_, i) => {
          const a = new AbortController();
          const q = st.c.query("select pg_sleep(0.01)", [], { signal: a.signal });
          if (i % 2) setTimeout(() => a.abort(new Error("stop")), 1);
          return q;
        }),
      );
      return 40;
    },
  },
  {
    // The client's connections killed under a live query, each round: it reconnects, and what stays must not follow the rounds.
    name: "reconnect-terminate",
    async setup(c, st) {
      await table(c, "lk_rec", 20);
      st.c = c.client({ max: 3, applicationName: "lk_rec" });
      st.lives = await Promise.all(Array.from({ length: 10 }, (_, i) => st.c.watch("select id, n from lk_rec where id = $1", [i + 1])));
    },
    async round(c, st) {
      await c.admin.query("select pg_terminate_backend(pid) from pg_stat_activity where application_name in ('lk_rec', 'kybersql live') and pid <> pg_backend_pid() and datname = current_database()");
      await st.c.query("update lk_rec set n = n + 1 where id = 1").catch(() => {});
      await Promise.allSettled(st.lives.map((l: LiveQuery<any>) => l.sync({ timeout: LONG })));
      return 1;
    },
    async done(_c, st) {
      await Promise.all(st.lives.map((l: LiveQuery<any>) => l.close()));
    },
  },
  {
    // The server restarted under live queries, with queries failing meanwhile.
    name: "reconnect-restart",
    needsServerControl: true,
    async setup(c, st) {
      await table(c, "lk_restart", 20);
      st.c = c.client({ max: 3 });
      st.lives = await Promise.all(Array.from({ length: 10 }, (_, i) => st.c.watch("select id, n from lk_restart where id = $1", [i + 1])));
    },
    async round(_c, st) {
      execFileSync(`${args.bin}/pg_ctl`, ["-D", args.data!, "-m", "fast", "-w", "stop"], { stdio: "ignore" });
      // Down for a while: every subscription and every statement meets a refused connection, again and again.
      await Promise.allSettled(Array.from({ length: 5 }, () => st.c.query("select 1")));
      await sleep(3000);
      await Promise.allSettled(Array.from({ length: 5 }, () => st.c.query("select 1")));
      execFileSync(`${args.bin}/pg_ctl`, ["-D", args.data!, "-w", "-l", `${args.data}.log`, "-o", `-p ${new URL(baseUrl).port} -k /tmp`, "start"], { stdio: "ignore", env: { ...process.env, LANG: "en_US.UTF-8" } });
      for (let i = 0; i < 100; i++) {
        if (await st.c.query("select 1").then(() => true, () => false)) break;
        await sleep(100);
      }
      await Promise.allSettled(st.lives.map((l: LiveQuery<any>) => l.sync({ timeout: LONG })));
      return 1;
    },
    async done(_c, st) {
      await Promise.all(st.lives.map((l: LiveQuery<any>) => l.close()));
    },
  },
  {
    // A client made, used and ended, over and over: nothing of it stays, no socket, no timer.
    name: "client-end",
    async setup(c) {
      await table(c, "lk_end", 10);
    },
    async round(c, st) {
      const before = process.getActiveResourcesInfo().length;
      for (let i = 0; i < 4; i++) {
        const sql = new Postgres(c.url, { max: 2 });
        await sql.query("select 1");
        const live = await sql.watch("select id from lk_end where id = $1", [1 + i]);
        if (i % 2) await live.close();
        await sql.end();
      }
      await sleep(5);
      st.handlesAfterEnd = process.getActiveResourcesInfo().length - before;
      return 4;
    },
    extra: (st) => ({ handlesAfterEnd: st.handlesAfterEnd ?? 0 }),
  },
  longWatch("drizzle-watch", 100, 50, async (c, st) => {
    const { drizzle } = await import("drizzle-orm/postgres-js");
    const { pgTable, integer, text } = await import("drizzle-orm/pg-core");
    const t = pgTable(st.t, { id: integer(), n: integer(), title: text() });
    st.sql = postgres(c.url, { max: 2 });
    return st.sql.watch(drizzle(st.sql).select().from(t).orderBy(t.id), { ordered: true });
  }),
  longWatch("compat-watch-list", 100, 50, async (c, st, text) => {
    st.sql = postgres(c.url, { max: 2, transform: postgres.camel, onnotice: () => {} });
    st.seen = 0;
    return st.sql.unsafe(text).watch({ key: (r: { id: number }) => r.id, onChanged: () => void st.seen++ });
  }),
  {
    // The postgres.js-compatible sql: live queries with typed parameters, started and closed, whose texts are cast where postgres.js types a value.
    name: "compat-churn",
    async setup(c, st) {
      await table(c, "lk_compat", 50);
      st.sql = postgres(c.url, { max: 4, onnotice: () => {} });
    },
    async round(c, st) {
      const lives = await Promise.all(
        Array.from({ length: 40 }, (_, i) => {
          const id = 1 + ((c.next() + i) % 50);
          return i % 2 ? st.sql`select id, n from lk_compat where id = ${id}`.watch() : st.sql`select id, n, ${new Date(id)} as at from lk_compat where id = ${id}`.watch();
        }),
      );
      await Promise.all(lives.map((l: LiveQuery<any>) => l.close()));
      return 40;
    },
    async done(_c, st) {
      await st.sql.end();
    },
  },
  {
    // Drizzle and Kysely selects built anew each round, as a request handler builds them: a decoder function and an alias made fresh, a count, and a Kysely client with a plugin of its own, each watched five times at once and closed. What they share a subscription through is held only while a live query holds it.
    name: "orm-churn",
    async setup(c, st) {
      await table(c, "lk_orm", 50);
      const { drizzle } = await import("drizzle-orm/postgres-js");
      const { pgTable, integer, text, alias } = await import("drizzle-orm/pg-core");
      const { sql: d, eq, lt } = await import("drizzle-orm");
      const { Kysely, CamelCasePlugin } = await import("kysely");
      const { PostgresJSDialect } = await import("kysely-postgres-js");
      const { liveQueries } = await import("../src/kysely.ts");
      st.sql = postgres(c.url, { max: 4, onnotice: () => {} });
      st.t = pgTable("lk_orm", { id: integer().primaryKey(), n: integer().notNull(), title: text().notNull() });
      st.db = drizzle(st.sql);
      st.kysely = new Kysely<any>({ dialect: new PostgresJSDialect({ postgres: st.sql }) });
      Object.assign(st, { d, eq, lt, alias, CamelCasePlugin, liveQueries });
    },
    async round(c, st) {
      const { t, db, d, eq, lt, alias } = st;
      const id = 1 + (c.next() % 50);
      const k = st.liveQueries(st.kysely.withPlugin(new st.CamelCasePlugin()));
      const lives = await Promise.all(
        Array.from({ length: 5 }, () => {
          const p = alias(t, "p");
          const label = d<string>`upper(${t.title})`.mapWith((v: string) => v.toLowerCase());
          return [
            st.sql.watch(db.select({ id: t.id, label, parent: p.id }).from(t).leftJoin(p, eq(p.id, t.n)).where(lt(t.id, id)).orderBy(t.id), { ordered: true }),
            st.sql.watch(db.$count(t, lt(t.id, id))),
            st.sql.watch(k.selectFrom("lk_orm").select(["id", "title as row_title"]).where("id", "<", id).orderBy("id"), { ordered: true }),
          ];
        }).flat(),
      );
      await Promise.all(lives.map((l: LiveQuery<any>) => l.close()));
      return lives.length;
    },
    async done(_c, st) {
      await st.sql.end();
    },
  },
  {
    // The postgres.js-compatible sql as an identity, each way it runs one: on a lane, with a signal on a connection of its own, in a transaction, on a reserved connection, as a cursor and as a batch.
    name: "compat-identity",
    async setup(c, st) {
      await table(c, "lk_compat_as", 10);
      st.sql = postgres(c.url, { max: 4, onnotice: () => {} });
      st.signal = new AbortController();
    },
    async round(c, st) {
      const as = st.sql.as({ settings: { "app.user": String(c.next() % 7) } });
      await Promise.all(Array.from({ length: 20 }, (_, i) => as`select id, current_setting('app.user') as who from lk_compat_as where id = ${1 + (i % 10)}`));
      await Promise.all(Array.from({ length: 5 }, () => as`select 1 as a`.signal(st.signal.signal)));
      await as.begin(async (tx: any) => {
        await tx`update lk_compat_as set n = n + 1 where id = 1`;
        await tx.savepoint(async (sp: any) => sp`select 1`).catch(() => {});
      });
      const r = await as.reserve();
      await r`select 1`;
      r.release();
      for await (const _ of as`select id from lk_compat_as`.cursor(4));
      await as.batch([as`select 1`, as`select 2`]);
      const live = await as`select id, n from lk_compat_as where id = ${1 + (c.next() % 10)}`.watch();
      await live.close();
      const left = getEventListeners(st.signal.signal, "abort").length;
      if (left !== 0) throw new Error(`${left} listeners stayed on the signal`);
      return 31;
    },
    async done(_c, st) {
      await st.sql.end();
    },
  },
];

// --- Costs: what each thing holds, measured once ---

async function heapNow(): Promise<number> {
  await settle();
  const m = process.memoryUsage();
  return m.heapUsed + m.external;
}
async function caughtUp(c: Ctx, name: string, row: { id: number; rows: number }, live: LiveQuery<any>, w: Postgres, writesN: number) {
  await writes(w, name, writesN, row.rows);
  await live.sync({ timeout: LONG });
}
async function costs(c: Ctx): Promise<Record<string, number>> {
  const out: Record<string, number> = {};
  await table(c, "lk_cost", 10_000);
  const sql = c.client({ max: 4 });
  const w = c.client({ max: 1 });
  const text = "select id, n, title from lk_cost order by id";
  const empty = await heapNow();
  // A plain read, for what a row is worth here.
  {
    const rows = await sql.query(text);
    out.plain_query_bytes_per_row = ((await heapNow()) - empty) / rows.length;
    rows.length = 0;
  }
  // What a live query keeps of the commits deliveries named, for awaitTxId: the latest thousand, each a string of its own.
  {
    const one = await sql.watch("select id, n from lk_cost where id = 1", []);
    const before = await heapNow();
    await caughtUp(c, "lk_cost", { id: 1, rows: 1 }, one, w, 1500);
    out.named_txids_bytes_per_live_query = (await heapNow()) - before;
    await one.close();
  }

  const base = await heapNow();
  const live = await sql.watch(text, [], { key: (r: { id: number }) => r.id });
  out.watch_10000_rows_bytes_per_row = ((await heapNow()) - base) / 10_000;
  await w.query("update lk_cost set n = n + 1 where id = 1");
  await live.sync({ timeout: LONG });
  out.watch_10000_rows_after_a_change_bytes_per_row = ((await heapNow()) - base) / 10_000;
  await w.query("update lk_cost set n = n + 1");
  await live.sync({ timeout: LONG });
  out.watch_10000_rows_after_every_row_changed_bytes_per_row = ((await heapNow()) - base) / 10_000;

  // A reader that stopped: it asked for an iterator, and took nothing more.
  const small = await sql.watch("select id, n, title from lk_cost where id <= 100 order by id", [], { key: (r: { id: number }) => r.id });
  {
    const stalled = small[Symbol.asyncIterator]();
    const before = await heapNow();
    await caughtUp(c, "lk_cost", { id: 1, rows: 100 }, small, w, 2000);
    out.stalled_iterator_bytes_per_event = ((await heapNow()) - before) / 2000;
    await stalled.return?.();
    await settle();
  }
  {
    const stalled = small.batches()[Symbol.asyncIterator]();
    const before = await heapNow();
    await caughtUp(c, "lk_cost", { id: 1, rows: 100 }, small, w, 2000);
    out.stalled_batches_100_rows_bytes_per_delivery = ((await heapNow()) - before) / 2000;
    await stalled.return?.();
    await settle();
  }
  await small.close();
  // The worst of them: a whole result held per delivery, however few rows changed.
  {
    const stalled = live.batches()[Symbol.asyncIterator]();
    const before = await heapNow();
    await caughtUp(c, "lk_cost", { id: 1, rows: 10_000 }, live, w, 50);
    out.stalled_batches_10000_rows_bytes_per_delivery = ((await heapNow()) - before) / 50;
    await stalled.return?.();
  }
  await live.close();
  return out;
}

// --- Running ---

type Result = { name: string; rounds: number; ops: number; seconds: number; heap: Fit; external: Fit; handles: Fit; finding: string | null; grew?: string[]; failures: string[]; samples: Sample[] };

async function runOne(s: Scenario, base: Ctx): Promise<Result> {
  say(`[${s.name}] starting`);
  const started = performance.now();
  const clients: Postgres[] = [];
  let n = 0;
  const c: Ctx = { ...base, next: () => ++n, client: (o = {}) => { const p = new Postgres(base.url, o as never); clients.push(p); return p; } };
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
    const x = await sample(round, ops, started, s.extra?.(st));
    if (round >= warmup) samples.push(x);
    if (round % 10 === 0 || round === warmup) say(`[${s.name}] round ${round + 1} ops=${ops} heap=${kb(x.heap)} external=${kb(x.external)} rss=${kb(x.rss)} handles=${x.handles}`);
    // Keeps the series a fixed size on a long run: every second sample goes, so a slope sees the whole of it.
    if (samples.length >= 400) for (let i = samples.length - 1; i > 0; i -= 2) samples.splice(i, 1);
  }
  const heap = fit(samples, (x) => x.heap + x.external);
  const external = fit(samples, (x) => x.external);
  const handles = fit(samples, (x) => x.handles);
  const limit = s.allowed?.perOp ?? 4;
  const floor = s.floor ?? 1024 * 1024;
  let finding: string | null = null;
  if (heap.perOp > limit && heap.lastPerOp > limit && heap.net > floor) finding = `the heap grows ${heap.perOp.toFixed(1)} B per op (${heap.lastPerOp.toFixed(1)} in the last rounds), ${kb(heap.net)} net`;
  if (handles.net > 4) finding = `${finding ? `${finding}; ` : ""}${handles.net} more handles than the warm-up left`;
  if (failures.length > samples.length / 3) finding = `${finding ? `${finding}; ` : ""}${failures.length} rounds failed; the first: ${failures[0]}`;
  const res: Result = { name: s.name, rounds: samples.length, ops: samples.length > 1 ? samples.at(-1)!.ops - samples[0]!.ops : 0, seconds: (performance.now() - started) / 1000, heap, external, handles, finding, failures: failures.slice(0, 5), samples };
  if (finding && args.snapshots) {
    const a = v8.writeHeapSnapshot(`${args.snapshots}/${s.name}-a.heapsnapshot`);
    for (let i = 0; i < 10; i++) await s.round(c, st);
    await settle();
    const b = v8.writeHeapSnapshot(`${args.snapshots}/${s.name}-b.heapsnapshot`);
    res.grew = diffSnapshots(a, b);
  }
  await s.done?.(c, st).catch((e) => failures.push(`done: ${String(e)}`));
  await Promise.allSettled(clients.map((p) => p.end()));
  say(`[${s.name}] ${res.rounds} rounds, ${res.ops} ops, ${Math.round(res.seconds)} s; heap+external ${heap.perOp.toFixed(1)} B/op (${heap.lastPerOp.toFixed(1)} last), ${kb(heap.first)} -> ${kb(heap.last)}; external ${kb(external.net)}; handles ${handles.first} -> ${handles.last}; ${failures.length} failed rounds`);
  if (res.grew) for (const g of res.grew) say(`[${s.name}]   grew: ${g}`);
  if (finding) say(`[${s.name}] FINDING: ${finding}`);
  return res;
}

if (args.list) {
  console.log(["costs", ...scenarios.map((s) => s.name)].join("\n"));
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
const base: Ctx = { url, admin, next: () => 0, client: () => new Postgres(url) };
const wanted = args.scenarios ? args.scenarios.split(",") : ["costs", ...scenarios.map((s) => s.name)];
const results: Result[] = [];
let measured: Record<string, number> | undefined;
const save = () => {
  if (args.out) writeFileSync(args.out, JSON.stringify({ costs: measured, results }, null, 1));
};
if (wanted.includes("costs")) {
  const clients: Postgres[] = [];
  measured = await costs({ ...base, client: (o = {}) => { const p = new Postgres(url, o as never); clients.push(p); return p; } });
  await Promise.allSettled(clients.map((p) => p.end()));
  for (const [k, v] of Object.entries(measured)) say(`[costs] ${k}: ${Math.round(v)}`);
  save();
}
for (const name of wanted.filter((w) => w !== "costs")) {
  const s = scenarios.find((x) => x.name === name);
  if (!s) throw new Error(`No scenario ${name}: ${scenarios.map((x) => x.name).join(", ")}`);
  if (s.needsServerControl && (!args.bin || !args.data)) {
    say(`[${s.name}] skipped: it needs --bin and --data`);
    continue;
  }
  results.push(await runOne(s, base));
  save();
}
// After everything, the worker's side of what those clients left: every lease runs out, and nothing stays queued for them.
await sleep(1000);
const server = JSON.parse(((await admin.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0]!.s) as { undelivered_bytes: number; subscriptions: number };
say(`the worker holds ${server.subscriptions} subscriptions and ${server.undelivered_bytes} undelivered bytes after the clients ended; a lease lapses after 60 s`);
await admin.end();
await root.query(`drop database if exists ${DB} with (force)`);
await root.end();
const bad = results.filter((r) => r.finding);
say(`${results.length} scenarios, ${bad.length} with findings${bad.length ? `: ${bad.map((r) => r.name).join(", ")}` : ""}`);
process.exit(bad.length ? 1 : 0);
