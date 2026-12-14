// What watching a Drizzle or Kysely select costs beside the same SQL written by hand: the time to its first result, the time from a commit that changes every row to the delivery, the heap each live query holds, and how many subscriptions the same select takes when it is built anew for each watch, as a request handler builds it. KYBER_BENCH_PG names a database with kyber created and preloaded; this makes and drops the table bench_orm there.
//
//   node --expose-gc kybersql/bench/orm.ts [rows] [starts] [commits] [watches]      (1000 200 100 300)
//
// KYBER_BENCH_OUT=<file> writes every sample there as JSON. Each measure runs one kind of query at a time, so that no other live query shares the worker, and the start times interleave the kinds, so that the server's warming reaches them alike. A kind this tree cannot watch (a relational query or a count before they were taken) prints as such.
import { asc, eq, lte, relations } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { integer, pgTable, text } from "drizzle-orm/pg-core";
import { CamelCasePlugin, Kysely } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import { writeFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../src/index.ts";
import { liveQueries } from "../src/kysely.ts";

const url = process.env.KYBER_BENCH_PG ?? "";
if (!url) throw new Error("KYBER_BENCH_PG names a database with kyber created and preloaded");
const [rows, starts, commits, watches] = [1000, 200, 100, 300].map((d, i) => Number(process.argv[2 + i] ?? d));
const collect = (globalThis as { gc?: () => void }).gc;
if (!collect) throw new Error("Run with node --expose-gc");

const bench = pgTable("bench_orm", { id: integer().primaryKey(), n: integer().notNull(), title: text().notNull() });
const benchRelations = relations(bench, () => ({}));
type Database = { benchOrm: { id: number; n: number; title: string } };

const sql = postgres(url, { max: 4, onnotice: () => {} });
const admin = postgres(url, { max: 1, onnotice: () => {} });
const db = drizzle(sql, { schema: { bench, benchRelations } });
const ky = liveQueries(new Kysely<Database>({ dialect: new PostgresJSDialect({ postgres: sql }), plugins: [new CamelCasePlugin()] }));
const server = async () => JSON.parse((await admin`select kyber.server() as s`)[0]!.s) as { subscriptions: number };
const settle = async (n: number) => {
  for (let t = 0; t < 1000 && (await server()).subscriptions !== n; t++) await sleep(10);
};

type Live = { close(): Promise<void>; sync(): Promise<void>; data: unknown };
// watch(n) reads the rows with id <= n; one(n) reads the row with id = n.
type Kind = { name: string; watch(n: number): Promise<Live | void>; one(n: number): Promise<Live | void> };
// A kind an older tree refuses, by a throw or a rejection, prints why and is left out.
const refusals = new Map<string, string>();
const tryWatch = (name: string, open: () => Promise<any>): Promise<Live | void> => {
  const refused = (e: unknown) => void refusals.set(name, String((e as Error).message ?? e).slice(0, 160));
  try {
    return open().catch(refused);
  } catch (e) {
    return Promise.resolve(refused(e));
  }
};
const kinds: Kind[] = [
  {
    name: "SQL",
    watch: (n) => sql.watch`select id, n, title from bench_orm where id <= ${n} order by id`,
    one: (n) => sql.watch`select id, n, title from bench_orm where id = ${n} order by id`,
  },
  {
    name: "Drizzle select",
    watch: (n) => sql.watch(db.select().from(bench).where(lte(bench.id, n)).orderBy(bench.id), { ordered: true }),
    one: (n) => sql.watch(db.select().from(bench).where(eq(bench.id, n)).orderBy(bench.id), { ordered: true }),
  },
  {
    name: "Drizzle findMany",
    watch: (n) => tryWatch("Drizzle findMany", () => sql.watch(db.query.bench.findMany({ where: lte(bench.id, n), orderBy: [asc(bench.id)] }) as never, { ordered: true } as never)),
    one: (n) => tryWatch("Drizzle findMany", () => sql.watch(db.query.bench.findMany({ where: eq(bench.id, n), orderBy: [asc(bench.id)] }) as never, { ordered: true } as never)),
  },
  {
    name: "Drizzle $count",
    watch: (n) => tryWatch("Drizzle $count", () => sql.watch(db.$count(bench, lte(bench.id, n)) as never)),
    one: (n) => tryWatch("Drizzle $count", () => sql.watch(db.$count(bench, eq(bench.id, n)) as never)),
  },
  {
    name: "Kysely, CamelCasePlugin",
    watch: (n) => sql.watch(ky.selectFrom("benchOrm").select(["id", "n", "title"]).where("id", "<=", n).orderBy("id"), { ordered: true }),
    one: (n) => sql.watch(ky.selectFrom("benchOrm").select(["id", "n", "title"]).where("id", "=", n).orderBy("id"), { ordered: true }),
  },
];

const quantile = (xs: number[], q: number) => {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor(q * s.length))]!;
};
const ms = (x: number) => x.toFixed(2);

await admin`drop table if exists bench_orm`;
await admin`create table bench_orm (id int primary key, n int not null default 0, title text not null)`;
await admin`insert into bench_orm select i, 0, 'row ' || i from generate_series(1, ${rows}) i`;
await admin`analyze bench_orm`;
const usable: Kind[] = [];
for (const kind of kinds) {
  const live = await kind.watch(1);
  if (!live) {
    console.log(`${kind.name}: not watchable on this tree: ${refusals.get(kind.name)}`);
    continue;
  }
  await live.close();
  usable.push(kind);
}

console.log(`\nTime to the first result of 100 rows, ${starts} starts each, interleaved (ms)`);
const startTimes = new Map(usable.map((k) => [k.name, [] as number[]]));
for (let i = 0; i < starts; i++) {
  for (const kind of usable) {
    const t = performance.now();
    const live = (await kind.watch(100))!;
    startTimes.get(kind.name)!.push(performance.now() - t);
    await live.close();
  }
}
for (const [name, xs] of startTimes) console.log(`  ${name.padEnd(24)} p50 ${ms(quantile(xs, 0.5))}  p95 ${ms(quantile(xs, 0.95))}  p99 ${ms(quantile(xs, 0.99))}`);
await settle(0);

console.log(`\nFrom a commit that changes all ${rows} rows to its delivery, ${commits} commits each, in two passes, the second in reverse order: wall time p50, p95 and p99 (ms) of both, and this process's CPU per delivery (ms)`);
const delivery = new Map(usable.map((k) => [k.name, { xs: [] as number[], cpu: 0 }]));
for (const kind of [...usable, ...[...usable].reverse()]) {
  // Each kind's commits leave 100,000 dead rows: the next kind starts from a vacuumed table.
  await admin`vacuum analyze bench_orm`;
  const live = (await kind.watch(rows))!;
  const got = delivery.get(kind.name)!;
  for (let i = 0; i < commits; i++) {
    await admin`update bench_orm set n = n + 1`;
    const t = performance.now();
    const c = process.cpuUsage();
    await live.sync();
    const used = process.cpuUsage(c);
    got.xs.push(performance.now() - t);
    got.cpu += used.user + used.system;
  }
  await live.close();
  await settle(0);
}
for (const [name, { xs, cpu }] of delivery) console.log(`  ${name.padEnd(24)} p50 ${ms(quantile(xs, 0.5))}  p95 ${ms(quantile(xs, 0.95))}  p99 ${ms(quantile(xs, 0.99))}  cpu ${ms(cpu / xs.length / 1000)}`);

console.log(`\nHeap per live query: three steps of ${watches} more live queries of one row each, each its own subscription, the median step (bytes)`);
const heapSteps = new Map<string, number[]>();
const heap = () => {
  for (let i = 0; i < 3; i++) collect();
  return process.memoryUsage().heapUsed;
};
for (const kind of usable) {
  const lives: (Live | void)[] = [];
  const steps: number[] = [];
  let last = heap();
  for (let step = 0; step < 3; step++) {
    lives.push(...(await Promise.all(Array.from({ length: watches }, (_, i) => kind.one(step * watches + i + 1)!))));
    const now = heap();
    steps.push((now - last) / watches);
    last = now;
  }
  await Promise.all(lives.map((l) => l!.close()));
  await settle(0);
  heapSteps.set(kind.name, steps);
  console.log(`  ${kind.name.padEnd(24)} ${quantile(steps, 0.5).toFixed(0)}  (steps ${steps.map((x) => x.toFixed(0)).join(", ")})`);
}

const subscriptionCounts = new Map<string, number>();
console.log(`\nSubscriptions for the same select, built anew for each of 100 watches`);
for (const kind of usable) {
  const lives = await Promise.all(Array.from({ length: 100 }, () => kind.watch(100)!));
  await sleep(200);
  const { subscriptions } = await server();
  await Promise.all(lives.map((l) => l.close()));
  await settle(0);
  subscriptionCounts.set(kind.name, subscriptions);
  console.log(`  ${kind.name.padEnd(24)} ${subscriptions}`);
}

// KYBER_BENCH_OUT keeps every sample, so that runs can be pooled.
if (process.env.KYBER_BENCH_OUT)
  writeFileSync(
    process.env.KYBER_BENCH_OUT,
    JSON.stringify({ start: Object.fromEntries(startTimes), delivery: Object.fromEntries(delivery), heap: Object.fromEntries(heapSteps), subscriptions: Object.fromEntries(subscriptionCounts) }),
  );
await admin`drop table bench_orm`;
await sql.end();
await admin.end();
