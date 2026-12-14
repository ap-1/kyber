// A fuzz of statements on the delta path across table layouts: keys of many types, their index's column order against their numbers, a dropped column, stored and virtual generated columns, columns added with a default, each replica identity. After each round of transactions every result must equal a fresh run. It found what the oracle's fixed statements did not.
//
//   FUZZ_PG=postgres://… [FUZZ_SHAPE=table|partitioned|view|function|call|own|window] env -u NODE_COMPAT nub bench/delta-fuzz.ts <seed> <rounds>
//
// Up to twelve of the statements are live feeds too, on the primary: one with an ORDER BY, which ends with the key, loads a few pages and holds a prefix of a fresh run; one with none loads every row and holds them as a multiset.
// FUZZ_PG names a server with kyber preloaded; it makes and drops a database of its own. A seed picks one layout. FUZZ_SHAPE makes the table one partitioned by hash of its key's first column, or has the statements read it through a view, or through a SQL function Postgres inlines, or makes each statement a SQL function whose body it is, watched as a call alone (`select * from c1()`), as a function server sends one, or has each statement call PL/pgSQL functions of the database's own, one reading another table and one that runs SET and says whether it found another identity's, each statement watched under two identities that share its plan. It exits nonzero on a difference.
// KYBER_TEST_LIVE names a physical standby for the subscriptions and worker counts.
import assert from "node:assert/strict";
import { sql as d } from "drizzle-orm";
import { integer, jsonb, pgTable, text } from "drizzle-orm/pg-core";
import { drizzle } from "drizzle-orm/postgres-js";
import { Kysely, sql as k } from "kysely";
import { PostgresJSDialect } from "kysely-postgres-js";
import postgres, { type LiveFeed, Postgres, watchPages } from "../src/index.ts";
import { liveQueries } from "../src/kysely.ts";
import { standbyFor } from "../test/standby.ts";

const base = process.env.FUZZ_PG;
if (!base) throw new Error("FUZZ_PG names no server");
const dbUrl = (name: string) => Object.assign(new URL(base), { pathname: "/" + name }).href;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const J = (x: unknown) => JSON.stringify(x, (_, v) => (typeof v === "bigint" ? `${v}n` : v instanceof Date ? v.toISOString() : v));
const server = async (db: Postgres) => JSON.parse(((await db.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Record<string, number>;
const freshDb = async (name: string) => {
  const admin = new Postgres(base, { max: 1 });
  await admin.query(`drop database if exists ${name} with (force)`);
  await admin.query(`create database ${name}`);
  // What is held against a fresh run is the path's own work: no change is run on probation, and no scrub repairs a result first.
  await admin.query(`alter database ${name} set kyber.delta_probation = 0`);
  await admin.query(`alter database ${name} set kyber.delta_scrub_share = 0`);
  await admin.end();
  const db = new Postgres(dbUrl(name), { max: 6, ...(replica && { watchUrl: replica.url }) });
  await db.query("create extension kyber");
  return db;
};
const seed = Number(process.argv[2] ?? 1);
const rounds = Number(process.argv[3] ?? 40);
let s = seed >>> 0;
const rnd = (n: number) => { s = (s * 1664525 + 1013904223) >>> 0; return Math.floor((s / 4294967296) * n); };
const pick = <T,>(a: readonly T[]): T => a[rnd(a.length)]!;
for (let i = 0; i < 8; i++) rnd(2);
const maybe = (p: number) => rnd(1000) < p * 1000;
const replica = standbyFor(dbUrl(`kyber_fuzz_${seed}`));
const db = await freshDb(`kyber_fuzz_${seed}`);
await db.query("create type mood as enum ('sad', 'ok', 'happy')");
// A server built without ICU, as the sanitized builds of the hunt are, refuses ICU's collations: then sv is the C library's, and ci a copy of "C", so a key that compares unequal bytes equal is not fuzzed there, and the run says so.
const icu = await db.query("create collation sv (provider = icu, locale = 'sv-SE')").then(() => true, (e: Error) => { if (!/ICU is not supported/.test(e.message)) throw e; return false; });
if (icu) await db.query("create collation ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)");
else {
  console.log("no ICU in this build: sv is the C library's sv_SE, ci is \"C\"");
  await db.query("create collation sv (provider = libc, locale = 'sv_SE.UTF-8')").catch(() => db.query('create collation sv from "C"'));
  await db.query('create collation ci from "C"');
}
await db.query("create domain posint as int check (value > 0)");
const keyKinds = [
  { def: "k int primary key", keys: ["k"], val: (i: number) => `${i}`, order: ["k"] },
  { def: "k text collate \"C\" primary key", keys: ["k"], val: (i: number) => `'k${i}'`, order: ["k"] },
  { def: "k text collate ci primary key", keys: ["k"], val: (i: number) => `'k${i}'`, order: ["k"] },
  { def: "k numeric primary key", keys: ["k"], val: (i: number) => `${i}.0`, order: ["k"] },
  { def: "k1 int, k2 text, primary key (k2, k1)", keys: ["k1", "k2"], val: (i: number) => `${i}, 'x${i}'`, order: ["k1", "k2"] },
  { def: "k1 int, k2 int, primary key (k1, k2)", keys: ["k1", "k2"], val: (i: number) => `${i}, ${i * 7}`, order: ["k1", "k2"] },
] as const;
const moreKeys = [
  { def: "k2 text, k1 int, primary key (k1, k2)", keys: ["k1", "k2"], val: (i: number) => `${i}, 'x${i}'`, order: ["k1", "k2"] },
  { def: "k1 int, gone text, k2 int, primary key (k2, k1)", keys: ["k1", "k2"], val: (i: number) => `${i}, ${i * 7}`, order: ["k1", "k2"] },
  { def: "k uuid primary key", keys: ["k"], val: (i: number) => `'00000000-0000-0000-0000-${String(i).padStart(12, "0")}'`, order: ["k"] },
  { def: "k bytea primary key", keys: ["k"], val: (i: number) => `'\\x${(i + 0x1000).toString(16)}'`, order: ["k"] },
  { def: "k posint primary key", keys: ["k"], val: (i: number) => `${i}`, order: ["k"] },
  { def: "k char(8) primary key", keys: ["k"], val: (i: number) => `'c${i}'`, order: ["k"] },
  { def: "k timestamptz primary key", keys: ["k"], val: (i: number) => `'2024-01-01 00:00:00+00'::timestamptz + ${i} * interval '1 minute'`, order: ["k"] },
  { def: "k date primary key", keys: ["k"], val: (i: number) => `'2024-01-01'::date + ${i}`, order: ["k"] },
  { def: "k float8 primary key", keys: ["k"], val: (i: number) => `${i}.5`, order: ["k"] },
];
const allKeys = [...keyKinds, ...moreKeys] as readonly { def: string; keys: readonly string[]; val: (i: number) => string; order: readonly string[] }[];
const kk = allKeys[seed % allKeys.length]!;
const shape = process.env.FUZZ_SHAPE ?? "table";
// A partitioned table's replica identity is each partition's own: this sets it on each.
const ident = pick(shape === "partitioned" ? ["", "", "full"] : ["", "", "", "alter table t replica identity full", "using"]);
const pg18 = Number(((await db.query<{ v: string }>("select current_setting('server_version_num') as v")) as [{ v: string }])[0].v) >= 180000;
await db.query(`create table t (${kk.def}, owner int not null, i int, f float8, n numeric, tx text, tsv text collate sv, tci text collate ci, c char(3), m mood, big text, d date, ts timestamptz, gen int generated always as (i * 2) stored, j jsonb, arr int[], p posint, b bool, y bytea)${shape === "partitioned" ? ` partition by hash (${kk.keys[0]})` : ""}`);
if (shape === "partitioned") for (let r = 0; r < 3; r++) await db.query(`create table t_${r} partition of t for values with (modulus 3, remainder ${r})`);
await db.query("create index on t (owner)");
await db.query("create index on t (tx)");
await db.query("create index on t (owner, i)");
if (ident === "using") { await db.query(`create unique index tu on t (${[...kk.keys].reverse().join(", ")})`); await db.query("alter table t replica identity using index tu"); }
else if (ident === "full") for (const r of ["t", "t_0", "t_1", "t_2"]) await db.query(`alter table ${r} replica identity full`);
else if (ident) await db.query(ident);
if (kk.def.includes("gone")) await db.query("alter table t drop column gone");
await db.query("alter table t add column st int generated always as (coalesce(i, 0) * 2) stored");
if (pg18) await db.query("alter table t add column vt int generated always as (coalesce(i, 0) * 3) virtual");
const big = () => `(select string_agg(md5(g::text || ${rnd(1000)}), '') from generate_series(1, 300) g)`;
const vals = {
  owner: () => `${rnd(6)}`, i: () => pick(["null", `${rnd(20) - 5}`]), f: () => pick(["null", "'NaN'", "'-0'", "0", "1.5", "'Infinity'", `${rnd(10)}`]), n: () => pick(["null", "1", "1.0", "1.00", "'NaN'", `${rnd(10)}.5`]),
  tx: () => pick(["null", "''", "'a'", "'B'", "'é'", `'t${rnd(5)}'`]), tsv: () => pick(["null", "'ä'", "'z'", "'a'", "'å'"]), tci: () => pick(["null", "'a'", "'A'", "'b'", "'B'"]), c: () => pick(["null", "'a'", "'a  '", "'bc'"]), m: () => pick(["null", "'sad'", "'ok'", "'happy'"]),
  big: () => pick(["null", "'s'", big()]), d: () => pick(["null", "'2024-01-01'", "'infinity'", "'0044-03-15 BC'", `'2024-02-${10 + rnd(9)}'`]), ts: () => pick(["null", "'2024-01-01 00:00:00+00'", "'2024-06-01 12:30:00+05'", "'infinity'"]),
  j: () => pick(["null", "'{}'", "'{\"b\":1,\"a\":[1,2]}'"]), arr: () => pick(["null", "'{}'", "'{1,null}'", "'{3}'"]), p: () => pick(["null", "1", "5"]), b: () => pick(["null", "true", "false"]), y: () => pick(["null", "'\\x00ff'", "''"]),
} as Record<string, () => string>;
const cols = Object.keys(vals);
let nextId = 1000;
const ins = (i: number) => { const names = ["owner", ...cols.filter((c) => c !== "owner" && maybe(0.8))]; return `insert into t (${kk.keys.join(", ")}, ${names.join(", ")}) values (${kk.val(i)}, ${names.map((c) => vals[c]!()).join(", ")}) on conflict do nothing`; };
for (let i = 1; i <= 200; i++) await db.query(ins(i));
await db.query("alter table t add column dflt text default 'was missing'");
await db.query("alter table t add column dfln int default 7");
await db.query("analyze t");
if (shape === "view") await db.query(`create view v ${maybe(0.5) ? "with (security_barrier) " : ""}as select * from t where coalesce(i, 0) > -100`);
if (shape === "function") await db.query(`create function f(lo int) returns setof t language sql stable as $$ select * from t where coalesce(i, 0) > lo $$`);
// Functions of the database's own, which a probe runs for one query's keys alone: one pure, one reading a table beside t, which some writes change, and one that sets a placeholder through SET in a volatile function and says whether it found another identity's on entry.
if (shape === "own") {
  await db.query("create table lk (owner int primary key, label text)");
  await db.query("insert into lk select g, 'L' || g from generate_series(0, 6) g");
  await db.query("create function ownf(x int) returns int language plpgsql stable as $$ begin return x + 1; end $$");
  await db.query("create function ownq(x int) returns boolean language plpgsql stable as $$ begin return coalesce(x, 0) % 2 = 0; end $$");
  await db.query("create function ownl(o int) returns text language plpgsql stable as $$ begin return (select label from lk where lk.owner = o); end $$");
  await db.query("create function ownset(who text) returns void language plpgsql volatile as $$ begin execute format('set app.marker = %L', who); end $$");
  await db.query(`create function ownleak(x int) returns text language plpgsql stable as $$
    declare
      who text := coalesce(current_setting('app.who', true), '');
      m text := coalesce(current_setting('app.marker', true), '');
    begin
      perform ownset(who);
      return case when m in ('', who) then 'ok' else 'saw ' || m end;
    end $$`);
}
const own = { exprs: ["ownf(i)", "ownl(owner)", "ownleak(i)", "ownf(owner) * 2"], quals: ["ownq(i)", "ownl(owner) is not null", "ownf(i) > 3", "ownleak(i) = 'ok'"] };
// Half the seeds name the function's argument: the planner makes a call positional before it inlines it.
const from = shape === "view" ? "v" : shape === "function" ? (seed % 2 ? "f(lo => -100)" : "f(-100)") : "t";
const exprs = ["st + 1", "dfln + 1", "upper(dflt)", ...(pg18 ? ["vt + 1"] : []), "i + 1", "upper(tx)", "coalesce(tx, 'none')", "nullif(i, 3)", "case when i > 3 then 'big' when i is null then 'null' else 'small' end", "greatest(i, 3)", "i::text", "f::text", "n::text", "array[i, 5]", "length(big)", "md5(big)", "tx || '-'", "i is null", "not b", "lower(tci)", "m::text", "d::text", "ts::text", "(i * 2)::float8", "abs(i)", "j::text", "left(tx, 1)"];
const sortable = ["st", "dflt", "dfln", ...(pg18 ? ["vt"] : []), "i", "f", "n", "tx", "tsv", "tci", "c", "m", "d", "ts", "gen", "b", "arr", "p"];
const quals = ["owner > -1 and owner <= 2", "i >= -2 and i < 3", "st >= 0", "dfln = 7", "dflt = 'was missing'", ...(pg18 ? ["vt > 0"] : []), "i > 2", "i <= 5", "i is null", "i is not null", "f >= 0", "f = 0", "n > 1", "n = 1", "tx > 'B'", "tx = 'a'", "tx <> 'a'", "tsv < 'b'", "tci = 'a'", "c = 'a'", "m >= 'ok'", "b", "not b", "b is true", "gen > 2", "p > 1", "d >= '2024-01-01'", "ts >= '2024-01-01'", "i = any('{1,2,3}')", "i in (1, 2)", "tx is distinct from 'a'", "coalesce(i, 0) = 0"];
const where = () => {
  const w: string[] = [];
  const k = rnd(5);
  if (k === 0) w.push(`owner = ${rnd(6)}`); else if (k === 1) w.push(`owner in (${rnd(3)}, ${3 + rnd(3)})`); else if (k === 2) w.push(`owner >= ${rnd(4)}`); else if (k === 3) w.push(`tx = 't${rnd(5)}'`);
  while (maybe(0.4)) w.push(pick(quals));
  if (shape === "own" && maybe(0.5)) w.push(pick(own.quals));
  return w;
};
const stmt = () => {
  const targets: string[] = [...kk.keys];
  const shown: string[] = [];
  for (const c of sortable) if (maybe(0.25)) { targets.push(c); shown.push(c); }
  let e = 0;
  while (maybe(0.3)) targets.push(`${pick(exprs)} as e${e++}`);
  if (shape === "own") targets.push(`${pick(own.exprs)} as e${e++}`);
  if (shape === "window") {
    const frame = pick(["rows", "groups", "range"]);
    const order = frame === "rows" ? `i, ${kk.order.join(", ")}` : "i";
    targets.push("owner", `sum(i) over (partition by owner order by ${order} ${frame} between ${rnd(4)} preceding and ${rnd(4)} following) as moving`);
    targets.push(`row_number() over (partition by owner order by i desc, ${kk.order.join(", ")}) as rn`);
  }
  if (maybe(0.2)) targets.push("big");
  const order: string[] = [];
  for (const c of shown) if (maybe(0.4)) order.push(`${c}${pick(["", " desc"])}${pick(["", " nulls first", " nulls last"])}`);
  const w = where();
  order.push(...kk.keys.map((c) => `${c}${pick(["", " desc"])}`));
  if (maybe(0.15) && order.length > 1) order.reverse();
  const lim = maybe(0.3) ? ` limit ${pick(["1", "2", "3", "7"])}` : "";
  // No ORDER BY, and so no LIMIT: a multiset, held against a fresh run as one.
  if (maybe(0.3)) return `select ${targets.join(", ")} from ${from} ${w.length ? "where " + w.join(" and ") : ""}`;
  return `select ${targets.join(", ")} from ${from} ${w.length ? "where " + w.join(" and ") : ""} order by ${order.join(", ")}${lim}`;
};
const singles = () => {
  const i = 1 + rnd(200);
  if (kk.keys.length === 1) { const v = kk.val(i); return pick([`select owner, i, tx from t where ${kk.keys[0]} = ${v}`, `select * from t where ${kk.keys[0]} = ${v} limit 1`, `select i from t where ${kk.keys[0]} = ${v}`]); }
  const [a, b] = kk.val(i).split(", ");
  return pick([`select owner, i from t where ${kk.keys[0]} = ${a} and ${kk.keys[1]} = ${b}`, `select i from t where ${kk.keys[1]} = ${b} and ${kk.keys[0]} = ${a} limit 1`, `select ${kk.keys[0]}, i from t where ${kk.keys[0]} = ${a} and ${kk.keys[1]} = ${b}`]);
};
/** A statement made a SQL function whose body it is, and its call alone: its columns' types read from a view of it. */
const call = async (body: string, i: number) => {
  await db.query(`create view cv${i} as ${body}`);
  const cols = await db.query<{ name: string; type: string }>(`select quote_ident(attname) as name, format_type(atttypid, atttypmod) as type from pg_attribute where attrelid = 'cv${i}'::regclass and attnum > 0 order by attnum`);
  await db.query(`drop view cv${i}`);
  await db.query(`create function c${i}() returns table (${cols.map((c) => `${c.name} ${c.type}`).join(", ")}) language sql stable as $$ ${body} $$`);
  await replica?.replayed(db);
  return `select * from c${i}()`;
};
await replica?.replayed(db);
/** Only a statement's own ORDER BY orders its result: one inside a window's OVER orders that window's rows, and leaves the result a multiset. */
const unordered = (text: string) => !/ order by /.test(text.replace(/ over \([^)]*\)/g, ""));
const lives: { text: string; live: any; as: any; bag: boolean }[] = [];
const texts = new Set<string>();
for (let i = 0; i < 40; i++) {
  const body = i % 4 === 3 ? singles() : stmt();
  if (texts.has(body)) continue;
  texts.add(body);
  const text = shape === "call" ? await call(body, i) : body;
  const sessions = shape === "own" ? ["a", "b"].map((who) => db.as({ settings: { "app.who": who } })) : [maybe(0.5) ? db.as({ settings: { enable_seqscan: "off" } }) : db];
  for (const as of sessions)
    try { lives.push({ text, live: await as.watch(text, []), as, bag: unordered(body) }); } catch (e) { console.log("refused", (e as Error).message.slice(0,100), text); }
}
// Watch the same writes through both ORMs, with a total order for every generated key layout.
const url = dbUrl(`kyber_fuzz_${seed}`);
const sql = postgres(url, replica ? { watchUrl: replica.url } : {});
const other = postgres(url, replica ? { watchUrl: replica.url } : {});
const t = pgTable("t", { owner: integer(), tx: text(), j: jsonb() });
const dr = drizzle(sql).select({ who: t.owner, nested: { text: t.tx, json: t.j } }).from(t)
  .orderBy(t.owner, ...kk.keys.map((name) => d.identifier(name))).limit(7);
const ky = new Kysely<{ t: { owner: number; tx: string | null } }>({ dialect: new PostgresJSDialect({ postgres: other }) });
const ks = liveQueries(ky).selectFrom("t").select(["owner as who", "tx"]).orderBy("owner")
  .orderBy(k.join(kk.keys.map((name) => k.ref(name)))).limit(7);
const counted = drizzle(sql).$count(t, d`${t.owner} < 5`);
const dl = await sql.watch(dr, { ordered: true });
const kl = await other.watch(ks, { ordered: true });
const cl = await sql.watch(counted);
// Traverse the generated layout under the same writes. Use the database's order for
// the compound key, not a JS comparison of arbitrary Postgres values.
const pageText = `select owner, i from t order by ${kk.keys.join(", ")} limit $1`;
const window = await watchPages<{owner:number; i:number|null}>(3, ({limit,watch}) =>
  db.watch(pageText, [limit], watch));
// Live feeds of the statements with no LIMIT, through the compatible sql, on the primary alone.
const feeds: { text: string; feed: LiveFeed<Record<string, unknown>>; bag: boolean }[] = [];
if (!replica)
  for (const text of [...texts].filter((t) => !/ limit /.test(t)).slice(0, 12)) {
    const bag = unordered(text);
    try {
      const feed = await sql.feed<Record<string, unknown>>(text, { pageSize: 2 + rnd(9) });
      if (bag) await feed.loadAll();
      feeds.push({ text, feed, bag });
    } catch (e) { console.log("feed refused", (e as Error).message.slice(0, 100), text); }
  }
const hist: string[] = [];
const write = () => {
  const i = 1 + rnd(nextId > 1000 ? nextId - 1 : 300);
  const where = kk.keys.length === 1 ? `${kk.keys[0]} = ${kk.val(i)}` : (() => { const [a, b] = kk.val(i).split(", "); return `${kk.keys[0]} = ${a} and ${kk.keys[1]} = ${b}`; })();
  const k = rnd(12);
  if (k <= 1) return ins(nextId++);
  if (k === 2) return `delete from t where ${where}`;
  if (k === 3) { const n = nextId++; return kk.keys.length === 1 ? `update t set ${kk.keys[0]} = ${kk.val(n)} where ${where}` : `update t set ${kk.keys[0]} = ${n} where ${where}`; }
  if (k === 4) return `update t set owner = ${vals.owner!()}, tx = 't${rnd(5)}' where ${where}`;
  if (k === 5) return `update t set big = ${big()} where ${where}`;
  if (k === 6 && shape === "own") return `update lk set label = 'L${rnd(100)}' where owner = ${rnd(7)}`;
  const c = pick(cols);
  const c2 = pick(cols);
  return `update t set ${c} = ${vals[c]!()}${c2 !== c ? `, ${c2} = ${vals[c2]!()}` : ""} where ${where}`;
};
let bad = 0;
const before = await server(replica?.worker ?? db);
for (let r = 0; r < rounds; r++) {
  let last: string | undefined;
  // Now and then one transaction changes most rows several times over: more changes than a feed loaded, which it reads whole again.
  if (maybe(0.1)) {
    const list = [`update t set i = coalesce(i, 0) + 1 where owner >= ${rnd(3)}`, `update t set tx = 't${rnd(5)}', i = i - 1`, `update t set f = ${vals.f!()}, owner = (owner + 1) % 6`];
    hist.push("BULK " + list.join(" ;; "));
    await db.transaction(async (tx: any) => { for (const q of list) await tx.query(q); }).catch(() => {});
  }
  const n = 1 + rnd(4);
  for (let t = 0; t < n; t++) {
    const m = 1 + rnd(5);
    const list: string[] = [];
    for (let j = 0; j < m; j++) list.push(write());
    const sp = m > 2 && maybe(0.3);
    hist.push(list.join(" ;; "));
    try {
      last = await db.transaction(async (tx: any) => {
        for (let j = 0; j < list.length; j++) {
          if (sp && j === 1) await tx.query("savepoint s");
          await tx.query(list[j]!);
          if (sp && j === list.length - 2) await tx.query("rollback to s");
        }
        return (await tx.query("select pg_current_xact_id()::text as x"))[0].x;
      });
    } catch (e) { /* a unique violation or domain's refusal rolls it back */ }
  }
  if (r % 5 === 0 && window.limit < 90) await window.loadMore();
  await window.sync({timeout:30000});
  if (J(window.data) !== J(await db.query(pageText, [window.limit]))) throw Error(`window mismatch at round ${r}, seed ${seed}`);
  await Promise.all(lives.map((l, i) => (last && (i + r) % 2 ? l.live.awaitTxId(last, { timeout: 30000 }) : l.live.sync({ timeout: 30000 })).catch((e: Error) => { if (l.live.status !== "error") console.log("sync:", e.message, l.text); })));
  await Promise.all([dl.sync(), kl.sync(), cl.sync()]);
  assert.deepEqual(dl.data, await dr, `Drizzle seed ${seed} round ${r}`);
  assert.deepEqual(kl.data, await ks.execute(), `Kysely seed ${seed} round ${r}`);
  assert.equal(cl.data, await counted, `Drizzle count seed ${seed} round ${r}`);
  for (const f of feeds) {
    const fresh = await f.feed.sync({ timeout: 30000 }).then(() => sql.unsafe(f.text), (e: Error) => e);
    const rows = (x: readonly unknown[]) => (f.bag ? J(x.map((r) => J(r)).sort()) : J(x));
    if (fresh instanceof Error || rows(f.feed.data) !== rows(f.bag ? [...fresh] : [...fresh].slice(0, f.feed.data.length))) {
      bad++;
      console.log(`BAD feed round ${r}: ${f.text}\n  ${fresh instanceof Error ? fresh.message : `feed : ${J(f.feed.data).slice(0, 500)}\n  fresh: ${J([...fresh].slice(0, f.feed.data.length)).slice(0, 500)}`}\n  last writes: ${hist.slice(-n).join(" | ").slice(0, 600)}`);
      feeds.splice(feeds.indexOf(f), 1);
      await f.feed.close();
      break;
    }
    if (!f.bag && maybe(0.25)) await f.feed.loadMore();
  }
  for (const l of lives) {
    if (l.live.status === "error") continue;
    const fresh = await l.as.query(l.text);
    const rows = (x: unknown[]) => (l.bag ? J(x.map((r) => J(r)).sort()) : J(x));
    if (rows(l.live.data) !== rows(fresh)) {
      bad++;
      console.log(`BAD round ${r}: ${l.text}\n  live : ${J(l.live.data).slice(0, 500)}\n  fresh: ${J(fresh).slice(0, 500)}\n  last writes: ${hist.slice(-n).join(" | ").slice(0, 600)}`);
      lives.splice(lives.indexOf(l), 1);
      await l.live.close();
      break;
    }
  }
}
const after = await server(replica?.worker ?? db);
await window.close();
console.log(`seed ${seed} shape ${shape} key "${kk.def}" ident "${ident}" queries ${lives.length} failed ${lives.filter((l) => l.live.status === "error").length} bad ${bad}; deltas ${after.deltas - before.deltas} reruns ${after.reruns - before.reruns} mismatches ${after.delta_mismatches} on path ${after.delta_queries}; feeds ${feeds.length} loaded ${feeds.reduce((n, f) => n + f.feed.data.length, 0)} refills ${after.feed_refills - before.feed_refills} resets ${after.feed_resets - before.feed_resets} feed mismatches ${after.feed_mismatches - before.feed_mismatches}`);
for (const f of feeds) await f.feed.close().catch(() => {});
for (const l of lives) await l.live.close().catch(() => {});
await Promise.all([dl.close(), kl.close(), cl.close()]);
await Promise.all([sql.end(), other.end()]);
await replica?.worker.end();
await db.end().catch(() => {});
{
  const a = new Postgres(base, { max: 1 });
  await a.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_fuzz_${seed}'`);
  await sleep(300);
  await a.query(`drop database if exists kyber_fuzz_${seed} with (force)`);
  await a.end();
}
process.exit(bad > 0 ? 1 : 0);
