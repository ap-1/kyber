// The delta path against every column type, session setting and TOAST case: a state it works out must be, byte for byte, the state a run prints. Each statement is held live, reading the worker's own text, with kyber.delta_check_seconds at 0 so that nothing repairs a difference; writes go by; then a new subscription to the same query makes a run, whose whole result is compared with the rows the edits built.
//
//   env -u NODE_COMPAT nub extension/test/hunt/delta.ts --url <url of a throwaway server's database> [--bin <its bin directory, for prepared transactions, which the driver does not send>] [--only <regex>] [--out <file>] [--wait <ms a statement may take to catch up, 20000>]
//
// It says, per type, how many changes took the path: a type that never does proved nothing.
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { Postgres } from "../../../kybersql/test/reference/index.ts";

const { values: args } = parseArgs({ options: { url: { type: "string" }, bin: { type: "string" }, only: { type: "string" }, out: { type: "string" }, wait: { type: "string", default: "20000" } } });
const sql = new Postgres(args.url!, { max: 4 });
const q = <T = Record<string, string>>(text: string, params: unknown[] = []) => sql.query<T>(text, params as never) as unknown as Promise<T[]>;
const server = async () => JSON.parse((await q<{ s: string }>("select kyber.server() as s"))[0]!.s) as Record<string, number>;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
let nextChannel = BigInt(Date.now()) * 1000n;

type Row = unknown[];
class Raw {
  rows: Row[] = [];
  error: string | undefined;
  id = "";
  epoch = "";
  after = "0";
  whole = 0;
  channel = String(nextChannel++);
  constructor(readonly text: string, readonly settings: string[]) {}
  async open() {
    const [o] = await q<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2, null, $3::text[])", [this.channel, this.text, this.settings]);
    this.id = o!.id;
    this.epoch = o!.epoch;
    return this;
  }
  /** Everything up to every commit so far. */
  async catchUp(ms = Number(args.wait)) {
    const [{ pos }] = (await q<{ pos: string }>("select kyber.position()::text as pos")) as [{ pos: string }];
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) {
      const rows = await q<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 500, $3, $4::pg_lsn)", [this.channel, this.after, this.epoch, pos]);
      let reached = false;
      for (const r of rows) {
        if (BigInt(r.seq) > BigInt(this.after)) this.after = r.seq;
        if (r.sub === "-1") {
          const processed = (JSON.parse(r.body) as { processed: string }).processed;
          const n = (s: string) => {
            const [a, b] = s.split("/");
            return (BigInt(`0x${a}`) << 32n) | BigInt(`0x${b}`);
          };
          reached = n(processed) >= n(pos);
          continue;
        }
        // Left unread past a lease, as a slow build leaves a statement while the others are compared: its channel starts over, as a client's would.
        if (r.body.startsWith('{"expired"')) {
          await this.open();
          this.after = "0";
          this.whole = 0;
          continue;
        }
        if (r.sub !== this.id) continue;
        const body = JSON.parse(r.body) as { rows?: Row[]; edits?: [string, number, unknown?][]; error?: string };
        if (body.error) this.error = body.error;
        if (body.rows) {
          this.rows = body.rows;
          this.whole++;
        }
        for (const e of body.edits ?? []) {
          if (e[0] === "r") this.rows.splice(e[1], 1);
          else if (e[0] === "a") this.rows.splice(e[1], 0, e[2] as Row);
          else {
            const [moved] = this.rows.splice(e[1], 1);
            this.rows.splice(e[2] as number, 0, moved!);
          }
        }
      }
      if (reached && (this.whole > 0 || this.error)) return true;
    }
    return false;
  }
  async close() {
    await q("select kyber.unsubscribe($1)", [this.id]);
  }
}

const results: { name: string; deltas: number; breaks: number; compared: number; failures: string[] }[] = [];
const only = args.only ? new RegExp(args.only) : null;

/** Statements live through writes, each then compared with a run; each batch of writes one comparison. */
const check = async (name: string, statements: string[], batches: (string | (() => Promise<unknown>))[][], settings: string[] = []) => {
  if (only && !only.test(name)) return;
  const before = await server();
  const res = { name, deltas: 0, breaks: 0, compared: 0, failures: [] as string[] };
  const lives: Raw[] = [];
  for (const s of statements) lives.push(await new Raw(s, settings).open());
  for (const l of lives) if (!(await l.catchUp())) res.failures.push(`no first result: ${l.text}`);
  for (const batch of batches) {
    for (const w of batch) await (typeof w === "string" ? q(w) : w()).catch((e: Error) => res.failures.push(`the write failed: ${w}: ${e.message}`));
    for (const l of lives) {
      if (l.error) continue;
      if (!(await l.catchUp())) {
        res.failures.push(`did not catch up: ${l.text}`);
        continue;
      }
      if (l.error) continue;
      const run = await new Raw(l.text, settings).open();
      await run.catchUp();
      await run.close();
      res.compared++;
      if (run.error) {
        res.failures.push(`a run fails where the live query goes on: ${l.text}: ${run.error}`);
        continue;
      }
      if (JSON.stringify(run.rows) !== JSON.stringify(l.rows)) res.failures.push(`after ${batch.join("; ").slice(0, 200)}: ${l.text} [${settings.join(",")}]\n   built ${JSON.stringify(l.rows).slice(0, 500)}\n   run   ${JSON.stringify(run.rows).slice(0, 500)}`);
    }
  }
  // A group whose statements all failed compared nothing, which must not read as a pass.
  if (res.compared === 0) res.failures.push(`nothing compared: ${lives[0]?.error ?? "no statement"}`);
  for (const l of lives) await l.close();
  const after = await server();
  // A worker that started during the group counts from nothing.
  const since = (k: string) => ((after[k] ?? 0) < (before[k] ?? 0) ? (after[k] ?? 0) : (after[k] ?? 0) - (before[k] ?? 0));
  res.deltas = since("deltas");
  res.breaks = since("delta_breaks");
  results.push(res);
  console.log(`${res.failures.length ? "FAIL" : "ok  "} ${name}: ${res.deltas} changes on the path, ${res.breaks} sent to a run, ${res.compared} compared${res.failures.length ? `\n  ${res.failures.join("\n  ")}` : ""}`);
};

// Before Postgres 17, ALTER SYSTEM takes a custom setting only in a session that has loaded its library, which without the
// preload none has: these run on one connection that loads kyber first.
const alterSystem = async (statements: string[]) => {
  const one = new Postgres(args.url!, { max: 1 });
  try {
    await one.query("load 'kyber'");
    for (const s of statements) await one.query(s);
  } finally {
    await one.end();
  }
};

// Nothing but the path answers a change: none is run on probation as well, and no scrub checks it first.
await alterSystem(["alter system set kyber.delta_check_seconds = 0", "alter system set kyber.delta_probation = 0", "alter system set kyber.delta_scrub_share = 0"]);
await q("select pg_reload_conf()");
await sleep(300);
const version = Number((await q<{ v: string }>("show server_version_num"))[0]!.server_version_num ?? 0);
for (const stmt of ["drop schema if exists dt cascade", "create schema dt", "create type dt.mood as enum ('sad', 'ok', 'happy')", "create domain dt.pos as int check (value >= 0)", "create domain dt.tdom as text", "create type dt.comp as (x int, y text)", "create extension if not exists citext", "create extension if not exists hstore"]) await q(stmt).catch(() => {});

const types: [string, string[]][] = [
  ["int2", ["0", "-32768", "32767"]],
  ["int4", ["0", "-2147483648", "2147483647"]],
  ["int8", ["0", "-9223372036854775808", "9223372036854775807"]],
  ["oid", ["0", "4294967295", "12345"]],
  ["bool", ["true", "false"]],
  ["float4", ["0", "-0", "1.5e30", "'NaN'", "'Infinity'", "'-Infinity'", "1e-40", "0.1"]],
  ["float8", ["0", "-0", "1.5e300", "'NaN'", "'Infinity'", "'-Infinity'", "1e-320", "0.1"]],
  ["numeric", ["0", "1.0", "1.00", "'NaN'", "'Infinity'", "'-Infinity'", "1e100", "-0.000000000000001"]],
  ["numeric(5,2)", ["1", "1.005", "999.99"]],
  ["money", ["0", "'-1.50'", "'$1,000.00'"]],
  ["text", ["''", "'a'", "E'line\\nbreak'", "E'tab\\there'", "'quote\"'", "'back\\slash'", "'é中😀'", "'\\u0001'", "repeat('x', 3000)"]],
  ["varchar(5)", ["''", "'abc'", "'é中'"]],
  ["char(3)", ["'a'", "'abc'", "''"]],
  ["name", ["'a'", "repeat('n', 63)"]],
  ["bytea", ["''", "'\\x00ff'", "'\\xdeadbeef'", "decode(repeat('00', 3000), 'hex')"]],
  ["date", ["'2026-01-01'", "'infinity'", "'-infinity'", "'0044-03-15 BC'", "'5874897-12-31'"]],
  ["time", ["'00:00'", "'23:59:59.999999'", "'24:00'"]],
  ["timetz", ["'00:00+00'", "'12:00+05:30'"]],
  ["timestamp", ["'2026-01-01'", "'infinity'", "'-infinity'", "'0044-03-15 12:00 BC'"]],
  ["timestamptz", ["'2026-01-01 00:00+00'", "'infinity'", "'-infinity'", "'2026-07-01 12:00:00.5+09'"]],
  ["interval", ["'0'", "'1 year 2 mons 3 days 04:05:06.7'", "'-1 day'", "'178956970 years'"]],
  ["uuid", ["'00000000-0000-0000-0000-000000000000'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'"]],
  ["json", ["'{}'", "'{\"a\": [1, 2,  3]}'", "'null'", "'\"\\u00e9\"'"]],
  ["jsonb", ["'{}'", "'{\"a\": [1, 2,  3]}'", "'null'", "'{\"b\":1.0,\"a\":2}'"]],
  ["xml", ["'<a/>'", "'<a>é</a>'"]],
  ["inet", ["'1.1.1.1'", "'::1'", "'10.0.0.0/8'"]],
  ["cidr", ["'10.0.0.0/8'", "'::/0'"]],
  ["macaddr", ["'08:00:2b:01:02:03'"]],
  ["macaddr8", ["'08:00:2b:01:02:03:04:05'"]],
  ["bit(3)", ["B'101'", "B'000'"]],
  ["varbit", ["B''", "B'1'", "B'10101'"]],
  ["tsvector", ["''", "'a b'", "'x:1A y:2B'"]],
  ["tsquery", ["''", "'a & b'"]],
  ["point", ["'(1,1)'", "'(NaN,Infinity)'"]],
  ["box", ["'((0,0),(1,1))'"]],
  ["line", ["'{1,1,1}'"]],
  ["lseg", ["'[(0,0),(1,1)]'"]],
  ["path", ["'((0,0),(1,1))'", "'[(0,0),(1,1)]'"]],
  ["polygon", ["'((0,0),(1,1),(1,0))'"]],
  ["circle", ["'<(1,1),1>'"]],
  ["int4range", ["'empty'", "'[1,2)'", "'(,)'"]],
  ["numrange", ["'[1.5,2.5]'"]],
  ["tstzrange", ["'[2026-01-01 00:00+00,2026-01-02 00:00+00)'"]],
  ["daterange", ["'[2026-01-01,infinity)'"]],
  ["int4multirange", ["'{}'", "'{[1,2),[5,6)}'"]],
  ["int4[]", ["'{}'", "'{1,NULL,3}'", "'{{1,2},{3,4}}'", "'[0:1]={1,2}'"]],
  ["text[]", ["'{}'", "'{a,NULL,\"b c\",\"d\\\"e\"}'"]],
  ["timestamptz[]", ["'{2026-01-01 00:00+00}'"]],
  ["dt.mood", ["'sad'", "'happy'"]],
  ["dt.pos", ["0", "5"]],
  ["dt.tdom", ["'a'", "''"]],
  ["dt.comp", ["'(1,a)'", "'(,)'", "'(2,\"b c\")'"]],
  ["dt.comp[]", ["'{\"(1,a)\"}'"]],
  ["regclass", ["'pg_class'"]],
  ["regtype", ["'int4'"]],
  ["pg_lsn", ["'0/1'", "'FFFFFFFF/FFFFFFFF'"]],
  ["txid_snapshot", ["'1:2:'"]],
  ["citext", ["'A'", "'b'"]],
  ["hstore", ["''", "'a=>1,b=>NULL'"]],
];
const styles: [string, string[]][] = [
  ["", []],
  [" under other settings", ["TimeZone", "Asia/Tokyo", "DateStyle", "SQL, DMY", "IntervalStyle", "sql_standard", "extra_float_digits", "-5", "bytea_output", "escape", "lc_monetary", "C", "xmlbinary", "hex", ...(version >= 190000 ? [] : ["standard_conforming_strings", "off"])]],
];
let table = 0;
for (const [type, values] of types) {
  const t = `dt.t${table++}`;
  try {
    await q(`create table ${t} (id int primary key, c ${type}, k int)`);
    await q(`insert into ${t} values (1, ${values[0]}, 1), (2, null, 1)`);
  } catch (e) {
    console.log(`skip ${type}: ${(e as Error).message}`);
    continue;
  }
  const sortable = (await q(`select 1 from ${t} order by c limit 1`).then(() => true).catch(() => false));
  const batches = values.flatMap((v, i) => [[`insert into ${t} values (${100 + i}, ${v}, 1)`], [`update ${t} set c = ${v} where id = 2`, `update ${t} set c = null where id = 1`], [`update ${t} set c = ${values[(i + 1) % values.length]}, k = k + 1 where id = ${100 + i}`], [`begin`, `commit`].slice(0, 0), [`update ${t} set id = ${200 + i} where id = ${100 + i}`], [`delete from ${t} where id = ${200 + i}`], [`update ${t} set c = ${v} where id = 1`]]).filter((b) => b.length);
  for (const [style, settings] of styles) {
    const statements = [`select id, c from ${t} order by id`, `select id, c from ${t} where k = 1 order by id desc`, `select id, c from ${t} order by id limit 2`, `select c from ${t} where id = 1`, `select id, c, k + 1 as next from ${t} where c is not null order by id`];
    if (sortable) statements.push(`select id, c from ${t} order by c, id`, `select id, c from ${t} order by c desc nulls last, id limit 3`, `select c, id from ${t} order by c nulls first, id desc`);
    await check(`${type}${style}`, statements, batches, settings);
  }
}

// TOAST: stored every way, changed and left unchanged, on the key and off it.
{
  const big = (seed: string, n = 40) => `(select string_agg(md5('${seed}' || g), '') from generate_series(1, ${n}) g)`;
  await q(`create table dt.toast (id int primary key, ext text, cmp text, mai text, pla text, j jsonb, arr int[], other int)`);
  await q(`alter table dt.toast alter ext set storage external, alter cmp set storage extended, alter mai set storage main, alter j set storage external, alter arr set storage external`);
  await q(`insert into dt.toast values (1, ${big("a", 200)}, repeat('z', 100000), repeat('m', 20000), 'p', ('{"a":"' || repeat('j', 20000) || '"}')::jsonb, (select array_agg(g) from generate_series(1, 5000) g), 1), (2, 'small', 'small', 'small', 'small', '{}', '{}', 2)`);
  const batches = [
    [`update dt.toast set other = other + 1 where id = 1`],
    [`update dt.toast set ext = ${big("b", 300)} where id = 1`],
    [`update dt.toast set cmp = repeat('y', 200000) where id = 1`],
    [`update dt.toast set ext = 'now small' where id = 1`],
    [`update dt.toast set ext = ${big("c", 300)} where id = 2`],
    [`update dt.toast set j = ('{"b":"' || repeat('k', 30000) || '"}')::jsonb, arr = (select array_agg(g) from generate_series(1, 6000) g) where id = 2`],
    [`update dt.toast set id = 3 where id = 1`],
    [`update dt.toast set id = 1 where id = 3`],
    [`insert into dt.toast values (4, ${big("d", 300)}, repeat('w', 150000), 'm', 'p', '{}', '{}', 4)`],
    [`delete from dt.toast where id = 4`],
    [`insert into dt.toast values (5, ${big("e", 300)}, 'c', 'm', 'p', '{}', '{}', 5)`, `update dt.toast set other = 50 where id = 5`, `update dt.toast set ext = ${big("f", 300)} where id = 5`, `delete from dt.toast where id = 5`],
  ];
  const statements = [`select id, ext from dt.toast order by id`, `select id, cmp from dt.toast order by id`, `select id, mai, pla from dt.toast order by id`, `select id, j, arr from dt.toast order by id`, `select id, other from dt.toast order by id`, `select id, length(ext) as l, left(cmp, 3) as c from dt.toast order by id`, `select ext from dt.toast where id = 1`, `select id, ext from dt.toast order by ext, id`];
  await check("toast", statements, batches);
  await q(`alter table dt.toast replica identity full`);
  await check("toast, replica identity full", statements, batches.map((b) => b.map((w) => w.replace(/from dt.toast where id = 4/, "from dt.toast where id = 4"))).concat([[`insert into dt.toast values (4, 'x', 'x', 'x', 'x', '{}', '{}', 4) on conflict do nothing`]]));
  await q(`alter table dt.toast replica identity default`);
  // In one transaction, spilled to disk and streamed past logical_decoding_work_mem.
  await q(`alter system set logical_decoding_work_mem = '64kB'`);
  await q(`select pg_reload_conf()`);
  await sleep(300);
  await check("toast, a transaction spilled to disk", statements, [
    [`do $$ begin for i in 10..60 loop insert into dt.toast values (i, repeat(md5(i::text), 3000), repeat('q', 50000), 'm', 'p', '{}', '{}', i); end loop; update dt.toast set ext = repeat(md5(id::text || 'x'), 3000) where id between 10 and 30; delete from dt.toast where id between 25 and 40; update dt.toast set id = id + 1000 where id between 41 and 50; end $$`],
    [`delete from dt.toast where id > 5`],
  ]);
  await q(`alter system reset logical_decoding_work_mem`);
  await q(`select pg_reload_conf()`);
}

// The identity's own shapes: a long key, several columns, one the query computes, none that fits a read set.
{
  await q(`create table dt.longkey (k text primary key, v int)`);
  await q(`insert into dt.longkey values ('short', 1), (repeat('l', 500), 2)`);
  await check("a key past what a read set holds", [`select k, v from dt.longkey order by k`, `select k from dt.longkey where v = 2 order by k`], [[`insert into dt.longkey values (repeat('m', 500), 3)`], [`update dt.longkey set v = 9 where k = repeat('l', 500)`], [`update dt.longkey set v = 8 where k = 'short'`], [`delete from dt.longkey where k = repeat('m', 500)`], [`update dt.longkey set k = repeat('n', 400) where k = 'short'`]]);
  await q(`create table dt.multi (a int, b text, c uuid, v int, primary key (a, b, c))`);
  await q(`insert into dt.multi values (1, 'x', '00000000-0000-0000-0000-000000000001', 1)`);
  await check("a key of several columns", [`select a, b, c, v from dt.multi order by a, b, c`, `select v, c, b, a from dt.multi order by c desc, b, a`], [[`insert into dt.multi values (1, 'y', '00000000-0000-0000-0000-000000000001', 2)`], [`update dt.multi set b = 'z' where b = 'x'`], [`delete from dt.multi where b = 'y'`]]);
  await q(`create table dt.idx (a int not null, b int not null, v int)`);
  await q(`create unique index on dt.idx (a, b)`);
  await q(`alter table dt.idx replica identity using index idx_a_b_idx`);
  await q(`insert into dt.idx values (1, 1, 1)`);
  await check("a replica identity index", [`select a, b, v from dt.idx order by a, b`], [[`insert into dt.idx values (1, 2, 2)`], [`update dt.idx set v = 3 where b = 2`], [`update dt.idx set b = 3 where b = 2`], [`delete from dt.idx where b = 3`]]);
  await q(`create table dt.numkey (n numeric primary key, f float8 unique, v int)`);
  await q(`insert into dt.numkey values (1.0, 0, 1)`);
  await check("a key whose equal values print otherwise", [`select n, f, v from dt.numkey order by n`], [[`update dt.numkey set n = 1.00 where n = 1`], [`update dt.numkey set f = '-0' where n = 1`], [`update dt.numkey set v = 2 where n = 1`]]);
  await q(`create table dt.gen (id int primary key, a int, s int generated always as (a * 2) stored${version >= 180000 ? ", v int generated always as (a * 3) virtual" : ""}, d int default 7)`);
  await q(`insert into dt.gen (id, a) values (1, 1)`);
  await q(`alter table dt.gen add column late int default 42`);
  await q(`alter table dt.gen add column gone int`);
  await q(`alter table dt.gen drop column gone`);
  await check("generated, defaulted, dropped and added columns", [`select id, s, d, late from dt.gen order by id`, `select id, a, s + 1 as t from dt.gen where s > 0 order by id`].concat(version >= 180000 ? [`select id, v from dt.gen order by id`, `select id from dt.gen where v > 0 order by id`, `select id, v, s from dt.gen order by v, id`] : []), [[`insert into dt.gen (id, a) values (2, 2)`], [`update dt.gen set a = 5 where id = 1`], [`update dt.gen set late = 1 where id = 2`], [`delete from dt.gen where id = 2`]]);
}

// What one transaction can do to a row, and what several can do to each other.
{
  await q(`create table dt.tx (id int primary key, g int not null, v text not null)`);
  await q(`insert into dt.tx select i, i % 3, 'v' || i from generate_series(1, 30) i`);
  await q(`create table dt.child (id int primary key, parent int references dt.tx (id) on delete cascade on update cascade, v text)`);
  await q(`insert into dt.child select i, i, 'c' || i from generate_series(1, 30) i`);
  await q(`create or replace function dt.stamp() returns trigger language plpgsql as $$ begin new.v := new.v || '!'; return new; end $$`);
  await q(`create table dt.trg (id int primary key, v text)`);
  await q(`create trigger stamp before insert or update on dt.trg for each row execute function dt.stamp()`);
  await q(`insert into dt.trg values (1, 'a'), (2, 'b')`);
  const statements = [`select id, g, v from dt.tx order by id`, `select id, v from dt.tx where g = 1 order by id`, `select id, v from dt.tx where id = 3`, `select id, v from dt.tx order by v, id limit 5`, `select id, parent, v from dt.child order by id`, `select id, v from dt.child where parent = 4 order by id`, `select id, v from dt.trg order by id`];
  const sub = (body: string) => `begin ${body} exception when others then null; end;`;
  const both = async (first: (string | null)[], second: (string | null)[]) => {
    // Two transactions at once, the one that wrote first committing last.
    let later!: () => void;
    const waiting = new Promise<void>((r) => (later = r));
    let wrote!: () => void;
    const written = new Promise<void>((r) => (wrote = r));
    const one = sql.transaction(async (tx) => {
      for (const w of first) if (w) await tx.query(w);
      wrote();
      await waiting;
    });
    await written;
    await sql.transaction(async (tx) => {
      for (const w of second) if (w) await tx.query(w);
    });
    later();
    await one;
  };
  await check("a transaction's own shapes", statements, [
    [`do $$ begin update dt.tx set v = 'kept' where id = 1; ${sub(`update dt.tx set v = 'gone' where id = 1; update dt.tx set v = 'gone' where id = 2; raise exception 'x';`)} update dt.tx set g = 1 where id = 2; end $$`],
    [`do $$ begin ${sub(`insert into dt.tx values (100, 1, 'gone'); raise exception 'x';`)} ${sub(`${sub(`delete from dt.tx where id = 4; raise exception 'x';`)} update dt.tx set v = 'nested' where id = 4; raise exception 'x';`)} update dt.tx set v = 'last' where id = 4; end $$`],
    [`update dt.tx set id = id + 1000 where id = 3`],
    [`update dt.tx set id = id - 1000 where id = 1003`],
    [`do $$ begin update dt.tx set id = -5 where id = 5; update dt.tx set id = 5 where id = 6; update dt.tx set id = 6 where id = -5; end $$`],
    [`do $$ begin delete from dt.tx where id = 7; insert into dt.tx values (7, 1, 'back'); end $$`],
    [`do $$ begin insert into dt.tx values (200, 1, 'brief'); update dt.tx set v = 'briefer' where id = 200; delete from dt.tx where id = 200; end $$`],
    [`do $$ begin for i in 1..50 loop update dt.tx set v = 'turn' || i where id = 8; end loop; end $$`],
    [`do $$ begin for i in 1..50 loop update dt.tx set g = i % 3 where id = 9; end loop; end $$`],
    [`insert into dt.tx values (9, 2, 'conflict'), (300, 1, 'new') on conflict (id) do update set v = excluded.v, g = excluded.g`],
    [`insert into dt.tx values (9, 2, 'nothing') on conflict (id) do nothing`],
    ...(version >= 150000 ? [[`merge into dt.tx t using (values (10, 'merged'), (301, 'merged new')) as m (id, v) on t.id = m.id when matched then update set v = m.v when not matched then insert values (m.id, 1, m.v)`]] : []),
    [`delete from dt.tx where id = 11`],
    [`update dt.tx set id = 1012 where id = 12`],
    [`insert into dt.trg values (3, 'c')`, `update dt.trg set v = 'd' where id = 1`],
    [`delete from dt.tx where id >= 20`, `insert into dt.tx select i, i % 3, 'again' || i from generate_series(20, 25) i`],
    [`do $$ begin delete from dt.child; delete from dt.tx where id < 15; insert into dt.tx select i, 1, 'whole' || i from generate_series(1, 10) i; insert into dt.child select i, i, 'cc' || i from generate_series(1, 5) i; end $$`],
    [() => both([`update dt.tx set v = 'early' where id = 1`], [`update dt.tx set v = 'late' where id = 2`])],
    [() => both([`insert into dt.tx values (400, 1, 'early')`], [`insert into dt.tx values (401, 1, 'late')`])],
    [() => both([`delete from dt.tx where id = 2`], [`insert into dt.tx values (402, 1, 'beside')`, `update dt.tx set g = 1 where id = 3`])],
    [`truncate dt.child`, `insert into dt.child values (1, 1, 'after truncate')`],
    [`do $$ begin truncate dt.child; insert into dt.child values (2, 1, 'truncated in'); end $$`],
    [`do $$ begin insert into dt.child values (3, 1, 'written'); truncate dt.child; insert into dt.child values (4, 4, 'past it'); end $$`],
  ]);
  // A write in a statement that ends in nothing: a rolled-back transaction must change nothing.
  await check("a rollback, and DDL beside the changes", statements.slice(0, 4), [
    [() => sql.transaction(async (tx) => { await tx.query(`update dt.tx set v = 'rolled back'`); throw new Error("rolled back"); }).catch(() => {})],
    [`alter table dt.tx replica identity full`, `update dt.tx set v = 'full' where id = 1`],
    [`alter table dt.tx replica identity default`, `update dt.tx set v = 'default' where id = 1`],
    [`alter table dt.tx add column extra int default 7`, `update dt.tx set v = 'added' where id = 1`],
    [`alter table dt.tx drop column extra`, `update dt.tx set v = 'dropped' where id = 1`],
    [`alter table dt.tx alter v type varchar(100)`, `update dt.tx set v = 'typed' where id = 1`],
    [`alter table dt.tx alter v type text`, `update dt.tx set v = 'typed back' where id = 1`],
    [`do $$ begin alter table dt.tx add column inside int; update dt.tx set v = 'inside', inside = 1 where id = 1; alter table dt.tx drop column inside; end $$`],
    [`vacuum full dt.tx`, `update dt.tx set v = 'vacuumed' where id = 1`],
    [`cluster dt.tx using tx_pkey`, `update dt.tx set v = 'clustered' where id = 1`],
    [`reindex table dt.tx`, `update dt.tx set v = 'reindexed' where id = 1`],
    [`alter table dt.tx add constraint tx_alt unique (id, g)`, `alter table dt.tx drop constraint tx_alt`, `update dt.tx set v = 'unique' where id = 1`],
    [`alter table dt.tx replica identity using index tx_pkey`, `update dt.tx set v = 'by index' where id = 1`],
    [`alter table dt.tx replica identity nothing`, `delete from dt.tx where id = 9999`],
    [`alter table dt.tx replica identity default`, `update dt.tx set v = 'back' where id = 1`],
    [`create index tx_g on dt.tx (g)`, `update dt.tx set g = g where id = 1`],
    [`drop index dt.tx_g`, `update dt.tx set g = 1 where id = 1`],
  ]);
  const prepared = (await q<{ setting: string }>("select setting from pg_settings where name = 'max_prepared_transactions'"))[0]!.setting !== "0";
  if (prepared && args.bin) {
    const twoPhase = (name: string, write: string, end: string) => async () => {
      execFileSync(join(args.bin!, "psql"), [args.url!, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-c", `begin; ${write}; prepare transaction '${name}';`]);
      // Decoded at its commit, so the worker sees it at the end, not where it was written: another commit goes between.
      await q(`update dt.tx set v = 'between' where id = 2`);
      await q(end);
    };
    await check("prepared transactions", statements.slice(0, 4), [
      [twoPhase("kyber_delta_a", `update dt.tx set v = 'prepared' where id = 1`, `commit prepared 'kyber_delta_a'`)],
      [twoPhase("kyber_delta_b", `update dt.tx set v = 'never' where id = 1`, `rollback prepared 'kyber_delta_b'`)],
      [twoPhase("kyber_delta_c", `delete from dt.tx where id = 6; insert into dt.tx values (6, 2, 'whole again')`, `commit prepared 'kyber_delta_c'`)],
    ]);
  } else console.log(`not run: prepared transactions (max_prepared_transactions ${prepared ? "is set, but no --bin" : "is 0"})`);
}

await alterSystem(["alter system reset kyber.delta_check_seconds", "alter system reset kyber.delta_probation", "alter system reset kyber.delta_scrub_share"]);
await q("select pg_reload_conf()");
const failed = results.filter((r) => r.failures.length);
const summary = `${results.length} groups, ${results.reduce((a, r) => a + r.compared, 0)} compared with a run, ${results.reduce((a, r) => a + r.deltas, 0)} changes on the path, ${failed.length} failed; never on the path: ${results.filter((r) => r.deltas === 0).map((r) => r.name).join(", ") || "none"}`;
console.log(summary);
if (args.out) writeFileSync(args.out, JSON.stringify(results, null, 1));
await sql.end();
// A run in which no change took the path compared runs with runs: it found nothing because it tested nothing.
process.exit(failed.length || results.every((r) => r.deltas === 0) ? 1 : 0);
