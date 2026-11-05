// A random driver: queries from a grammar over a small schema, live at once, under writes from a grammar, with an
// oracle on every delivered state: each batch's events rebuild its value from the one before, the stream's digest
// holds (no repairs), and once `sync()` resolves, the result equals a fresh run of the statement.
//
// Seeded: the same --seed makes the same schema, statements and write order. What runs at once (--writers > 1)
// races, as it must to find races, so a failure in a concurrent phase may take some rounds to come back. Single
// writes are checked one by one. A failure is written out with its statement, settings and the writes before it.
//
//   env -u NODE_COMPAT nub extension/test/hunt/fuzz.ts --url <postgres url> --seed 1 --rounds 20 \
//     [--mode server|client] [--queries 40] [--writers 4] [--ddl] [--chaos] [--log <server log>] [--out <directory>] [--seeds 10] [--only-query <text>] [--max-failures 50]
import { mkdirSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { LiveError, Postgres, type LiveQuery } from "../../../kybersql/src/index.ts";
import { apply, Reader, replacer, sleep } from "../../../kybersql/test/helpers.ts";
import { scanServer } from "./report.ts";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    seed: { type: "string", default: "1" },
    seeds: { type: "string", default: "1" },
    rounds: { type: "string", default: "10" },
    mode: { type: "string", default: "server" },
    queries: { type: "string", default: "40" },
    writers: { type: "string", default: "4" },
    ddl: { type: "boolean", default: false },
    chaos: { type: "boolean", default: false },
    log: { type: "string" },
    out: { type: "string", default: "/tmp/kyber-fuzz" },
    "only-query": { type: "string" },
    "max-failures": { type: "string", default: "50" },
  },
});
const url = args.url!;
const mode = args.mode as "server" | "client";
mkdirSync(args.out!, { recursive: true });

const prng = (seed: number) => {
  let a = seed >>> 0;
  const next = () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  return {
    int: (n: number) => Math.floor(next() * n),
    pick: <T>(xs: readonly T[]): T => xs[Math.floor(next() * xs.length)]!,
    chance: (p: number) => next() < p,
  };
};
type Rng = ReturnType<typeof prng>;

const schema = (p: string) => `
drop view if exists ${p}_v cascade;
drop table if exists ${p}_a, ${p}_b, ${p}_c, ${p}_p, ${p}_dead cascade;
drop type if exists ${p}_mood cascade;
drop domain if exists ${p}_pos cascade;
create type ${p}_mood as enum ('sad', 'ok', 'happy');
create domain ${p}_pos as int check (value >= 0);
create table ${p}_a (id int primary key, g int not null, t text, d date, ts timestamptz, j jsonb, n numeric, tags text[], r int4range, flag bool not null default false, m ${p}_mood, pos ${p}_pos, u uuid, big text, gen int generated always as (g * 2) stored);
create index on ${p}_a (g);
create index on ${p}_a (g, d);
create index on ${p}_a (t);
create index on ${p}_a using hash (t);
create index on ${p}_a (d);
create index on ${p}_a (ts);
create index on ${p}_a using gin (j);
create index on ${p}_a using gin (tags);
create index on ${p}_a using gist (r);
create index on ${p}_a (m);
create index on ${p}_a (pos);
create index on ${p}_a (u);
create index on ${p}_a (n) where n > 5;
create index on ${p}_a ((g + 1));
create index on ${p}_a using brin (id);
create table ${p}_b (id int primary key, a_id int, w int, s text);
create index on ${p}_b (a_id);
alter table ${p}_b replica identity full;
create table ${p}_c (x int, y int);
create index on ${p}_c (x);
create table ${p}_p (id int not null, k int not null, v text, primary key (id, k)) partition by range (k);
create table ${p}_p0 partition of ${p}_p for values from (0) to (10);
create table ${p}_p1 partition of ${p}_p for values from (10) to (20);
create table ${p}_pd partition of ${p}_p default;
create index on ${p}_p (v);
create table ${p}_dead (id int primary key, gone int, keep text);
alter table ${p}_dead drop column gone;
create view ${p}_v as select a.id, a.g, b.w from ${p}_a a left join ${p}_b b on b.a_id = a.id;
create or replace function ${p}_plpgsql(int) returns bigint language plpgsql stable as $$ begin return (select count(*) from ${p}_b where a_id = $1); end $$;
create or replace function ${p}_sql(int) returns setof ${p}_b language sql stable as $$ select * from ${p}_b where a_id = $1 $$;
insert into ${p}_a (id, g, t, d, ts, j, n, tags, r, flag, m, pos, u, big)
  select i, i % 10, 't' || (i % 20), date '2026-01-01' + (i % 40), timestamptz '2026-01-01 00:00+00' + (i % 40) * interval '1 hour', jsonb_build_object('k', i % 5), (i % 12)::numeric / 2, array['x' || (i % 7)], int4range(i % 30, (i % 30) + 3), i % 3 = 0, (array['sad','ok','happy'])[1 + i % 3]::${p}_mood, i % 9, ('00000000-0000-0000-0000-' || lpad((i % 16)::text, 12, '0'))::uuid, case when i % 25 = 0 then repeat(md5(i::text), 400) end
  from generate_series(1, 400) i;
insert into ${p}_b select i, i % 100, i % 11, 's' || (i % 13) from generate_series(1, 300) i;
insert into ${p}_c select i % 20, i % 7 from generate_series(1, 200) i;
insert into ${p}_p select i, i % 30, 'v' || (i % 9) from generate_series(1, 300) i;
insert into ${p}_dead select i, 'k' || i from generate_series(1, 50) i;
analyze ${p}_a, ${p}_b, ${p}_c, ${p}_p, ${p}_dead;
`;

/** A boolean over ${p}_a's columns, aliased. */
const predicate = (r: Rng, p: string, a: string, depth = 0): string => {
  const n = () => r.int(45) - 2;
  const choices: (() => string)[] = [
    () => `${a}.g = ${r.int(12)}`,
    () => `${a}.g in (${r.int(10)}, ${r.int(10)})`,
    () => `${a}.g = any('{${r.int(10)},${r.int(10)}}'::int[])`,
    () => `${a}.g = any('{}'::int[])`,
    () => `${a}.g = any('{${r.int(10)},${r.int(10)},${r.int(10)}}'::int[])`,
    () => `${a}.t = any(array['t${r.int(22)}', 't${r.int(22)}', 't${r.int(22)}'])`,
    () => `${a}.d = any(array[date '2026-01-01' + ${n()}, date '2026-01-01' + ${n()}])`,
    () => `${a}.m = any(array['sad', 'happy']::${p}_mood[])`,
    () => `${a}.id = any(array[${r.int(450)}, ${r.int(450)}, ${r.int(450)}])`,
    () => `${a}.g between ${r.int(5)} and ${5 + r.int(5)}`,
    () => `${a}.id = ${r.int(450)}`,
    () => `${a}.id < ${r.int(450)}`,
    () => `${a}.id > ${r.int(450)} and ${a}.id < ${r.int(450)}`,
    () => `${a}.g + 1 = ${r.int(11)}`,
    () => `${a}.gen = ${r.int(10) * 2}`,
    () => `${a}.t = 't${r.int(22)}'`,
    () => `${a}.t = any(array['t${r.int(22)}', 't${r.int(22)}'])`,
    () => `${a}.t = any('{}'::text[])`,
    () => `${a}.t = any(null::text[])`,
    () => `${a}.t like 't${r.int(3)}%'`,
    () => `${a}.t > 't${r.int(20)}'`,
    () => `${a}.t is null`,
    () => `${a}.t is not null and ${a}.g = ${r.int(10)}`,
    () => `${a}.d = date '2026-01-01' + ${n()}`,
    () => `${a}.d between date '2026-01-01' + ${n()} and date '2026-01-20' + ${n()}`,
    () => `${a}.d = timestamptz '2026-01-05 00:00+00'`,
    () => `${a}.ts >= timestamptz '2026-01-01 00:00+00' + ${n()} * interval '1 hour'`,
    () => `${a}.j @> '{"k": ${r.int(6)}}'`,
    () => `${a}.j ? 'k'`,
    () => `${a}.tags @> array['x${r.int(8)}']`,
    () => `${a}.tags && array['x${r.int(8)}', 'x${r.int(8)}']`,
    () => `${a}.r @> ${r.int(33)}`,
    () => `${a}.r && int4range(${r.int(30)}, ${30 + r.int(5)})`,
    () => `${a}.flag`,
    () => `not ${a}.flag and ${a}.g = ${r.int(10)}`,
    () => `${a}.m = '${r.pick(["sad", "ok", "happy"])}'`,
    () => `${a}.m in ('sad', 'happy') and ${a}.id < ${r.int(450)}`,
    () => `${a}.pos = ${r.int(10)}`,
    () => `${a}.u = '00000000-0000-0000-0000-${String(r.int(17)).padStart(12, "0")}'`,
    () => `${a}.n > ${r.int(8)}`,
    () => `${a}.n = ${r.int(12) / 2}`,
    () => `(${a}.g, ${a}.id) > (${r.int(10)}, ${r.int(400)})`,
    () => `exists (select 1 from ${p}_b b where b.a_id = ${a}.id and b.w = ${r.int(12)})`,
    () => `not exists (select 1 from ${p}_b b where b.a_id = ${a}.id)`,
    () => `${a}.id in (select a_id from ${p}_b where w = ${r.int(12)})`,
    () => `${a}.id not in (select a_id from ${p}_b where a_id is not null and w = ${r.int(12)})`,
    () => `${a}.g = (select max(x) from ${p}_c where y = ${r.int(8)})`,
    () => `${p}_plpgsql(${a}.id) > ${r.int(3)}`,
    () => `length(${a}.big) > 100`,
  ];
  const one = r.pick(choices)();
  if (depth < 2 && r.chance(0.3)) return `(${one} ${r.pick(["and", "or"])} ${predicate(r, p, a, depth + 1)})`;
  return one;
};

/** A statement that reads, ordered by every column it returns. */
const query = (r: Rng, p: string): string => {
  const where = () => (r.chance(0.85) ? ` where ${predicate(r, p, "a")}` : "");
  const limit = () => (r.chance(0.25) ? ` limit ${1 + r.int(20)}` : "");
  const shapes: (() => string)[] = [
    () => `select a.id, a.g, a.t from ${p}_a a${where()} order by 1, 2, 3${limit()}`,
    () => `select a.id, a.d, a.ts, a.n, a.j, a.tags, a.r, a.m, a.pos, a.u, a.flag, a.gen from ${p}_a a${where()} order by a.id${limit()}`,
    () => `select a.id, a.big from ${p}_a a${where()} order by 1${limit()}`,
    () => `select count(*)::int4 as n from ${p}_a a${where()}`,
    () => `select a.g, count(*)::int4 as n, sum(a.id)::int4 as s from ${p}_a a${where()} group by a.g order by 1`,
    () => `select a.g, a.flag, count(*)::int4 as n from ${p}_a a${where()} group by rollup (a.g, a.flag) order by 1 nulls first, 2 nulls first, 3`,
    () => `select a.g, count(*)::int4 as n from ${p}_a a${where()} group by a.g having count(*) > ${r.int(5)} order by 1`,
    () => `select distinct a.t from ${p}_a a${where()} order by 1`,
    () => `select a.id, (row_number() over (partition by a.g order by a.id))::int4 as rn from ${p}_a a${where()} order by 1${limit()}`,
    () => `select a.id, b.id as b_id, b.w from ${p}_a a join ${p}_b b on b.a_id = a.id${where()} order by 1, 2${limit()}`,
    () => `select a.id, b.w from ${p}_a a left join ${p}_b b on b.a_id = a.id${where()} order by 1, 2 nulls first${limit()}`,
    () => `select a.id, b.id as b_id from ${p}_b b right join ${p}_a a on b.a_id = a.id${where()} order by 1, 2 nulls first${limit()}`,
    () => `select a.id, b.id as b_id from ${p}_a a full join ${p}_b b on b.a_id = a.id where a.g = ${r.int(10)} or b.w = ${r.int(11)} order by 1 nulls first, 2 nulls first${limit()}`,
    () => `select a.id, c.y from ${p}_a a join ${p}_c c on c.x = a.g${where()} order by 1, 2 limit ${1 + r.int(30)}`,
    () => `select a.id, s.w from ${p}_a a cross join lateral (select b.w from ${p}_b b where b.a_id = a.id order by b.w limit 1) s${where()} order by 1, 2${limit()}`,
    () => `select a.id, k.w from ${p}_a a, lateral ${p}_sql(a.id) k${where()} order by 1, 2 limit ${1 + r.int(30)}`,
    () => `select id, ${p}_plpgsql(id) as c from ${p}_a a${where()} order by 1 limit ${1 + r.int(10)}`,
    () => `select * from ${p}_sql(${r.int(100)}) order by 1`,
    () => `select v.id, v.g, v.w from ${p}_v v where v.g = ${r.int(10)} order by 1, 3 nulls first${limit()}`,
    () => `with s as ${r.pick(["materialized", "not materialized", ""])} (select a.id, a.g from ${p}_a a${where()}) select id, g from s order by 1${limit()}`,
    () => `with recursive t(n, depth) as (select a.id, 0 from ${p}_a a where a.id = ${1 + r.int(400)} union all select b.id, t.depth + 1 from t join ${p}_b b on b.a_id = t.n where t.depth < 3) select n, depth from t order by 1, 2`,
    () => `select id from ${p}_a a${where()} union select id from ${p}_b where w = ${r.int(11)} order by 1${limit()}`,
    () => `select id from ${p}_a a${where()} union all select a_id from ${p}_b where w = ${r.int(11)} order by 1 nulls first${limit()}`,
    () => `select id from ${p}_a a${where()} intersect select a_id from ${p}_b order by 1${limit()}`,
    () => `select id from ${p}_a a${where()} except select a_id from ${p}_b where a_id is not null order by 1${limit()}`,
    () => `select x, y from ${p}_c where x = ${r.int(22)} order by 1, 2`,
    () => `select count(*)::int4 as n from ${p}_c`,
    () => `select id, k, v from ${p}_p where k = ${r.int(32)} order by 1, 2`,
    () => `select id, k, v from ${p}_p where k < ${r.int(32)} and id < ${r.int(300)} order by 1, 2${limit()}`,
    () => `select id, k, v from ${p}_p where v = 'v${r.int(10)}' order by 1, 2${limit()}`,
    () => `select k, count(*)::int4 as n from ${p}_p group by k order by 1`,
    () => `select id, keep from ${p}_dead where id < ${r.int(60)} order by 1`,
    () => `select g.i, a.id from generate_series(1, ${1 + r.int(6)}) g(i) join ${p}_a a on a.id = g.i order by 1, 2`,
    () => `select u.i, a.t from unnest(array[${r.int(100)}, ${r.int(100)}]) u(i) join ${p}_a a on a.id = u.i order by 1, 2`,
    () => `select v.i, a.g from (values (${r.int(100)}), (${r.int(100)})) v(i) join ${p}_a a on a.id = v.i order by 1, 2`,
    () => `select a.id, json_agg(b.w order by b.id) as w from ${p}_a a join ${p}_b b on b.a_id = a.id where a.g = ${r.int(10)} group by a.id order by 1`,
    () => `select a.id, array_agg(b.w order by b.id) as w from ${p}_a a left join ${p}_b b on b.a_id = a.id where a.id < ${r.int(50)} group by a.id order by 1`,
    () => `select (select count(*)::int4 from ${p}_b b where b.a_id = a.id) as n, a.id from ${p}_a a${where()} order by 2${limit()}`,
    () => `select case when a.flag then a.g else a.id end as c, a.id from ${p}_a a${where()} order by 2${limit()}`,
    () => `select a.t from ${p}_a a${where()} order by a.d, a.id${limit()}`,
    () => `select a.g from ${p}_a a${where()} order by a.ts desc, a.id${limit()}`,
    () => `select a.flag, a.m from ${p}_a a${where()} order by a.id desc${limit()}`,
    () => `select b.w from ${p}_b b where b.w < ${r.int(11)} order by b.a_id nulls first, b.id${limit()}`,
    () => `select a.t from ${p}_a a${where()} order by a.g, a.id`,
    () => `select 1 as one`,
    () => `select $$constant$$ as t where false`,
  ];
  return r.pick(shapes)();
};

/** A write. */
const write = (r: Rng, p: string): string => {
  const id = () => 1 + r.int(460);
  const choices: (() => string)[] = [
    () => `insert into ${p}_a (id, g, t, d, ts, j, n, tags, r, flag, m, pos, u) values (${id()}, ${r.int(12)}, ${r.chance(0.1) ? "null" : `'t${r.int(22)}'`}, date '2026-01-01' + ${r.int(45)}, timestamptz '2026-01-01 00:00+00' + ${r.int(45)} * interval '1 hour', '{"k": ${r.int(6)}}', ${r.int(12) / 2}, array['x${r.int(8)}'], int4range(${r.int(30)}, ${30 + r.int(5)}), ${r.chance(0.5)}, '${r.pick(["sad", "ok", "happy"])}', ${r.int(10)}, '00000000-0000-0000-0000-${String(r.int(17)).padStart(12, "0")}') on conflict (id) do update set g = excluded.g, t = excluded.t, d = excluded.d`,
    () => `update ${p}_a set g = ${r.int(12)} where id = ${id()}`,
    () => `update ${p}_a set t = ${r.chance(0.2) ? "null" : `'t${r.int(22)}'`} where id = ${id()}`,
    () => `update ${p}_a set d = date '2026-01-01' + ${r.int(45)}, ts = ts + interval '1 hour' where id = ${id()}`,
    () => `update ${p}_a set j = '{"k": ${r.int(6)}}', tags = array['x${r.int(8)}'] where id = ${id()}`,
    () => `update ${p}_a set r = int4range(${r.int(30)}, ${30 + r.int(5)}), n = ${r.int(12) / 2} where id = ${id()}`,
    () => `update ${p}_a set flag = not flag where g = ${r.int(10)} and id % 7 = ${r.int(7)}`,
    () => `update ${p}_a set m = '${r.pick(["sad", "ok", "happy"])}', pos = ${r.int(10)} where id = ${id()}`,
    () => `update ${p}_a set big = repeat(md5('${r.int(9)}'), ${r.pick([1, 400, 2000])}) where id = ${id()}`,
    () => `update ${p}_a set big = null where id = ${id()}`,
    () => `update ${p}_a set id = ${500 + r.int(100)} where id = ${id()} and not exists (select 1 from ${p}_a where id >= 500 and id < 600 and g = -1)`,
    () => `delete from ${p}_a where id = ${id()}`,
    () => `delete from ${p}_a where id >= 500`,
    () => `insert into ${p}_b values (${1000 + r.int(200)}, ${r.int(100)}, ${r.int(11)}, 's${r.int(13)}') on conflict (id) do update set a_id = excluded.a_id`,
    () => `update ${p}_b set w = ${r.int(11)} where id = ${1 + r.int(300)}`,
    () => `update ${p}_b set a_id = ${r.int(100)} where id = ${1 + r.int(300)}`,
    () => `update ${p}_b set s = repeat('z', ${r.pick([1, 100000])}) where id = ${1 + r.int(300)}`,
    () => `delete from ${p}_b where id = ${1 + r.int(1200)}`,
    () => `insert into ${p}_c values (${r.int(22)}, ${r.int(8)})`,
    () => `update ${p}_c set y = ${r.int(8)} where x = ${r.int(22)}`,
    () => `delete from ${p}_c where x = ${r.int(22)} and y = ${r.int(8)}`,
    () => `insert into ${p}_p values (${1000 + r.int(200)}, ${r.int(32)}, 'v${r.int(10)}') on conflict do nothing`,
    () => `update ${p}_p set k = ${r.int(32)} where id = ${1 + r.int(300)} and k < 100`,
    () => `update ${p}_p set v = 'v${r.int(10)}' where id = ${1 + r.int(300)}`,
    () => `delete from ${p}_p where id = ${1 + r.int(1200)}`,
    () => `update ${p}_dead set keep = 'k${r.int(9)}' where id = ${1 + r.int(50)}`,
  ];
  return r.pick(choices)();
};

const ddl = (r: Rng, p: string, seq: number): string[] =>
  r.pick<() => string[]>([
    () => [`alter table ${p}_a add column if not exists extra${seq} int default ${r.int(5)}`],
    () => [`alter table ${p}_a drop column if exists extra${seq - 1 - r.int(3)}`],
    () => [`create index if not exists ${p}_x${seq} on ${p}_a (g, id)`],
    () => [`drop index if exists ${p}_x${seq - 1 - r.int(3)}`],
    () => [`vacuum ${p}_a`],
    () => [`analyze ${p}_a`],
    () => [`vacuum full ${p}_b`],
    () => [`reindex table ${p}_b`],
    () => [`cluster ${p}_c using ${p}_c_x_idx`],
    () => [`truncate ${p}_c`],
    () => [`insert into ${p}_c select i % 20, i % 7 from generate_series(1, 200) i`],
    () => [`truncate ${p}_b, ${p}_c`],
    () => [`insert into ${p}_b select i, i % 100, i % 11, 's' || (i % 13) from generate_series(1, 300) i on conflict do nothing`],
    () => [`alter table ${p}_b replica identity ${r.pick(["full", "default"])}`],
    () => [`alter table ${p}_c replica identity ${r.pick(["full", "default", "nothing"])}`],
    () => [`create table if not exists ${p}_p2 (like ${p}_p)`, `insert into ${p}_p2 select i, 20 + i % 5, 'v' || (i % 9) from generate_series(5000, 5030) i`, `alter table ${p}_p detach partition ${p}_pd`, `delete from ${p}_pd where k >= 20 and k < 25`, `alter table ${p}_p attach partition ${p}_pd default`, `alter table ${p}_p attach partition ${p}_p2 for values from (20) to (25)`],
    () => [`alter table ${p}_p detach partition ${p}_p2`, `drop table ${p}_p2`],
    () => [`alter type ${p}_mood add value if not exists 'v${seq}'`],
    () => [`create or replace function ${p}_plpgsql(int) returns bigint language plpgsql stable as $$ begin return (select count(*) + ${r.int(2)} from ${p}_b where a_id = $1); end $$`],
    () => [`create or replace view ${p}_v as select a.id, a.g, b.w from ${p}_a a left join ${p}_b b on b.a_id = a.id where a.id % ${1 + r.int(3)} = 0`],
    () => [`alter table ${p}_a alter column pos type bigint`, `alter table ${p}_a alter column pos type ${p}_pos using pos::int`],
    () => [`alter table ${p}_b alter column w type bigint`, `alter table ${p}_b alter column w type int`],
  ])();

const canon = (rows: unknown): string => JSON.stringify(rows, replacer);

type Tracked = { text: string; settings: string; live: LiveQuery<Record<string, unknown>[]>; reader: Reader<Record<string, unknown>[]>; state: Record<string, unknown>[]; client: Postgres };

const settingsSets: Record<string, string>[] = [{}, { enable_seqscan: "off" }, { enable_seqscan: "off", enable_indexscan: "off" }, { enable_seqscan: "off", enable_bitmapscan: "off" }, { enable_hashjoin: "off", enable_mergejoin: "off" }, { enable_nestloop: "off" }, { plan_cache_mode: "force_generic_plan" }, { work_mem: "64kB" }, { enable_material: "off", enable_memoize: "off", enable_hashjoin: "off", enable_mergejoin: "off" }];

const runSeed = async (seed: number): Promise<number> => {
  const r = prng(seed);
  const p = `fz${mode[0]}${seed}`;
  const clients = settingsSets.map((connection) => new Postgres(url, { max: 6, live: { mode }, connection }));
  const admin = new Postgres(url, { max: 8 });
  const writes: string[] = [];
  const failures: unknown[] = [];
  const stats = { watched: 0, refused: 0, errored: 0, batches: 0, compared: 0, lateSync: 0, closed: 0, ddl: 0, writes: 0, kills: 0 };
  const logStart = args.log ? statSync(args.log).size : 0;
  const startedAt = Date.now();

  const fail = (kind: string, t: Tracked | null, detail: unknown) => {
    const f = { kind, seed, statement: t?.text, settings: t?.settings, detail, writes: writes.slice(-40) };
    failures.push(f);
    const file = join(args.out!, `failure-${seed}-${failures.length}.json`);
    writeFileSync(file, JSON.stringify(f, replacer, 1));
    console.log(`FAILURE ${kind}: ${t?.text ?? ""} [${t?.settings ?? ""}] see ${file}`);
    if (failures.length >= Number(args["max-failures"])) {
      console.log(`stopping after ${failures.length} failures`);
      process.exit(1);
    }
  };

  for (const s of schema(p).split(/;\n/)) if (s.trim()) await admin.unsafe(s);

  const lives: Tracked[] = [];
  const watch = async (text: string): Promise<void> => {
    const i = r.int(clients.length);
    const client = clients[i]!;
    const settings = JSON.stringify(settingsSets[i]);
    try {
      const live = await client.unsafe<Record<string, unknown>[]>(text).watch();
      stats.watched++;
      lives.push({ text, settings, live, reader: new Reader(live), state: live.initialData as Record<string, unknown>[], client });
    } catch (e) {
      if (e instanceof LiveError) stats.refused++;
      else if (/does not exist|syntax|cannot|must|violates|out of range|invalid/.test((e as Error).message)) stats.errored++;
      else fail("watch threw", { text, settings } as Tracked, (e as Error).message);
    }
  };
  const texts = args["only-query"] ? [args["only-query"].replaceAll("$p", p)] : Array.from({ length: Number(args.queries) }, () => query(r, p));
  await Promise.all(texts.map(watch));
  console.log(`seed ${seed}: ${lives.length} live of ${texts.length}`);

  // Each batch rebuilds its value from the one before; once synced, the value is a fresh run's.
  const settle = async (when: string) => {
    for (const t of [...lives]) {
      if (t.reader.error) {
        lives.splice(lives.indexOf(t), 1);
        stats.closed++;
        continue;
      }
      let fresh: string;
      try {
        await t.live.sync({ timeout: 60_000 });
        fresh = canon(await t.client.unsafe(t.text));
      } catch (e) {
        // The statement fails now, after DDL: a fresh run failing says the live query may too.
        if (t.reader.error || /does not exist|cannot|type|column|Live/.test((e as Error).message)) continue;
        fail("sync or fresh run failed", t, `${when}: ${(e as Error).message}`);
        continue;
      }
      stats.compared++;
      for (const b of t.reader.drain()) {
        stats.batches++;
        const rebuilt = canon(apply(t.state, b.events as never));
        if (!b.resynced && rebuilt !== canon(b.value)) fail("a batch's events do not rebuild its value", t, `${when}: ${rebuilt.slice(0, 400)} vs ${canon(b.value).slice(0, 400)}`);
        t.state = b.value;
      }
      if (canon(t.live.data) === fresh) continue;
      // Not equal right after sync(): either sync() is early, or a commit was missed.
      const deadline = Date.now() + 4_000;
      while (Date.now() < deadline && canon(t.live.data) !== fresh) {
        await sleep(50);
        fresh = canon(await t.client.unsafe(t.text));
      }
      if (canon(t.live.data) === fresh) {
        stats.lateSync++;
        fail("sync() resolved before the result caught up", t, when);
      } else fail("the result is not a fresh run's", t, `${when}: live ${canon(t.live.data).slice(0, 600)} fresh ${fresh.slice(0, 600)}`);
    }
    for (const t of lives) if (t.live.repairs > 0) fail("the stream needed a repair", t, `${when}: ${t.live.repairs} repairs`);
  };

  // A write the grammar made may fail as any write can. Only losing the server is news, and the server's log says why.
  const writeFailed = (e: Error) => {
    if (/connection|terminat|shutting down|recovery mode/i.test(e.message)) fail("a write lost the server", null, e.message);
  };
  const oneWrite = async () => {
    const w = write(r, p);
    writes.push(w);
    stats.writes++;
    await admin.unsafe(w).catch(writeFailed);
    return w;
  };
  const transaction = async () => {
    const plan = Array.from({ length: 3 }, () => write(r, p));
    const rollback = r.chance(0.2);
    const savepoint = r.chance(0.5);
    writes.push(`tx: ${plan.join("; ")}${rollback ? "; rollback" : ""}`);
    stats.writes += 3;
    await admin
      .transaction(async (tx) => {
        await tx.unsafe(plan[0]!);
        await tx.unsafe("savepoint s");
        await tx.unsafe(plan[1]!);
        if (savepoint) await tx.unsafe("rollback to savepoint s");
        await tx.unsafe(plan[2]!);
        if (rollback) throw new Error("rolled back");
      })
      .catch(writeFailed);
  };

  let ddlSeq = 1;
  for (let round = 0; round < Number(args.rounds); round++) {
    const storm = Array.from({ length: 6 }, () => query(r, p));
    const writers = Array.from({ length: Number(args.writers) }, async () => {
      for (let i = 0; i < 6; i++) await transaction();
    });
    // Subscribe and unsubscribe storms during the writes.
    const churn = (async () => {
      for (const text of storm) {
        const before = lives.length;
        await watch(text);
        if (lives.length > before && r.chance(0.5)) {
          const t = lives.pop()!;
          await t.live.close();
          stats.closed++;
        }
      }
    })();
    await Promise.all([...writers, churn]);
    await settle(`round ${round}`);
    for (let step = 0; step < 4; step++) {
      const w = await oneWrite();
      await settle(`round ${round}, after ${w}`);
    }
    if (args.ddl) {
      const steps = ddl(r, p, ddlSeq++);
      const behind = r.chance(0.5);
      for (const s of steps) {
        writes.push(s);
        stats.ddl++;
        await admin.unsafe(s).catch(() => {});
        // Half the time, writes right behind the DDL, so that they meet read sets captured before it; else DDL alone must reach what it changed.
        if (behind) await oneWrite();
      }
      await settle(`round ${round}, after ${steps.join("; ")}`);
    }
    if (args.chaos && r.chance(0.5)) {
      stats.kills++;
      const [{ pid }] = (await admin.unsafe<{ pid: number }[]>("select coalesce((kyber.server()::json->>'worker')::int, 0) as pid")) as [{ pid: number }];
      if (pid) await admin.unsafe(`select pg_terminate_backend(${pid})`).catch(() => {});
      await Promise.all([transaction(), transaction()]);
      await settle(`round ${round}, after the worker was terminated`);
    }
    console.log(`seed ${seed} round ${round}: ${JSON.stringify(stats)} live ${lives.length}, failures ${failures.length}`);
  }
  await Promise.all(lives.map((t) => t.live.close().catch(() => {})));
  await Promise.all(clients.map((c) => c.end()));
  for (const s of [`drop view if exists ${p}_v cascade`, `drop table if exists ${p}_a, ${p}_b, ${p}_c, ${p}_p, ${p}_dead cascade`, `drop table if exists ${p}_p2`, `drop function if exists ${p}_plpgsql(int)`, `drop type if exists ${p}_mood cascade`, `drop domain if exists ${p}_pos cascade`]) await admin.unsafe(s).catch(() => {});
  await admin.end();
  if (args.log) {
    const state = scanServer(args.log, logStart, startedAt);
    for (const t of [...state.traps, ...state.signals, ...state.sanitizer]) {
      failures.push(t);
      console.log(`SERVER: ${t}`);
    }
  }
  console.log(`seed ${seed}: ${JSON.stringify(stats)}; ${failures.length} failures`);
  return failures.length;
};

let total = 0;
const firstSeed = Number(args.seed);
for (let s = firstSeed; s < firstSeed + Number(args.seeds); s++) total += await runSeed(s);
console.log(`${Number(args.seeds)} seeds from ${firstSeed}: ${total} failures`);
process.exit(total ? 1 : 0);
