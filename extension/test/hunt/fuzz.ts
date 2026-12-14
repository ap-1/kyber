// A random driver: queries from a grammar over a small schema, live at once, under writes from a grammar, with an
// oracle on every delivered state: each batch's events rebuild its value from the one before, the stream's digest
// holds (no repairs), and once `sync()` resolves, the result equals a fresh run of the statement.
//
// Seeded: the same --seed makes the same schema, statements and write order. What runs at once (--writers > 1)
// races, as it must to find races, so a failure in a concurrent phase may take some rounds to come back. Single
// writes are checked one by one. A failure is written out with its statement, settings and the writes before it.
//
//   env -u NODE_COMPAT nub extension/test/hunt/fuzz.ts --url <postgres url> --seed 1 --rounds 20 \
//     [--queries 40] [--writers 4] [--ddl] [--chaos] [--crash] [--loss-windows] [--expiry] [--no-families] [--log <server log>] [--out <directory>] [--seeds 10] [--only-query <text>] [--max-failures 50]
//
// With --standby <url> the live queries and their fresh runs are on that standby, and --url is its primary, which takes the writes; --promote promotes it halfway through the first seed, and the writes follow it.
//
// --loss-windows gives each plain table a loss window, so that its writes commit without waiting for a flush and the worker flushes them before it shows them.
// --expiry makes the rows of the main table expire by its ts, which it then writes from 20 hours ago to a day ahead: the sweeper deletes the
// rows written in the past as they are written, and none other during the run, so that once those are gone nothing writes while results are compared.
//
// Each seed also opens up to eight of its statements as live feeds, on a primary: half load every row and must hold a fresh run's rows, the others load a few pages and must hold only rows a fresh run returns.
//
// Each seed also holds families: one statement live many times with other parameters and identities, under row-level security, so that the worker runs them as one execution and takes changes on the delta path. --chaos terminates and cancels the worker at random moments. --crash kills it with SIGKILL, which restarts the server, so the persistent slot and every client go through a crash; run it on a server of its own, on this machine. A run ends by checking nothing is left behind: no subscription, no query, no undelivered byte.
import { mkdirSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import postgres, { LiveError, Postgres, type LiveFeed, type LiveQuery } from "../../../kybersql/src/index.ts";
import { apply, Reader, replacer, sleep } from "../../../kybersql/test/helpers.ts";
import { scanServer } from "./report.ts";

const { values: args } = parseArgs({
  options: {
    url: { type: "string" },
    seed: { type: "string", default: "1" },
    seeds: { type: "string", default: "1" },
    rounds: { type: "string", default: "10" },
    queries: { type: "string", default: "40" },
    writers: { type: "string", default: "4" },
    ddl: { type: "boolean", default: false },
    chaos: { type: "boolean", default: false },
    crash: { type: "boolean", default: false },
    "loss-windows": { type: "boolean", default: false },
    expiry: { type: "boolean", default: false },
    "no-families": { type: "boolean", default: false },
    standby: { type: "string" },
    promote: { type: "boolean", default: false },
    "sync-timeout": { type: "string", default: "60000" },
    log: { type: "string" },
    out: { type: "string", default: "/tmp/kyber-fuzz" },
    "only-query": { type: "string" },
    "max-failures": { type: "string", default: "50" },
  },
});
const url = args.url!;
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

/** A ts the main table is written with, `k` hours on: from 2026, or with --expiry from 20 hours ago. */
const tsAt = (k: string | number) => `${args.expiry ? "now() - interval '20 hours'" : "timestamptz '2026-01-01 00:00+00'"} + ${k} * interval '1 hour'`;

const schema = (p: string) => `
drop view if exists ${p}_v cascade;
drop table if exists ${p}_a, ${p}_b, ${p}_c, ${p}_p, ${p}_dead, ${p}_n, ${p}_e cascade;
drop type if exists ${p}_mood cascade;
drop domain if exists ${p}_pos cascade;
create type ${p}_mood as enum ('sad', 'ok', 'happy');
create domain ${p}_pos as int check (value >= 0);
create table ${p}_a (id int primary key, g int not null, t text, d date, ts timestamptz, j jsonb, n numeric, tags text[], r int4range, flag bool not null default false, m ${p}_mood, pos ${p}_pos, u uuid, big text, gen int generated always as (g * 2) stored);
alter table ${p}_a alter big set storage external;
create table ${p}_e (g int, w int);
insert into ${p}_e select g, g from generate_series(0, 9) g;
analyze ${p}_e;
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
create table ${p}_n (id int primary key, owner int not null, body text);
create index on ${p}_n (owner);
alter table ${p}_n enable row level security;
create policy mine on ${p}_n using (owner::text = current_setting('app.user', true));
do $$ begin if not exists (select from pg_roles where rolname = 'fz_user') then create role fz_user; end if; end $$;
grant select on ${p}_n, ${p}_a to fz_user;
insert into ${p}_n select i, i % 6, 'b' || i from generate_series(1, 120) i;
create or replace function ${p}_leak(int) returns int language plpgsql stable as $$ begin perform set_config('app.user', '0', false); perform set_config('work_mem', '128kB', false); return $1; end $$;
create table ${p}_dead (id int primary key, gone int, keep text);
alter table ${p}_dead drop column gone;
create view ${p}_v as select a.id, a.g, b.w from ${p}_a a left join ${p}_b b on b.a_id = a.id;
create or replace function ${p}_plpgsql(int) returns bigint language plpgsql stable as $$ begin return (select count(*) from ${p}_b where a_id = $1); end $$;
create or replace function ${p}_sql(int) returns setof ${p}_b language sql stable as $$ select * from ${p}_b where a_id = $1 $$;
insert into ${p}_a (id, g, t, d, ts, j, n, tags, r, flag, m, pos, u, big)
  select i, i % 10, 't' || (i % 20), date '2026-01-01' + (i % 40), ${tsAt("(i % 40)")}, jsonb_build_object('k', i % 5), (i % 12)::numeric / 2, array['x' || (i % 7)], int4range(i % 30, (i % 30) + 3), i % 3 = 0, (array['sad','ok','happy'])[1 + i % 3]::${p}_mood, i % 9, ('00000000-0000-0000-0000-' || lpad((i % 16)::text, 12, '0'))::uuid, case when i % 25 = 0 then repeat(md5(i::text), 400) end
  from generate_series(1, 400) i;
insert into ${p}_b select i, i % 100, i % 11, 's' || (i % 13) from generate_series(1, 300) i;
insert into ${p}_c select i % 20, i % 7 from generate_series(1, 200) i;
insert into ${p}_p select i, i % 30, 'v' || (i % 9) from generate_series(1, 300) i;
insert into ${p}_dead select i, 'k' || i from generate_series(1, 50) i;
analyze ${p}_a, ${p}_b, ${p}_c, ${p}_p, ${p}_dead, ${p}_n;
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

/** A statement that reads, ordered by every column it returns, or now and then with no ORDER BY, whose result is then a multiset. */
const query = (r: Rng, p: string): string => {
  const where = () => (r.chance(0.85) ? ` where ${predicate(r, p, "a")}` : "");
  const limit = () => (r.chance(0.25) ? ` limit ${1 + r.int(20)}` : "");
  const shapes: (() => string)[] = [
    () => `select a.id, a.g from ${p}_a a where a.id > ${r.int(20)} and a.id <= ${r.int(40)} and a.g >= ${r.int(5)} order by a.id${limit()}`,
    () => `select a.id, a.g, a.t from ${p}_a a${where()} order by 1, 2, 3${limit()}`,
    () => `select a.id, a.d, a.ts, a.n, a.j, a.tags, a.r, a.m, a.pos, a.u, a.flag, a.gen from ${p}_a a${where()} order by a.id${limit()}`,
    () => `select a.id, a.big from ${p}_a a${where()} order by 1${limit()}`,
    () => `select count(*)::int4 as n from ${p}_a a${where()}`,
    () => `select a.g, count(*)::int4 as n, sum(a.id)::int4 as s from ${p}_a a${where()} group by a.g order by 1`,
    () => `select a.g, a.flag, count(*)::int4 as n from ${p}_a a${where()} group by rollup (a.g, a.flag) order by 1 nulls first, 2 nulls first, 3`,
    () => `select a.g, count(*)::int4 as n from ${p}_a a${where()} group by a.g having count(*) > ${r.int(5)} order by 1`,
    () => `select distinct a.t from ${p}_a a${where()} order by 1`,
    () => `select a.id, (row_number() over (partition by a.g order by a.id))::int4 as rn from ${p}_a a${where()} order by 1${limit()}`,
    () => `select id, k, sum(id) over (partition by k order by id rows between 2 preceding and 1 following) as rolling from ${p}_p order by k, id${limit()}`,
    () => `select id, k, rn from (select id, k, row_number() over (partition by k order by id desc) as rn from ${p}_p) s where rn <= 3 order by k, rn${limit()}`,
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
  const text = r.pick(shapes)();
  return r.chance(0.25) ? text.replace(/ order by [^)]*$/i, "") : text;
};

/** A write. */
const write = (r: Rng, p: string): string => {
  const id = () => 1 + r.int(460);
  const choices: (() => string)[] = [
    () => `insert into ${p}_a (id, g, t, d, ts, j, n, tags, r, flag, m, pos, u) values (${id()}, ${r.int(12)}, ${r.chance(0.1) ? "null" : `'t${r.int(22)}'`}, date '2026-01-01' + ${r.int(45)}, ${tsAt(r.int(45))}, '{"k": ${r.int(6)}}', ${r.int(12) / 2}, array['x${r.int(8)}'], int4range(${r.int(30)}, ${30 + r.int(5)}), ${r.chance(0.5)}, '${r.pick(["sad", "ok", "happy"])}', ${r.int(10)}, '00000000-0000-0000-0000-${String(r.int(17)).padStart(12, "0")}') on conflict (id) do update set g = excluded.g, t = excluded.t, d = excluded.d`,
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
    () => (r.chance(0.3) ? `truncate ${p}_c` : `insert into ${p}_c select i % 20, i % 7 from generate_series(1, ${1 + r.int(30)}) i`),
    () => `update ${p}_n set body = body || '.' where id = ${1 + r.int(130)}`,
    () => `update ${p}_n set owner = ${r.int(7)} where id = ${1 + r.int(130)}`,
    () => `insert into ${p}_n values (${200 + r.int(100)}, ${r.int(7)}, 'n') on conflict (id) do update set owner = excluded.owner`,
    () => `delete from ${p}_n where id = ${1 + r.int(300)}`,
    () => `update ${p}_a set g = g where g = ${r.int(10)} and id % 5 = ${r.int(5)}`,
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
/** A statement with no ORDER BY returns its rows in no order: its result compares as a multiset. */
const canonBag = (rows: unknown): string => (Array.isArray(rows) ? JSON.stringify(rows.map((x) => JSON.stringify(x, replacer)).sort()) : canon(rows));

type Tracked = { text: string; settings: string; live: LiveQuery<Record<string, unknown>[]>; reader: Reader<Record<string, unknown>[]>; state: Record<string, unknown>[]; fresh: () => Promise<unknown>; look: (rows: unknown) => string };
type Watchable = { text: string; params?: unknown[]; role?: string; identity?: string; settings?: Record<string, string> };

/** Statements a seed holds many times over, with other parameters and identities: what makes a family, and what the delta path takes. */
const family = (r: Rng, p: string): Watchable[] => {
  const n = 5 + r.int(16);
  const each = <T>(make: (i: number) => T) => Array.from({ length: n }, (_, i) => make(i));
  const shapes: (() => Watchable[])[] = [
    () => each(() => ({ text: `select id, g, t from ${p}_a where g = $1::int order by id`, params: [r.int(12)] })),
    () => each(() => ({ text: `select id, d, ts, j, n, tags, r, m, pos, u from ${p}_a where g = $1::int and id > $2::int order by id limit $3::int`, params: [r.int(10), r.int(300), 1 + r.int(8)] })),
    () => each(() => ({ text: `select id, g from ${p}_a where id = $1::int`, params: [1 + r.int(450)] })),
    () => each(() => ({ text: `select g from ${p}_a where id = $1::int`, params: [1 + r.int(450)] })),
    () => each(() => ({ text: `select id, t from ${p}_a where t = $1::text order by t, id`, params: [`t${r.int(22)}`] })),
    () => each(() => ({ text: `select id, big from ${p}_a where id = $1::int or g = $2::int order by id limit 4`, params: [1 + r.int(450), r.int(10)] })),
    () => each(() => ({ text: `select count(*)::int4 as c from ${p}_a where g = $1::int`, params: [r.int(12)] })),
    () => each(() => ({ text: `select a.id, b.w from ${p}_a a join ${p}_b b on b.a_id = a.id where a.g = $1::int order by 1, 2 limit 6`, params: [r.int(10)] })),
    () => each(() => ({ text: `select id, 100 / ($1::int - 3) as v from ${p}_a where g = $1::int order by id`, params: [r.int(8)] })),
    () => each(() => ({ text: `select id, owner, body from ${p}_n order by id`, role: "fz_user", identity: String(r.int(7)) })),
    () => each(() => ({ text: `select id, body from ${p}_n where id > $1::int order by id limit 5`, params: [r.int(120)], role: "fz_user", identity: String(r.int(7)) })),
    () => each(() => ({ text: `select id, owner, ${p}_leak(id) as l from ${p}_n order by id limit 8`, role: "fz_user", identity: String(r.int(7)) })),
    () => each(() => ({ text: `select n.id, a.t from ${p}_n n join ${p}_a a on a.id = n.id where n.owner = $1::int order by 1`, params: [r.int(7)], role: "fz_user", identity: String(r.int(7)) })),
  ];
  // Every node that keeps something from one run for the next: a family's next query must not read it. On a generic plan from the first run, each its own plan's shape.
  const generic = { plan_cache_mode: "force_generic_plan" };
  const nested = { ...generic, enable_hashjoin: "off", enable_mergejoin: "off" };
  const material = { ...nested, enable_memoize: "off", enable_indexscan: "off", enable_bitmapscan: "off" };
  const hashed = { ...generic, enable_nestloop: "off", enable_mergejoin: "off" };
  const merged = { ...generic, enable_nestloop: "off", enable_hashjoin: "off" };
  const seq = { ...generic, enable_indexscan: "off", enable_bitmapscan: "off" };
  const g = () => r.int(12);
  const shared: (() => Watchable[])[] = [
    () => each(() => ({ text: `select id from ${p}_a where id in (select a_id from ${p}_b where w = $1::int) order by id limit 20`, params: [r.int(11)], settings: generic })),
    () => each(() => ({ text: `select id from ${p}_a where g = $1::int and id not in (select a_id from ${p}_b where a_id is not null and w = $2::int) order by id`, params: [g(), r.int(11)], settings: seq })),
    () => each(() => ({ text: `select id from ${p}_a a where exists (select 1 from ${p}_b b where b.a_id = a.id and b.w = $1::int) order by id limit 20`, params: [r.int(11)], settings: nested })),
    () => each(() => ({ text: `select id, g from ${p}_a where g = (select max(x) from ${p}_c where y = $1::int) order by id limit 10`, params: [r.int(8)], settings: generic })),
    () => each(() => ({ text: `select a.id, b.w from ${p}_a a join ${p}_b b on b.a_id = a.id and b.w = $1::int order by 1, 2 limit 15`, params: [r.int(11)], settings: hashed })),
    () => each(() => ({ text: `select a.id, b.w from ${p}_a a join ${p}_b b on b.a_id = a.id and a.g = $1::int order by 1, 2 limit 15`, params: [g()], settings: merged })),
    // An error partway through a node that holds state: the next member must not start from what it left. On a table no write reaches, so that a fresh run says whether the error was the statement's.
    () => each(() => ({ text: `select a.id, e.w from ${p}_a a join ${p}_e e on e.g = a.g where 100 / (e.w - $1::int) > -1000 order by 1, 2 limit 15`, params: [r.int(40)], settings: hashed })),
    () => each(() => ({ text: `select a.id, e.w from ${p}_a a join ${p}_e e on e.g = a.g where 100 / (e.w - $1::int) > -1000 order by 1, 2 limit 15`, params: [r.int(40)], settings: merged })),
    () => each(() => ({ text: `select a.id, e.w, 100 / (e.w - $1::int) as q from ${p}_a a, ${p}_e e order by 1, 2, 3 limit 15`, params: [r.int(40)], settings: material })),
    () => each(() => ({ text: `with s as materialized (select a.g, 100 / (e.w - $1::int) as q from ${p}_a a, ${p}_e e) select g, q from s order by 1, 2 limit 10`, params: [r.int(40)], settings: generic })),
    () => each(() => ({ text: `select a.id, (select sum(100 / (e.w - $1::int)) from ${p}_e e) as s from ${p}_a a where a.id < 200 order by 1 limit 20`, params: [r.int(40)], settings: generic })),
    () => each(() => ({ text: `select a.g, sum(100 / (e.w - $1::int)) as s from ${p}_a a, ${p}_e e group by a.g order by 1`, params: [r.int(40)], settings: generic })),
    () => each(() => ({ text: `select a.id, b.w from ${p}_a a join ${p}_b b on b.a_id = a.id and a.g = $1::int order by 1, 2 limit 15`, params: [g()], settings: nested })),
    () => each(() => ({ text: `select a.id, c.y from ${p}_a a, ${p}_c c where c.x = a.g and c.y = $1::int and a.id < 60 order by 1, 2 limit 15`, params: [r.int(8)], settings: material })),
    () => each(() => ({ text: `select a.id, s.w from ${p}_a a cross join lateral (select b.w from ${p}_b b where b.a_id = a.id and b.w >= $1::int order by b.w limit 1) s where a.id < 80 order by 1, 2`, params: [r.int(11)], settings: nested })),
    () => each(() => ({ text: `with s as materialized (select id, g from ${p}_a where g = $1::int) select id from s order by id`, params: [g()], settings: generic })),
    () => each(() => ({ text: `select id from ${p}_a where g = $1::int union select a_id from ${p}_b where w = $2::int order by 1 nulls first limit 20`, params: [g(), r.int(11)], settings: generic })),
    () => each(() => ({ text: `select id from ${p}_a where g = $1::int except select a_id from ${p}_b where w = $2::int order by 1`, params: [g(), r.int(11)], settings: generic })),
    () => each(() => ({ text: `select g, count(*)::int4 as c, sum(id)::int4 as s from ${p}_a where g >= $1::int group by g order by 1`, params: [g()], settings: { ...generic, enable_sort: "off" } })),
    () => each(() => ({ text: `select g, count(*)::int4 as c from ${p}_a where g >= $1::int group by g order by 1`, params: [g()], settings: { ...generic, enable_hashagg: "off" } })),
    () => each(() => ({ text: `select id, (row_number() over (partition by g order by id))::int4 as rn from ${p}_a where g <= $1::int order by id limit 12`, params: [g()], settings: generic })),
    () => each(() => ({ text: `select i, a.t from generate_series(1, $1::int) i join ${p}_a a on a.id = i order by 1`, params: [1 + r.int(6)], settings: generic })),
    () => each(() => ({ text: `select u, a.g from unnest(array[$1::int, $2::int]) u join ${p}_a a on a.id = u order by 1`, params: [r.int(50), r.int(50)], settings: generic })),
    () => each(() => ({ text: `with recursive t(n, d) as (select id, 0 from ${p}_a where id = $1::int union all select b.id, t.d + 1 from t join ${p}_b b on b.a_id = t.n where t.d < 2) select n, d from t order by 1, 2 limit 30`, params: [1 + r.int(99)], settings: generic })),
    () => each(() => ({ text: `select id from ${p}_p where k = $1::int order by id, k limit 10`, params: [r.int(32)], settings: { plan_cache_mode: "force_generic_plan" } })),
    () => each(() => ({ text: `select id, k from ${p}_p where k < $1::int order by id, k limit 10`, params: [r.int(32)], settings: { plan_cache_mode: "force_generic_plan" } })),
    () => each(() => ({ text: `select case when $1::int = 0 then a.g else a.id end as c, a.id from ${p}_a a where a.id < $2::int order by 2`, params: [r.int(3), r.int(30)], settings: generic })),
    () => each(() => ({ text: `select id from ${p}_a where t = any(array[$1::text, $2::text]) order by id limit 12`, params: [`t${r.int(22)}`, `t${r.int(22)}`], settings: { ...generic, enable_seqscan: "off", enable_indexscan: "off" } })),
    () => each(() => ({ text: `select id from ${p}_a where id = $1::int or g = $2::int order by id limit 6`, params: [r.int(99), g()], settings: { ...generic, enable_seqscan: "off", enable_indexscan: "off" } })),
    () => each(() => ({ text: `select n.id, n.owner from ${p}_n n where n.id in (select a.id from ${p}_a a where a.g = $1::int) order by 1`, params: [g()], role: "fz_user", identity: String(r.int(7)), settings: generic })),
  ];
  return Array.from({ length: 3 }, () => r.pick(shapes)()).concat(Array.from({ length: 4 }, () => r.pick(shared)())).flat();
};

const settingsSets: Record<string, string>[] = [{}, { enable_seqscan: "off" }, { enable_seqscan: "off", enable_indexscan: "off" }, { enable_seqscan: "off", enable_bitmapscan: "off" }, { enable_hashjoin: "off", enable_mergejoin: "off" }, { enable_nestloop: "off" }, { plan_cache_mode: "force_generic_plan" }, { work_mem: "64kB" }, { enable_material: "off", enable_memoize: "off", enable_hashjoin: "off", enable_mergejoin: "off" }];

let promoted = false;
const runSeed = async (seed: number): Promise<number> => {
  const r = prng(seed);
  const p = `fzs${seed}`;
  const liveUrl = promoted ? args.standby! : (args.standby ?? url);
  const clients = settingsSets.map((connection) => new Postgres(liveUrl, { max: 6, connection }));
  let admin = new Postgres(promoted ? args.standby! : url, { max: 8 });
  const reader = new Postgres(liveUrl, { max: 8 });
  // A standby's worker makes its slot from the primary's next record of running transactions, which a quiet primary logs none of.
  // A client given the primary too (watchUrl) logs one while the slot waits; these have the standby alone, and while one waits on a
  // slot this fuzzer writes nothing, so it logs them itself, as that client would. With hot_standby_feedback off, recovery invalidates
  // slots here again and again, and a new one could wait for the next write until a sync() gave up its minute.
  const nudging = args.standby ? setInterval(() => void (promoted ? undefined : admin.query("select kyber.log_standby_snapshot()").catch(() => {})), 1000).unref() : undefined;
  // On a standby, nothing is there until it is replayed.
  const replayed = async () => {
    if (!args.standby || promoted) return;
    const [{ lsn }] = (await admin.query<{ lsn: string }>("select pg_current_wal_lsn()::text as lsn")) as [{ lsn: string }];
    for (let i = 0; i < 600 && (await reader.query("select 1 where pg_last_wal_replay_lsn() >= $1::pg_lsn", [lsn])).length === 0; i++) await sleep(100);
  };
  const writes: string[] = [];
  const failures: unknown[] = [];
  const stats = { feeds: 0, feedsRefused: 0, watched: 0, refused: 0, errored: 0, batches: 0, compared: 0, lateSync: 0, closed: 0, ddl: 0, writes: 0, kills: 0, cancels: 0, crashes: 0, spurious: 0, promotions: 0 };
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

  for (const s of schema(p).split(/;\n/)) if (s.trim()) await admin.query(s);
  // From 1 to 50 ms by table and seed, apart from the seeded stream, so that the run is the same one as without the flag.
  if (args["loss-windows"]) for (const [i, t] of ["a", "b", "c", "n", "dead", "e"].entries()) await admin.query(`select kyber.loss_window('${p}_${t}', '${1 + ((seed * 7 + i * 13) % 50)} ms')`);
  if (args.expiry) await admin.query(`select kyber.expiry('${p}_a', 'ts')`);

  await replayed();
  const lives: Tracked[] = [];
  const watch = async (w: Watchable | string): Promise<void> => {
    const { text, params = [], role, identity, settings: own } = typeof w === "string" ? ({ text: w } as Watchable) : w;
    const i = identity === undefined && own === undefined ? r.int(clients.length) : 0;
    const client = clients[i]!;
    const asSettings = { ...settingsSets[i], ...own, ...(identity === undefined ? {} : { "app.user": identity }) };
    const settings = JSON.stringify({ params, role, ...asSettings });
    // A fresh run, as the same role, with the same settings and parameters.
    const fresh = async () =>
      role === undefined
        ? client.query(text, params as never)
        : reader.transaction(async (tx) => {
            await tx.query(`set local role ${role}`);
            await tx.query(`select set_config('app.user', '${identity}', true)`);
            return await tx.query(text, params as never);
          });
    try {
      const live = await client.as({ ...(role ? { role } : {}), settings: asSettings }).watch<Record<string, unknown>>(text, params as never);
      stats.watched++;
      lives.push({ text, settings, live, reader: new Reader(live), state: live.initialData as Record<string, unknown>[], fresh, look: / order by [^)]*$/i.test(text) ? canon : canonBag });
    } catch (e) {
      if (e instanceof LiveError) {
        stats.refused++;
        await spuriousError({ text, settings } as Tracked, (e as Error).message, fresh);
      } else if (/does not exist|syntax|cannot|must|violates|out of range|invalid/.test((e as Error).message)) stats.errored++;
      else if (!transient(e as Error)) fail("watch threw", { text, settings } as Tracked, (e as Error).message);
    }
  };
  const transient = (e: Error) => Boolean(args.crash || args.chaos || args.standby) && /recovery conflict|conflict with recovery|connection|terminat|shutting down|recovery mode|not yet accepting|ECONNREFUSED|ECONNRESET|starting up|subscribe again|did not start/i.test(e.message);
  // A live query ended by an error is right only if a fresh run gives one, or the error is the worker's own limit.
  const spuriousError = async (t: Tracked, message: string, fresh: () => Promise<unknown>) => {
    if (/ran past|rerun_timeout|max_result|max_worker_memory|cancel|delivery_memory|too large|larger than|recovery|statement timeout|lock timeout|The query |A live query cannot|may not|not allowed|cannot be|ordered|total order/i.test(message)) return;
    try {
      await fresh();
    } catch {
      return;
    }
    stats.spurious++;
    fail("a live query ended with an error a fresh run does not give", t, message);
  };
  const texts: (Watchable | string)[] = args["only-query"] ? [args["only-query"].replaceAll("$p", p)] : Array.from({ length: Number(args.queries) }, () => query(r, p));
  if (!args["only-query"] && !args["no-families"]) texts.push(...family(r, p));
  await Promise.all(texts.map(watch));
  console.log(`seed ${seed}: ${lives.length} live of ${texts.length}`);

  // Live feeds, through the compatible sql, which runs their fresh runs too, so that both read values alike.
  const feedSql = postgres(liveUrl, { max: 4 });
  type Fed = { text: string; feed: LiveFeed<Record<string, unknown>>; all: boolean };
  const feeds: Fed[] = [];
  if (!args.standby)
    for (const t of texts.filter((t): t is string => typeof t === "string" && !/ limit /i.test(t)).slice(0, 8)) {
      try {
        const feed = await feedSql.feed<Record<string, unknown>>(t, { pageSize: 1 + r.int(20) });
        const all = r.chance(0.5);
        if (all) await feed.loadAll();
        else for (let i = r.int(3); i > 0; i--) await feed.loadMore();
        feeds.push({ text: t, feed, all });
        stats.feeds++;
      } catch (e) {
        if (e instanceof LiveError) stats.feedsRefused++;
        else if (!transient(e as Error) && !/does not exist|syntax|cannot|must|violates|out of range|invalid/.test((e as Error).message)) fail("a feed threw", { text: t, settings: "{}" } as Tracked, (e as Error).message);
      }
    }
  // Once synced, a feed that loaded every row holds a fresh run's rows, and one that loaded some holds only rows a fresh run returns.
  const settleFeeds = async (when: string) => {
    for (const f of [...feeds]) {
      const t = { text: f.text, settings: "{} (a live feed)" } as Tracked;
      const drop = async () => {
        feeds.splice(feeds.indexOf(f), 1);
        await f.feed.close().catch(() => {});
      };
      let fresh: Record<string, unknown>[];
      try {
        await f.feed.sync({ timeout: Number(args["sync-timeout"]) });
        fresh = [...(await feedSql.unsafe(f.text))] as Record<string, unknown>[];
      } catch (e) {
        const message = (e as Error).message;
        await drop();
        if (/differed from a run/.test(message)) fail("a feed's client found a chunk differing from a run", t, `${when}: ${message}`);
        else if (!transient(e as Error) && !/max_worker_memory|stays on runs/.test(message)) await spuriousError(t, message, () => feedSql.unsafe(f.text));
        continue;
      }
      const shown = f.feed.data.map((x) => JSON.stringify(x, replacer));
      const want = fresh.map((x) => JSON.stringify(x, replacer));
      if (f.all ? canonBag(f.feed.data) !== canonBag(fresh) : !shown.every((x) => { const i = want.indexOf(x); if (i < 0) return false; want.splice(i, 1); return true; })) {
        fail("the feed holds rows a fresh run does not", t, `${when}: feed ${canonBag(f.feed.data).slice(0, 600)} fresh ${canonBag(fresh).slice(0, 600)}`);
        await drop();
        continue;
      }
      stats.compared++;
      if (!f.all && r.chance(0.3)) await f.feed.loadMore().catch(() => {});
    }
  };

  // Each batch rebuilds its value from the one before; once synced, the value is a fresh run's.
  const settle = async (when: string) => {
    // The sweeper's deletes are commits too: those of rows written in the past are in before a result is compared.
    if (args.expiry)
      for (let i = 0; ; i++) {
        const left = await admin.query<{ n: string }>(`select count(*)::text as n from ${p}_a where ts <= now()`).catch(() => [{ n: "0" }]);
        if (left[0]!.n === "0") break;
        if (i === 600) {
          fail("the sweeper left expired rows for a minute", null, `${when}: ${left[0]!.n} rows`);
          break;
        }
        await sleep(100);
      }
    for (const t of [...lives]) {
      if (t.reader.error) {
        lives.splice(lives.indexOf(t), 1);
        stats.closed++;
        await spuriousError(t, (t.reader.error as Error).message ?? String(t.reader.error), t.fresh);
        continue;
      }
      let fresh: string;
      try {
        await replayed();
        await t.live.sync({ timeout: Number(args["sync-timeout"]) });
        fresh = t.look(await t.fresh());
      } catch (e) {
        // The statement fails now, after DDL: a fresh run failing says the live query may too.
        if (t.reader.error || transient(e as Error) || /does not exist|cannot|type|column|Live|division/.test((e as Error).message)) continue;
        fail("sync or fresh run failed", t, `${when}: ${(e as Error).message}`);
        continue;
      }
      stats.compared++;
      for (const b of t.reader.drain()) {
        stats.batches++;
        const rebuilt = canon(apply(t.state, b.events as never));
        if (!b.resynced && rebuilt !== canon(b.value)) fail("a batch's events do not rebuild its value", t, { when, before: t.state, events: b.events, value: b.value, txids: b.txids, earlier: t.reader.batches.slice(-6).map((x) => ({ events: x.events, txids: x.txids, resynced: x.resynced, value: x.value })) });
        t.state = b.value;
      }
      if (t.look(t.live.data) === fresh) continue;
      // Not equal right after sync(): either sync() is early, or a commit was missed.
      const deadline = Date.now() + 4_000;
      while (Date.now() < deadline && t.look(t.live.data) !== fresh) {
        await sleep(50);
        fresh = t.look(await t.fresh());
      }
      if (t.look(t.live.data) === fresh) {
        stats.lateSync++;
        fail("sync() resolved before the result caught up", t, when);
      } else fail("the result is not a fresh run's", t, `${when}: live ${t.look(t.live.data).slice(0, 600)} fresh ${fresh.slice(0, 600)}`);
    }
    for (const t of lives) if (t.live.repairCount > 0) fail("the stream needed a repair", t, `${when}: ${t.live.repairCount} repairs`);
    await settleFeeds(when);
  };

  // A write the grammar made may fail as any write can. Only losing the server is news, and the server's log says why.
  const writeFailed = (e: Error) => {
    if (!args.crash && /connection|terminat|shutting down|recovery mode/i.test(e.message)) fail("a write lost the server", null, e.message);
  };
  const oneWrite = async () => {
    const w = write(r, p);
    writes.push(w);
    stats.writes++;
    await admin.query(w).catch(writeFailed);
    return w;
  };
  const transaction = async () => {
    const plan = Array.from({ length: 3 }, () => write(r, p));
    const rollback = r.chance(0.2);
    const savepoint = r.chance(0.5);
    writes.push(`tx: ${plan.join("; ")}${rollback ? "; rollback" : ""}`);
    stats.writes += 3;
    const committed = await admin
      .transaction(async (tx) => {
        await tx.query(plan[0]!);
        await tx.query("savepoint s");
        await tx.query(plan[1]!);
        if (savepoint) await tx.query("rollback to savepoint s");
        await tx.query(plan[2]!);
        if (rollback) throw new Error("rolled back");
        return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
      })
      .catch(writeFailed);
    // Keep the snapshot comparison in settle; also race progress against the other writers.
    const first = lives[0];
    if (first && committed && !args.standby && !args.crash) {
      try {
        await first.live.awaitTxId(committed, { timeout: Number(args["sync-timeout"]) });
      } catch (e) {
        if (first.live.status !== "error" && lives.includes(first)) fail("transaction wait failed", first, String(e));
      }
    }
  };

  const serverUp = async () => {
    for (let i = 0; i < 400; i++) {
      try {
        await admin.query("select 1");
        await reader.query("select 1");
        return;
      } catch {
        await sleep(250);
      }
    }
  };
  let ddlSeq = 1;
  for (let round = 0; round < Number(args.rounds); round++) try {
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
    if (args.promote && !promoted && round === Math.floor(Number(args.rounds) / 2)) {
      // The standby takes over with writes still arriving on the old primary, then the writes follow it.
      const writing = Promise.all([transaction(), transaction()]);
      await sleep(r.int(50));
      await reader.query("select pg_promote(true, 60)");
      promoted = true;
      await writing;
      const old = admin;
      admin = new Postgres(args.standby!, { max: 8 });
      await old.end().catch(() => {});
      stats.promotions++;
      await oneWrite();
      await settle(`round ${round}, after the standby was promoted`);
    }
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
        await admin.query(s).catch(() => {});
        // Half the time, writes right behind the DDL, so that they meet read sets captured before it; else DDL alone must reach what it changed.
        if (behind) await oneWrite();
      }
      await settle(`round ${round}, after ${steps.join("; ")}`);
    }
    const workerPid = async () => ((await reader.query<{ pid: number }>("select coalesce((kyber.server()::json->>'worker')::int, 0) as pid")) as [{ pid: number }])[0].pid;
    if (args.chaos && r.chance(0.5)) {
      stats.kills++;
      const pid = await workerPid();
      if (pid) await reader.query(`select pg_terminate_backend(${pid})`).catch(() => {});
      await Promise.all([transaction(), transaction()]);
      await settle(`round ${round}, after the worker was terminated`);
    }
    if (args.chaos && r.chance(0.5)) {
      // A cancel ends whichever rerun is running, a member of a family among them, and nothing else.
      const writing = Promise.all([transaction(), transaction(), transaction()]);
      for (let i = 0; i < 4; i++) {
        stats.cancels++;
        const pid = await workerPid();
        if (pid) await reader.query(`select pg_cancel_backend(${pid})`).catch(() => {});
        await sleep(r.int(30));
      }
      await writing;
      await settle(`round ${round}, after the worker was cancelled`);
    }
    if (args.crash && r.chance(0.5)) {
      stats.crashes++;
      const pid = await workerPid().catch(() => 0);
      const writing = Promise.all([transaction(), transaction()]).catch(() => {});
      await sleep(r.int(50));
      if (pid) {
        try {
          process.kill(pid, "SIGKILL");
        } catch {
          // It has already gone.
        }
      }
      await writing;
      for (let i = 0; i < 200; i++) {
        try {
          await admin.query("select 1");
          break;
        } catch {
          await sleep(250);
        }
      }
      await settle(`round ${round}, after a crash of the server`);
      await settle(`round ${round}, again after a crash of the server`);
    }
    console.log(`seed ${seed} round ${round}: ${JSON.stringify(stats)} live ${lives.length}, failures ${failures.length}`);
  } catch (e) {
    // The server restarting under a statement the round made, for reasons the log says: the next round goes on from where it is.
    if (!transient(e as Error)) throw e;
    await serverUp();
  }
  await serverUp();
  clearInterval(nudging);
  await Promise.all(lives.map((t) => t.live.close().catch(() => {})));
  await Promise.all(feeds.map((f) => f.feed.close().catch(() => {})));
  await feedSql.end();
  await Promise.all(clients.map((c) => c.end()));
  await reader.end();
  for (const s of [`drop view if exists ${p}_v cascade`, `drop table if exists ${p}_a, ${p}_b, ${p}_c, ${p}_p, ${p}_dead, ${p}_n cascade`, `drop table if exists ${p}_p2`, `drop function if exists ${p}_leak(int)`, `drop function if exists ${p}_plpgsql(int)`, `drop type if exists ${p}_mood cascade`, `drop domain if exists ${p}_pos cascade`]) await admin.query(s).catch(() => {});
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

// Loss windows and expiry need kyber preloaded. Without it each is refused with the reason, and there is nothing of theirs to fuzz.
if (args["loss-windows"] || args.expiry) {
  const check = new Postgres(url, { max: 1 });
  const [{ s }] = (await check.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
  if (!(JSON.parse(s) as { preloaded: boolean }).preloaded) {
    await check.query("drop table if exists fz_preload");
    await check.query("create table fz_preload (id int primary key, ts timestamptz)");
    await check.query("create index on fz_preload (ts)");
    const call = args["loss-windows"] ? "select kyber.loss_window('fz_preload', '1 ms')" : "select kyber.expiry('fz_preload', 'ts')";
    const refusal = await check.query(call).then(
      () => "no error",
      (e: Error) => e.message,
    );
    await check.query("drop table fz_preload");
    await check.end();
    if (!refusal.includes("shared_preload_libraries")) {
      console.log(`FAILURE without the preload: ${call} gave ${refusal}`);
      process.exit(1);
    }
    console.log(`kyber is not preloaded: ${call} is refused (${refusal}), so there is nothing to fuzz`);
    process.exit(0);
  }
  await check.end();
}

let total = 0;
const firstSeed = Number(args.seed);
for (let s = firstSeed; s < firstSeed + Number(args.seeds); s++) total += await runSeed(s);
console.log(`${Number(args.seeds)} seeds from ${firstSeed}: ${total} failures`);

// With every client gone, leases lapse and the worker ends: nothing may be left of what they held.
{
  const check = new Postgres(args.standby ?? url, { max: 1 });
  const server = async () => JSON.parse(((await check.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Record<string, number>;
  const deadline = Date.now() + 150_000;
  let state = await server();
  while (Date.now() < deadline && (state.undelivered_bytes !== 0 || state.subscriptions !== 0 || state.queries !== 0)) {
    await sleep(2000);
    state = await server();
  }
  console.log(`left behind: ${state.undelivered_bytes} undelivered bytes, ${state.subscriptions} subscriptions, ${state.queries} queries`);
  if (state.undelivered_bytes !== 0 || state.subscriptions !== 0 || state.queries !== 0) {
    writeFileSync(join(args.out!, "failure-left-behind.json"), JSON.stringify(state, null, 1));
    total++;
  }
  await check.end();
}
process.exit(total ? 1 : 0);
