// A fuzz of the shapes a probe reaches beyond one table: joins, sublinks, row-level security, several rows per driving row, windows on them, a view, a partitioned table, each ordered or as a multiset, and the shapes that must stay on runs (a self join, a function that reads the driving table). After each round every result must equal the statement run in a fresh transaction as the same role and settings. Probation and scrubbing are off in its database, so that what it holds against a run is the probe's work alone.
//
//   FUZZ_PG=postgres://… [FUZZ_FANOUT=<k>] env -u NODE_COMPAT nub bench/probe-fuzz.ts <seed> <rounds>
//
// The statements with no LIMIT are live feeds too, on the primary, as the same identity: those a feed takes (one table, through a view or its partitions, under a policy on it) are held to a prefix of a fresh run, or loaded whole and held as a multiset; the rest are refused.
// FUZZ_PG names a server with kyber installed, preloaded or not; it makes and drops a database of its own. It exits nonzero on a difference.
// FUZZ_FANOUT=k makes each statement's owner its parameter, $1 modulo 6, and watches it under k parameters, two thirds of them one owner's: queries of one statement apart only in their parameters, which a commit reaches together and the worker probes as a family where it can.
// KYBER_TEST_LIVE names a physical standby for the subscriptions and worker counts.
import { standbyFor } from "../test/standby.ts";
import postgres, { type LiveFeed, Postgres } from "../src/index.ts";

const base = process.env.FUZZ_PG;
if (!base) throw new Error("FUZZ_PG names no server");
const dbUrl = (name: string) => Object.assign(new URL(base), { pathname: "/" + name }).href;
const J = (x: unknown) => JSON.stringify(x, (_, v) => (typeof v === "bigint" ? `${v}n` : v instanceof Date ? v.toISOString() : v));
const seed = Number(process.argv[2] ?? 1);
const rounds = Number(process.argv[3] ?? 30);
const fanout = Number(process.env.FUZZ_FANOUT ?? 0);
let s = seed >>> 0;
const rnd = (n: number) => { s = (s * 1664525 + 1013904223) >>> 0; return Math.floor((s / 4294967296) * n); };
for (let i = 0; i < 8; i++) rnd(2);
const pick = <T,>(a: readonly T[]): T => a[rnd(a.length)]!;
const maybe = (p: number) => rnd(1000) < p * 1000;
const name = `kyber_probe_fuzz_${seed}`;
/** Without the preload the worker's active slot refuses DROP DATABASE, even WITH (FORCE): closing the database ends the worker, and the drop goes once its slot has. */
async function dropDatabase(admin: Postgres): Promise<void> {
  if ((await admin.query("select 1 from pg_database where datname = $1", [name])).length > 0) await admin.query(`alter database ${name} allow_connections false`);
  for (let t = 0; ; t++) {
    try {
      await admin.query(`drop database if exists ${name} with (force)`);
      return;
    } catch (e) {
      if ((e as { code?: string }).code !== "55006" || t >= 600) throw e;
      await new Promise((r) => setTimeout(r, 50));
    }
  }
}
{
  const admin = new Postgres(base, { max: 1 });
  await dropDatabase(admin);
  await admin.query(`create database ${name}`);
  await admin.query(`alter database ${name} set kyber.delta_probation = 0`);
  await admin.query(`alter database ${name} set kyber.delta_scrub_share = 0`);
  await admin.end();
}
const replica = standbyFor(dbUrl(name));
const db: any = new Postgres(dbUrl(name), { max: 6, ...(replica && { watchUrl: replica.url }) });
await db.query("create extension kyber");
const pg18 = Number((await db.query("select current_setting('server_version_num') as v"))[0].v) >= 180000;
await db.query("do $$ begin if not exists (select from pg_roles where rolname = 'pf_user') then create role pf_user nologin; end if; end $$");
await db.query("create table orgs (id int primary key, name text not null, active bool not null default true, n int not null default 0)");
await db.query(`create table items (id int primary key, owner int not null, org int, title text, n int, big text, arr int[], parent int${pg18 ? ", vt int generated always as (coalesce(n, 0) * 3) virtual" : ""})`);
await db.query("create index on items (owner)");
await db.query("create index on items (org)");
await db.query("create table tags (item int not null, tag text not null, weight int not null default 1, primary key (item, tag))");
await db.query("create table members (room int not null, user_id int not null, primary key (room, user_id))");
await db.query(`create table msgs (id int primary key, room int not null, body text, n int not null default 0)`);
await db.query("create index on msgs (room, id)");
await db.query("alter table msgs enable row level security");
await db.query("create policy member on msgs using (exists (select 1 from members m where m.room = msgs.room and m.user_id = current_setting('app.user')::int))");
await db.query("create table notes (id int primary key, owner int not null, body text, n int not null default 0)");
await db.query("create index on notes (owner)");
await db.query("alter table notes enable row level security");
await db.query("create policy mine on notes using (owner = current_setting('app.user')::int)");
await db.query("create table parts (owner int not null, id int not null, title text, n int, primary key (owner, id)) partition by hash (owner)");
for (let r = 0; r < 3; r++) await db.query(`create table parts_${r} partition of parts for values with (modulus 3, remainder ${r})`);
await db.query("create index on parts (title)");
// No key: logged whole, each row its own key, its copies a multiset.
await db.query("create table logs (room int not null, who text, n int not null default 0)");
await db.query("alter table logs replica identity full");
await db.query("create index on logs (room)");
await db.query("create view item_orgs as select i.id, i.owner, i.title, i.n, o.name from items i join orgs o on o.id = i.org");
await db.query("grant select on orgs, items, tags, members, msgs, notes, parts, item_orgs to pf_user");
await db.query("create function item_count(o int) returns bigint language sql stable as 'select count(*) from items where owner = o'");
await db.query("create function org_name(o int) returns text language plpgsql stable as 'declare r text; begin select name into r from orgs where id = o; return r; end'");
await db.query("insert into orgs select g, 'org' || g, g % 3 <> 0 from generate_series(1, 8) g");
await db.query("insert into items (id, owner, org, title, n, arr) select g, g % 6, 1 + g % 8, 't' || g, g % 5, array[g, g + 1] from generate_series(1, 120) g");
await db.query("insert into tags select g, 'a', 1 from generate_series(1, 120, 2) g");
await db.query("insert into tags select g, 'b', 2 from generate_series(1, 120, 3) g");
await db.query("insert into members select r, u from generate_series(0, 5) r, generate_series(1, 4) u where (r + u) % 2 = 0");
await db.query("insert into msgs select g, g % 6, 'm' || g from generate_series(1, 100) g");
await db.query("insert into notes select g, g % 5, 'n' || g from generate_series(1, 60) g");
await db.query("insert into parts select g % 6, g, 't' || (g % 9), g % 4 from generate_series(1, 90) g");
await db.query("insert into logs select g % 6, 'w' || (g % 4), g % 3 from generate_series(1, 120) g");
await db.query("analyze");
const lim = () => (maybe(0.3) ? ` limit ${pick([1, 2, 3, 7])}` : "");
const o = () => rnd(6);
/** A statement's owner: a literal, or under FUZZ_FANOUT its parameter, $1, read modulo 6, so that queries apart in their parameters can share an owner. */
const po = () => (fanout ? "($1::int % 6)" : String(o()));
const statements: (() => { text: string; as?: any; onPath?: boolean })[] = [
  () => ({ text: `select i.id, i.title, o.name from items i join orgs o on o.id = i.org where i.owner >= ${po()} and i.owner < ${po()} order by i.id${lim()}` }),
  () => ({ text: `select i.id, i.title, i.n, o.name from items i join orgs o on o.id = i.org where i.owner = ${po()} order by i.id${lim()}` }),
  () => ({ text: `select i.id, i.n, o.name, o.n as on from items i left join orgs o on o.id = i.org where i.owner = ${po()} order by i.id desc${lim()}` }),
  () => ({ text: `select i.id, t.tag, t.weight, i.title from items i join tags t on t.item = i.id where i.owner = ${po()} order by i.id, t.tag${lim()}` }),
  () => ({ text: `select i.id, t.tag, i.n from items i left join tags t on t.item = i.id where i.owner = ${po()} order by i.id, t.tag nulls first${lim()}` }),
  () => ({ text: `select i.id, i.title from items i where i.owner = ${po()} and exists (select 1 from tags t where t.item = i.id and t.weight > 1) order by i.id${lim()}` }),
  () => ({ text: `select i.id, i.n from items i where i.owner = ${po()} and not exists (select 1 from tags t where t.item = i.id) order by i.n desc nulls last, i.id${lim()}` }),
  () => ({ text: `select i.id, (select name from orgs o where o.id = i.org) as org_name from items i where i.owner = ${po()} order by i.id${lim()}` }),
  () => ({ text: `select o.id as oid, o.name, i.id, i.title from orgs o left join items i on i.org = o.id and i.owner = ${po()} where o.active order by o.id, i.id${lim()}` }),
  () => ({ text: `select i.id, o.name, i.n from items i join orgs o on o.id = i.org where o.active and i.n >= ${rnd(3)} order by o.name, i.id${lim()}` }),
  () => ({ text: `select i.id, i.n${pg18 ? ", i.vt, i.vt + 1 as vp" : ""} from items i where i.owner = ${po()}${pg18 && maybe(0.5) ? " and i.vt >= 3" : ""} order by ${pg18 && maybe(0.5) ? "i.vt, " : ""}i.id${lim()}` }),
  () => ({ text: `select a.id, b.id as pid from items a left join items b on b.id = a.parent where a.owner = ${po()} order by a.id${lim()}` }),
  () => ({ text: `select i.id, item_count(i.owner) as c from items i where i.owner = ${po()} order by i.id${lim()}` }),
  () => ({ text: `select i.id, org_name(i.org) as nm from items i where i.owner = ${po()} order by i.id${lim()}` }),
  () => ({ text: `select i.id, u.v, u.ord from items i, lateral unnest(i.arr) with ordinality u(v, ord) where i.owner = ${po()} order by i.id, u.ord${lim()}` }),
  () => ({ text: `select i.id, length(i.big) as l, md5(i.big) as h from items i where i.owner = ${po()} order by i.id${lim()}` }),
  () => ({ text: `select id, big from items where owner = ${po()} order by id${lim()}` }),
  () => ({ text: `select id, body, n from msgs order by id desc${lim()}`, as: { role: "pf_user", settings: { "app.user": String(1 + rnd(4)) } } }),
  () => ({ text: `select id, body from msgs where room = ${po()} order by id desc${lim()}`, as: { role: "pf_user", settings: { "app.user": String(1 + rnd(4)) } } }),
  () => ({ text: `select id, body, n from notes order by id${lim()}`, as: { role: "pf_user", settings: { "app.user": String(rnd(5)) } } }),
  () => ({ text: `select n.id, n.body, m.user_id from notes n join members m on m.room = n.owner where m.user_id = 1 order by n.id, m.user_id${lim()}`, as: { role: "pf_user", settings: { "app.user": String(rnd(5)) } } }),
  () => ({ text: `select id, title, name from item_orgs where owner = ${po()} order by id${lim()}` }),
  () => ({ text: `select v.id, v.name, t.tag from item_orgs v left join tags t on t.item = v.id where v.n >= ${rnd(3)} order by v.id, t.tag nulls first${lim()}` }),
  () => ({ text: `select p.owner, p.id, p.title, o.name from parts p left join orgs o on o.id = p.n where p.title >= 't${rnd(9)}' order by p.id, p.owner${lim()}` }),
  () => ({ text: `select owner, id, n from parts where owner = ${po()} order by n desc nulls last, id${lim()}` }),
  () => ({ text: `select i.id, i.owner, t.tag, rank() over (partition by i.owner order by t.weight) as r from items i left join tags t on t.item = i.id order by r, i.id, t.tag${lim()}` }),
  () => ({ text: `select id, room, sum(n) over (partition by room) as total from msgs order by total, id${lim()}`, as: { role: "pf_user", settings: { "app.user": String(1 + rnd(4)) } } }),
  () => ({ text: `select * from (select owner, id, row_number() over (partition by owner order by n, id) as rn from parts) s where rn <= ${1 + rnd(6)} order by owner, rn${lim()}` }),
  // Sublinks over another table, correlated on its key, on a column outside it, or not at all.
  () => ({ text: `select i.id, i.title from items i where i.owner = ${po()} and i.org in (select id from orgs where active) order by i.id${lim()}` }),
  () => ({ text: `select i.id, (select count(*) from tags t where t.item = i.id and t.weight >= ${rnd(3)}) as c from items i where i.owner = ${po()} order by i.id${lim()}` }),
  () => ({ text: `select i.id, i.n from items i where i.owner = ${po()} and i.n in (select weight from tags where tag = '${pick(["a", "b", "c"])}') order by i.id${lim()}` }),
  () => ({ text: `select i.id from items i where i.owner = ${po()} and i.n not in (select weight from tags where item < ${rnd(60)}) order by i.id${lim()}` }),
  () => ({ text: `select i.id, i.n from items i where i.owner = ${po()} and i.n > all (select weight from tags t where t.item = i.id) order by i.id${lim()}` }),
  () => ({ text: `select o.id, o.name from orgs o where exists (select 1 from items i where i.org = o.id and i.n > ${rnd(4)}) order by o.id${lim()}` }),
  // Correlated on a column outside the sublink table's key: an update or a deletion probes by the worker's map of its rows.
  () => ({ text: `select o.id, (select count(*) from items i where i.org = o.id and i.n > ${rnd(4)}) as c from orgs o order by o.id${lim()}` }),
  () => ({ text: `select t.item, t.tag, t.weight from tags t where t.weight in (select n from items where owner = ${po()}) order by t.item, t.tag${lim()}` }),
  // UNION ALL arms over tables whose keys collide.
  () => ({ text: `select i.id, i.title, 'i' as src from items i where i.owner = ${po()} union all select o.id, o.name, 'o' from orgs o where o.active order by src, id${lim()}` }),
  () => ({ text: `select n, owner, 'i' as src, id from items where owner = ${po()} and n > ${rnd(4)} union all select n, owner, 'n', id from notes where owner = ${rnd(5)} union all select n, room, 'm', id from msgs where room = ${po()} order by src, id${lim()}` }),
  () => ({ text: `select owner, n from items where n = ${rnd(5)} union all select owner, n from notes where n < ${rnd(3)}` }),
  // UNION: arms keyed by every column, the second's not its key, through the worker's map.
  () => ({ text: `select owner, n from items where n = ${rnd(5)} union select owner, n from notes where n < ${rnd(3)}` }),
  () => ({ text: `select owner from items where n > ${rnd(4)} union select room from msgs where n < ${rnd(3)} union select owner from notes order by owner${lim()}` }),
  // A table with no key drives: alone, joined, and under a sublink.
  () => ({ text: `select room, who, n from logs where room = ${po()} order by who, n${lim()}` }),
  () => ({ text: `select l.room, l.who, o.name from logs l join orgs o on o.id = l.room where l.n >= ${rnd(3)} order by l.room, l.who, o.name${lim()}` }),
  () => ({ text: `select room, who from logs l where exists (select 1 from members m where m.room = l.room and m.user_id = ${1 + rnd(4)}) order by room, who${lim()}` }),
];
await replica?.replayed(db);
// A share drop their ORDER BY and LIMIT: their result is a multiset, compared with a fresh run's as one.
const lives: { text: string; params: unknown[]; as?: any; live: any; bag: boolean }[] = [];
const seen = new Set<string>();
for (let i = 0; i < 60; i++) {
  const st = pick(statements)();
  // A statement with no ORDER BY of its own is a multiset either way.
  const bag = maybe(0.3) || !/ order by /.test(st.text);
  if (bag) st.text = st.text.replace(/ order by .*$/, "");
  const k = st.text + J(st.as ?? null);
  if (seen.has(k)) continue;
  seen.add(k);
  const owner = o();
  for (let p = 0; p < Math.max(fanout, 1); p++) {
    const params = /\$1/.test(st.text) ? [p < (2 * fanout) / 3 ? owner + 6 * p : p] : [];
    try { lives.push({ text: st.text, params, as: st.as, bag, live: await (st.as ? db.as(st.as) : db).watch(st.text, params) }); } catch (e) { console.log("refused", (e as Error).message.slice(0, 120), st.text); }
  }
}
const sql = replica ? undefined : postgres(dbUrl(name), { max: 4 });
const feeds: { text: string; on: ReturnType<typeof postgres>; feed: LiveFeed<Record<string, unknown>>; bag: boolean }[] = [];
if (sql && !fanout)
  for (const l of lives.filter((l) => !/ limit /.test(l.text))) {
    const on = l.as ? sql.as(l.as) : sql;
    try {
      const feed = await on.feed<Record<string, unknown>>(l.text, { pageSize: 2 + rnd(6) });
      if (l.bag) await feed.loadAll();
      feeds.push({ text: l.text, on, feed, bag: l.bag });
    } catch (e) { console.log("feed refused", (e as Error).message.slice(0, 100), l.text); }
  }
let nextItem = 1000, nextMsg = 1000, nextNote = 1000;
const anyItem = () => 1 + rnd(150);
const big = () => `(select string_agg(md5(g::text || ${rnd(1000)}), '') from generate_series(1, 300) g)`;
const write = () => {
  switch (rnd(30)) {
    // Copies of a row with no key come, change one at a time and together, and go.
    case 28: return pick([`insert into logs values (${o()}, ${pick(["null", `'w${rnd(4)}'`])}, ${rnd(3)})`, `insert into logs select room, who, n from logs where room = ${o()} limit 2`, `delete from logs where ctid = (select ctid from logs where room = ${o()} limit 1)`]);
    case 29: return pick([`update logs set n = ${rnd(3)} where ctid = (select ctid from logs where room = ${o()} and who = 'w${rnd(4)}' limit 1)`, `update logs set room = ${o()} where room = ${o()} and n = ${rnd(3)}`, `update logs set who = 'w${rnd(4)}' where who is null and room = ${o()}`]);
    case 0: case 1: return `insert into items (id, owner, org, title, n, arr) values (${nextItem++}, ${o()}, ${pick(["null", 1 + rnd(9)])}, 't${rnd(9)}', ${pick(["null", rnd(9)])}, '{${rnd(9)},${rnd(9)}}') on conflict do nothing`;
    case 2: return `delete from items where id = ${anyItem()}`;
    case 3: return `update items set id = ${nextItem++} where id = ${anyItem()}`;
    case 4: return `update items set owner = ${o()} where id = ${anyItem()}`;
    case 5: return `update items set org = ${pick(["null", 1 + rnd(9)])} where id = ${anyItem()}`;
    case 6: case 7: return `update items set n = ${pick(["null", rnd(9)])}, title = 't${rnd(9)}' where id = ${anyItem()}`;
    case 8: return `update items set big = ${pick(["null", "'s'", big()])} where id = ${anyItem()}`;
    case 9: return `update items set parent = ${anyItem()} where id = ${anyItem()}`;
    case 10: return `update orgs set name = 'org${rnd(99)}' where id = ${1 + rnd(9)}`;
    case 11: return `update orgs set active = not active, n = n + 1 where id = ${1 + rnd(9)}`;
    case 12: return `insert into orgs values (${1 + rnd(12)}, 'new${rnd(9)}') on conflict do nothing`;
    case 13: return `delete from orgs where id = ${7 + rnd(6)}`;
    case 14: return `insert into tags values (${anyItem()}, '${pick(["a", "b", "c"])}', ${rnd(4)}) on conflict do nothing`;
    case 15: return `delete from tags where item = ${anyItem()}`;
    case 16: return `update tags set weight = ${rnd(4)} where item = ${anyItem()}`;
    case 17: return `insert into members values (${o()}, ${1 + rnd(4)}) on conflict do nothing`;
    case 18: return `delete from members where room = ${o()} and user_id = ${1 + rnd(4)}`;
    case 19: return `insert into msgs values (${nextMsg++}, ${o()}, 'm${rnd(9)}')`;
    case 20: return pick([`update msgs set n = n + 1, body = 'x${rnd(9)}' where id = ${1 + rnd(100)}`, `delete from msgs where id = ${1 + rnd(120)}`, `update msgs set room = ${o()} where id = ${1 + rnd(100)}`]);
    case 21: return pick([`insert into notes values (${nextNote++}, ${rnd(5)}, 'n${rnd(9)}')`, `update notes set n = n + 1 where id = ${1 + rnd(70)}`, `update notes set owner = ${rnd(5)} where id = ${1 + rnd(70)}`, `delete from notes where id = ${1 + rnd(70)}`]);
    // Many rows at once, on the driving table and on the tables joined or read by a sublink: their keys go to one probe as a set.
    case 22: return pick([`update items set n = ${pick(["null", rnd(9)])} where owner = ${o()}`, `update items set org = ${1 + rnd(9)} where id % 7 = ${rnd(7)}`, `delete from items where owner = ${o()} and id % 3 = ${rnd(3)}`]);
    case 23: return pick([`update tags set weight = weight + 1 where tag = '${pick(["a", "b"])}'`, `delete from tags where item between ${anyItem()} and ${anyItem()}`, `insert into tags select g, 'c', ${rnd(4)} from generate_series(${anyItem()}, ${anyItem()}) g on conflict do nothing`]);
    case 24: return pick([`update orgs set active = not active where id <= ${1 + rnd(8)}`, `insert into items (id, owner, org, title, n) select g, g % 6, 1 + g % 8, 't' || g, g % 5 from generate_series(${nextItem}, ${(nextItem += 12) - 1}) g`]);
    // A row of a partitioned table changes in its partition, moves to another, comes and goes.
    default: return pick([`insert into parts values (${o()}, ${nextItem++}, 't${rnd(9)}', ${rnd(9)}) on conflict do nothing`, `update parts set title = 't${rnd(9)}', n = ${rnd(9)} where id = ${1 + rnd(100)}`, `update parts set owner = ${o()} where id = ${1 + rnd(100)}`, `delete from parts where id = ${1 + rnd(100)}`]);
  }
};
const server = async () => JSON.parse((await (replica?.worker ?? db).query("select kyber.server() as s"))[0].s);
const fresh = async (l: { text: string; params: unknown[]; as?: any }) => {
  if (!l.as) return db.query(l.text, l.params);
  return db.transaction(async (tx: any) => {
    await tx.query(`select set_config('app.user', $1, true)`, [l.as.settings["app.user"]]);
    await tx.query(`set local role ${l.as.role}`);
    return tx.query(l.text, l.params);
  });
};
let bad = 0;
const before = await server();
const hist: string[] = [];
for (let r = 0; r < rounds; r++) {
  let last: string | undefined;
  const n = 1 + rnd(4);
  for (let t = 0; t < n; t++) {
    const m = 1 + rnd(4);
    const list: string[] = [];
    for (let j = 0; j < m; j++) list.push(write());
    hist.push(list.join(" ;; "));
    try {
      last = await db.transaction(async (tx: any) => {
        for (const q of list) await tx.query(q);
        return (await tx.query("select pg_current_xact_id()::text as x"))[0].x;
      });
    } catch { /* a violated key rolls it back */ }
  }
  await Promise.all(lives.map((l, i) => (last && (i + r) % 2 ? l.live.awaitTxId(last, { timeout: 60000 }) : l.live.sync({ timeout: 60000 })).catch((e: Error) => { if (l.live.status !== "error") throw e; })));
  for (const f of [...feeds]) {
    const want = await f.feed.sync({ timeout: 60000 }).then(() => f.on.unsafe(f.text), (e: Error) => e);
    const rows = (x: readonly unknown[]) => (f.bag ? J(x.map((r) => J(r)).sort()) : J(x));
    if (want instanceof Error || rows(f.feed.data) !== rows(f.bag ? [...want] : [...want].slice(0, f.feed.data.length))) {
      bad++;
      console.log(`BAD feed round ${r}: ${f.text}\n  ${want instanceof Error ? want.message : `feed : ${J(f.feed.data).slice(0, 500)}\n  fresh: ${J([...want].slice(0, f.feed.data.length)).slice(0, 500)}`}\n  last writes: ${hist.slice(-n).join(" | ").slice(0, 700)}`);
      feeds.splice(feeds.indexOf(f), 1);
      await f.feed.close();
      continue;
    }
    if (!f.bag && maybe(0.25)) await f.feed.loadMore();
  }
  for (const l of [...lives]) {
    if (l.live.status === "error") continue;
    const want = await fresh(l);
    const rows = (x: any[]) => (l.bag ? J(x.map((r) => J(r)).sort()) : J(x));
    if (rows(l.live.data) !== rows(want)) {
      bad++;
      console.log(`BAD round ${r}: ${l.text} ${J(l.params)} ${J(l.as ?? null)}\n  live : ${J(l.live.data).slice(0, 500)}\n  fresh: ${J(want).slice(0, 500)}\n  last writes: ${hist.slice(-n).join(" | ").slice(0, 700)}`);
      lives.splice(lives.indexOf(l), 1);
      await l.live.close();
    }
  }
}
const after = await server();
const failed = lives.filter((l) => l.live.status === "error");
console.log(`seed ${seed} queries ${lives.length} failed ${failed.length} bad ${bad}; deltas ${after.deltas - before.deltas} probes ${after.probes - before.probes} reruns ${after.reruns - before.reruns} mismatches ${after.delta_mismatches} on path ${after.delta_queries} family probes ${after.family_probes - before.family_probes} answering ${after.family_probe_queries - before.family_probe_queries} repairs ${lives.reduce((n, l) => n + l.live.repairCount, 0)}; feeds ${feeds.length} loaded ${feeds.reduce((n, f) => n + f.feed.data.length, 0)} refills ${after.feed_refills - before.feed_refills} resets ${after.feed_resets - before.feed_resets} feed mismatches ${after.feed_mismatches - before.feed_mismatches}`);
for (const f of feeds) await f.feed.close().catch(() => {});
await sql?.end();
for (const f of failed.slice(0, 3)) console.log("failed:", f.text, f.live.error?.message);
for (const l of lives) await l.live.close().catch(() => {});
await replica?.worker.end();
await db.end().catch(() => {});
{
  const a = new Postgres(base, { max: 1 });
  await dropDatabase(a);
  await a.end();
}
process.exit(bad > 0 ? 1 : 0);
