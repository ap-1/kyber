// Aggregate statements on the delta path. A group is a key: a change names the group its old row left and the
// one its new row joined, and each group's row is read again for that group alone (a group probe) or made from
// aggregate states the worker keeps, moved by Postgres's own transition functions (kept). Which statements take
// which, what each kind of change costs, and that every state is a fresh run's. Databases of their own, so that
// the worker's counters count these tests alone and each setting meets no other test. With KYBER_TEST_LIVE also
// set, the oracles alone run, watched on that standby of the server.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, faultsTest, liveSkip, randomFrom, restartWorker, sameAsRun, sleep } from "./helpers.ts";
import { standbyFor } from "./standby.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const onStandby = Boolean(process.env.KYBER_TEST_LIVE);
const primaryOnly = skip || (onStandby && "KYBER_TEST_LIVE runs the oracles alone");

type Server = { queries: number; reruns: number; deltas: number; delta_queries: number; delta_checks: number; delta_mismatches: number; delta_revalidations: number; delta_breaks: number; probes: number; maintained: number; folds: number; member_seeds: number; whole_folds: number; probation_passes: number; probation_failures: number; off_path: number; off_path_statements: { statement: string; why: string }[] };
type Live = { data: unknown; repairCount: number; sync(options?: { timeout?: number }): Promise<void>; close(): Promise<void> };
type Identity = "default" | "full" | "index";

/** A database of its own with these settings, its tables, and the worker's figures. */
function database(name: string, settings: Record<string, string | number>) {
  const admin = new Postgres(url!, { max: 1 });
  const at = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const replica = url ? standbyFor(at) : undefined;
  const sql = new Postgres(at, { max: 4, ...(replica && { watchUrl: replica.url }) });
  const server = async () => JSON.parse(((await (replica?.worker ?? sql).query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  const create = async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    // A patched Postgres hands the worker each commit's rows from its commit ring, old rows whole whatever the replica identity: the worker remembers no row's group there, and matches no read set by key.
    const [{ core, mode }] = (await sql.query<{ core: string; mode: string | null }>("select kyber.core_info() as core, current_setting('kyber.core_mode', true) as mode")) as [{ core: string; mode: string | null }];
    here.ring = JSON.parse(core).core_hooks === true && mode !== "logical";
    for (const [setting, value] of Object.entries(settings)) await sql.query(`alter database ${name} set ${setting} = ${value}`);
    await replica?.replayed(sql);
  };
  const end = async () => {
    try {
      await sql.end();
      await replica?.worker.end();
      await drop();
    } finally {
      await admin.end();
    }
  };
  const here = { ring: false, unsettled: 0 };
  let tables = 0;
  /** A table of its own for a test: 2000 rows in 20 rooms, with a column of each kind an aggregate reads (amt a numeric of any scale, price one of a declared scale), and the replica identity asked for. */
  const table = async (identity: Identity = "default", extra = "") => {
    const t = `agg_${++tables}`;
    // No autovacuum: its message makes a classification stale, which costs one run.
    await sql.query(`create table ${t} (id int primary key, room int not null, who text not null, n int, amt numeric not null, f float8 not null, ok bool not null default true ${extra}, price numeric(20,2) not null default 0) with (autovacuum_enabled = false)`);
    await sql.query(`create index on ${t} (room)`);
    if (identity === "full") await sql.query(`alter table ${t} replica identity full`);
    if (identity === "index") {
      await sql.query(`create unique index ${t}_room_id on ${t} (room, id)`);
      await sql.query(`alter table ${t} replica identity using index ${t}_room_id`);
    }
    await sql.query(`insert into ${t} (id, room, who, n, amt, f, price) select g, g % 20, 'u' || (g % 7), g % 13, (g % 5) + 0.5, g * 1.5, (g % 9) / 4.0 from generate_series(1, 2000) g`);
    await sql.query(`analyze ${t}`);
    await replica?.replayed(sql);
    return t;
  };
  /** A query's subscription is dropped by the worker's next pass: the next statement's counts start from none. */
  const closed = async (live: Live) => {
    await live.close();
    for (let i = 0; i < 300 && (await server()).queries > 0; i++) await sleep(10);
  };
  /**
   * What a write cost, once the result reflects it: runs, changes applied, and which way each group's row came (a probe of the statement, kept states moved, kept states made again from the group's rows, a membership map filled). A cache invalidation the worker took in from anywhere costs the statement one run before it applies changes again, which the worker counts: the write is then made again, by `again`.
   */
  const cost = async (live: Live, write: () => PromiseLike<unknown>, again?: () => PromiseLike<unknown>) => {
    for (let i = 0; ; i++) {
      await live.sync({ timeout: 20_000 });
      const a = await server();
      await (i > 0 && again ? again : write)();
      await live.sync({ timeout: 20_000 });
      const b = await server();
      // An invalidation, or the breaker on a loaded machine, sent the write to a run; or reads of groups not held had cost what reading every group at once does, as they soon do where a run is cheap beside them, and the write's turn was that read (a whole fold), which counts neither a group's read nor its move: what it cost says nothing of the path (steady).
      if ((b.delta_revalidations !== a.delta_revalidations || b.delta_breaks !== a.delta_breaks || b.whole_folds !== a.whole_folds) && (!again || i === 4)) here.unsettled++;
      if (b.delta_revalidations === a.delta_revalidations || !again || i === 4)
        return { reruns: b.reruns - a.reruns, deltas: b.deltas - a.deltas, probes: b.probes - a.probes, kept: b.maintained - a.maintained, folds: b.folds - a.folds, seeds: b.member_seeds - a.member_seeds };
    }
  };
  /** A test of what writes cost, from its start again where a write met an invalidation: its run leaves the statement's kept aggregates to be made again, and every count after it is another. */
  const steady = async (body: () => Promise<void>) => {
    for (let i = 0; ; i++) {
      const before = here.unsettled;
      try {
        return await body();
      } catch (e) {
        if (here.unsettled === before || i === 3) throw e;
      }
    }
  };
  return { admin, sql, server, create, end, table, closed, cost, steady, here };
}

/** The statements a table's fuzz watches together: scalar and grouped, one and several aggregates, HAVING, a LIMIT, a parameter, and ones that stay on runs. */
const watched = (t: string): [string, unknown[]][] => [
  [`select room, count(*) as c, sum(n) as s, min(who) as lo, max(n) as hi from ${t} where ok group by room order by room`, []],
  [`select count(*) as c, count(n) as cn, sum(amt) as s, avg(n) as a from ${t}`, []],
  [`select who, room, sum(amt) as s, avg(amt) as a, bool_and(ok) as every from ${t} where room < $1 group by who, room order by room, who`, [6]],
  [`select room, count(*) as c from ${t} group by room having count(*) > 100 order by room`, []],
  [`select room, sum(n) as s from ${t} group by room order by s desc nulls last, room limit 5`, []],
  [`select room, count(distinct who) as people, max(n) - min(n) as spread from ${t} group by room order by room`, []],
  [`select who, count(*) filter (where ok) as c, sum(n) filter (where n > 3) as s, var_pop(n) as v from ${t} group by who order by who`, []],
  [`select room, sum(f) as s, string_agg(who, ',' order by id) as l from ${t} where room = $1 group by room order by room`, [3]],
  [`select count(*) as c, min(amt) as lo, max(amt) as hi from ${t} where room = $1`, [4]],
  [`select n, count(*) as c, sum(amt) as s, max(who) as hi from ${t} group by n order by n nulls last`, []],
  [`select n, ok, count(*) as c from ${t} where room < 4 group by n, ok order by n nulls first, ok`, []],
  [`select room, min(price) as lo, max(price) as hi from ${t} group by room order by room`, []],
  [`select price, count(*) as c, sum(n) as s from ${t} where room < 6 group by price order by price`, []],
  [`select room, string_agg(who, ',' order by id) as l, array_agg(n order by id desc) as ns, sum(f order by id) as fs, sum(distinct price) as sp from ${t} where room < 4 group by room order by room`, []],
  [`select distinct room from ${t} order by room`, []],
  [`select distinct who, room from ${t} where ok and room < 6 order by room, who`, []],
  [`select distinct n from ${t} where room > $1 order by n nulls last`, [17]],
  [`select distinct on (room) room, id, who, n from ${t} where ok order by room, n desc nulls last, id`, []],
  [`select distinct on (n) id, room from ${t} where room < 10 order by n nulls first, id desc`, []],
  [`with x as (select room, n, who from ${t} where ok) select room, count(*) as c, max(n) as hi, min(who) as lo from x group by room order by room`, []],
  [`select distinct who from (select who, room from ${t} where room < 8) s order by who`, []],
];

/**
 * Writes of every kind an aggregate meets, each reflected and compared with fresh runs before the next: rows joining a group and leaving one, moving between groups, groups that begin and end, NULLs, numerics of several scales, a text key changed, and transactions that touch a row twice, undo their own insert, or roll a savepoint back. `held`, where given, runs after the last write with every query still open: what must happen to them before they close.
 */
async function fuzz(db: ReturnType<typeof database>, t: string, rounds: number, seed: number, held?: () => Promise<void>) {
  const { sql } = db;
  const random = randomFrom(seed);
  const statements = watched(t);
  const lives: Live[] = [];
  for (const [text, params] of statements) lives.push(await sql.watch(text, params as never));
  const ids = Array.from({ length: 2000 }, (_, i) => i + 1);
  let next = 100_000;
  const amounts = ["0.5", "1.25", "2", "3.100", "0.001", "7.50", "-1.5", "1000000000000.25"];
  const pick = () => ids[random(ids.length)]!;
  const one = (): string[] => {
    const kind = random(12);
    if (kind < 3 || ids.length < 50) {
      const id = next++;
      ids.push(id);
      return [`insert into ${t} values (${id}, ${random(24)}, 'u${random(9)}', ${random(5) === 0 ? "null" : random(20)}, ${amounts[random(amounts.length)]}, ${random(100) / 8}, ${random(6) !== 0})`];
    }
    if (kind === 3) return [`update ${t} set n = ${random(4) === 0 ? "null" : random(30)} where id = ${pick()}`];
    if (kind === 4) return [`update ${t} set room = ${random(24)} where id = ${pick()}`];
    if (kind === 5) return [`update ${t} set amt = ${amounts[random(amounts.length)]}, f = ${random(100) / 8}, price = ${amounts[random(amounts.length)]} where id = ${pick()}`];
    if (kind === 6) return [`update ${t} set ok = not ok where id = ${pick()}`];
    if (kind === 7) return [`update ${t} set who = 'u${random(9)}', room = ${random(24)} where id = ${pick()}`];
    if (kind === 8 || kind === 9) {
      const at = random(ids.length);
      const [id] = ids.splice(at, 1);
      return [`delete from ${t} where id = ${id}`];
    }
    if (kind === 10) {
      // A whole group ends, and some of another.
      const room = 20 + random(4);
      const gone = `delete from ${t} where room = ${room} returning id`;
      return [gone, `update ${t} set n = coalesce(n, 0) + 1 where room = ${random(20)} and id % 50 = ${random(50)}`];
    }
    // A row touched twice, an insert its own transaction takes back, and a savepoint rolled back.
    const id = pick();
    const temp = next++;
    return [`update ${t} set room = ${random(24)} where id = ${id}`, `insert into ${t} values (${temp}, ${random(24)}, 'tmp', 1, 1.5, 0.5, true)`, `update ${t} set n = 5, room = ${random(24)} where id = ${id}`, "savepoint s", `delete from ${t} where room = ${random(20)}`, "rollback to savepoint s", `delete from ${t} where id = ${temp}`];
  };
  const agree = async (what: string) => {
    for (const live of lives) await live.sync({ timeout: 30_000 });
    for (let i = 0; i < lives.length; i++) {
      const [text, params] = statements[i]!;
      await sameAsRun(lives[i]!.data, sql, text, params as never, `${what} (seed ${seed}): ${text}`);
      assert.equal(lives[i]!.repairCount, 0, `${what}: no repair of ${text}`);
    }
  };
  for (let round = 0; round < rounds; round++) {
    // Every so often, what comes after every group was read at once: commits over every group, which bring that read, then every row gone in commits the path takes, so that each group ends, and as many rows back in one commit, which is a run's.
    if (round % 40 === 39) {
      for (let k = 0; k < 6; k++) {
        await sql.query(`update ${t} set n = coalesce(n, 0) + 1 where id % 16 = ${(round + k) % 16}`);
        await agree(`round ${round}, a commit over every group`);
      }
      for (let k = 0; k < 8; k++) {
        await sql.query(`delete from ${t} where id % 8 = ${k}`);
        await agree(`round ${round}, an eighth of the rows gone`);
      }
      const first = next;
      next += 600;
      ids.length = 0;
      for (let id = first; id < next; id++) ids.push(id);
      await sql.query(`insert into ${t} (id, room, who, n, amt, f, price) select g, g % 20, 'u' || (g % 7), g % 13, (g % 5) + 0.5, g * 1.5, (g % 9) / 4.0 from generate_series(${first}, ${next - 1}) g`);
      await agree(`round ${round}, the rows back in one commit`);
    }
    const writes = [...one(), ...(random(4) === 0 ? one() : [])];
    if (writes.length === 1) {
      await sql.query(writes[0]!);
    } else {
      await sql.transaction(async (tx) => {
        for (const w of writes) {
          const rows = await tx.query<{ id: number }>(w);
          // The rows a whole group's delete took are no longer there to pick.
          if (w.includes("returning id")) for (const r of rows) ids.splice(ids.indexOf(r.id), 1);
        }
      });
    }
    for (const live of lives) await live.sync({ timeout: 30_000 });
    for (let i = 0; i < lives.length; i++) {
      const [text, params] = statements[i]!;
      await sameAsRun(lives[i]!.data, sql, text, params as never, `round ${round} (seed ${seed}), after ${writes.join("; ")}: ${text}`);
      assert.equal(lives[i]!.repairCount, 0, `round ${round}: no repair of ${text}`);
    }
  }
  if (held) {
    await held();
    for (let i = 0; i < lives.length; i++) {
      const [text, params] = statements[i]!;
      await sameAsRun(lives[i]!.data, sql, text, params as never, `(seed ${seed}) once held: ${text}`);
      assert.equal(lives[i]!.repairCount, 0, `once held: no repair of ${text}`);
    }
  }
  for (const live of lives) await live.close();
}

/** Three tables an aggregate joins, messages of users in rooms, their foreign keys cascading, with the replica identity asked for; and the statements a fuzz watches over them. */
let joins = 0;
async function joined(db: ReturnType<typeof database>, identity: "full" | "default") {
  const { sql } = db;
  const j = `jn_${++joins}`;
  const [u, r, m] = [`${j}_u`, `${j}_r`, `${j}_m`];
  await sql.query(`create table ${u} (id int primary key, name text not null, team int not null, active bool not null default true) with (autovacuum_enabled = false)`);
  await sql.query(`create table ${r} (id int primary key, title text not null, open bool not null default true, owner int references ${u} (id) on delete set null) with (autovacuum_enabled = false)`);
  await sql.query(`create table ${m} (id int primary key, room int references ${r} (id) on delete cascade, user_id int references ${u} (id) on delete cascade, n int, body text) with (autovacuum_enabled = false)`);
  await sql.query(`create index on ${m} (room)`);
  await sql.query(`create index on ${m} (user_id)`);
  await sql.query(`create index on ${r} (owner)`);
  if (identity === "full") for (const t of [u, r, m]) await sql.query(`alter table ${t} replica identity full`);
  await sql.query(`insert into ${u} select g, 'user ' || g, g % 5, g % 7 <> 0 from generate_series(1, 60) g`);
  await sql.query(`insert into ${r} select g, 'room ' || g, g % 6 <> 0, 1 + g % 60 from generate_series(1, 12) g`);
  await sql.query(`insert into ${m} select g, 1 + g % 12, 1 + g % 60, nullif(g % 13, 0), 'm' || g from generate_series(1, 1500) g`);
  await sql.query(`analyze ${u}`);
  await sql.query(`analyze ${r}`);
  await sql.query(`analyze ${m}`);
  const statements: [string, unknown[]][] = [
    [`select u.name, count(*) as c, sum(m.n) as s from ${m} m join ${u} u on u.id = m.user_id group by u.name order by u.name`, []], // the many rows are the joined table's
    [`select m.room, count(*) as c, max(u.name) as hi from ${m} m join ${u} u on u.id = m.user_id where u.active group by m.room order by m.room`, []], // and the one row is
    [`select u.team, count(m.id) as c, sum(m.n) as s from ${u} u left join ${m} m on m.user_id = u.id group by u.team order by u.team`, []], // on the side an outer join fills with nulls
    [`select r.title, count(*) as c, sum(m.n) as s from ${m} m join ${u} u on u.id = m.user_id join ${r} r on r.id = m.room where u.active and r.open group by r.title order by r.title`, []], // two joined tables
    [`select u.team, count(*) as c from ${r} r join ${u} u on u.id = r.owner join ${m} m on m.room = r.id where m.n > $1 group by u.team order by u.team`, [3]], // one of them joined through the other
    [`select distinct u.team from ${u} u join ${m} m on m.user_id = u.id where m.n is null order by u.team`, []], // DISTINCT, and a null the WHERE reads
    [`select r.id, count(*) filter (where u.active) as c, min(m.n) as lo from ${r} r join ${m} m on m.room = r.id left join ${u} u on u.id = m.user_id group by r.id having count(*) > 2 order by r.id`, []],
    [`select r.title, count(*) as c from ${r} r join ${m} m on m.room = r.id and m.n between $1 and $2 group by r.title order by c desc, r.title limit 5`, [2, 9]],
    [`select u.team, count(*) as c from ${u} u left join ${m} m on m.user_id = u.id where m.id is null group by u.team order by u.team`, []], // an anti-join: the joined table's changes run
    [`select m.room, r.title, count(*) as c from ${m} m join ${r} r on r.id = m.room group by m.room, r.title order by m.room`, []], // a key of two tables: runs
  ];
  return { u, r, m, statements };
}

/**
 * Writes to every table of a join, each reflected and compared with fresh runs before the next: a row of the many joining a group and leaving one, a parent renamed, moved, hidden by the WHERE and shown again, parents and children made and deleted, a delete that cascades from one joined table into another, nulls in the columns the joins read, and transactions that write several of the tables at once.
 */
async function joinFuzz(db: ReturnType<typeof database>, identity: "full" | "default", rounds: number, seed: number) {
  const { sql } = db;
  const { u, r, m, statements } = await joined(db, identity);
  // Three that read the messages of a few users alone, by index once the messages fill more pages.
  await sql.query(`alter table ${m} set (fillfactor = 10)`);
  await sql.query(`vacuum (full, analyze) ${m}`);
  statements.push(
    [`select m.room, count(*) as c, sum(m.n) as s from ${m} m join ${u} u on u.id = m.user_id where u.name = $1 group by m.room order by m.room`, ["same"]],
    [`select u.id, (select count(*) from ${m} m where m.user_id = u.id) as c from ${u} u where u.name = $1 order by u.id`, ["same"]],
    [`select u.id, m.id as message, m.n from ${u} u left join ${m} m on m.user_id = u.id where u.name = $1 order by u.id, m.id`, ["same"]],
  );
  const random = randomFrom(seed);
  const lives: Live[] = [];
  for (const [text, params] of statements) lives.push(await sql.watch(text, params as never));
  const users = Array.from({ length: 60 }, (_, i) => i + 1);
  const rooms = Array.from({ length: 12 }, (_, i) => i + 1);
  let next = 10_000;
  const of = (ids: number[]) => ids[random(ids.length)]!;
  const message = () => 1 + random(next > 10_000 && random(3) === 0 ? next : 1500);
  const one = (): string => {
    const kind = random(20);
    if (kind < 4) return `insert into ${m} values (${next++}, ${random(8) === 0 ? "null" : of(rooms)}, ${random(8) === 0 ? "null" : of(users)}, ${random(5) === 0 ? "null" : random(14)}, 'x')`;
    if (kind === 4) return `update ${m} set n = ${random(4) === 0 ? "null" : random(14)} where id = ${message()}`;
    if (kind === 5) return `update ${m} set user_id = ${random(6) === 0 ? "null" : of(users)} where id = ${message()}`;
    if (kind === 6) return `update ${m} set room = ${random(6) === 0 ? "null" : of(rooms)} where id = ${message()}`;
    if (kind === 7) return `update ${m} set body = body || '.' where id = ${message()}`;
    if (kind === 8) return `delete from ${m} where id = ${message()}`;
    if (kind === 9) return `update ${u} set name = '${random(3) === 0 ? "same" : `user ${random(1000)}`}' where id = ${of(users)}`;
    if (kind === 10) return `update ${u} set team = ${random(6)} where id = ${of(users)}`;
    if (kind === 11) return `update ${u} set active = not active where id = ${of(users)}`;
    if (kind === 12) return `update ${r} set title = '${random(3) === 0 ? "lobby" : `room ${random(1000)}`}' where id = ${of(rooms)}`;
    if (kind === 13) return `update ${r} set open = not open where id = ${of(rooms)}`;
    if (kind === 14) return `update ${r} set owner = ${random(5) === 0 ? "null" : of(users)} where id = ${of(rooms)}`;
    if (kind === 15) {
      const id = next++;
      users.push(id);
      return `insert into ${u} values (${id}, 'user ${id}', ${random(6)}, ${random(4) !== 0})`;
    }
    if (kind === 16) {
      const id = next++;
      rooms.push(id);
      return `insert into ${r} values (${id}, 'room ${id}', ${random(4) !== 0}, ${of(users)})`;
    }
    // A parent goes, and its messages with it: two joined tables lose rows in one commit.
    if (kind === 17 && users.length > 20) return `delete from ${u} where id = ${users.splice(random(users.length), 1)[0]}`;
    if (kind === 18 && rooms.length > 6) return `delete from ${r} where id = ${rooms.splice(random(rooms.length), 1)[0]}`;
    return `update ${m} set user_id = ${of(users)}, room = ${of(rooms)}, n = ${random(14)} where id = ${message()}`;
  };
  const agree = async (what: string) => {
    for (const live of lives) await live.sync({ timeout: 30_000 });
    for (let i = 0; i < lives.length; i++) {
      const [text, params] = statements[i]!;
      await sameAsRun(lives[i]!.data, sql, text, params as never, `${what} (seed ${seed}): ${text}`);
      assert.equal(lives[i]!.repairCount, 0, `${what}: no repair of ${text}`);
    }
  };
  for (let round = 0; round < rounds; round++) {
    // Every so often, what comes after every group was read at once: commits over every group, then every one of the many rows gone in commits the path takes, so that each group ends, and rows back for many groups in one commit.
    if (round % 50 === 49) {
      for (let k = 0; k < 6; k++) {
        await sql.query(`update ${m} set n = coalesce(n, 0) + 1 where id % 16 = ${(round + k) % 16}`);
        await agree(`round ${round}, a commit over every group`);
      }
      for (let k = 0; k < 8; k++) {
        await sql.query(`delete from ${m} where id % 8 = ${k}`);
        await agree(`round ${round}, an eighth of the messages gone`);
      }
      await sql.query(`insert into ${m} select ${next} + row_number() over (), r.id, u.id, (r.id + u.id) % 13, 'm' from (select id from ${r} order by id limit 8) r, (select id from ${u} order by id limit 40) u`);
      next += 400;
      await agree(`round ${round}, messages back in one commit`);
    }
    // A message moves while its user is out of the last three results, which hear nothing of it. The user comes into them, and the message moves again or goes.
    if (random(6) === 0) {
      const [id, to] = [message(), of(users)];
      const visit = [`update ${m} set room = ${of(rooms)}, user_id = ${to} where id = ${id}`, `update ${u} set name = 'same' where id = ${to}`, random(2) === 0 ? `delete from ${m} where id = ${id}` : `update ${m} set room = ${of(rooms)}, user_id = ${of(users)} where id = ${id}`];
      for (const write of visit) {
        await sql.query(write);
        await agree(`round ${round}, after ${write}`);
      }
      await sql.query(`update ${u} set name = 'user ' || id where id = ${to}`);
    }
    const writes = Array.from({ length: random(3) === 0 ? 2 + random(4) : 1 }, one);
    if (writes.length === 1) await sql.query(writes[0]!);
    else
      await sql.transaction(async (tx) => {
        for (const w of writes) await tx.query(w);
      });
    await agree(`round ${round}, after ${writes.join("; ")}`);
  }
  for (const live of lives) await live.close();
}

describe("aggregates on the delta path", { skip: primaryOnly }, () => {
  const db = database("kyber_test_aggregates", {
    // The worker holds its results against runs each second.
    "kyber.delta_check_seconds": 1,
    // What these tests count is the path's own: no change is run on probation, nor a result checked in spare time.
    "kyber.delta_probation": 0,
    "kyber.delta_scrub_share": 0,
    "kyber.rerun_max_share": 25,
  });
  const { sql, server, table, closed, cost, steady } = db;
  before(db.create);
  after(db.end);

  test("which aggregate statements take the path, and which of them the worker keeps", { timeout: 300_000 }, async () => {
    const t = await table("full", ", at timestamptz not null default '2026-01-01', tag bpchar not null default 'a', ca text collate \"C\" not null default 'x', cb text collate \"POSIX\" not null default 'y'");
    await sql.query(`create table ${t}_r (room int primary key, name text not null)`);
    await sql.query(`insert into ${t}_r select g, 'room ' || g from generate_series(0, 30) g`);
    await sql.query(`create function ${t}_twice(int) returns int language plpgsql immutable as 'begin return $1 * 2; end'`);
    await sql.query(`create function ${t}_add(int, int) returns int language sql immutable as 'select coalesce($1, 0) + coalesce($2, 0)'`);
    await sql.query(`create aggregate ${t}_total(int) (sfunc = ${t}_add, stype = int)`);
    await sql.query(`create view ${t}_v as select id, room, n from ${t} where ok`);
    await sql.query(`analyze`);
    // Many of these return what SQL leaves to the plan, which a plan in parallel decides otherwise: the live queries and the runs they are held to stay serial, whatever the server's settings.
    const serial = sql.as({ settings: { max_parallel_workers_per_gather: "0" } });
    /** Where a statement lands: a row joins room 3 and leaves it, and the worker says how it took each. */
    const lands = async (text: string, params: unknown[]) => {
      const live = (await serial.watch(text, params as never)) as Live;
      let a: Server;
      let b: Server;
      let again = 0;
      do {
        await live.sync();
        a = await server();
        await sql.query(`insert into ${t} values (900001, 3, 'u1', 5, 2.5, 1.5, true)`);
        await live.sync();
        await sql.query(`delete from ${t} where id = 900001`);
        await live.sync();
        b = await server();
      } while (b.delta_revalidations !== a.delta_revalidations && ++again < 10);
      await sameAsRun(live.data, serial, text, params as never, `a fresh run's: ${text}`);
      const on = b.delta_queries;
      await closed(live);
      if (on === 0) return "runs";
      return b.maintained + b.folds > a.maintained + a.folds ? "kept" : b.probes > a.probes ? "probed" : "on the path";
    };
    const kept: [string, unknown[]][] = [
      [`select room, count(*) as c from ${t} group by room order by room`, []],
      [`select count(*) as c from ${t}`, []], // one group, of every row
      [`select count(*) as c, sum(n) as s, avg(amt) as a, min(n) as lo, max(who) as hi from ${t} where room = $1`, [3]],
      [`select room, bool_or(ok) as some, bool_and(ok) as every from ${t} group by room order by room`, []],
      [`select who, count(*) as c from ${t} where room = 3 group by who order by who`, []], // a text key
      [`select who, room, sum(amt) as s from ${t} where room < 5 group by who, room order by who, room`, []], // two key columns
      [`select room, count(*) filter (where ok) as c, sum(n) filter (where n > 3) as s from ${t} group by room order by room`, []], // FILTER
      [`select room, count(*) as c from ${t} group by room having sum(n) > 10 order by room`, []], // HAVING
      [`select room, count(*) as c from ${t} group by room order by c desc, room limit 3`, []], // the first groups by an aggregate
      [`select room, var_pop(n) as v, stddev(amt) as sd from ${t} group by room order by room`, []],
      [`select room, max(n) - min(n) as spread, sum(n) * 2 as twice, sum(n)::float8 / count(*) as mean from ${t} group by room order by room`, []], // expressions over aggregates
      [`select room from ${t} group by room order by room`, []], // no aggregate at all
      [`select room, max(at) as latest from ${t} group by room order by room`, []],
      [`select room, count(*) as c from ${t} group by room`, []], // no order: its groups are a multiset
      [`select room, min(price) as lo, max(price) as hi from ${t} group by room order by room`, []], // a numeric of a declared scale: 2 and 2.00 are both 2.00
      [`select price, count(*) as c from ${t} group by price order by price`, []], // and a key of one
      [`select room, count(*) as c, sum(n) as s from (select * from ${t} where ok) s group by room order by room`, []], // a subquery in FROM that is the table's rows, filtered: the grouping is the table's
      [`with x as (select room, n * 2 as twice from ${t} where n > 3) select room, count(*) as c, sum(twice) as s from x group by room order by room`, []], // and a WITH query read once
      [`select distinct room from ${t} order by room`, []], // DISTINCT is a grouping by every column it returns
      [`select distinct who, room from ${t} where room < 5`, []],
    ];
    const joins: [string, unknown[]][] = [
      [`select m.room, count(*) as c, min(r.name) as name from ${t} m join ${t}_r r using (room) group by m.room order by m.room`, []], // a join, grouped by one table's column
      [`select m.room, sum(m.n) filter (where r.name <> 'room 7') as s, avg(m.amt) as a from ${t} m join ${t}_r r on r.room = m.room where m.ok group by m.room order by m.room`, []], // a FILTER and a WHERE over both tables
      [`select count(*) as c, sum(m.n) as s from ${t} m join ${t}_r r using (room) where r.name <> 'room 7'`, []], // one group, of every joined row
      [`select distinct m.room from ${t} m join ${t}_r r using (room) where r.name <> 'room 7' order by m.room`, []], // DISTINCT over a join
    ];
    const probed: [string, unknown[]][] = [
      [`select room, count(distinct who) as c from ${t} group by room order by room`, []], // DISTINCT in an aggregate
      [`select room, sum(distinct n) as s from ${t} group by room order by room`, []],
      [`select room, count(*) as c, (select count(*) from ${t}_r) as rooms from ${t} group by room order by room`, []], // a subquery
      [`select room, sum(${t}_twice(n)) as s from ${t} group by room order by room`, []], // a function of the database's own
      [`select room, count(distinct amt) as c from ${t} group by room order by room`, []], // a count never looks at which of 2 and 2.00 it was handed
      [`select room, sum(distinct price) as s from ${t} group by room order by room`, []],
      [`select room, string_agg(who, ',' order by id) as l from ${t} where room < 5 group by room order by room`, []], // an order inside the aggregate that no two rows tie in
      [`select room, array_agg(n order by who, id desc) as l, json_agg(who order by id) as j from ${t} where room < 5 group by room order by room`, []],
      [`select room, sum(f order by id) as s from ${t} group by room order by room`, []], // a float's sum, added in one order
      [`select distinct on (room) room, id, n from ${t} order by room, n desc nulls last, id`, []], // DISTINCT ON: each room's first row, by an order no two rows tie in
      [`select distinct on (who) id, n from ${t} where room < 10 order by who, id desc`, []], // its ON column not shown
      [`select distinct on (room, who) room, who, id from ${t} where ok order by room, who, id`, []],
    ];
    const runs: [string, unknown[]][] = [
      [`select room, sum(f) as s from ${t} group by room order by room`, []], // a float's sum rounds in the order it adds
      [`select sum(f) as s from ${t} where room = 3`, []],
      [`select room, avg(f) as a from ${t} group by room order by room`, []],
      [`select room, string_agg(who, ',') as l from ${t} where room < 5 group by room order by room`, []], // the order is the value
      [`select room, array_agg(id order by who) as l from ${t} where room < 5 group by room order by room`, []], // an order that may tie
      [`select room, json_agg(who) as l from ${t} where room < 5 group by room order by room`, []],
      [`select room, min(amt) as lo from ${t} group by room order by room`, []], // of 2 and 2.00, which is the minimum is the scan's to say
      [`select room, min(price * 2) as lo from ${t} group by room order by room`, []], // an expression's values have no declared scale
      [`select room, string_agg(who, ',' order by n) as l from ${t} where room < 5 group by room order by room`, []], // an order rows tie in
      [`select m.room, string_agg(r.name, ',' order by m.id) as l from ${t} m join ${t}_r r using (room) where m.room < 5 group by m.room order by m.room`, []], // a key of one table orders no join's rows
      [`select amt, count(*) as c from ${t} group by amt order by amt`, []], // a key whose equal values are not the same bytes
      [`select tag, count(*) as c from ${t} group by tag order by tag`, []], // 'a' and 'a  ' are equal, and one group
      [`select room, max(tag) as hi from ${t} group by room order by room`, []],
      [`select room, max(ca || cb) as hi from ${t} where id = 3 group by room order by room`, []], // two columns' collations conflict: Postgres asks for one only where two rows meet
      [`select room, sum(distinct amt) as s from ${t} group by room order by room`, []], // of 2 and 2.00, DISTINCT adds whichever its sort met first
      [`select room % 2 as odd, count(*) as c from ${t} group by room % 2 order by 1`, []], // a key that is not a column
      [`select date_trunc('day', at) as d, count(*) as c from ${t} group by 1 order by 1`, []],
      [`select m.room, r.name, count(*) as c from ${t} m join ${t}_r r using (room) group by m.room, r.name order by m.room`, []], // a key of two tables
      [`select room, count(*) as c from ${t} group by room order by c desc limit 3`, []], // a LIMIT over groups that tie
      [`select room, who, count(*) as c from ${t} group by rollup (room, who) order by 1, 2`, []], // grouping sets
      [`select distinct room % 2 as odd from ${t} order by 1`, []], // DISTINCT of what is no column
      [`select distinct on (room) room, id, n from ${t} order by room, n desc`, []], // DISTINCT ON whose order ties: which row is a room's first is the scan's to say
      [`select distinct on (room) room, id from ${t}`, []],
      [`select distinct on (room % 2) room, id from ${t} order by room % 2, id`, []],
      [`select distinct on (room) room, id from ${t} order by room, id limit 5`, []],
      [`select distinct amt from ${t} order by amt`, []], // of 2 and 2.00, DISTINCT returns one
      [`select room, ${t}_total(n) as s from ${t} group by room order by room`, []], // an aggregate of the database's own
      [`select room, count(*) as c from ${t} group by room order by room offset 1`, []], // OFFSET
      [`select room, count(*) as c from (select * from ${t} where ok limit 1000) s group by room order by room`, []], // a subquery in FROM that is more than a table's rows filtered
      [`select s.room, count(*) as c from (select m.room from ${t} m join ${t}_r r using (room)) s group by s.room order by s.room`, []], // or more than one table's
      [`select odd, count(*) as c from (select room % 2 as odd from ${t}) s group by odd order by odd`, []], // a grouping column that is an expression of the table's
      [`with x as materialized (select room, n from ${t} where ok) select room, count(*) as c from x group by room order by room`, []], // a WITH query Postgres is told to keep whole
      [`with x as (select room, n from ${t} where ok) select a.room, count(*) as c from x a join x b on b.room = a.room and b.n = a.n where a.room = 3 group by a.room order by a.room`, []], // and one read twice
      [`select room, count(*) as c from ${t}_v group by room order by room`, []], // a view: its own entry is what its permission is checked by
    ];
    for (const [text, params] of kept) assert.equal(await lands(text, params), "kept", text);
    // Over inner joins the worker keeps the groups where it reads the log itself: on the commit ring it reads a group again.
    for (const [text, params] of joins) assert.equal(await lands(text, params), db.here.ring ? "probed" : "kept", text);
    for (const [text, params] of probed) assert.equal(await lands(text, params), "probed", text);
    for (const [text, params] of runs) assert.equal(await lands(text, params), "runs", text);

    // An order inside an aggregate is on the path by what the catalog proves of it, and for as long as it does: a unique index over columns that hold no NULL, sorted by their type's own operator.
    await sql.query(`create sequence ${t}_ordinals start 1000000`);
    await sql.query(`alter table ${t} add column ordinal int default nextval('${t}_ordinals')`);
    await sql.query(`create unique index ${t}_ordinal on ${t} (ordinal)`);
    await sql.query(`analyze ${t}`);
    const ordered = `select room, array_agg(id order by ordinal) as l from ${t} where room < 5 group by room order by room`;
    assert.equal(await lands(ordered, []), "runs", "a unique column that may be NULL: two NULLs tie");
    const [{ version }] = (await sql.query<{ version: number }>("select current_setting('server_version_num')::int as version")) as [{ version: number }];
    if (version >= 180000) {
      // From Postgres 18 a NOT NULL may be NOT VALID: the column says it has no NULL, of rows nobody looked at.
      await sql.query(`alter table ${t} add constraint ${t}_ordinal_set not null ordinal not valid`);
      assert.equal(await lands(ordered, []), "runs", "a NOT NULL that was never validated proves nothing of the rows already there");
      await sql.query(`alter table ${t} validate constraint ${t}_ordinal_set`);
    } else await sql.query(`alter table ${t} alter column ordinal set not null`);
    assert.equal(await lands(ordered, []), "probed", "unique, and no NULL");
    assert.equal(await lands(`select room, array_agg(id order by ordinal using >) as l from ${t} where room < 5 group by room order by room`, []), "probed", "the type's own operator, downward");
    // An operator class of the database's own, in which 5 and -5 are equal: the index says no two rows hold the same number, and this order ties two that differ.
    for (const [name, op] of [["lt", "<"], ["le", "<="], ["eq", "="], ["ge", ">="], ["gt", ">"]]) {
      await sql.query(`create function ${t}_abs_${name}(int, int) returns bool language sql immutable as 'select abs($1) ${op} abs($2)'`);
      await sql.query(`create operator ${op}| (leftarg = int, rightarg = int, function = ${t}_abs_${name})`);
    }
    await sql.query(`create function ${t}_abs_cmp(int, int) returns int language sql immutable as 'select abs($1) - abs($2)'`);
    await sql.query(`create operator class ${t}_abs_ops for type int using btree as operator 1 <|, operator 2 <=|, operator 3 =|, operator 4 >=|, operator 5 >|, function 1 ${t}_abs_cmp(int, int)`);
    assert.equal(await lands(`select room, array_agg(id order by ordinal using <|) as l from ${t} where room < 5 group by room order by room`, []), "runs", "an order by another class's operator");

    // What proved the order can go while the statement is watched: the plan cache analyzes it anew, and it is classified by the catalog as it is then.
    const still = (await serial.watch(ordered)) as Live;
    let next = 900010;
    const took = async () => {
      let a: Server;
      let b: Server;
      let again = 0;
      do {
        await still.sync();
        a = await server();
        await sql.query(`insert into ${t} values (${next++}, 3, 'u1', 5, 2.5, 1.5, true)`);
        await still.sync();
        b = await server();
      } while (b.delta_revalidations !== a.delta_revalidations && ++again < 10);
      return b.probes > a.probes ? "probed" : b.reruns > a.reruns ? "runs" : "neither";
    };
    assert.equal(await took(), "probed", "watched, and on the path");
    await sql.query(`drop index ${t}_ordinal`);
    assert.equal(await took(), "runs", "its unique index dropped");
    await sql.query(`create unique index ${t}_ordinal on ${t} (ordinal)`);
    assert.equal(await took(), "probed", "and made again");
    await sql.query(`alter table ${t} alter column ordinal drop not null`);
    assert.equal(await took(), "runs", "its column allowed NULL");
    await sameAsRun(still.data, serial, ordered, "and a fresh run's");
    await closed(still);
  });

  test("a row that is logged whole moves its group's kept aggregates, with no read of the table", () => steady(async () => {
    const t = await table("full");
    const text = `select room, count(*) as c, sum(n) as s, avg(amt) as a, max(n) as hi from ${t} group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    // A group's states are made from its rows the first time a change reaches it.
    assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (5001, 3, 'u1', 5, 2.5, 1.5, true)`), () => sql.query(`update ${t} set n = 5 where id = 5001`)), { reruns: 0, deltas: 1, probes: 0, kept: 0, folds: 1, seeds: 0 }, "the first change to a group");
    await same("made");
    const moved = { reruns: 0, deltas: 1, probes: 0, kept: 1, folds: 0, seeds: 0 };
    assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (5002, 3, 'u2', 6, 2.5, 2.5, true)`)), moved, "a row joins");
    await same("joined");
    assert.deepEqual(await cost(live, () => sql.query(`update ${t} set n = 2, amt = amt + 1 where id = 5002`)), moved, "a row changes");
    await same("changed");
    assert.deepEqual(await cost(live, () => sql.query(`delete from ${t} where id = 5002`)), moved, "a row leaves");
    await same("left");
    // The row with the group's maximum leaves: no state says what the next one is, so the group is read again.
    await sql.query(`insert into ${t} values (5003, 3, 'u3', 1000, 1, 1, true)`);
    assert.deepEqual(await cost(live, () => sql.query(`delete from ${t} where id = 5003`)), { ...moved, kept: 0, folds: 1 }, "the maximum leaves");
    await same("the maximum left");
    // A move between two groups: each takes its half.
    await sql.query(`update ${t} set n = n where room = 4 and id = 4`);
    assert.deepEqual(await cost(live, () => sql.query(`update ${t} set room = 4 where id = 5001`)), { ...moved, kept: 2 }, "a row moves from one group to another");
    await same("moved");
    // A group begins with its first row and ends with its last.
    assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (5004, 77, 'u1', 1, 1, 1, true)`)), { ...moved, kept: 0, folds: 1 }, "a group begins");
    await same("begun");
    assert.equal((live.data as { room: number }[]).filter((r) => r.room === 77).length, 1);
    assert.deepEqual(await cost(live, () => sql.query(`delete from ${t} where id = 5004`)), moved, "a group ends");
    await same("ended");
    assert.equal((live.data as { room: number }[]).filter((r) => r.room === 77).length, 0);
    // Many rows of many groups in one transaction.
    const many = await cost(live, () => sql.query(`update ${t} set n = coalesce(n, 0) + 1 where id % 100 = 7`));
    assert.equal(many.reruns + many.deltas, 1);
    await same("many groups at once");
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  }));

  test("an upsert's row that Postgres takes back, another upsert having inserted the same key first, joins no group", { timeout: 120_000 }, async () => {
    const at = Object.assign(new URL(url!), { pathname: "/kyber_test_aggregates" }).href;
    const [control, first, second] = [0, 1, 2].map(() => new Postgres(at, { max: 1 }));
    try {
      await first!.query("set spec.session = 1");
      await second!.query("set spec.session = 2");
      const pid = async (s: Postgres) => ((await s.query<{ pid: number }>("select pg_backend_pid() as pid")) as [{ pid: number }])[0].pid;
      const [one, two] = [await pid(first!), await pid(second!)];
      const waitsOn = async (who: number, lock: number) => {
        for (let i = 0; i < 1000 && (await sql.query("select 1 from pg_locks where pid = $1 and locktype = 'advisory' and objid = $2 and not granted", [who, lock])).length === 0; i++) await sleep(10);
      };
      for (const kind of ["logged", "unlogged"]) {
        const t = `taken_back_${kind}`;
        // Its unique index's expression waits on advisory locks, as Postgres's own insert-conflict-specconflict test does, so the two upserts are scheduled: each finds no conflict and inserts its row, the second inserts its index entry first, and the first finds that entry and takes its row back.
        await sql.query(`create function ${t}_key(int) returns int immutable language plpgsql as $$
          begin
            if coalesce(current_setting('spec.session', true), '') = '' then return $1; end if;
            if pg_try_advisory_xact_lock(current_setting('spec.session')::int, 1) then perform pg_advisory_xact_lock(current_setting('spec.session')::int, 2);
            else perform pg_advisory_xact_lock(current_setting('spec.session')::int, 3); end if;
            return $1;
          end $$`);
        await sql.query(`create ${kind === "unlogged" ? "unlogged " : ""}table ${t} (key int not null, room int not null, n int not null)`);
        await sql.query(`create unique index on ${t} ((${t}_key(key)))`);
        if (kind === "unlogged") await sql.query(`select kyber.track('${t}')`);
        await sql.query(`insert into ${t} select g, g % 4, 1 from generate_series(10, 49) g`);
        const grouped = `select room, count(*) as c, sum(n) as s from ${t} group by room order by room`;
        const scalar = `select count(*) as c, sum(n) as s from ${t}`;
        const lives = [(await sql.watch(grouped)) as Live, (await sql.watch(scalar)) as Live];
        await sql.query(`update ${t} set n = 2 where key = 12`);
        for (const live of lives) await live.sync();
        const a = await server();
        await control!.query("select pg_advisory_lock(s, l) from generate_series(1, 2) s, generate_series(1, 3) l");
        const upsert = `insert into ${t} values (1, 2, 1) on conflict ((${t}_key(key))) do update set n = ${t}.n + excluded.n`;
        const taken = first!.query(upsert);
        const won = second!.query(upsert);
        await waitsOn(one, 3);
        await waitsOn(two, 3);
        await control!.query("select pg_advisory_unlock(1, 1), pg_advisory_unlock(2, 1), pg_advisory_unlock(1, 3), pg_advisory_unlock(2, 3)");
        await waitsOn(one, 2);
        await waitsOn(two, 2);
        await control!.query("select pg_advisory_unlock(2, 2)");
        await won;
        await control!.query("select pg_advisory_unlock(1, 2)");
        await taken;
        await control!.query("select pg_advisory_unlock_all()");
        assert.deepEqual(await sql.query(`select key, room, n from ${t} where key = 1`), [{ key: 1, room: 2, n: 2 }], `${kind}: one row, the second upsert's update`);
        for (const live of lives) await live.sync();
        await sameAsRun(lives[0]!.data, sql, grouped, `${kind}: the groups are a fresh run's`);
        await sameAsRun(lives[1]!.data, sql, scalar, `${kind}: the count is a fresh run's`);
        const b = await server();
        if (kind === "logged") assert.ok(b.maintained + b.folds > a.maintained + a.folds, `${kind}: kept aggregates moved`);
        // The checks, each second, would repair a wrong state by a run: what they found counts.
        for (let i = 0; i < 300 && (await server()).delta_checks === b.delta_checks; i++) await sleep(100);
        assert.equal((await server()).delta_mismatches, a.delta_mismatches, `${kind}: no check found a difference`);
        await lives[0]!.close();
        await closed(lives[1]!);
      }
    } finally {
      await Promise.all([control!.end(), first!.end(), second!.end()]);
    }
  });

  test("a sum's scale and a NULL sum are Postgres's: a numeric whose longest value leaves is read again", () => steady(async () => {
    const t = await table("full");
    await sql.query(`insert into ${t} values (6001, 50, 'a', 1, 1.10, 0, true), (6002, 50, 'a', null, 2.0, 0, true)`);
    const text = `select room, sum(amt) as s, sum(n) as n, count(n) as cn, avg(n) as a from ${t} where room >= 50 group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    await sql.query(`update ${t} set who = 'b' where id = 6002`);
    await live.sync();
    assert.deepEqual(live.data, [{ room: 50, s: "3.10", n: 1n, cn: 1n, a: "1.00000000000000000000" }]);
    // The value with two decimal places leaves: what is left is 2.0, not the 2.00 a subtraction gives.
    const left = await cost(live, () => sql.query(`delete from ${t} where id = 6001`));
    assert.deepEqual([left.reruns, left.deltas, left.folds], [0, 1, 1], "the inverse declines, and the group is read again");
    await sameAsRun(live.data, sql, text);
    assert.deepEqual(live.data, [{ room: 50, s: "2.0", n: null, cn: 0n, a: null }]);
    await sql.query(`insert into ${t} values (6003, 50, 'a', 7, 0.25, 0, true)`);
    await live.sync();
    assert.deepEqual(live.data, [{ room: 50, s: "2.25", n: 7n, cn: 1n, a: "7.0000000000000000" }]);
    await sameAsRun(live.data, sql, text);
    await live.close();
  }));

  test("an update or delete whose old row the log does not carry: the worker remembers each row's group, after one run", async (context) => {
    await steady(async () => {
    const t = await table("default");
    const text = `select room, count(*) as c, sum(n) as s from ${t} group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    const joined = await cost(live, () => sql.query(`insert into ${t} values (5001, 3, 'u1', 5, 2.5, 1.5, true)`), () => sql.query(`insert into ${t} values (5009, 3, 'u1', 5, 2.5, 1.5, true)`));
    assert.deepEqual([joined.reruns, joined.deltas, joined.seeds], [0, 1, 0], "an insert says its group itself");
    // The first change that does not say which group its row was in finds it in the map, read at the first run's snapshot, which this table's 2,000 rows make cheaply.
    const first = await cost(live, () => sql.query(`update ${t} set room = 4 where id = 5001`));
    assert.deepEqual([first.reruns, first.deltas, first.seeds], [0, 1, 0], "the first such change, by the map");
    await same("first");
    const moved = await cost(live, () => sql.query(`update ${t} set room = 5 where id = 5001`));
    assert.deepEqual([moved.reruns, moved.deltas, moved.seeds, moved.probes], [0, 1, 0, 0], "a move, both groups known");
    await same("moved");
    const changed = await cost(live, () => sql.query(`update ${t} set n = 9 where id = 7`));
    assert.deepEqual([changed.reruns, changed.deltas], [0, 1], "a change in place");
    await same("changed");
    const gone = await cost(live, () => sql.query(`delete from ${t} where id = 5001`));
    assert.deepEqual([gone.reruns, gone.deltas], [0, 1], "a delete");
    await same("deleted");
    // A row the map has never seen, made and changed in one transaction, and one whose key changes.
    const both = await cost(live, () => sql.transaction(async (tx) => {
      await tx.query(`insert into ${t} values (5002, 6, 'u1', 1, 1, 1, true)`);
      await tx.query(`update ${t} set room = 7 where id = 5002`);
      await tx.query(`update ${t} set id = 5003, room = 8 where id = 5002`);
    }));
    assert.deepEqual([both.reruns, both.deltas], [0, 1], "one transaction's own row");
    await same("made and moved at once");
    const rekeyed = await cost(live, () => sql.query(`update ${t} set id = 5004 where id = 5003`));
    assert.deepEqual([rekeyed.reruns, rekeyed.deltas], [0, 1], "a row's identity changes");
    const after = await cost(live, () => sql.query(`update ${t} set room = 9 where id = 5004`));
    assert.deepEqual([after.reruns, after.deltas], [0, 1], "and is found by its new one");
    await same("rekeyed");
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
    });
  });

  test("a replica identity that holds the grouping columns says the old group itself", () => steady(async () => {
    const t = await table("index");
    const text = `select room, count(*) as c, sum(n) as s from ${t} group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    for (const write of [`update ${t} set room = 4 where id = 23`, `update ${t} set n = 9 where id = 7`, `delete from ${t} where id = 23`]) {
      const c = await cost(live, () => sql.query(write));
      assert.deepEqual([c.reruns, c.deltas, c.seeds], [0, 1, 0], write);
      await sameAsRun(live.data, sql, text, write);
    }
    await live.close();
  }));

  test("the keys a read set learns from inserts are bounded: after as many as a run read and 4096 more, a run reads them anew", { timeout: 180_000 }, async (context) => {
    if (db.here.ring) return context.skip("the commit ring matches no read set by key");
    const t = await table("index");
    // A read set by key (the replica identity's index) with a range (the WHERE): each row a commit brings into the range is learned by its key, and a statement on the path by group never says which left.
    const text = `select room, count(*) as c, sum(n) as s from ${t} where f > 0 group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    await sql.query(`update ${t} set n = 1 where id = 3`);
    await live.sync();
    const a = await server();
    // Twenty commits at a time, each lot reflected before the next: a batch of more changes than a query takes in for one turn (64) is a run of another kind, and not the one counted here.
    for (let i = 0; i < 350; i++) {
      await Promise.all(Array.from({ length: 20 }, (_, j) => sql.query(`insert into ${t} values (${100000 + i * 20 + j}, 3, 'u1', 1, 1, 1, true)`)));
      await live.sync({ timeout: 60_000 });
      await Promise.all(Array.from({ length: 20 }, (_, j) => sql.query(`delete from ${t} where id = ${100000 + i * 20 + j}`)));
      await live.sync({ timeout: 60_000 });
    }
    const b = await server();
    await sameAsRun(live.data, sql, text);
    assert.ok(b.deltas > a.deltas, "changes applied without a run");
    // 7000 rows learned, of a read set of 2000: the bound is passed once, and the commits in flight around that run take a few more.
    assert.ok(b.reruns - a.reruns >= 1, "a run read the keys anew");
    if (b.delta_breaks === a.delta_breaks && b.delta_revalidations === a.delta_revalidations) assert.ok(b.reruns - a.reruns <= 20, `${b.reruns - a.reruns} runs`);
    assert.equal(b.delta_mismatches, 0);
    await live.close();
  });

  test("the rows with a NULL in a grouping column are one group, kept as any other, and a run's for a statement that probes", () => steady(async () => {
    for (const identity of ["full", "default"] as const) {
      const t = await table(identity, ", kind text");
      await sql.query(`update ${t} set kind = 'k' || (id % 3) where id % 10 <> 0`);
      const text = `select kind, count(*) as c, sum(n) as s from ${t} group by kind order by kind nulls first`;
      const pairs = `select kind, n, count(*) as c from ${t} where room = 3 group by kind, n order by kind nulls first, n nulls first`;
      const probed = `select kind, count(distinct who) as people from ${t} group by kind order by kind nulls first`;
      const live = (await sql.watch(text)) as Live;
      const two = (await sql.watch(pairs)) as Live;
      assert.equal((live.data as { kind: string | null }[])[0]!.kind, null);
      // Under a replica identity that does not log the old row, the first change that needs its group is a run.
      await sql.query(`update ${t} set kind = 'k1' where id in (1, 43)`);
      await live.sync();
      await two.sync();
      for (const write of [`update ${t} set kind = null where id = 2`, `update ${t} set kind = 'k0' where id = 10`, `delete from ${t} where id = 20`, `insert into ${t} values (9001, 3, 'u', null, 1, 1, true, null)`, `update ${t} set n = null where id = 3`, `update ${t} set kind = null, n = null where id = 23`, `delete from ${t} where id = 9001`]) {
        const c = await cost(live, () => sql.query(write));
        assert.ok(c.reruns === 0 && c.deltas >= 1, `${identity}: ${write}: ${c.reruns} runs, ${c.deltas} changes applied`);
        await two.sync();
        await sameAsRun(live.data, sql, text, `${identity}: ${write}`);
        await sameAsRun(two.data, sql, pairs, `${identity}: ${write}`);
      }
      await two.close();
      await live.close();
      // A probe finds a group by equality, which finds no NULL: that group's change is a run, and any other's a probe.
      const other = (await sql.watch(probed)) as Live;
      await sql.query(`update ${t} set kind = 'k1' where id = 4`);
      await other.sync();
      const named = await cost(other, () => sql.query(`update ${t} set kind = 'k2' where id = 5`));
      assert.deepEqual([named.reruns, named.deltas], [0, 1], `${identity}: between groups that have a value`);
      const none = await cost(other, () => sql.query(`update ${t} set kind = null where id = 5`));
      assert.deepEqual([none.reruns, none.deltas], [1, 0], `${identity}: into the group of NULLs`);
      await sameAsRun(other.data, sql, probed);
      await other.close();
    }
    assert.equal((await server()).delta_mismatches, 0);
  }));

  test("a value Postgres stored out of line and an update left alone is read from the old row", () => steady(async () => {
    const t = await table("full", ", body text");
    await sql.query(`alter table ${t} alter column body set storage external`);
    await sql.query(`update ${t} set body = repeat('x', 3000 + id) where room = 3`);
    const text = `select room, sum(length(body)) as bytes, max(left(body, 4)) as head from ${t} where room in (3, 4) group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    await sql.query(`update ${t} set n = 1 where id = 3`);
    await live.sync();
    for (const write of [`update ${t} set n = 2 where id = 23`, `update ${t} set room = 4 where id = 43`, `update ${t} set body = 'short' where id = 63`, `delete from ${t} where id = 83`]) {
      const c = await cost(live, () => sql.query(write));
      assert.deepEqual([c.reruns, c.deltas, c.probes], [0, 1, 0], write);
      await sameAsRun(live.data, sql, text, write);
    }
    await live.close();
    // An extremum that is such a value: the state holds it whole, where the row it read it from holds a pointer.
    const ends = `select room, min(body) as lo, max(body) as hi from ${t} where room in (3, 4) group by room order by room`;
    const other = (await sql.watch(ends)) as Live;
    for (const write of [`update ${t} set n = 3 where id = 103`, `delete from ${t} where id = 3`, `update ${t} set body = repeat('z', 4000) where id = 123`, `update ${t} set body = repeat('a', 4000) where id = 143`, `delete from ${t} where id = 123`]) {
      await sql.query(write);
      await other.sync();
      await sameAsRun(other.data, sql, ends, write);
    }
    await sql.query(`vacuum ${t}`);
    await sql.query(`insert into ${t} values (7001, 3, 'u1', 1, 1, 1, true, repeat('b', 5000))`);
    await other.sync();
    await sameAsRun(other.data, sql, ends, "after a vacuum");
    await other.close();
    assert.equal((await server()).delta_mismatches, 0);
  }));

  test("states the worker let go are given back: a group read again and again costs the memory of its states once", { timeout: 120_000 }, async () => {
    const t = await table("full");
    // A numeric sum's state is a structure of Postgres's own, which only its memory context frees.
    const text = `select room, sum(amt) as s from ${t} group by room order by room`;
    const live = (await sql.watch(text)) as Live;
    for (let room = 0; room < 20; room++) await sql.query(`update ${t} set amt = amt + 1 where id = ${room + 20}`);
    await live.sync();
    const a = await server();
    // The value with the most decimal places leaves, each time: the inverse declines, and the group is read again.
    for (let i = 0; i < 300; i++) {
      await sql.query(`insert into ${t} values (${8000 + i}, 3, 'u1', 1, 0.125, 1, true)`);
      await sql.query(`delete from ${t} where id = ${8000 + i}`);
      await live.sync();
    }
    const b = await server();
    assert.ok(b.folds - a.folds >= 250, `${b.folds - a.folds} folds`);
    await sameAsRun(live.data, sql, text);
    // More states let go than held: every state went, and a group no change had named since is read again, once.
    const c = await server();
    const first = await cost(live, () => sql.query(`update ${t} set amt = amt + 1 where id = 25`));
    const second = await cost(live, () => sql.query(`update ${t} set amt = amt + 1 where id = 25`));
    const d = await server();
    // What else the worker did over the two writes.
    const besides = { breaks: d.delta_breaks - c.delta_breaks, whole: d.whole_folds - c.whole_folds, checks: d.delta_checks - c.delta_checks, revalidations: d.delta_revalidations - c.delta_revalidations, first, second };
    // The first write's group is read again alone, or with every other in one read (a whole fold): the worker takes that once its reads of groups
    // not held have cost what it costs, which the 300 folds above can reach where a run takes long, as on a loaded machine.
    if (b.delta_revalidations === a.delta_revalidations && b.reruns === a.reruns) assert.deepEqual([first.folds + besides.whole, first.kept, second.folds, second.kept], [1, 0, 0, 1], JSON.stringify(besides));
    await sameAsRun(live.data, sql, text);
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  });

  test("commits that keep reaching groups whose aggregates are not held: every group is read at once, and from then on a commit moves them and a new group begins from nothing", { timeout: 300_000 }, async (context) => {
    // What a turn costs on a patched Postgres's commit ring is another count: these were taken on logical decoding.
    const t = "agg_whole";
    // No index on the grouping column: a read of one group reads the table, as a run does.
    await sql.query(`create table ${t} (id int primary key, g int, v int not null, amt numeric not null default 1.5) with (autovacuum_enabled = false)`);
    await sql.query(`alter table ${t} replica identity full`);
    // 1,000 groups of 120 rows, and one of the rows whose g is NULL.
    await sql.query(`insert into ${t} select x, nullif(x % 1001, 1000), x % 7 from generate_series(1, 120000) x`);
    await sql.query(`analyze ${t}`);
    const text = `select g, count(*) as c, sum(v) as s, sum(amt) as a from ${t} where v < 6 group by g having count(*) > 0 order by g nulls last`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    // 1,200 rows of some 700 groups in one commit, none of whose aggregates is held: reading each group is a read of the table, so it runs, and a run leaves none held.
    const bulk = (i: number) => sql.query(`update ${t} set v = (v + 1) % 7 where id % 100 = ${i % 100}`);
    const start = await server();
    let folded = -1;
    for (let i = 0; i < 12 && folded < 0; i++) {
      const a = await server();
      await bulk(i);
      await live.sync({ timeout: 30_000 });
      await same(`commit ${i}`);
      if ((await server()).whole_folds > a.whole_folds) folded = i;
    }
    assert.ok(folded > 0, `a whole fold after the runs before it had cost one (commit ${folded})`);
    assert.equal((await server()).whole_folds - start.whole_folds, 1);
    // From here every group's aggregates are held: the same commits are moves, with no read of the table.
    await steady(async () => {
      const after = await cost(live, () => bulk(13), () => bulk(14));
      assert.deepEqual({ reruns: after.reruns, deltas: after.deltas, folds: after.folds, probes: after.probes }, { reruns: 0, deltas: 1, folds: 0, probes: 0 }, "a commit over hundreds of groups, after");
      assert.ok(after.kept >= 500, `${after.kept} groups moved`);
    });
    await same("moved");
    // And every group that has a row is held, so one that is not has none: it begins from nothing, with no read.
    const moved = { reruns: 0, deltas: 1, probes: 0, kept: 1, folds: 0, seeds: 0 };
    await steady(async () => {
      assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (200001, 5001, 3)`), () => sql.query(`insert into ${t} values (200002, 5002, 3)`)), moved, "a group begins");
      await same("a group begun");
      assert.deepEqual(await cost(live, () => sql.query(`delete from ${t} where g in (5001, 5002)`)), moved, "and ends");
    });
    await same("ended");
    // The value with the most decimal places leaves its group: the inverse declines, and that group alone is read again, or a run answers. The others are still every other group there is.
    await sql.query(`insert into ${t} values (200003, 17, 3, 0.125)`);
    const declined = await cost(live, () => sql.query(`delete from ${t} where id = 200003`));
    await same("declined");
    if (declined.reruns === 0) {
      assert.equal(declined.folds, 1, "the group is read again");
      const next = await cost(live, () => sql.query(`insert into ${t} values (200004, 5003, 3)`));
      if (next.reruns === 0) assert.deepEqual(next, moved, "and another group still begins from nothing");
    }
    // Every kind of write, each held against a fresh run: rows change, leave a group for another or for a new one, groups begin and end, and the NULL group's rows change.
    let seed = 20261214;
    const rnd = (n: number) => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) % n;
    for (let i = 0; i < 80; i++) {
      const id = 1 + rnd(120000);
      const kind = rnd(7);
      if (kind === 0) await sql.query(`update ${t} set v = ${rnd(7)} where id = ${id}`);
      else if (kind === 1) await sql.query(`update ${t} set g = ${rnd(1003)} where id = ${id}`);
      else if (kind === 2) await sql.query(`update ${t} set g = ${7000 + rnd(5)}, amt = ${rnd(4)}.${rnd(100)} where id = ${id}`);
      else if (kind === 3) await sql.query(`delete from ${t} where id = ${id} or g = ${7000 + rnd(5)}`);
      else if (kind === 4) await sql.query(`insert into ${t} values (${400000 + i}, ${rnd(2) ? rnd(1003) : 7000 + rnd(5)}, ${rnd(7)}, ${rnd(9)}.${rnd(1000)})`);
      else if (kind === 5) await sql.query(`update ${t} set g = null, v = ${rnd(7)} where id = ${id}`);
      else await sql.query(`update ${t} set v = (v + ${1 + rnd(5)}) % 7, g = case when id % 3 = 0 then g + 1 else g end where id % 400 = ${rnd(400)}`);
      await live.sync({ timeout: 30_000 });
      await same(`write ${i} (kind ${kind})`);
    }
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  });

  test("every group ends after all were read at once, and a run brings rows back: a change to one of them reads it, and begins nothing from nothing", { timeout: 300_000 }, async (context) => {
    const t = "agg_emptied";
    // No index on the grouping column, as above: commits over many groups come to a read of every group at once.
    await sql.query(`create table ${t} (id int primary key, g int not null, v int not null) with (autovacuum_enabled = false)`);
    await sql.query(`alter table ${t} replica identity full`);
    await sql.query(`insert into ${t} select x, x % 500, x % 7 from generate_series(1, 30000) x`);
    await sql.query(`analyze ${t}`);
    const text = `select g, count(*) as c, sum(v) as s from ${t} group by g order by g`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    const start = await server();
    let folded = -1;
    for (let i = 0; i < 16 && folded < 0; i++) {
      const a = await server();
      await sql.query(`update ${t} set v = (v + 1) % 7 where id % 50 = ${i % 50}`);
      await live.sync({ timeout: 30_000 });
      await same(`commit ${i}`);
      if ((await server()).whole_folds > a.whole_folds) folded = i;
    }
    assert.ok(folded >= 0, "every group was read at once");
    // Every row goes, in commits the path takes: each group ends, and every group that has a row is held still, there being none.
    for (let i = 0; i < 50; i++) {
      await sql.query(`delete from ${t} where id % 50 = ${i}`);
      await live.sync({ timeout: 30_000 });
    }
    await same("emptied");
    assert.deepEqual(live.data, []);
    // More rows in one commit than the path takes: a run, which no state followed.
    await sql.query(`insert into ${t} select x, x % 500, x % 7 from generate_series(1, 30000) x`);
    await live.sync({ timeout: 30_000 });
    await same("filled by a run");
    // A group the run made is not held, and is not known to have no row: one more row reads it.
    await sql.query(`insert into ${t} values (100001, 5, 3)`);
    await live.sync({ timeout: 30_000 });
    await same("a row more in a group the run made");
    await sql.query(`delete from ${t} where id = 100001`);
    await live.sync({ timeout: 30_000 });
    await same("and a row less");
    const end = await server();
    assert.equal(end.delta_mismatches, start.delta_mismatches, "no check found a difference");
    assert.deepEqual(end.off_path_statements, [], "it stayed on the path");
    await live.close();
    await sql.query(`drop table ${t}`);
  });

  test("commits to a joined table that keep reaching groups whose aggregates are not held: every group is read at once, and from then on a commit to either table moves them by its join rows", { timeout: 300_000 }, async (context) => {
    if (db.here.ring) return context.skip("counted on logical decoding");
    const [u, m] = ["agg_whole_u", "agg_whole_m"];
    // No index on the grouping column, nor on the column the join reads of the many rows: a read of one group reads both tables, as a run does.
    await sql.query(`create table ${u} (id int primary key, team int not null, name text not null) with (autovacuum_enabled = false)`);
    await sql.query(`create table ${m} (id int primary key, user_id int not null, v int not null) with (autovacuum_enabled = false)`);
    for (const t of [u, m]) await sql.query(`alter table ${t} replica identity full`);
    // 1,000 teams of 5 users, and some 24 rows for each user.
    await sql.query(`insert into ${u} select x, x % 1000, 'user ' || x from generate_series(1, 5000) x`);
    await sql.query(`insert into ${m} select x, 1 + (hashint4(x) & 2147483647) % 5000, x % 7 from generate_series(1, 120000) x`);
    await sql.query(`analyze ${u}`);
    await sql.query(`analyze ${m}`);
    const text = `select u.team, count(*) as c, sum(m.v) as s, count(*) filter (where u.name like '%7') as sevens from ${m} m join ${u} u on u.id = m.user_id where m.v < 6 group by u.team order by u.team`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    // 1,200 of the many rows in one commit, in some 700 teams none of whose aggregates is held.
    const bulk = (i: number) => sql.query(`update ${m} set v = (v + 1) % 7 where id % 100 = ${i % 100}`);
    const start = await server();
    let folded = -1;
    for (let i = 0; i < 12 && folded < 0; i++) {
      const a = await server();
      await bulk(i);
      await live.sync({ timeout: 30_000 });
      await same(`commit ${i}`);
      if ((await server()).whole_folds > a.whole_folds) folded = i;
    }
    assert.ok(folded > 0, `a whole fold after the runs before it had cost one (commit ${folded})`);
    assert.equal((await server()).whole_folds - start.whole_folds, 1);
    // From here every team's aggregates are held: the same commits are moves, each row's by the one join row it is in.
    await steady(async () => {
      const after = await cost(live, () => bulk(13), () => bulk(14));
      assert.deepEqual({ reruns: after.reruns, deltas: after.deltas, folds: after.folds, probes: after.probes }, { reruns: 0, deltas: 1, folds: 0, probes: 0 }, "a commit over hundreds of groups, after");
      assert.ok(after.kept >= 500, `${after.kept} groups moved`);
    });
    await same("moved");
    const moved = (kept: number) => ({ reruns: 0, deltas: 1, probes: 0, kept, folds: 0, seeds: 0 });
    await steady(async () => {
      // A user changes teams: the join rows it is in leave one group for another, a team nobody was in.
      assert.deepEqual(await cost(live, () => sql.query(`update ${u} set team = 5001 where id = 17`), () => sql.query(`update ${u} set team = 5002 where id = 18`)), moved(2), "a row of the grouping table, by its join rows");
      await same("a team begun");
      // And a row of the many joins a user, and leaves.
      assert.deepEqual(await cost(live, () => sql.query(`insert into ${m} values (200001, 17, 3)`), () => sql.query(`insert into ${m} values (200002, 18, 3)`)), moved(1), "an insert");
      assert.deepEqual(await cost(live, () => sql.query(`delete from ${m} where id in (200001, 200002)`)), moved(1), "a delete");
    });
    await same("ended");
    // Writes to both tables, each held against a fresh run.
    let seed = 20261214;
    const rnd = (n: number) => (seed = (seed * 1103515245 + 12345) & 0x7fffffff) % n;
    for (let i = 0; i < 60; i++) {
      const id = 1 + rnd(120000);
      const user = 1 + rnd(5000);
      const kind = rnd(8);
      if (kind === 0) await sql.query(`update ${m} set v = ${rnd(7)} where id = ${id}`);
      else if (kind === 1) await sql.query(`update ${m} set user_id = ${user} where id = ${id}`);
      else if (kind === 2) await sql.query(`delete from ${m} where id = ${id}`);
      else if (kind === 3) await sql.query(`insert into ${m} values (${300000 + i}, ${user}, ${rnd(7)})`);
      else if (kind === 4) await sql.query(`update ${u} set team = ${rnd(1100)} where id = ${user}`);
      else if (kind === 5) await sql.query(`update ${u} set name = 'renamed ' || ${i} where id = ${user}`);
      else if (kind === 6) await sql.query(`update ${m} set v = (v + 3) % 7 where user_id = ${user}`);
      else
        await sql.transaction(async (tx) => {
          await tx.query(`update ${u} set team = ${rnd(1100)} where id = ${user}`);
          await tx.query(`update ${m} set v = ${rnd(7)} where id = ${id}`);
        });
      await live.sync({ timeout: 30_000 });
      await same(`write ${i}`);
    }
    const end = await server();
    assert.equal(end.delta_mismatches, start.delta_mismatches, "no check found a difference");
    assert.deepEqual(end.off_path_statements, [], "it stayed on the path");
    await live.close();
    await sql.query(`drop table ${m}, ${u}`);
  });

  test("a turn whose rows a run must put in order leaves its groups' aggregates held, the run reading at the turn's snapshot", () => steady(async () => {
    const t = await table("full");
    const text = `select room, sum(n) as s from ${t} group by room order by s desc nulls last, room limit 5`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    const top = (live.data as { room: number }[])[0]!.room;
    const [{ id }] = (await sql.query<{ id: number }>(`select id from ${t} where room = ${top} order by id limit 1`)) as [{ id: number }];
    // The group's aggregates are made at its first change, and moved by its next.
    await cost(live, () => sql.query(`update ${t} set n = coalesce(n, 0) + 1 where id = ${id}`));
    assert.deepEqual(await cost(live, () => sql.query(`update ${t} set n = n + 1 where id = ${id}`)), { reruns: 0, deltas: 1, probes: 0, kept: 1, folds: 0, seeds: 0 }, "held");
    // The first group falls out of the five: which group is fifth now is a run's to say.
    const fell = await cost(live, () => sql.query(`update ${t} set n = n - 100000 where id = ${id}`));
    assert.equal(fell.reruns, 1, "a run");
    await same("fell");
    // And the run read at the snapshot the turn moved the group to: its aggregates are still held.
    assert.deepEqual(await cost(live, () => sql.query(`update ${t} set n = n + 1 where id = ${id}`)), { reruns: 0, deltas: 1, probes: 0, kept: 1, folds: 0, seeds: 0 }, "held through the run");
    await same("after");
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  }));

  test("a whole fold that meets more groups than may be held reads nothing more, and is not tried again", { timeout: 180_000 }, async (context) => {
    const t = "agg_whole_many";
    await sql.query(`create table ${t} (id int primary key, g int not null, v int not null) with (autovacuum_enabled = false)`);
    await sql.query(`alter table ${t} replica identity full`);
    // 101,000 groups, past the 100,000 whose aggregates a statement may hold, all but 200 of them of one row.
    await sql.query(`insert into ${t} select x, x % 101000, x % 7 from generate_series(1, 101000) x`);
    await sql.query(`insert into ${t} select 200000 + x, x, 1 from generate_series(1, 200) x`);
    await sql.query(`analyze ${t}`);
    // The HAVING leaves the groups of one row out of the result: the statement is on the path, and only a read of every group meets them all.
    const text = `select g, count(*) as c, sum(v) as s from ${t} group by g having count(*) > 1 order by g`;
    const live = (await sql.watch(text)) as Live;
    assert.equal((await cost(live, () => sql.query(`update ${t} set v = v + 1 where id = 1`), () => sql.query(`update ${t} set v = v + 1 where id = 1`))).deltas, 1, "on the path");
    const a = await server();
    for (let i = 0; i < 10; i++) {
      await sql.query(`update ${t} set v = (v + 1) % 7 where id % 100 = ${i}`);
      await live.sync({ timeout: 30_000 });
      await sameAsRun(live.data, sql, text, `commit ${i}: a fresh run's`);
    }
    const b = await server();
    assert.equal(b.whole_folds, a.whole_folds, "no whole fold is counted");
    assert.ok(b.reruns - a.reruns >= 9, `${b.reruns - a.reruns} runs`);
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  });

  /** A name for a group, an SQL expression of 448 bytes: past the 157 bytes of one column a read set holds whole. */
  const long = (n: string) => `repeat(md5(${n}), 14)`;

  test("groups named by keys too long to hold whole: a group's aggregates are made, moved, carried from one group to another, begun and ended", () => steady(async () => {
    const t = await table("full");
    await sql.query(`update ${t} set who = ${long("who")}`);
    await sql.query(`create index on ${t} (who)`);
    await sql.query(`analyze ${t}`);
    const text = `select who, count(*) as c, sum(n) as s, avg(amt) as a, max(n) as hi from ${t} group by who order by who`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    assert.ok((live.data as { who: string }[]).every((r) => r.who.length === 448));
    const moved = { reruns: 0, deltas: 1, probes: 0, kept: 1, folds: 0, seeds: 0 };
    assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (5001, 3, ${long("'u1'")}, 5, 2.5, 1.5, true)`), () => sql.query(`update ${t} set n = 5 where id = 5001`)), { ...moved, kept: 0, folds: 1 }, "the first change to a group");
    await same("made");
    assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (5002, 3, ${long("'u1'")}, 6, 2.5, 2.5, true)`)), moved, "a row joins");
    await same("joined");
    assert.deepEqual(await cost(live, () => sql.query(`update ${t} set n = 2, amt = amt + 1 where id = 5002`)), moved, "a row changes");
    await same("changed");
    assert.deepEqual(await cost(live, () => sql.query(`delete from ${t} where id = 5002`)), moved, "a row leaves");
    await same("left");
    // A move between two groups, each held: each takes its half.
    await sql.query(`update ${t} set n = n where id = 2`);
    assert.deepEqual(await cost(live, () => sql.query(`update ${t} set who = ${long("'u2'")} where id = 5001`)), { ...moved, kept: 2 }, "a row moves from one group to another");
    await same("moved");
    // A group begins with its first row and ends with its last.
    assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (5004, 77, ${long("'new'")}, 1, 1, 1, true)`)), { ...moved, kept: 0, folds: 1 }, "a group begins");
    await same("begun");
    assert.deepEqual(await cost(live, () => sql.query(`delete from ${t} where id = 5004`)), moved, "a group ends");
    await same("ended");
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  }));

  test("groups named by keys too long to hold whole, whose rows the log does not carry whole: the worker remembers each row's group from its first run, and a whole fold holds them all", { timeout: 180_000 }, async (context) => {
    await steady(async () => {
      const t = await table("default");
      await sql.query(`update ${t} set who = ${long("who")}`);
      await sql.query(`create index on ${t} (who)`);
      await sql.query(`analyze ${t}`);
      const text = `select who, count(*) as c, sum(n) as s from ${t} group by who order by who`;
      const live = (await sql.watch(text)) as Live;
      const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
      const joined = await cost(live, () => sql.query(`insert into ${t} values (5001, 3, ${long("'u1'")}, 5, 2.5, 1.5, true)`), () => sql.query(`insert into ${t} values (5009, 3, ${long("'u1'")}, 5, 2.5, 1.5, true)`));
      assert.deepEqual([joined.reruns, joined.deltas, joined.seeds], [0, 1, 0], "an insert says its group itself");
      // The first change that does not say which group its row was in finds it in the map, read at the first run's snapshot, which this table's 2,000 rows make cheaply.
      const first = await cost(live, () => sql.query(`update ${t} set who = ${long("'u4'")} where id = 5001`));
      assert.deepEqual([first.reruns, first.deltas, first.seeds], [0, 1, 0], "the first such change, by the map");
      await same("first");
      const moved = await cost(live, () => sql.query(`update ${t} set who = ${long("'u5'")} where id = 5001`));
      assert.deepEqual([moved.reruns, moved.deltas, moved.seeds], [0, 1, 0], "a move, both groups known");
      await same("moved");
      const gone = await cost(live, () => sql.query(`delete from ${t} where id = 5001`));
      assert.deepEqual([gone.reruns, gone.deltas], [0, 1], "a delete");
      await same("deleted");
      await live.close();
    });
    // 60 groups of 500 rows each, with no index on the name: a read of one group reads the table, so commits that reach every group run until a whole fold is cheaper.
    const t = "agg_whole_long";
    await sql.query(`create table ${t} (id int primary key, g text not null, v int not null) with (autovacuum_enabled = false)`);
    await sql.query(`alter table ${t} replica identity full`);
    await sql.query(`insert into ${t} select x, ${long("(x % 60)::text")}, x % 7 from generate_series(1, 30000) x`);
    await sql.query(`analyze ${t}`);
    const text = `select g, count(*) as c, sum(v) as s from ${t} group by g order by g`;
    const live = (await sql.watch(text)) as Live;
    const same = async (what: string) => await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    // Every residue of 101 is a commit of 297 rows, one or more in each of the 60 groups.
    const bulk = (i: number) => sql.query(`update ${t} set v = (v + 1) % 7 where id % 101 = ${i % 101}`);
    const start = await server();
    let folded = -1;
    for (let i = 0; i < 12 && folded < 0; i++) {
      const a = await server();
      await bulk(i);
      await live.sync({ timeout: 30_000 });
      await same(`commit ${i}`);
      if ((await server()).whole_folds > a.whole_folds) folded = i;
    }
    assert.ok(folded > 0, `a whole fold after the runs before it had cost one (commit ${folded})`);
    assert.equal((await server()).whole_folds - start.whole_folds, 1);
    // From here every group's aggregates are held: the same commits are moves, with no read of the table, and a new group begins from nothing.
    await steady(async () => {
      const after = await cost(live, () => bulk(13), () => bulk(14));
      assert.deepEqual({ reruns: after.reruns, deltas: after.deltas, folds: after.folds, probes: after.probes }, { reruns: 0, deltas: 1, folds: 0, probes: 0 }, "a commit over every group, after");
      assert.equal(after.kept, 60, "every group moved");
    });
    await same("moved");
    await steady(async () => {
      assert.deepEqual(await cost(live, () => sql.query(`insert into ${t} values (100001, ${long("'new'")}, 3)`), () => sql.query(`insert into ${t} values (100002, ${long("'other'")}, 3)`)), { reruns: 0, deltas: 1, probes: 0, kept: 1, folds: 0, seeds: 0 }, "a group begins");
    });
    await same("begun");
    await live.close();
    assert.equal((await server()).delta_mismatches, 0);
  });

  test("row-level security: each role's groups are read as that role", async () => {
    const t = await table("full");
    await sql.query(`do $$ begin if not exists (select from pg_roles where rolname = 'kyber_agg_reader') then create role kyber_agg_reader; end if; end $$`);
    await sql.query(`grant usage on schema public to kyber_agg_reader`);
    await sql.query(`grant select on ${t} to kyber_agg_reader`);
    await sql.query(`alter table ${t} enable row level security`);
    await sql.query(`create policy visible on ${t} for select to kyber_agg_reader using (ok)`);
    const text = `select room, count(*) as c, sum(n) as s from ${t} where room < 5 group by room order by room`;
    const reader = sql.as({ role: "kyber_agg_reader" });
    const theirs = (await reader.watch(text)) as Live;
    const mine = (await sql.watch(text)) as Live;
    const before = await server();
    for (const write of [`update ${t} set ok = false where id = 3`, `insert into ${t} values (7001, 3, 'u', 4, 1, 1, false)`, `insert into ${t} values (7002, 3, 'u', 4, 1, 1, true)`, `update ${t} set ok = true, room = 4 where id = 3`, `delete from ${t} where id = 7002`]) {
      await sql.query(write);
      await theirs.sync();
      await mine.sync();
      await sameAsRun(theirs.data, reader, text, `the reader's, after ${write}`);
      await sameAsRun(mine.data, sql, text, `the owner's, after ${write}`);
    }
    assert.notDeepEqual(theirs.data, mine.data);
    const s = await server();
    assert.ok(s.probes > before.probes, "the reader's groups by probes, under its policy");
    assert.ok(s.maintained + s.folds > before.maintained + before.folds, "the owner's, whom no policy binds, by kept aggregates");
    await theirs.close();
    await mine.close();

    // Through a WITH query, second in its FROM: the table takes the query's place in the statement that is probed, and its policy comes with it.
    await sql.query(`create table ${t}_names (room int primary key, name text not null)`);
    await sql.query(`insert into ${t}_names select g, 'room ' || g from generate_series(0, 30) g`);
    await sql.query(`grant select on ${t}_names to kyber_agg_reader`);
    const through = `with x as (select room, n from ${t} where room < 5) select x.room, count(*) as c, sum(x.n) as s from ${t}_names r, x where r.room = x.room group by x.room order by x.room`;
    const theirsThrough = (await reader.watch(through)) as Live;
    const mineThrough = (await sql.watch(through)) as Live;
    const then = await server();
    for (const write of [`update ${t} set ok = false where id = 4`, `insert into ${t} values (7003, 2, 'u', 4, 1, 1, false)`, `insert into ${t} values (7004, 2, 'u', 4, 1, 1, true)`, `update ${t} set ok = true, room = 1 where id = 4`, `delete from ${t} where id = 7004`]) {
      await sql.query(write);
      await theirsThrough.sync();
      await mineThrough.sync();
      await sameAsRun(theirsThrough.data, reader, through, `the reader's through a WITH query, after ${write}`);
      await sameAsRun(mineThrough.data, sql, through, `the owner's, after ${write}`);
    }
    assert.notDeepEqual(theirsThrough.data, mineThrough.data);
    assert.ok((await server()).probes > then.probes, "both by probes");
    await theirsThrough.close();
    await mineThrough.close();
    assert.equal((await server()).delta_mismatches, 0);
  });

  test("one statement under several parameters, a partitioned table, and a table changed under its aggregates", async () => {
    const t = await table("full");
    const text = `select who, count(*) as c, sum(n) as s from ${t} where room = $1 group by who order by who`;
    const lives = [(await sql.watch(text, [3])) as Live, (await sql.watch(text, [4])) as Live, (await sql.watch(text, [5])) as Live];
    for (const write of [`insert into ${t} values (8001, 3, 'u1', 1, 1, 1, true)`, `update ${t} set room = 4 where id = 8001`, `update ${t} set who = 'zz' where id = 8001`, `delete from ${t} where id = 8001`, `truncate ${t}`, `insert into ${t} values (8002, 5, 'u1', 1, 1, 1, true)`]) {
      await sql.query(write);
      for (const [i, live] of lives.entries()) {
        await live.sync();
        await sameAsRun(live.data, sql, text, [3 + i], `room ${3 + i}, after ${write}`);
      }
    }
    for (const live of lives) await live.close();

    await sql.query(`create table ${t}_p (id int, room int not null, n int not null, primary key (id, room)) partition by hash (room)`);
    for (let i = 0; i < 3; i++) await sql.query(`create table ${t}_p_${i} partition of ${t}_p for values with (modulus 3, remainder ${i})`);
    await sql.query(`insert into ${t}_p select g, g % 10, g from generate_series(1, 500) g`);
    const parts = `select room, count(*) as c, sum(n) as s, max(n) as hi from ${t}_p group by room order by room`;
    const part = (await sql.watch(parts)) as Live;
    for (const write of [`insert into ${t}_p values (9001, 3, 5)`, `update ${t}_p set n = n + 1 where id = 9001`, `update ${t}_p set room = 4 where id = 9001`, `delete from ${t}_p where id = 9001`, `alter table ${t}_p add column note text`, `update ${t}_p set n = 0 where id = 7`, `alter table ${t}_p alter column n type bigint`, `update ${t}_p set n = 12 where id = 8`]) {
      await sql.query(write);
      await part.sync({ timeout: 20_000 });
      await sameAsRun(part.data, sql, parts, write);
    }
    await part.close();
    assert.equal((await server()).delta_mismatches, 0);
  });

  test("what stays on runs is right too: a float's sum, an OFFSET past a huge LIMIT, and an aggregate over a join", async () => {
    const t = await table("default");
    await sql.query(`create table ${t}_r (room int primary key, name text not null)`);
    await sql.query(`insert into ${t}_r select g, 'room ' || g from generate_series(0, 30) g`);
    const statements: [string, unknown[]][] = [
      [`select room, sum(f) as s, avg(f) as a from ${t} group by room order by room`, []],
      [`select sum(f) as s from ${t}`, []],
      [`select room, count(*) as c from ${t} group by room order by room limit 9223372036854775807 offset 1`, []],
      [`select r.name, count(*) as c, sum(m.n) as s from ${t} m join ${t}_r r using (room) group by r.name order by r.name`, []],
    ];
    // A float's sum depends on the order it adds in, which a plan in parallel changes: the live queries and the runs they are held to stay serial, whatever the server's settings.
    const serial = sql.as({ settings: { max_parallel_workers_per_gather: "0" } });
    const lives: Live[] = [];
    for (const [text, params] of statements) lives.push((await serial.watch(text, params as never)) as Live);
    for (const write of [`insert into ${t} values (8001, 3, 'u1', 1, 1, 0.1, true)`, `update ${t} set f = 1e20 where id = 8001`, `update ${t} set f = f + 0.2 where id = 3`, `delete from ${t} where id = 8001`, `update ${t}_r set name = 'renamed' where room = 3`, `delete from ${t} where room = 0`]) {
      await sql.query(write);
      for (const [i, live] of lives.entries()) {
        await live.sync({ timeout: 20_000 });
        await sameAsRun(live.data, serial, statements[i]![0], statements[i]![1] as never, `${statements[i]![0]}, after ${write}`);
      }
    }
    for (const live of lives) await live.close();
  });

  test("an aggregate over a join: a change to any of its tables moves the groups its row was in and is in, by the join rows it takes away and adds, and reads no other", (context) => {
    if (db.here.ring) return context.skip("counted on logical decoding: a patched Postgres runs a joined table's change");
    return steady(async () => {
      const { u, r, m, statements } = await joined(db, "full");
      const by = { reruns: 0, deltas: 1, probes: 0, kept: 0, folds: 0, seeds: 0 };
      const fresh = async (live: Live, [text, params]: [string, unknown[]], after: string) => await sameAsRun(live.data, sql, text, params as never, `${text}, after ${after}`);
      /** Each write's cost to one statement, and its result after it. */
      const each = async (statement: [string, unknown[]], writes: [string, object][]) => {
        const live = (await sql.watch(statement[0], statement[1] as never)) as Live;
        for (const [write, costs] of writes) {
          assert.deepEqual(await cost(live, () => sql.query(write)), costs, `${statement[0]}: ${write}`);
          await fresh(live, statement, write);
        }
        await closed(live);
      };
      // The groups are the users' names, and the joined table has the many rows. A group's states are made by reading it once (a fold), and moved from then on (kept).
      await each(statements[0]!, [
        [`insert into ${m} values (9001, 1, 7, 5, 'x')`, { ...by, folds: 1 }], // user 7's group, read for the first time
        [`update ${m} set n = 6 where id = 9001`, { ...by, kept: 1 }], // a column no join reads changes what its group sums: the join row as it was goes, and as it is comes
        [`update ${m} set user_id = 8 where id = 9001`, { ...by, kept: 1, folds: 1 }], // the group it left is moved, and the one it joined is read
        [`update ${m} set user_id = null where id = 9001`, { ...by, kept: 1 }], // a null joins no user
        [`update ${m} set n = 7 where id = 9001`, by], // nor does it now: it is in no join row, as it was or as it is
        [`update ${m} set body = 'y' where id = 9001`, by], // and a column the statement does not read is no change to it
        [`update ${m} set user_id = 9 where id = 9001`, { ...by, folds: 1 }],
        [`delete from ${m} where id = 9001`, { ...by, kept: 1 }],
        [`update ${u} set name = 'someone' where id = 9`, { ...by, kept: 1, folds: 1 }], // the table the groups are of: user 9's join rows leave one group, which is held, and join another, which is read
        [`update ${u} set name = 'user 9' where id = 9`, { ...by, kept: 1, folds: 1 }], // and back: the group they left the first time had no row then, and was let go
        [`insert into ${m} select 9100 + g, 1, 9, g, 'x' from generate_series(1, 5) g`, { ...by, kept: 1 }], // five rows in one commit are five join rows of one group
        [`delete from ${m} where id > 9100`, { ...by, kept: 1 }],
      ]);
      // On the side an outer join fills with nulls a group is not kept: it is read through the statement.
      await each(statements[2]!, [
        [`insert into ${m} values (9002, 1, 8, 5, 'x')`, { ...by, probes: 1 }],
        [`update ${m} set user_id = 11 where id = 9002`, { ...by, probes: 2 }], // users 8 and 11 are of two teams
        [`delete from ${m} where id = 9002`, { ...by, probes: 1 }],
      ]);
      // Two joined tables, the groups a third's: user 8's messages are all in room 8, and room 9's are 125 users'.
      await each(statements[3]!, [
        [`update ${u} set active = false where id = 8`, { ...by, folds: 1 }],
        [`update ${u} set name = 'eight' where id = 8`, { ...by, deltas: 0 }], // hidden by the WHERE as it was and as it is: no scan returned it, so it reaches no query
        [`update ${u} set active = true where id = 8`, { ...by, kept: 1 }],
        [`insert into ${m} values (9003, 9, 8, 5, 'x')`, { ...by, folds: 1 }],
        [`update ${m} set room = 10 where id = 9003`, { ...by, kept: 1, folds: 1 }],
        [`update ${r} set title = 'ten' where id = 10`, { ...by, kept: 1, folds: 1 }],
        // A user's deletion takes its messages with it: two joined tables lose rows in one commit, and a join row both were in is found through neither.
        [`delete from ${u} where id = 8`, { ...by, reruns: 1, deltas: 0 }],
      ]);
      // A statement of one group: its row is moved by each join row, with no read after the first.
      await each([`select count(*) as c, sum(m.n) as s, min(u.name) as lo from ${m} m join ${u} u on u.id = m.user_id where u.active`, []], [
        [`insert into ${m} values (9005, 1, 9, 5, 'x')`, { ...by, folds: 1 }],
        [`update ${m} set n = 6 where id = 9005`, { ...by, kept: 1 }],
        [`update ${u} set active = false where id = 9`, { ...by, kept: 1 }], // every join row of user 9 goes at once
        [`update ${u} set active = true where id = 9`, { ...by, kept: 1 }],
        [`update ${u} set name = 'aaa' where id = 9`, { ...by, kept: 1 }], // a lower minimum comes in
        [`update ${u} set name = 'user 9' where id = 9`, { ...by, folds: 1 }], // and the minimum's own leaving is a read: nothing says what is next
        [`delete from ${m} where id = 9005`, { ...by, kept: 1 }],
      ]);
      // An anti-join shows a row for the very insert that takes its join row away: the joined table's changes are a run's.
      await each(statements[8]!, [[`insert into ${m} values (9004, 1, 9, 5, 'x')`, { ...by, reruns: 1, deltas: 0 }]]);
    });
  });

  test("an aggregate over a join, a joined table's old rows not logged: the groups its row was in are named by the key's columns, or by what the worker remembers of each row, and read again", (context) => {
    if (db.here.ring) return context.skip("counted on logical decoding: a patched Postgres runs a joined table's change");
    return steady(async () => {
      const { u, m, statements } = await joined(db, "default");
      const by = { reruns: 0, deltas: 1, probes: 0, kept: 0, folds: 0, seeds: 0 };
      // The join reads the user's id alone, which every change logs: no map is made for it. An update does not log the name as it was, so the group is read again, not moved.
      const keyed = `select m.room, count(*) as c, max(u.name) as hi from ${m} m join ${u} u on u.id = m.user_id group by m.room order by m.room`;
      const a = (await sql.watch(keyed)) as Live;
      assert.deepEqual(await cost(a, () => sql.query(`update ${u} set name = 'zed' where id = 8`)), { ...by, folds: 1 });
      assert.deepEqual(await cost(a, () => sql.query(`insert into ${m} values (9001, 8, 9, 5, 'x')`)), { ...by, kept: 1 }); // an insert says its row whole: room 8's group, held since, is moved
      assert.deepEqual(await cost(a, () => sql.query(`delete from ${u} where id = 8`)), { ...by, folds: 1 }); // and its messages with it, each of them the grouping table's own row
      await sameAsRun(a.data, sql, keyed);
      await closed(a);
      // The join reads a message's user, which an update of the message does not log: the table is small, so its map was made after the first run, and says which user the message was of.
      const [text, params] = statements[0]!;
      const b = (await sql.watch(text, params as never)) as Live;
      assert.deepEqual(await cost(b, () => sql.query(`update ${m} set user_id = 12 where id = 10`)), { ...by, folds: 2 }); // message 10 was user 11's
      assert.deepEqual(await cost(b, () => sql.query(`delete from ${m} where id = 10`)), { ...by, folds: 1 });
      assert.deepEqual(await cost(b, () => sql.query(`update ${u} set name = 'twelve' where id = 12`)), { ...by, folds: 2 });
      await sameAsRun(b.data, sql, text, params as never);
      await closed(b);
    });
  });

  test("an aggregate over a join whose joined table stops logging its old rows: the worker remembers them from then on", (context) => {
    if (db.here.ring) return context.skip("counted on logical decoding: a patched Postgres runs a joined table's change");
    return steady(async () => {
      const { m, statements } = await joined(db, "full");
      const by = { reruns: 0, deltas: 1, probes: 0, kept: 0, folds: 0, seeds: 0 };
      const [text, params] = statements[0]!;
      const live = (await sql.watch(text, params as never)) as Live;
      assert.deepEqual(await cost(live, () => sql.query(`update ${m} set user_id = 12 where id = 10`)), { ...by, folds: 2 });
      assert.deepEqual(await cost(live, () => sql.query(`update ${m} set user_id = 11 where id = 10`)), { ...by, kept: 2 });
      await sql.query(`alter table ${m} replica identity default`);
      for (const write of [`update ${m} set user_id = 13 where id = 10`, `delete from ${m} where id = 10`, `update ${m} set user_id = null where id = 11`]) {
        await sql.query(write);
        await live.sync({ timeout: 20_000 });
        await sameAsRun(live.data, sql, text, params as never, `after ${write}`);
      }
      // By now its map is made: an update that logs only the message's id says which user it was of, and both groups are read again.
      assert.deepEqual(await cost(live, () => sql.query(`update ${m} set user_id = 16 where id = 14`)), { ...by, folds: 2 });
      await sameAsRun(live.data, sql, text, params as never);
      await closed(live);
    });
  });

  for (const identity of ["full", "default"] as const)
    test(`aggregates over joins, write after write to every table, every state is a fresh run's: replica identity ${identity}`, { timeout: 600_000 }, async () => {
      const a = await server();
      await joinFuzz(db, identity, Number(process.env.KYBER_AGG_ROUNDS ?? 150), Number(process.env.KYBER_AGG_SEED ?? identity.length + 40));
      const b = await server();
      assert.equal(b.delta_mismatches, a.delta_mismatches, "no check found a difference");
      assert.deepEqual(b.off_path_statements, [], "no statement left the path");
      assert.ok(b.deltas > a.deltas && b.probes > a.probes, "by probes of the groups each change reached");
      if (!db.here.ring) assert.ok(b.maintained > a.maintained && b.folds > a.folds, "and by groups kept over the joins, moved by join rows and read where they were not held");
      if (identity === "full" && !db.here.ring) assert.ok(b.whole_folds > a.whole_folds, "with every group read at once along the way");
      if (identity === "default" && !db.here.ring) assert.ok(b.member_seeds > a.member_seeds, "with the columns the joins read remembered for each row");
      if (identity === "full" || db.here.ring) assert.equal(b.member_seeds, a.member_seeds, "which a row logged whole has no need of");
    });

  for (const identity of ["full", "default", "index"] as const)
    test(`write after write, every state is a fresh run's: replica identity ${identity}`, { timeout: 600_000 }, async () => {
      const t = await table(identity);
      const a = await server();
      // A check comes due a second after a query's first delta, which a fast machine's writes end inside: the queries stay open until the worker has held one against a run.
      await fuzz(db, t, Number(process.env.KYBER_AGG_ROUNDS ?? 120), identity.length, async () => {
        for (const deadline = Date.now() + 20_000; (await server()).delta_checks === a.delta_checks && Date.now() < deadline; ) await sleep(50);
      });
      const b = await server();
      assert.equal(b.delta_mismatches, a.delta_mismatches, "no check found a difference");
      assert.deepEqual(b.off_path_statements, [], "no statement left the path");
      assert.ok(b.deltas > a.deltas && b.maintained + b.folds > a.maintained + a.folds && b.probes > a.probes, "by kept aggregates and by probes");
      assert.ok(b.delta_checks > a.delta_checks, "and checked against runs meanwhile");
      if (identity === "default" && !db.here.ring) assert.ok(b.member_seeds > a.member_seeds, "with each row's group remembered");
      if (identity === "full" || db.here.ring) assert.equal(b.member_seeds, a.member_seeds, "which a row logged whole has no need of");
      if (identity === "full" && !db.here.ring) assert.ok(b.whole_folds > a.whole_folds, "and with every group read at once along the way");
    });

  // A wrong built result is a bug of the path's, which a build for tests (-DKYBER_FAULTS) plants: a text value with a character too many, under a digest that agrees with it.
  faultsTest("a kept aggregate's row built wrong is found by the check and repaired, and its statement stays on runs", { timeout: 60_000 }, async (t) => {
    const restart = () => restartWorker(db.admin, "kyber_test_aggregates");
    const tab = await table("full");
    const text = `select room, max(who) as hi, count(*) as c from ${tab} group by room order by room`;
    await db.admin.query("alter database kyber_test_aggregates set kyber.delta_faults = 1");
    await restart();
    try {
      const live = (await sql.watch(text)) as Live;
      await live.sync();
      const a = await server();
      await sql.query(`insert into ${tab} values (9001, 3, 'zz', 1, 1, 1, true)`);
      await live.sync();
      assert.equal((live.data as { room: number; hi: string }[]).find((r) => r.room === 3)?.hi, "zz~", "the planted fault: the state delivered is not the result");
      const deadline = Date.now() + 20_000;
      let b = await server();
      while (b.delta_mismatches === a.delta_mismatches && Date.now() < deadline) {
        await sleep(100);
        b = await server();
      }
      assert.equal(b.delta_mismatches - a.delta_mismatches, 1, "the check found it");
      assert.deepEqual(b.off_path_statements[0], { statement: text, why: "check" });
      await live.sync();
      await sameAsRun(live.data, sql, text, "the run that followed repaired it");
      const next = await cost(live, () => sql.query(`insert into ${tab} values (9002, 3, 'u1', 1, 1, 1, true)`));
      assert.deepEqual([next.reruns, next.deltas], [1, 0], "off the path, its next change runs");
      await live.close();
    } finally {
      await db.admin.query("alter database kyber_test_aggregates reset kyber.delta_faults");
      await restart();
    }
  });
});

describe("aggregates by group probes alone (kyber.delta_aggregates = probe)", { skip }, () => {
  const db = database("kyber_test_aggregates_probe", { "kyber.delta_aggregates": "probe", "kyber.delta_check_seconds": 1, "kyber.delta_probation": 0, "kyber.delta_scrub_share": 0, "kyber.rerun_max_share": 25 });
  before(db.create);
  after(db.end);
  for (const identity of ["full", "default"] as const)
    test(`write after write, every state is a fresh run's: replica identity ${identity}`, { timeout: 600_000 }, async () => {
      const t = await db.table(identity);
      await fuzz(db, t, Number(process.env.KYBER_AGG_ROUNDS ?? 120), 7 + identity.length);
      const s = await db.server();
      assert.equal(s.delta_mismatches, 0);
      assert.deepEqual(s.off_path_statements, []);
      assert.ok(s.deltas > 0 && s.probes > 0, "by probes");
      assert.equal(s.maintained + s.folds, 0, "and nothing kept");
    });
});

describe("aggregates under the settings a server starts with: checks and the scrub", { skip }, () => {
  const db = database("kyber_test_aggregates_oracle", { "kyber.delta_check_seconds": 1 });
  before(db.create);
  after(db.end);
  for (const identity of ["full", "default"] as const)
    test(`write after write, every state is a fresh run's: replica identity ${identity}`, { timeout: 900_000 }, async () => {
      const t = await db.table(identity);
      await fuzz(db, t, Number(process.env.KYBER_AGG_ROUNDS ?? 120) * 2, 11 + identity.length);
      const s = await db.server();
      assert.equal(s.delta_mismatches, 0, "no check found a difference");
      assert.deepEqual(s.off_path_statements, []);
      assert.ok(s.deltas > 0 && s.maintained + s.folds > 0, "statements went on by kept aggregates");
      assert.ok(s.delta_checks > 0, "and checks held them against runs");
    });
});

describe("aggregates off the path, and a membership map past its limit", { skip: primaryOnly }, () => {
  const off = database("kyber_test_aggregates_off", { "kyber.delta_aggregates": "off", "kyber.delta_probation": 0 });
  const capped = database("kyber_test_aggregates_capped", { "kyber.delta_members": 500, "kyber.delta_probation": 0, "kyber.delta_scrub_share": 0 });
  before(async () => {
    await off.create();
    await capped.create();
  });
  after(async () => {
    await off.end();
    await capped.end();
  });

  test("kyber.delta_aggregates = off: an aggregate statement runs, as before", () => off.steady(async () => {
    const t = await off.table("full");
    const text = `select room, count(*) as c from ${t} group by room order by room`;
    const live = (await off.sql.watch(text)) as Live;
    assert.deepEqual(await off.cost(live, () => off.sql.query(`insert into ${t} values (5001, 3, 'u1', 5, 2.5, 1.5, true)`)), { reruns: 1, deltas: 0, probes: 0, kept: 0, folds: 0, seeds: 0 });
    assert.equal((await off.server()).delta_queries, 0);
    await sameAsRun(live.data, off.sql, text);
    await live.close();
  }));

  test("a table of more rows than kyber.delta_members: inserts go by the path, and a change that does not say its old group runs", async () => {
    // On the commit ring every old row is whole, so each change says its old group and goes by the path, whatever kyber.delta_members holds.
    const ring = capped.here.ring;
    await capped.steady(async () => {
    const t = await capped.table("default");
    const text = `select room, count(*) as c, sum(n) as s from ${t} group by room order by room`;
    const live = (await capped.sql.watch(text)) as Live;
    const joined = await capped.cost(live, () => capped.sql.query(`insert into ${t} values (5001, 3, 'u1', 5, 2.5, 1.5, true)`), () => capped.sql.query(`insert into ${t} values (5002, 3, 'u1', 5, 2.5, 1.5, true)`));
    assert.deepEqual([joined.reruns, joined.deltas], [0, 1]);
    for (const write of [`update ${t} set room = 4 where id = 5001`, `update ${t} set n = 3 where id = 7`, `delete from ${t} where id = 5001`]) {
      const c = await capped.cost(live, () => capped.sql.query(write));
      assert.deepEqual([c.reruns, c.deltas, c.seeds], ring ? [0, 1, 0] : [1, 0, 0], write);
      await sameAsRun(live.data, capped.sql, text, write);
    }
    // A statement whose rows fit is remembered, beside it.
    const few = `select who, count(*) as c from ${t} where room = 3 group by who order by who`;
    const small = (await capped.sql.watch(few)) as Live;
    const first = await capped.cost(small, () => capped.sql.query(`update ${t} set who = 'zz' where id = 3`));
    assert.deepEqual([first.reruns, first.deltas, first.seeds], ring ? [0, 2, 0] : [1, 1, 0], "the large one runs, and the small one's map, read at its first run, says the row's old group");
    await live.sync();
    const next = await capped.cost(small, () => capped.sql.query(`update ${t} set who = 'yy' where id = 3`));
    assert.deepEqual([next.reruns, next.deltas], ring ? [0, 2] : [1, 1], "the small one goes by the path");
    await sameAsRun(small.data, capped.sql, few);
    await small.close();
    await live.close();
    });
  });
});
