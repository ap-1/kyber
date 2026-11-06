// One server shared by tenants: a role, in any database, affects itself, and at worst slows others, with reasons where anything is refused. On a server of its own, since these fill what the whole server shares.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { type OwnServer, ownServer, ownServerSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await ownServerSkip(url);

type Body = { seq: string; sub: string; body: string };
type State = { worker: number; epoch: number; queries: number; subscriptions: number; reruns: number; undelivered_bytes: number; request_bytes: number; evictions: number; processed: string };
const lsn = (text: string) => {
  const [hi, lo] = text.split("/");
  return (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
};

describe("tenants of one server", { skip, concurrency: false }, () => {
  let server: OwnServer;
  const clients: Postgres[] = [];
  const open = (user: string, database: string, connection?: Record<string, string>) => {
    const c = Object.assign(new URL(server.url), { username: user, pathname: `/${database}` });
    const sql = new Postgres(c.href, { max: 4, ...(connection ? { connection } : {}) });
    clients.push(sql);
    return sql;
  };
  const state = async (sql: Postgres) => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as State;
  const subscribe = async (sql: Postgres, channel: number | string, query: string) => {
    const [row] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [String(channel), query])) as [{ id: string; epoch: string }];
    return row;
  };
  const next = (sql: Postgres, channel: number | string, after: string, wait: number, epoch: string) => sql.query<Body>("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [String(channel), after, String(wait), epoch]);
  const first = async (sql: Postgres, channel: number | string, epoch: string, ms = 15_000, after = "0") => {
    const deadline = Date.now() + ms;
    for (;;) {
      const rows = await next(sql, channel, after, 100, epoch);
      if (rows.length > 0) return rows;
      if (Date.now() > deadline) throw new Error(`no body within ${ms} ms`);
    }
  };
  const until = async (what: string, ok: () => boolean | Promise<boolean>, ms = 30_000) => {
    const deadline = Date.now() + ms;
    while (!(await ok())) {
      if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
      await sleep(50);
    }
  };
  const expired = (rows: Body[]) => rows.some((r) => r.sub === "0" && JSON.parse(r.body).expired === true);
  /** Ends every worker, so that a test starts with nothing queued. */
  const fresh = async (settings: Record<string, string> = {}) => {
    await Promise.all(clients.splice(0).map((c) => c.end().catch(() => {})));
    server.restart(settings);
  };

  before(async () => {
    server = await ownServer(url!);
    const admin = new Postgres(server.url, { max: 1 });
    await admin.query("create role vic login");
    await admin.query("create role bad login");
    for (const d of ["victim", "hostile"]) {
      await admin.query(`create database ${d}`);
      const there = new Postgres(Object.assign(new URL(server.url), { pathname: `/${d}` }).href, { max: 1 });
      await there.query("create extension kyber");
      await there.query("create table t (id int primary key, v text not null)");
      await there.query("insert into t select g, 'row' from generate_series(1, 20) g");
      await there.query("grant select, update on t to public");
      await there.end();
    }
    await admin.end();
  });
  after(async () => {
    await Promise.all(clients.map((c) => c.end().catch(() => {})));
    server?.stop();
  });

  for (const [where, database] of [["another database", "hostile"], ["the same database", "victim"]] as const)
    test(`a role making channels by the thousand from ${where} takes them from itself, and a newcomer takes them from it`, { timeout: 240_000 }, async () => {
      await fresh();
      const victim = open("vic", "victim");
      const bad = open("bad", database);
      const made = await subscribe(victim, 42, "select id, v from t where id = 1");
      const [body] = (await first(victim, 42, made.epoch)) as [Body];
      const before = await state(victim);
      const rollback = new Error("rolled back");
      for (let round = 0; round < 2; round++)
        await assert.rejects(
          bad.transaction(async (tx) => {
            await tx.query("select count(*) from generate_series(1, 4100) g, lateral kyber.subscribe(g + $1::bigint, 'select 1') s", [String(round * 10_000)]);
            throw rollback;
          }),
          (e) => e === rollback,
        );
      assert.deepEqual(await next(victim, 42, body.seq, 100, made.epoch), [], "the victim's channel is as it was");
      assert.ok((await state(victim)).evictions > before.evictions, "what it lost is counted");
      assert.equal((await state(victim)).subscriptions, 1);
      await victim.query("update t set v = $1 where id = 1", [`changed from ${database}`]);
      const rows = await first(victim, 42, made.epoch, 15_000, body.seq);
      assert.ok(!expired(rows));
      assert.match(rows[0]!.body, new RegExp(`changed from ${database}`));

      // A newcomer on the full table takes the role holding the most's longest silent channel, not a smaller one's.
      const another = await subscribe(victim, 43, "select 2 as two");
      assert.equal((await first(victim, 43, another.epoch))[0]!.sub, another.id);
      assert.ok(!expired(await next(victim, 42, rows.at(-1)!.seq, 0, made.epoch)));
    });

  test("a backend evicts nobody: a request past its size, or a commit past what a database may have waiting, fails for its own role, with the reason", { timeout: 120_000 }, async () => {
    await fresh();
    const victim = open("vic", "victim");
    const bad = open("bad", "hostile");
    const a = await subscribe(victim, 301, "select id, v from t order by id");
    const b = await subscribe(victim, 302, "select id from t where id = 2");
    await first(victim, 301, a.epoch);
    await first(victim, 302, b.epoch);
    const before = await state(victim);
    await assert.rejects(async () => await bad.query(`select * from kyber.subscribe(9001, '/*' || repeat('x', 60000000) || '*/ select 1')`), /request .*kyber\.delivery_memory/);
    await assert.rejects(
      bad.transaction(async (tx) => {
        for (const ch of [9001, 9002, 9003]) await tx.query(`select * from kyber.subscribe(${ch}, '/*' || repeat('x', 3900000) || '*/ select 1')`);
      }),
      /no room for .*kyber\.delivery_memory/,
    );
    const after = await state(victim);
    assert.equal(after.evictions, before.evictions);
    assert.equal(after.request_bytes, 0, "what it had taken is back");
    assert.ok(!expired(await next(victim, 301, "0", 0, a.epoch)));
    assert.ok(!expired(await next(victim, 302, "0", 0, b.epoch)));
    // Honest requests go on, even large ones.
    const large = await subscribe(bad, 9004, `/*${"x".repeat(1_000_000)}*/ select 3 as three`);
    assert.equal((await first(bad, 9004, large.epoch))[0]!.sub, large.id);
  });

  test("memory another role holds does not keep a first result waiting: the role holding the most loses a channel, and is told", { timeout: 120_000 }, async () => {
    await fresh({ "kyber.delivery_memory": "8" });
    const victim = open("vic", "victim");
    const bad = open("bad", "hostile");
    let epoch = "";
    for (let ch = 1; ch <= 5; ch++) epoch = (await subscribe(bad, ch, `select repeat('x', 1900000), ${ch}`)).epoch;
    await until("the role holds nearly all of it", async () => (await state(bad)).undelivered_bytes > 7_500_000);
    const before = await state(victim);
    const made = await subscribe(victim, 78, "select repeat('y', 900000) as body");
    const t0 = Date.now();
    const rows = await first(victim, 78, made.epoch, 10_000);
    assert.equal(rows[0]!.sub, made.id);
    assert.ok(Date.now() - t0 < 10_000);
    assert.ok((await state(victim)).evictions > before.evictions, "the channel it took is counted");
    const told = (await Promise.all([1, 2, 3, 4, 5].map((ch) => next(bad, ch, "0", 0, epoch)))).filter(expired);
    assert.ok(told.length >= 1, "and its client is told");
  });

  test("the role holding the most waits for itself: its own first results take nothing from a smaller role", { timeout: 120_000 }, async () => {
    await fresh({ "kyber.delivery_memory": "8" });
    const victim = open("vic", "victim");
    const bad = open("bad", "hostile");
    const small = await subscribe(victim, 79, "select repeat('y', 300000) as body");
    const rows = await first(victim, 79, small.epoch);
    let epoch = "";
    for (let ch = 1; ch <= 6; ch++) epoch = (await subscribe(bad, ch, `select repeat('x', 1900000), ${ch}`)).epoch;
    await until("the role holds what it can", async () => (await state(bad)).undelivered_bytes > 7_000_000);
    await sleep(500);
    assert.ok((await state(bad)).undelivered_bytes <= 8 * 1024 * 1024);
    assert.ok(!expired(await next(victim, 79, "0", 0, small.epoch)), "the smaller role keeps what it has");
    assert.equal((await next(victim, 79, "0", 0, small.epoch))[0]!.seq, rows[0]!.seq);
    void epoch;
  });

  test("a lease renews on progress: reading without acknowledging, or subscribing, does not keep what a client holds", { timeout: 150_000 }, async () => {
    await fresh();
    const honest = open("vic", "victim");
    const bad = open("bad", "hostile");
    const held = await subscribe(bad, 500, "select repeat('x', 100000) as body");
    await first(bad, 500, held.epoch);
    const reader = await subscribe(honest, 600, "select id from t where id = 3");
    let after = (await first(honest, 600, reader.epoch)).at(-1)!.seq;
    const deadline = Date.now() + 80_000;
    let told = false;
    let i = 0;
    while (!told && Date.now() < deadline) {
      told = expired(await next(bad, 500, "0", 0, held.epoch));
      if (!told && i++ % 2 === 0) await subscribe(bad, 500, `select ${i} as also`);
      // A client with nothing unread stays, however long it has nothing to read.
      const rows = await next(honest, 600, after, 0, reader.epoch);
      assert.ok(!expired(rows), "a client with nothing unread keeps its lease");
      if (rows.length > 0) after = rows.at(-1)!.seq;
      await sleep(5000);
    }
    assert.ok(told, "it lost its lease");
  });

  test("kyber.log_standby_snapshot writes nothing with no standby to hear it", async () => {
    await fresh();
    const bad = open("bad", "victim");
    const before = (await bad.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn"))[0]!.lsn;
    await bad.query("select count(kyber.log_standby_snapshot()) from generate_series(1, 2000)");
    const after = (await bad.query<{ lsn: string }>("select pg_current_wal_insert_lsn()::text as lsn"))[0]!.lsn;
    // A record of running transactions is about 50 bytes: 2,000 of them would be 100 KB.
    assert.ok(lsn(after) - lsn(before) < 30_000n, `${lsn(after) - lsn(before)} bytes of WAL`);
  });
});
