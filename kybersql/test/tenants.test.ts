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
