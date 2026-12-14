// A worker outlives what 32-bit transaction ids can compare: a query that does not run for 2^31 transactions, in any
// database of the server, must still hear of the next commit that reaches it. The cluster is this test's own, of the test
// server's Postgres, since it burns through two billion xids, in about half a minute. It takes Postgres's test module
// xid_wraparound, built from src/test/modules in that version's source and installed for that server, and skips without.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { ownServer, ownServerSkip, type OwnServer } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;

async function moduleSkip(): Promise<string | false> {
  const skip = await ownServerSkip(url);
  if (skip) return skip;
  const sql = new Postgres(url!, { max: 1 });
  try {
    const found = await sql.query("select 1 from pg_available_extensions where name = 'xid_wraparound'");
    return found.length > 0 ? false : "Postgres's test module xid_wraparound is not installed on the test server";
  } finally {
    await sql.end();
  }
}

describe("a live query across 2^31 transactions", { skip: await moduleSkip(), timeout: 1_800_000 }, () => {
  let server: OwnServer;
  let admin: Postgres;
  let client: Postgres;
  type Row = { id: number; n: number };
  const reruns = async () => (JSON.parse(((await admin.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number }).reruns;
  const value = async (table: string) => (await admin.query<{ n: number }>(`select n from ${table} where id = 1`))[0]!.n;
  /**
   * A logical slot gives the catalog back to vacuum at each record of running transactions it decodes, which a server writes
   * every 15 s. Two hundred million xids take a second here, so one is asked for, and vacuum given the time it would have had:
   * a worker whose slot held the catalog back would fail here.
   *
   * Only a checkpoint cuts pg_subtrans back, to the oldest transaction a backend may still see running, and consume_xids
   * writes too little WAL to bring one on: without it pg_subtrans keeps 4 bytes of every xid, 8.8 GB, more than a tmpfs
   * /tmp holds. The xids consume_xids takes never complete, so that oldest transaction stays where its call began until
   * one that does: one is made first. A worker that kept an old snapshot would fail here too.
   */
  const frozen = async () => {
    const deadline = Date.now() + 300_000;
    await admin.query("select pg_current_xact_id()");
    await admin.query("checkpoint");
    for (;;) {
      await admin.query("select pg_log_standby_snapshot()");
      const [ages] = (await admin.query<{ slot: number; db: number; xmin: number }>(
        "select (select max(age(catalog_xmin)) from pg_replication_slots)::int as slot, (select max(age(datfrozenxid)) from pg_database)::int as db, (select coalesce(max(age(backend_xmin)), 0) from pg_stat_activity where pid <> pg_backend_pid())::int as xmin",
      )) as [{ slot: number; db: number; xmin: number }];
      if (ages.slot < 150_000_000 && ages.db < 600_000_000 && ages.xmin < 150_000_000) return;
      if (Date.now() > deadline) assert.fail(`vacuum did not keep up: the worker's slot holds the catalog ${ages.slot} xids back, a backend's snapshot ${ages.xmin}, and the oldest database is ${ages.db} old`);
      await sleep(500);
    }
  };

  before(async () => {
    server = await ownServer(url!);
    // Vacuum has to keep up with what is consumed, or the server stops taking xids.
    server.restart({ autovacuum_naptime: "1s", autovacuum_freeze_max_age: "100000000", vacuum_failsafe_age: "200000000", vacuum_multixact_failsafe_age: "200000000", fsync: "off" });
    admin = new Postgres(server.url, { max: 2 });
    client = new Postgres(server.url, { max: 4 });
    await admin.query("create extension xid_wraparound");
    await admin.query("create table on_run (id int primary key, n int not null)");
    await admin.query("create table on_delta (id int primary key, n int not null)");
    await admin.query("create table quiet (id int primary key, n int not null)");
    await admin.query("insert into on_run values (1, 0)");
    await admin.query("insert into on_delta values (1, 0)");
    await admin.query("insert into quiet values (1, 0)");
  });
  after(async () => {
    await client?.end();
    await admin?.end();
    server?.stop();
  });

  test("the next commit reaches it, and a new query on a table last written that long ago holds nothing up", async () => {
    const onRun = await client.watch<Row>("select w.id, w.n from on_run w join (select 1 as one) o on o.one = w.id where w.id = $1 order by w.id", [1]);
    const onDelta = await client.watch<Row>("select id, n from on_delta where id = $1 order by id", [1]);
    const beside = await client.watch<Row>("select id, n from quiet where id = $1 and n >= 0", [1]);
    await admin.query("update on_run set n = n + 1 where id = 1");
    await admin.query("update on_delta set n = n + 1 where id = 1");
    await admin.query("update quiet set n = n + 1 where id = 1");
    await Promise.all([onRun.sync({ timeout: 60_000 }), onDelta.sync({ timeout: 60_000 }), beside.sync({ timeout: 60_000 })]);
    assert.equal(onDelta.data[0]!.n, 1);
    const xid = async () => Number(((await admin.query<{ x: string }>("select pg_current_xact_id()::text as x")) as [{ x: string }])[0].x);
    const first = await xid();
    // Each call's text differs: Postgres 17 declares consume_xids immutable, so a prepared statement would keep its first result and consume nothing more.
    for (let done = 0, i = 0; done < 2_200_000_000; done += 200_000_000, i++) {
      await admin.query(`select consume_xids(${200_000_000 + i})`);
      await frozen();
    }
    // Snapshots follow the newest transaction to end, which each call's own xid, taken as it starts, is not.
    assert.ok((await xid()) - first >= 2_200_000_000, "consume_xids spent the xids");

    // Decoding keeps recent commits for a read set whose snapshot does not show them: this one, written two billion xids ago, is shown.
    const fresh = await client.watch<Row>("select id, n from quiet where id = $1 order by id", [1]);
    assert.equal(fresh.data[0]!.n, 1);
    await sleep(1000);
    const settled = await reruns();
    await beside.sync({ timeout: 30_000 });
    await sleep(2000);
    assert.equal(await reruns(), settled, "a query shown a commit that old does not run for it again and again");

    const [commit] = await admin.query<{ x: string }>("update on_run set n = n + 1000 where id = 1 returning pg_current_xact_id()::text as x");
    await Promise.all([onRun.awaitTxId(commit!.x), beside.awaitTxId(commit!.x)]);
    assert.equal(onRun.data[0]!.n, await value("on_run"));
    await admin.query("update on_delta set n = n + 1000 where id = 1");
    await Promise.all([onRun.sync({ timeout: 60_000 }), onDelta.sync({ timeout: 60_000 })]);
    assert.equal(onRun.data[0]!.n, await value("on_run"), "a query off the delta path");
    assert.equal(onDelta.data[0]!.n, await value("on_delta"), "a query on the delta path");
    await Promise.all([onRun.close(), onDelta.close(), beside.close(), fresh.close()]);
  });
});
