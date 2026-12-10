// End-to-end verification for the Two-Gear Kyber redesign (Stage 2 Unified Proxy):
//   - Suite 1 (KYBER_TEST_PG): Gear 1 on Stock PG 14-19:
//       plan-independent SeqScan qpqual, ORDER BY ... LIMIT N watermark, ENR delta-join,
//       Unified kyber-proxy in auto-detected LogicalFeed mode (refusal parity, dedup,
//       PG wire v3 passthrough + WATCH SELECT via psql, SIGKILL crash isolation + slot cleanup).
//   - Suite 2 (KYBER_CORE_PG): Gear 2 on Patched PG 18.7 at wal_level=replica (zero logical slots):
//       Commit Ring, SSI WatchLocks (Hash, GIN, GiST, UNLOGGED, MATVIEW, IndexOnlyScan, abort),
//       Z-Set Algebraic IVM, 0ms cold-start, instant DROP DATABASE without preload,
//       Unified kyber-proxy in CoreRingFeed mode (auto Z-Set IVM routing, refusal parity,
//       50-client dedup, WATCH SQL, recycling, PG wire v3 passthrough, SIGKILL isolation).
//   - Suite 3 (KYBER_CORE_BIN + KYBER_CORE_PORT): Physical standby WAL redo capture at wal_level=replica.
import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { KyberProxyClient } from "../src/proxy.ts";
import { dropWithWorker, liveSkip, Reader } from "./helpers.ts";

const testUrl = process.env.KYBER_TEST_PG;
const coreUrl = process.env.KYBER_CORE_PG;
const coreBin = process.env.KYBER_CORE_BIN;
const corePort = process.env.KYBER_CORE_PORT ? Number(process.env.KYBER_CORE_PORT) : 0;
const stockBin = process.env.KYBER_STOCK_BIN ?? process.env.KYBER_TEST_BIN ?? "/opt/homebrew/opt/postgresql@18/bin";
const proxyBin =
  process.env.KYBER_PROXY_BIN ??
  path.resolve(import.meta.dirname, "../../proxy/target/release/kyber-proxy");

const skipGear1 = await liveSkip(testUrl);
const skipGear2 = !coreUrl ? "KYBER_CORE_PG is not set" : false;
const skipGear2Standby = !coreBin || !corePort ? "KYBER_CORE_BIN and KYBER_CORE_PORT are not set" : false;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitForProxy(port: number, timeoutMs = 10000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const c = await KyberProxyClient.connect("127.0.0.1", port, { user: "postgres" });
      await c.stats();
      c.close();
      return;
    } catch {
      await sleep(50);
    }
  }
  throw new Error(`kyber-proxy did not become ready on port ${port}`);
}

describe("Gear 1 upgrades + Unified kyber-proxy LogicalFeed (Stock PG compatible)", { skip: skipGear1 }, () => {
  const db = testUrl ? Object.assign(new URL(testUrl), { pathname: "/kyber_test_two_gear" }).href : "";
  const admin = new Postgres(testUrl!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });
  let g1Proxy: ChildProcess | null = null;

  before(async () => {
    await dropWithWorker(admin, "kyber_test_two_gear");
    await admin.query("create database kyber_test_two_gear template template0");
    await sql.query("create extension kyber");
    await sql.query(`create table tg_unindexed (id int primary key, owner text not null, title text) with (autovacuum_enabled = false)`);
    await sql.query(`insert into tg_unindexed select g, 'user' || (g % 25), 't' || g from generate_series(1, 500) g`);
    await sql.query(`analyze tg_unindexed`);

    await sql.query(`create table tg_feed (id int primary key, title text not null) with (autovacuum_enabled = false)`);
    await sql.query(`insert into tg_feed select g, 'post ' || g from generate_series(1, 500) g`);
    await sql.query(`analyze tg_feed`);

    await sql.query(`create table tg_subs (sub_id bigint primary key, room_id int not null)`);
    await sql.query(`create index on tg_subs (room_id)`);
    await sql.query(`insert into tg_subs select g, (g % 50) + 1 from generate_series(1, 1000) g`);
    await sql.query(`analyze tg_subs`);
  });

  after(async () => {
    if (g1Proxy && !g1Proxy.killed) {
      g1Proxy.kill("SIGTERM");
      g1Proxy = null;
    }
    await sql.end();
    await dropWithWorker(admin, "kyber_test_two_gear");
    await admin.end();
  });

  test("plan-independent SeqScan qpqual avoids false wakeups on unindexed WHERE filters", async () => {
    const plan = await sql.query<{ "QUERY PLAN": string }>(
      `explain select id, title from tg_unindexed where owner = 'user7' order by id`,
    );
    assert.ok(plan.some((r) => r["QUERY PLAN"].includes("Seq Scan")), `expected Seq Scan, got: ${JSON.stringify(plan)}`);

    const live = await sql.watch<{ id: number; title: string }>(
      `select id, title from tg_unindexed where owner = 'user7' order by id`,
      [],
      { key: (r) => r.id },
    );
    const reader = new Reader(live);
    const first = await reader.next();
    assert.equal(first.value.length, 20);
    await live.sync();
    const baselineRuns = live.runCount;

    await sql.query(`insert into tg_unindexed values (9001, 'user8', 'other')`);
    await sql.query(`insert into tg_unindexed values (9002, 'user9', 'other2')`);
    await sql.query(`update tg_unindexed set title = 'changed' where owner = 'user10'`);
    await reader.none(400);
    await live.sync();
    assert.equal(live.runCount, baselineRuns, "unindexed writes for other owners triggered false reruns");

    await sql.query(`insert into tg_unindexed values (9003, 'user7', 'hit!')`);
    const next = await reader.next();
    assert.deepEqual(next.events.map((e) => e.kind), ["added"]);
    assert.equal(live.runCount, baselineRuns + 1);
    await live.close();
  });

  test("ORDER BY ... LIMIT N watermark suppresses historical writes outside the top-N window", async () => {
    const live = await sql.watch<{ id: number; title: string }>(
      `select id, title from tg_feed order by id desc limit 10`,
      [],
      { key: (r) => r.id },
    );
    const reader = new Reader(live);
    const first = await reader.next();
    assert.equal(first.value.length, 10);
    assert.equal(first.value[0]!.id, 500);
    assert.equal(first.value[9]!.id, 491);
    await live.sync();
    const baselineRuns = live.runCount;

    await sql.query(`update tg_feed set title = 'old edit' where id = 50`);
    await sql.query(`delete from tg_feed where id = 10`);
    await sql.query(`insert into tg_feed values (-5, 'ancient')`);
    await reader.none(400);
    await live.sync();
    assert.equal(live.runCount, baselineRuns, "writes below LIMIT N watermark triggered false reruns");

    await sql.query(`insert into tg_feed values (501, 'newest')`);
    const next = await reader.next();
    assert.equal(next.value[0]!.id, 501);
    assert.equal(next.value.length, 10);
    await live.close();
  });

  test("Template-Centric Parameter Inversion (kyber.ivm_delta_join) fans out 1000 subs in 1 query", async () => {
    const rows = await sql.query<{ sub_id: string; row_json: string }>(
      `select sub_id::text, row_json from kyber.ivm_delta_join(
         'select s.sub_id, d.key from _kyber_subs s join _kyber_delta d on d.key = s.param',
         (select array_agg(sub_id order by sub_id) from tg_subs),
         (select array_agg(room_id::text order by sub_id) from tg_subs),
         array['7', '13']
       )`,
    );
    assert.equal(rows.length, 40);
  });

  test("Unified kyber-proxy on Vanilla Postgres (LogicalFeed): dedup, refusals, qpqual precision, PG wire v3, SIGKILL isolation", async (t) => {
    const [wl] = await sql.query<{ wal_level: string }>(`show wal_level`);
    if (wl!.wal_level !== "logical") {
      t.skip(`LogicalFeed test requires wal_level=logical (got ${wl!.wal_level})`);
      return;
    }
    if (!fs.existsSync(proxyBin)) {
      t.skip("kyber-proxy binary is not built");
      return;
    }
    const pPort = Number(new URL(testUrl!).port) + 120;

    g1Proxy = spawn(proxyBin, [
      "--pg",
      db,
      "--listen",
      `127.0.0.1:${pPort}`,
      "--mode",
      "logical",
      "--executors",
      "4",
      "--recycle-after",
      "10",
    ], { stdio: ["ignore", "pipe", "pipe"] });
    await waitForProxy(pPort);

    const client = await KyberProxyClient.connect("127.0.0.1", pPort, { user: "postgres" });
    const st0 = await client.stats();
    assert.equal(st0.mode, "logical");

    // 1. Verify observer.c refusal parity through kyber-proxy!
    await assert.rejects(
      client.watch(`select now()`),
      /clock|now\(\)/i,
      "kyber-proxy must enforce observer.c refusal of clock functions",
    );

    // 2. Subscribe to unindexed SeqScan + 25-client fleet dedup
    const sub = await client.watch(
      `select id, title from tg_unindexed where owner = $1 order by id`,
      ["user5"],
    );
    assert.equal(sub.rows.length, 20);

    const extras: KyberProxyClient[] = [];
    for (let i = 0; i < 25; i++) {
      const c = await KyberProxyClient.connect("127.0.0.1", pPort, { user: "postgres" });
      extras.push(c);
      await c.watch(`select id, title from tg_unindexed where owner = $1 order by id`, ["user5"]);
    }
    const st1 = await client.stats();
    assert.equal(st1.queries, 1, "26 clients watching the same query must dedup to 1 PG query");
    assert.equal(st1.subscriptions, 26);

    // 3. Noise write outside qpqual must NOT cause a rerun; matching write MUST deliver!
    const rerunsBefore = st1.reruns;
    await sql.query(`insert into tg_unindexed values (9501, 'user12', 'noise')`);
    await client.sync();
    const stAfterNoise = await client.stats();
    assert.equal(stAfterNoise.reruns, rerunsBefore, "LogicalFeed qpqual should skip noise writes");

    await sql.query(`insert into tg_unindexed values (9502, 'user5', 'for-user5')`);
    await client.sync();
    assert.equal(sub.rows.length, 21);
    assert.equal(sub.rows[sub.rows.length - 1]![1], "for-user5");

    // 4. PG Wire Protocol v3 passthrough via standard psql on the SAME TCP port!
    const psqlPath = path.join(stockBin, "psql");
    if (fs.existsSync(psqlPath)) {
      const psqlOut = execFileSync(
        psqlPath,
        [`postgres://postgres@127.0.0.1:${pPort}/kyber_test_two_gear`, "-tA", "-c", "SELECT 21 + 21 AS ans"],
        { encoding: "utf8" },
      ).trim();
      assert.equal(psqlOut, "42");

      const watchOut = execFileSync(
        psqlPath,
        [
          `postgres://postgres@127.0.0.1:${pPort}/kyber_test_two_gear`,
          "-tA",
          "-c",
          "WATCH SELECT id, title FROM tg_unindexed WHERE id = 9502",
        ],
        { encoding: "utf8" },
      ).trim();
      assert.ok(watchOut.includes("9502|for-user5"), `expected psql WATCH row, got: ${watchOut}`);
    }

    for (const c of extras) c.close();
    await sub.close();
    client.close();

    // 5. SIGKILL crash isolation on Stock PG 18: OLTP connection survives + temp slot auto-cleaned!
    const oltp = new Postgres(db, { max: 1 });
    const [pid0] = await oltp.query<{ pid: number }>(`select pg_backend_pid() as pid`);
    g1Proxy.kill("SIGKILL");
    await new Promise((r) => g1Proxy!.once("exit", r));
    g1Proxy = null;
    await sleep(100);
    const [pid1] = await oltp.query<{ pid: number }>(`select pg_backend_pid() as pid`);
    assert.equal(pid1!.pid, pid0!.pid, "OLTP Postgres backend was interrupted by kyber-proxy SIGKILL!");
    const [slots] = await oltp.query<{ n: string }>(
      `select count(*)::text as n from pg_replication_slots where slot_name like 'kyber_proxy_%'`,
    );
    assert.equal(Number(slots!.n), 0, "temporary logical slot should auto-drop when proxy dies");
    await oltp.end();
  });
});

describe("Gear 2 Native Core + Unified kyber-proxy CoreRingFeed (Patched PG 18.7 at wal_level=replica)", { skip: skipGear2 }, () => {
  const db = coreUrl ? Object.assign(new URL(coreUrl), { pathname: "/kyber_test_gear2" }).href : "";
  const admin = new Postgres(coreUrl!, { max: 2 });
  const sql = new Postgres(db, { max: 8 });
  let proxyProc: ChildProcess | null = null;
  let proxyPort = 0;

  async function coreInfo() {
    const [r] = await sql.query<{ s: string }>(`select kyber.core_info() as s`);
    return JSON.parse(r!.s) as {
      core_hooks: boolean;
      ring_enabled: boolean;
      latest_csn: number;
      write_pos: number;
      watch_active_queries: number;
      watch_active_entries: number;
    };
  }

  before(async () => {
    await dropWithWorker(admin, "kyber_test_gear2");
    await admin.query("create database kyber_test_gear2 template template0");
    await sql.query("create extension kyber");
    await sql.query("select kyber.core_enable(true)");
    await sql.query("select kyber.watch_clear()");

    await sql.query(`create table g2_items (id int primary key, grp text not null, val int not null, tags jsonb not null default '[]', span int4range not null default '[0,10)')`);
    await sql.query(`create index g2_items_grp_hash on g2_items using hash (grp)`);
    await sql.query(`create index g2_items_tags_gin on g2_items using gin (tags)`);
    await sql.query(`create index g2_items_span_gist on g2_items using gist (span)`);
    await sql.query(`create index g2_items_val_btree on g2_items (val)`);
    await sql.query(
      `insert into g2_items select g, 'g' || (g % 20), g, jsonb_build_array('tag' || (g % 30)), int4range(g * 10, g * 10 + 5) from generate_series(1, 1000) g`,
    );
    await sql.query(`vacuum analyze g2_items`);

    await sql.query(`create unlogged table g2_unlogged (id int primary key, msg text)`);
    await sql.query(`insert into g2_unlogged values (1, 'a'), (2, 'b')`);

    await sql.query(`create table g2_base (id int primary key, v int)`);
    await sql.query(`insert into g2_base values (1, 10), (2, 20)`);
    await sql.query(`create materialized view g2_mv as select id, v from g2_base`);

    await sql.query(`create table g2_sales (id int primary key, region text not null, amount int not null, active boolean not null)`);
    await sql.query(`insert into g2_sales values (1, 'us', 100, true), (2, 'us', 50, true), (3, 'eu', 200, true), (4, 'eu', 999, false)`);
  });

  after(async () => {
    if (proxyProc && !proxyProc.killed) {
      proxyProc.kill("SIGTERM");
      proxyProc = null;
    }
    await sql.end();
    await dropWithWorker(admin, "kyber_test_gear2");
    await admin.end();
  });

  test("core_info confirms wal_level=replica and zero logical replication slots", async () => {
    const info = await coreInfo();
    assert.equal(info.core_hooks, true);
    assert.equal(info.ring_enabled, true);

    const [wl] = await sql.query<{ wal_level: string }>(`show wal_level`);
    assert.equal(wl!.wal_level, "replica");

    const [slots] = await sql.query<{ n: string }>(`select count(*)::text as n from pg_replication_slots`);
    assert.equal(Number(slots!.n), 0, "Gear 2 must require zero logical replication slots");
  });

  test("SSI WatchLocks work across Hash, GIN, GiST, UNLOGGED, MATVIEW, and abort cleanly", async () => {
    await sql.query("select kyber.watch_clear()");
    await sql.query(`select kyber.watch_exec(1001, 'select id from g2_items where grp = ''g3''')`);
    await sql.query(`select kyber.watch_exec(1002, 'select id from g2_items where tags @> ''["tag7"]''::jsonb')`);
    await sql.query(`select kyber.watch_exec(1003, 'select id from g2_items where span && int4range(500, 502)')`);
    await sql.query(`select kyber.watch_exec(1004, 'select id, msg from g2_unlogged where id = 1')`);
    await sql.query(`select kyber.watch_exec(1005, 'select id, v from g2_mv order by id')`);

    let pos = (await coreInfo()).write_pos;

    await sql.transaction(async (tx) => {
      await tx.query(`insert into g2_unlogged values (1, 'abort') on conflict (id) do update set msg = 'abort'`);
      throw new Error("rollback");
    }).catch(() => {});
    await sql.transaction(async (tx) => {
      await tx.transaction(async (sp) => {
        await sp.query(`update g2_unlogged set msg = 'subabort' where id = 1`);
        throw new Error("subrollback");
      }).catch(() => {});
    });
    let poll = await sql.query<{ next_pos: string; hit_ids: string[] }>(
      `select next_pos::text, hit_ids::text[] from kyber.ring_poll($1, 0)`,
      [pos],
    );
    const hitsAfterAbort = poll.flatMap((r) => r.hit_ids ?? []);
    assert.ok(!hitsAfterAbort.includes("1004"), `aborted tx falsely fired 1004: ${JSON.stringify(hitsAfterAbort)}`);
    if (poll.length > 0) pos = Number(poll[poll.length - 1]!.next_pos);

    await sql.query(`insert into g2_items values (2001, 'g3', 2001, '["tag99"]', '[90000,90005)')`);
    poll = await sql.query(`select next_pos::text, hit_ids::text[] from kyber.ring_poll($1, 0)`, [pos]);
    assert.ok(poll.flatMap((r) => r.hit_ids ?? []).includes("1001"), "Hash WatchLock missed match");
    pos = Number(poll[poll.length - 1]!.next_pos);

    await sql.query(`insert into g2_items values (2002, 'g99', 2002, '["tag7"]', '[90010,90015)')`);
    poll = await sql.query(`select next_pos::text, hit_ids::text[] from kyber.ring_poll($1, 0)`, [pos]);
    assert.ok(poll.flatMap((r) => r.hit_ids ?? []).includes("1002"), "GIN WatchLock missed match");
    pos = Number(poll[poll.length - 1]!.next_pos);

    await sql.query(`insert into g2_items values (2003, 'g99', 2003, '["tag99"]', '[501,503)')`);
    poll = await sql.query(`select next_pos::text, hit_ids::text[] from kyber.ring_poll($1, 0)`, [pos]);
    assert.ok(poll.flatMap((r) => r.hit_ids ?? []).includes("1003"), "GiST WatchLock missed match");
    pos = Number(poll[poll.length - 1]!.next_pos);

    await sql.query(`update g2_unlogged set msg = 'live-unlogged' where id = 1`);
    poll = await sql.query(`select next_pos::text, hit_ids::text[] from kyber.ring_poll($1, 0)`, [pos]);
    assert.ok(poll.flatMap((r) => r.hit_ids ?? []).includes("1004"), "UNLOGGED WatchLock missed match");
    pos = Number(poll[poll.length - 1]!.next_pos);

    await sql.query(`insert into g2_base values (3, 30)`);
    await sql.query(`refresh materialized view g2_mv`);
    const mvPoll = await sql.query<{ next_pos: string; flags: number; hit_ids: string[] }>(
      `select next_pos::text, flags, hit_ids::text[] from kyber.ring_poll($1, 0)`,
      [pos],
    );
    assert.ok(
      mvPoll.some((r) => (r.hit_ids ?? []).includes("1005") || (r.flags & 4) !== 0),
      `MATVIEW refresh missed both WatchLock and DDL flag: ${JSON.stringify(mvPoll)}`,
    );

    await sql.query("select kyber.watch_clear()");
  });

  test("Gear 2 keeps IndexOnlyScan enabled natively", async () => {
    const plan = await sql.query<{ "QUERY PLAN": string }>(
      `explain select val from g2_items where val between 10 and 20`,
    );
    assert.ok(
      plan.some((r) => r["QUERY PLAN"].includes("Index Only Scan")),
      `expected Index Only Scan on vacuumed table, got: ${JSON.stringify(plan)}`,
    );

    const live = await sql.watch<{ val: number }>(
      `select val from g2_items where val between 10 and 20 order by val`,
      [],
      { key: (r) => r.val },
    );
    const reader = new Reader(live);
    const first = await reader.next();
    assert.equal(first.value.length, 11);

    await sql.query(`insert into g2_items values (3001, 'g1', 15, '[]', '[1,2)')`);
    const next = await reader.next();
    assert.equal(next.value.length, 12);
    await live.close();
  });

  test("Z-Set Algebraic IVM (kyber.ivm_agg_*) matches ground-truth SQL across INSERT/UPDATE/DELETE", async () => {
    const aggId = 9001;
    await sql.query(
      `select kyber.ivm_agg_register($1, 'g2_sales'::regclass, 'sum', 'amount', 'region', 'active = true')`,
      [aggId],
    );

    await sql.query(`insert into g2_sales values (5, 'us', 25, true), (6, 'apac', 300, true)`);
    await sql.query(`update g2_sales set amount = 175 where id = 1`);
    await sql.query(`update g2_sales set active = true where id = 4`);
    await sql.query(`update g2_sales set active = false where id = 2`);
    await sql.query(`update g2_sales set region = 'eu' where id = 6`);
    await sql.query(`delete from g2_sales where id = 3`);

    const [syncRow] = await sql.query<{ s: string }>(`select kyber.ivm_agg_sync($1) as s`, [aggId]);
    const ivm = JSON.parse(syncRow!.s) as { groups: Record<string, number> };

    const truthRows = await sql.query<{ region: string; s: string }>(
      `select region, sum(amount)::text as s from g2_sales where active = true group by region`,
    );
    const truth: Record<string, number> = {};
    for (const r of truthRows) truth[r.region] = Number(r.s);

    assert.deepEqual(ivm.groups, truth);
    await sql.query(`select kyber.ivm_agg_unregister($1)`, [aggId]);
  });

  test("0ms cold-start under an open write transaction and instant DROP DATABASE without preload", async () => {
    const txConn = new Postgres(db, { max: 1 });
    let releaseTx!: () => void;
    const txReady = new Promise<void>((resolve) => {
      txConn.transaction(async (tx) => {
        await tx.query(`insert into g2_unlogged values (999, 'held-open')`);
        resolve();
        await new Promise<void>((r) => {
          releaseTx = r;
        });
      }).catch(() => {});
    });
    await txReady;

    const t0 = performance.now();
    const live = await sql.watch<{ id: number; msg: string }>(
      `select id, msg from g2_unlogged where id = 1`,
      [],
      { key: (r) => r.id },
    );
    const reader = new Reader(live);
    await reader.next();
    const elapsedMs = performance.now() - t0;
    assert.ok(elapsedMs < 500, `cold-start under open tx took ${elapsedMs.toFixed(1)}ms (expected <500ms)`);
    await live.close();
    releaseTx();
    await txConn.end();

    const dropDbName = "kyber_test_gear2_drop";
    const dropDbUrl = Object.assign(new URL(coreUrl!), { pathname: `/${dropDbName}` }).href;
    await admin.query(`drop database if exists ${dropDbName} with (force)`);
    await admin.query(`create database ${dropDbName} template template0`);
    const dropSql = new Postgres(dropDbUrl, { max: 3 });
    await dropSql.query(`create extension kyber`);
    await dropSql.query(`create table t (id int primary key)`);
    const dropLive = await dropSql.watch<{ id: number }>(`select id from t order by id`, [], { key: (r) => r.id });
    const dropReader = new Reader(dropLive);
    await dropReader.next();

    const dropStart = performance.now();
    await admin.query(`drop database ${dropDbName} with (force)`);
    const dropMs = performance.now() - dropStart;
    assert.ok(dropMs < 2000, `DROP DATABASE took ${dropMs.toFixed(1)}ms`);
    await dropLive.close().catch(() => {});
    await dropSql.end().catch(() => {});
  });

  test("Unified kyber-proxy CoreRingFeed: auto IVM routing, refusals, 50-client dedup, PG wire v3, recycling, SIGKILL isolation", async (t) => {
    if (!fs.existsSync(proxyBin)) {
      t.skip("kyber-proxy binary is not built");
      return;
    }
    proxyPort = Number(new URL(coreUrl!).port) + 100;

    await sql.query(`create table g2_chat (id int primary key, room text not null, body text not null)`);
    await sql.query(`insert into g2_chat values (1, 'general', 'hello'), (2, 'general', 'world')`);

    proxyProc = spawn(proxyBin, [
      "--pg",
      db,
      "--listen",
      `127.0.0.1:${proxyPort}`,
      "--mode",
      "auto",
      "--executors",
      "2",
      "--recycle-after",
      "4",
      "--ivm",
    ], { stdio: ["ignore", "pipe", "pipe"] });
    await waitForProxy(proxyPort);

    const client = await KyberProxyClient.connect("127.0.0.1", proxyPort, { user: "postgres" });
    const stInit = await client.stats();
    assert.equal(stInit.mode, "ring");

    // 1. Verify observer.c refusal parity on Gear 2 too!
    await assert.rejects(client.watch(`select now()`), /clock|now\(\)/i);

    // 2. Verify automatic Z-Set IVM routing for aggregate queries!
    const ivmSub = await client.watch(
      `SELECT region, SUM(amount) FROM g2_sales WHERE active = true GROUP BY region ORDER BY region`,
    );
    await sql.query(`insert into g2_sales values (77, 'us', 500, true)`);
    await client.sync((await coreInfo()).latest_csn);
    const stAfterIvm = await client.stats();
    assert.ok((stAfterIvm.ivm_syncs ?? 0) > 0, `expected automatic ivm_syncs > 0, got ${JSON.stringify(stAfterIvm)}`);
    const usRow = ivmSub.rows.find((r) => r[0] === "us");
    const [usTruth] = await sql.query<{ s: string }>(`select sum(amount)::text as s from g2_sales where active = true and region = 'us'`);
    assert.equal(usRow?.[1], usTruth!.s);
    await ivmSub.close();

    // 3. Binary push + WATCH SQL + 50-client dedup + recycling
    const sub = await client.watch(
      `select id, body from g2_chat where room = $1 order by id`,
      ["general"],
    );
    assert.deepEqual(sub.rows, [["1", "hello"], ["2", "world"]]);

    const sqlSub = await client.watchSql(`WATCH SELECT id, body FROM g2_chat WHERE room = 'general' ORDER BY id`);
    assert.deepEqual(sqlSub.rows, [["1", "hello"], ["2", "world"]]);

    const extraClients: KyberProxyClient[] = [];
    const extraSubs = [];
    let fleetDelivered = 0;
    for (let i = 0; i < 50; i++) {
      const c = await KyberProxyClient.connect("127.0.0.1", proxyPort, { user: "postgres" });
      extraClients.push(c);
      extraSubs.push(
        await c.watch(
          `select id, body from g2_chat where room = $1 order by id`,
          ["general"],
          {
            onDelta() {
              fleetDelivered++;
            },
          },
        ),
      );
    }

    const s0 = await client.stats();
    assert.ok(s0.subscriptions >= 52, `expected >= 52 subs, got ${s0.subscriptions}`);
    assert.ok(s0.queries <= 2, `expected fleet dedup to <= 2 unique PG queries, got ${s0.queries}`);

    for (let i = 3; i <= 14; i++) {
      await sql.query(`insert into g2_chat values ($1, 'general', $2)`, [i, `msg-${i}`]);
      await client.sync((await coreInfo()).latest_csn);
    }
    await sql.query(`update g2_chat set body = 'hello-edited' where id = 1`);
    await sql.query(`delete from g2_chat where id = 2`);
    await client.sync((await coreInfo()).latest_csn);

    assert.equal(sub.rows.length, 13);
    assert.equal(sub.rows[0]![1], "hello-edited");
    assert.ok(fleetDelivered >= 50 * 10, `expected fleet fan-out >= 500, got ${fleetDelivered}`);

    const s1 = await client.stats();
    assert.ok(s1.recycles > 0, `expected executor recycles > 0, got ${s1.recycles}`);

    // 4. PG wire protocol v3 passthrough via psql on the SAME port!
    const psqlPath = coreBin ? path.join(coreBin, "psql") : path.join(stockBin, "psql");
    if (fs.existsSync(psqlPath)) {
      const psqlOut = execFileSync(
        psqlPath,
        [`postgres://postgres@127.0.0.1:${proxyPort}/kyber_test_gear2`, "-tA", "-c", "SELECT count(*) FROM g2_chat"],
        { encoding: "utf8" },
      ).trim();
      assert.equal(psqlOut, "13");

      const watchOut = execFileSync(
        psqlPath,
        [
          `postgres://postgres@127.0.0.1:${proxyPort}/kyber_test_gear2`,
          "-tA",
          "-c",
          "WATCH SELECT id, body FROM g2_chat WHERE id = 1",
        ],
        { encoding: "utf8" },
      ).trim();
      assert.ok(watchOut.includes("1|hello-edited"), `expected psql WATCH row, got: ${watchOut}`);
    }

    for (const s of extraSubs) await s.close();
    for (const c of extraClients) c.close();
    await sub.close();
    await sqlSub.close();
    client.close();

    // 5. SIGKILL crash isolation
    const oltp = new Postgres(db, { max: 1 });
    const [beforePid] = await oltp.query<{ pid: number }>(`select pg_backend_pid() as pid`);
    proxyProc.kill("SIGKILL");
    await new Promise((r) => proxyProc!.once("exit", r));
    proxyProc = null;

    const [afterPid] = await oltp.query<{ pid: number; n: string }>(
      `select pg_backend_pid() as pid, count(*)::text as n from g2_chat`,
    );
    assert.equal(afterPid!.pid, beforePid!.pid, "OLTP Postgres backend was interrupted by kyber-proxy SIGKILL!");
    assert.equal(Number(afterPid!.n), 13);
    await oltp.end();
  });
});

describe("Gear 2 Physical Standby Redo Capture at wal_level=replica", { skip: skipGear2Standby }, () => {
  const workDir = `/tmp/kyber-standby-test-${corePort}`;
  const priDir = path.join(workDir, "primary");
  const stbDir = path.join(workDir, "standby");
  const priPort = corePort;
  const stbPort = corePort + 1;

  function pg(cmd: string, args: string[]) {
    return execFileSync(path.join(coreBin!, cmd), args, { stdio: "pipe", encoding: "utf8" });
  }

  after(() => {
    try { pg("pg_ctl", ["-D", stbDir, "-m", "immediate", "stop"]); } catch {}
    try { pg("pg_ctl", ["-D", priDir, "-m", "immediate", "stop"]); } catch {}
    fs.rmSync(workDir, { recursive: true, force: true });
  });

  test("physical standby captures committed changes in Commit Ring at wal_level=replica with 0 logical slots", async () => {
    fs.rmSync(workDir, { recursive: true, force: true });
    fs.mkdirSync(workDir, { recursive: true });

    pg("initdb", ["-D", priDir, "-U", "postgres", "-A", "trust", "--no-locale", "-E", "UTF8"]);
    fs.appendFileSync(
      path.join(priDir, "postgresql.conf"),
      `\nlisten_addresses = '127.0.0.1'\nport = ${priPort}\nwal_level = replica\nmax_wal_senders = 4\nfsync = off\nunix_socket_directories = '/tmp'\n`,
    );
    fs.appendFileSync(path.join(priDir, "pg_hba.conf"), `\nhost replication postgres 127.0.0.1/32 trust\n`);
    pg("pg_ctl", ["-D", priDir, "-l", path.join(workDir, "primary.log"), "-w", "start"]);

    const pri = new Postgres(`postgres://postgres@127.0.0.1:${priPort}/postgres`, { max: 2 });
    await pri.query(`create extension kyber`);
    await pri.query(`create table st_items (id int primary key, v text)`);
    await pri.query(`insert into st_items values (1, 'init')`);

    pg("pg_basebackup", ["-h", "127.0.0.1", "-p", String(priPort), "-U", "postgres", "-D", stbDir, "-R", "-X", "stream"]);
    fs.appendFileSync(
      path.join(stbDir, "postgresql.conf"),
      `\nport = ${stbPort}\nhot_standby = on\nwal_level = replica\nfsync = off\nunix_socket_directories = '/tmp'\n`,
    );
    pg("pg_ctl", ["-D", stbDir, "-l", path.join(workDir, "standby.log"), "-w", "start"]);

    const stb = new Postgres(`postgres://postgres@127.0.0.1:${stbPort}/postgres`, { max: 2 });
    const [inRec] = await stb.query<{ r: boolean }>(`select pg_is_in_recovery() as r`);
    assert.equal(inRec!.r, true);

    const [wl] = await stb.query<{ wal_level: string }>(`show wal_level`);
    assert.equal(wl!.wal_level, "replica");

    const [slots] = await pri.query<{ n: string }>(`select count(*)::text as n from pg_replication_slots`);
    assert.equal(Number(slots!.n), 0);

    await stb.query(`select kyber.core_enable(true)`);
    await stb.query(`select kyber.watch_exec(9901, 'select id, v from st_items order by id')`);
    const [infoRow] = await stb.query<{ s: string }>(`select kyber.core_info() as s`);
    const pos0 = (JSON.parse(infoRow!.s) as { write_pos: number }).write_pos;
    const [rel] = await stb.query<{ oid: string }>(`select 'st_items'::regclass::oid::text as oid`);

    await pri.query(`insert into st_items values (2, 'from-primary')`);
    await pri.query(`update st_items set v = 'updated-on-primary' where id = 1`);
    await pri.query(`delete from st_items where id = 2`);

    let batches: { next_pos: string; changed_rels: string[] }[] = [];
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      batches = await stb.query(`select next_pos::text, changed_rels::text[] from kyber.ring_poll($1, 0)`, [pos0]);
      const matched = batches.filter((b) => (b.changed_rels ?? []).includes(rel!.oid));
      if (matched.length >= 3) break;
      await sleep(50);
    }

    const matched = batches.filter((b) => (b.changed_rels ?? []).includes(rel!.oid));
    assert.ok(
      matched.length >= 3,
      `expected standby Commit Ring to capture 3 commits on st_items (${rel!.oid}), got ${JSON.stringify(batches)}`,
    );

    await stb.end();
    await pri.end();
  });

  test("kyber-proxy --ivm recovers cleanly from Postgres kill -9 + restart with zero spin-loop and linearizable sync", async (t) => {
    if (!fs.existsSync(proxyBin)) {
      t.skip("kyber-proxy binary is not built");
      return;
    }
    const crashDir = path.join(workDir, "crash-pg");
    const crashPort = corePort + 2;
    const crashProxyPort = corePort + 3;
    const crashUrl = `postgres://postgres@127.0.0.1:${crashPort}/postgres`;
    let crashProxy: ChildProcess | null = null;
    fs.rmSync(crashDir, { recursive: true, force: true });

    try {
      pg("initdb", ["-D", crashDir, "-U", "postgres", "-A", "trust", "--no-locale", "-E", "UTF8"]);
      fs.appendFileSync(
        path.join(crashDir, "postgresql.conf"),
        `\nlisten_addresses = '127.0.0.1'\nport = ${crashPort}\nwal_level = replica\nfsync = off\nunix_socket_directories = '/tmp'\n`,
      );
      pg("pg_ctl", ["-D", crashDir, "-l", path.join(workDir, "crash-pg.log"), "-w", "start"]);

      const db = new Postgres(crashUrl, { max: 2 });
      await db.query("create extension kyber");
      await db.query("create table crash_items (id int primary key, val int not null)");
      await db.query("insert into crash_items values (1, 10)");
      await db.end();

      crashProxy = spawn(
        proxyBin,
        ["--pg", crashUrl, "--listen", `127.0.0.1:${crashProxyPort}`, "--mode", "ring", "--ivm", "--executors", "2"],
        { stdio: ["ignore", "ignore", "pipe"] },
      );
      await waitForProxy(crashProxyPort);

      const client = await KyberProxyClient.connect("127.0.0.1", crashProxyPort, { user: "postgres" });
      const wSub = await client.watch("select id, val from crash_items order by id", []);
      const ivmSub = await client.watch("select sum(val) from crash_items", []);
      assert.deepEqual(wSub.rows, [["1", "10"]]);
      assert.deepEqual(ivmSub.rows, [["10"]]);

      // Advance pre-crash CSN past 20.
      const writer1 = new Postgres(crashUrl, { max: 1 });
      for (let i = 2; i <= 21; i++) {
        await writer1.query("insert into crash_items values ($1, 1)", [i]);
      }
      await writer1.end();
      await client.sync();
      assert.equal(wSub.rows.length, 21);
      assert.equal(ivmSub.rows[0]?.[0], "30");

      // Crash Postgres with SIGKILL and restart on the same port (shared-memory CSN resets to 0).
      const pidFile = fs.readFileSync(path.join(crashDir, "postmaster.pid"), "utf8");
      const postmasterPid = Number(pidFile.split("\n")[0]!.trim());
      process.kill(postmasterPid, "SIGKILL");
      await sleep(500);
      pg("pg_ctl", ["-D", crashDir, "-l", path.join(workDir, "crash-pg.log"), "-w", "start"]);

      // Wait for proxy feed to reconnect and settle, then confirm ZERO spin-loop with zero writes!
      await client.sync();
      await sleep(300);
      const stA = await client.stats();
      await sleep(500);
      const stB = await client.stats();
      assert.equal(
        stB.reruns - stA.reruns,
        0,
        `expected 0 reruns over 500ms with zero writes after PG restart, got +${stB.reruns - stA.reruns}`,
      );

      // Post-restart write must be delivered by client.sync() to BOTH WatchLock and re-registered IVM!
      const ivmBefore = stB.ivm_syncs ?? 0;
      const writer2 = new Postgres(crashUrl, { max: 1 });
      await writer2.query("insert into crash_items values (22, 100)");
      await writer2.end();
      await client.sync();

      assert.equal(wSub.rows.length, 22, "WatchLock query must deliver post-restart insert");
      assert.equal(ivmSub.rows[0]?.[0], "130", "IVM query must deliver post-restart insert");
      const stC = await client.stats();
      assert.ok(
        (stC.ivm_syncs ?? 0) > ivmBefore,
        `expected IVM to re-register after Postgres restart (ivm_syncs ${ivmBefore} -> ${stC.ivm_syncs})`,
      );

      await wSub.close();
      await ivmSub.close();
      client.close();
    } finally {
      if (crashProxy && !crashProxy.killed) {
        crashProxy.kill("SIGTERM");
        await new Promise((r) => crashProxy!.once("exit", r));
      }
      try {
        pg("pg_ctl", ["-D", crashDir, "-m", "immediate", "stop"]);
      } catch {}
    }
  });
});
