// End-to-end verification and randomized oracle for hardened Z-Set IVM (`ivm.c` + `ivm_sql.c`)
// and Postgres-side SQL IVM routing through `kyber-proxy --ivm` (single-table multi-agg,
// COUNT(DISTINCT), MIN/MAX, FILTER, HAVING, ORDER BY, LIMIT/OFFSET, $1 params, RLS/as_role/settings,
// partitioned tables, 2-table INNER JOIN ENR bilinear delta agg & list, and overrun re-hydration).
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { KyberProxyClient } from "../src/proxy.ts";
import { dropWithWorker, liveSkip } from "./helpers.ts";

const coreUrl = process.env.KYBER_CORE_PG;
const skip = !coreUrl ? "KYBER_CORE_PG is not set" : await liveSkip(coreUrl);
const proxyBin =
  process.env.KYBER_PROXY_BIN ??
  path.resolve(import.meta.dirname, "../../proxy/target/release/kyber-proxy");
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once("error", reject);
    s.listen(0, "127.0.0.1", () => {
      const port = (s.address() as net.AddressInfo).port;
      s.close(() => resolve(port));
    });
  });
}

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

describe("hardened Z-Set IVM & Postgres-side SQL IVM (Gear 2)", { skip }, () => {
  const dbName = "kyber_test_ivm_expand";
  const dbUrl = coreUrl ? Object.assign(new URL(coreUrl), { pathname: `/${dbName}` }).href : "";
  const admin = new Postgres(coreUrl!, { max: 1 });
  let ivmSession: Postgres;
  let writer: Postgres;
  let proxy: ChildProcess | null = null;
  let proxyPort = 0;

  before(async () => {
    await dropWithWorker(admin, dbName);
    await admin.query(`create database ${dbName} template template0`);
    ivmSession = new Postgres(dbUrl, { max: 1 });
    writer = new Postgres(dbUrl, { max: 4 });
    await ivmSession.query("create extension kyber");
    await ivmSession.query("select kyber.core_enable(true)");
  });

  after(async () => {
    if (proxy && !proxy.killed) {
      proxy.kill("SIGTERM");
      proxy = null;
    }
    await ivmSession?.end();
    await writer?.end();
    await dropWithWorker(admin, dbName);
    await admin.end();
  });

  test("ivm_agg_register fixes indexed WHERE drop, int8/numeric precision, NULL sum, and >256-byte group keys", async () => {
    await writer.query("create table ivm_idx (id int primary key, amount bigint, grp text)");
    await writer.query("insert into ivm_idx select g, g, repeat('x', 300) || (g % 2) from generate_series(1, 10) g");
    await writer.query("analyze ivm_idx");

    // Indexed WHERE (id = 1) must NOT drop into indexqual and sum all 10 rows (55)!
    const reg1 = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_agg_register(101, 'ivm_idx'::regclass, 'sum', 'amount', null, 'id = 1') as s",
      ))[0]!.s,
    );
    assert.equal(reg1.groups[""], 1, "indexed WHERE id = 1 must sum to 1, not 55");
    await writer.query("update ivm_idx set amount = 42 where id = 1");
    await writer.query("update ivm_idx set amount = 999 where id = 2");
    const sync1 = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(101) as s"))[0]!.s,
    );
    assert.equal(sync1.overrun, false);
    assert.equal(sync1.groups[""], 42);
    await ivmSession.query("select kyber.ivm_agg_unregister(101)");

    // Long >300-byte group keys must NOT truncate and collide
    const reg2 = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_agg_register(102, 'ivm_idx'::regclass, 'sum', 'amount', 'grp', null) as s",
      ))[0]!.s,
    );
    assert.equal(Object.keys(reg2.groups).length, 2, "two 301-byte keys must stay distinct");
    await ivmSession.query("select kyber.ivm_agg_unregister(102)");

    // NULL sum when all rows have NULL value
    await writer.query("create table ivm_nulls (id int primary key, v bigint)");
    await writer.query("insert into ivm_nulls values (1, null)");
    const reg3 = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_agg_register(103, 'ivm_nulls'::regclass, 'sum', 'v', null, null) as s",
      ))[0]!.s,
    );
    assert.equal(reg3.groups[""], null, "SUM of all-NULL rows must be null, not 0");
    await ivmSession.query("select kyber.ivm_agg_unregister(103)");
  });

  test("ivm_sql handles multi-agg, exact bigint/numeric, MIN/MAX extremum delete, COUNT(DISTINCT), FILTER, HAVING, ORDER BY, LIMIT/OFFSET, $1 params, RLS, and partitions", async () => {
    // 1. Exact bigint > 2^53, numeric, MIN/MAX, COUNT(DISTINCT), FILTER, HAVING, ORDER BY, LIMIT/OFFSET, $1
    await writer.query("create table ivm_orders (id int primary key, dept text, yr int, price numeric(12,2), qty bigint, paid bool)");
    await writer.query(
      "insert into ivm_orders values " +
        "(1,'a',2025,10.50,9007199254740993,true)," +
        "(2,'a',2025,20.00,2,false)," +
        "(3,'b',2025,5.00,10,true)," +
        "(4,'b',2026,100.00,1,true)," +
        "(5,'c',2025,1.00,1,true)",
    );

    const q1 =
      "select dept, yr, count(*) as n, count(distinct qty) as dq, " +
      "sum(qty) as sum_q, min(price) as min_p, max(price) as max_p, " +
      "coalesce(sum(price * qty) filter (where paid), 0) as rev " +
      "from ivm_orders where yr >= $1 group by dept, yr having count(*) >= 1 " +
      "order by rev desc, dept asc limit 3 offset 0";
    const r1 = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(201, $1, array['2025']) as s", [q1]))[0]!.s,
    );
    assert.equal(r1.supported, true, JSON.stringify(r1));
    assert.equal(r1.rows[0][4], "9007199254740995", "exact >2^53 bigint sum");

    // Delete the MAX price row and update another row -> stays 100% incremental!
    await writer.query("delete from ivm_orders where id = 2");
    await writer.query("insert into ivm_orders values (6, 'c', 2025, 500.00, 1, true)");
    const s1 = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(201) as s"))[0]!.s,
    );
    assert.equal(s1.overrun, false);
    const gt1 = await writer.query<Record<string, string | null>>(
      "select dept, yr::text, count(*)::text as n, count(distinct qty)::text as dq, " +
        "sum(qty)::text as sum_q, min(price)::text as min_p, max(price)::text as max_p, " +
        "coalesce(sum(price * qty) filter (where paid), 0)::text as rev " +
        "from ivm_orders where yr >= 2025 group by dept, yr having count(*) >= 1 " +
        "order by coalesce(sum(price * qty) filter (where paid), 0) desc, dept asc limit 3 offset 0",
    );
    assert.deepEqual(
      s1.rows,
      gt1.map((r) => [r.dept, r.yr, r.n, r.dq, r.sum_q, r.min_p, r.max_p, r.rev]),
    );
    await ivmSession.query("select kyber.ivm_sql_unregister(201)");

    // 2. RLS + as_role + settings
    await writer.query("create role ivm_exp_rls");
    await writer.query("create table ivm_rls_tbl (id int primary key, tenant_id int not null, amount int not null)");
    await writer.query("grant select on ivm_rls_tbl to ivm_exp_rls");
    await writer.query("alter table ivm_rls_tbl enable row level security");
    await writer.query("create policy p_t on ivm_rls_tbl for select to ivm_exp_rls using (tenant_id = current_setting('app.tenant')::int)");
    await writer.query("insert into ivm_rls_tbl values (1, 1, 100), (2, 2, 999)");

    const r2 = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_sql_register(202, 'select count(*) as c, sum(amount) as s from ivm_rls_tbl', null, array['app.tenant', '1'], 'ivm_exp_rls'::regrole) as s",
      ))[0]!.s,
    );
    assert.equal(r2.supported, true);
    assert.deepEqual(r2.rows, [["1", "100"]]);
    await writer.query("insert into ivm_rls_tbl values (3, 2, 5000), (4, 1, 250)");
    const s2 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(202) as s"))[0]!.s);
    assert.equal(s2.overrun, false);
    assert.deepEqual(s2.rows, [["2", "350"]]);
    await ivmSession.query("select kyber.ivm_sql_unregister(202)");

    // 3. Partitioned table watches all leaf partitions
    await writer.query("create table ivm_part (id int not null, reg text not null, v int not null) partition by list (reg)");
    await writer.query("create table ivm_part_a partition of ivm_part for values in ('a')");
    await writer.query("create table ivm_part_b partition of ivm_part for values in ('b')");
    await writer.query("insert into ivm_part values (1, 'a', 10), (2, 'b', 20)");
    const r3 = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_sql_register(203, 'select reg, sum(v) as tot from ivm_part group by reg order by reg') as s",
      ))[0]!.s,
    );
    assert.equal(r3.supported, true);
    assert.equal(r3.rel_oids.length, 2);
    await writer.query("insert into ivm_part values (3, 'a', 5), (4, 'b', 7)");
    const s3 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(203) as s"))[0]!.s);
    assert.equal(s3.overrun, false);
    assert.deepEqual(s3.rows, [["a", "15"], ["b", "27"]]);
    await ivmSession.query("select kyber.ivm_sql_unregister(203)");

    // 4. Observer refusal parity (clock function throws ERROR)
    await assert.rejects(
      ivmSession.query("select kyber.ivm_sql_register(204, $1)", ["select count(*) from ivm_orders where now() > timestamp '2000-01-01'"]),
      /now\(\)|cannot be made live/i,
    );

    // 5. COUNT(*) FILTER (WHERE ...), fast-default ALTER TABLE ADD COLUMN, canonical numeric/float DISTINCT, RLS barrier ordering, NULL/0::regrole guards
    await writer.query("create table ivm_edge (id int primary key, grp text, val numeric, flt float8, active bool)");
    await writer.query("insert into ivm_edge values (1,'x',1.0,-0.0,true),(2,'x',1.00,0.0,false),(3,'y',2.5,3.5,true)");
    await writer.query("alter table ivm_edge add column bonus int not null default 100");
    const qEdge =
      "select grp, count(*) as all_n, count(*) filter (where active) as act_n, " +
      "count(distinct val) as dv, count(distinct flt) as df, sum(bonus) as sbonus " +
      "from ivm_edge group by grp order by grp";
    const rEdge = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(205, $1) as s", [qEdge]))[0]!.s);
    assert.equal(rEdge.supported, true, JSON.stringify(rEdge));
    assert.deepEqual(rEdge.rows, [
      ["x", "2", "1", "1", "1", "200"],
      ["y", "1", "1", "1", "1", "100"],
    ]);
    await writer.query("update ivm_edge set active = true where id = 2");
    const sEdge = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(205) as s"))[0]!.s);
    assert.equal(sEdge.overrun, false);
    assert.deepEqual(sEdge.rows, [
      ["x", "2", "2", "1", "1", "200"],
      ["y", "1", "1", "1", "1", "100"],
    ]);
    await ivmSession.query("select kyber.ivm_sql_unregister(205)");

    // RLS security-barrier ordering: user WHERE `1 / (amount - 999) = 0` must NOT divide-by-zero on tenant 2's row!
    const rBar = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_sql_register(206, 'select count(*) from ivm_rls_tbl where 1 / (amount - 999) = 0', null, array['app.tenant', '1'], 'ivm_exp_rls'::regrole) as s",
      ))[0]!.s,
    );
    assert.equal(rBar.supported, true);
    assert.deepEqual(rBar.rows, [["2"]]);
    await ivmSession.query("select kyber.ivm_sql_unregister(206)");

    // NULL / invalid regrole guards must error cleanly (never crash!)
    await assert.rejects(ivmSession.query("select kyber.ivm_agg_register(207, 'ivm_edge'::regclass, null)"));
    await assert.rejects(ivmSession.query("select kyber.ivm_sql_register(208, 'select count(*) from ivm_edge', null, null, 0::regrole)"));

    // STABLE SQL function reading another table must be declined by IVM (never silently stale!)
    await writer.query("create table ivm_rates (id int primary key, r int not null)");
    await writer.query("insert into ivm_rates values (1, 10)");
    await writer.query("create function ivm_get_rate(int) returns int language sql stable as 'select r from ivm_rates where id = $1'");
    const rFn = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(209, 'select sum(bonus * ivm_get_rate(1)) from ivm_edge') as s"))[0]!.s,
    );
    assert.equal(rFn.supported, false, "STABLE SQL function reading another table must not be accepted by IVM");
  });

  test("2-table INNER JOIN ENR bilinear delta randomized oracle (100 rounds of cross-table txns, agg + list)", async () => {
    await writer.query("create table j_teams (id int primary key, name text not null, active bool not null) with (autovacuum_enabled = false)");
    await writer.query("create table j_players (id int primary key, team_id int not null, score int not null, tag text) with (autovacuum_enabled = false)");
    await writer.query("create index on j_players (team_id)");
    for (let t = 1; t <= 8; t++) {
      await writer.query("insert into j_teams values ($1, $2, $3)", [t, `team_${t}`, t % 2 === 0]);
    }
    for (let p = 1; p <= 30; p++) {
      await writer.query("insert into j_players values ($1, $2, $3, $4)", [p, (p % 8) + 1, p * 3, `tag_${p % 5}`]);
    }

    const aggSql =
      "select t.name, count(*) as cnt, sum(p.score) as total, min(p.score) as lo, max(p.score) as hi, count(distinct p.tag) as dtags " +
      "from j_players p inner join j_teams t on t.id = p.team_id where t.active " +
      "group by t.name having count(*) >= 1 order by total desc, t.name asc";
    const listSql =
      "select p.id, t.name, p.score, p.tag from j_players p inner join j_teams t on t.id = p.team_id " +
      "where t.active order by p.score desc, p.id asc limit 12";

    const regAgg = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(301, $1) as s", [aggSql]))[0]!.s,
    );
    const regList = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(302, $1) as s", [listSql]))[0]!.s,
    );
    assert.equal(regAgg.supported, true);
    assert.equal(regList.supported, true);
    // Verify initial registration matches fresh SQL immediately (especially MIN/MAX on 2-table JOIN!)
    const initAggGt = await writer.query<Record<string, string | null>>(
      "select t.name, count(*)::text as cnt, sum(p.score)::text as total, min(p.score)::text as lo, max(p.score)::text as hi, count(distinct p.tag)::text as dtags " +
        "from j_players p inner join j_teams t on t.id = p.team_id where t.active " +
        "group by t.name having count(*) >= 1 order by sum(p.score) desc, t.name asc",
    );
    assert.deepEqual(
      regAgg.rows,
      initAggGt.map((r) => [r.name, r.cnt, r.total, r.lo, r.hi, r.dtags]),
      "initial 2-table JOIN registration must match fresh SQL including MIN/MAX",
    );

    // Deterministic LCG PRNG for reproducible fuzzing
    let seed = 0x5eed1234;
    const rand = (n: number) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return seed % n;
    };

    let nextPlayerId = 100;
    let nextTeamId = 20;

    for (let round = 0; round < 100; round++) {
      const ops = 1 + rand(5);
      await writer.transaction(async (tx) => {
        for (let k = 0; k < ops; k++) {
          const kind = rand(8);
          if (kind === 0) {
            // Insert player
            await tx.query("insert into j_players values ($1, $2, $3, $4)", [
              nextPlayerId++,
              1 + rand(nextTeamId - 1),
              rand(500),
              rand(6) === 0 ? null : `tag_${rand(7)}`,
            ]);
          } else if (kind === 1) {
            // Update player score & move across teams
            await tx.query("update j_players set score = $1, team_id = $2, tag = $3 where id = (select id from j_players order by id offset $4 limit 1)", [
              rand(500),
              1 + rand(Math.min(nextTeamId - 1, 12)),
              rand(5) === 0 ? null : `tag_${rand(7)}`,
              rand(20),
            ]);
          } else if (kind === 2) {
            // Delete player
            await tx.query("delete from j_players where id = (select id from j_players order by id offset $1 limit 1)", [rand(25)]);
          } else if (kind === 3) {
            // Toggle team active + rename
            const tid = 1 + rand(Math.min(nextTeamId - 1, 12));
            await tx.query("update j_teams set active = not active, name = $2 where id = $1", [tid, `team_${tid}_r${round}`]);
          } else if (kind === 4) {
            // Insert new team + players in same txn (hits -(dA JOIN dB) cross term!)
            const tid = nextTeamId++;
            await tx.query("insert into j_teams values ($1, $2, $3)", [tid, `team_${tid}`, rand(2) === 0]);
            await tx.query("insert into j_players values ($1, $2, $3, $4)", [nextPlayerId++, tid, rand(500), `tag_${rand(4)}`]);
          } else if (kind === 5) {
            // Update BOTH team AND its players in same txn (hits -(dA JOIN dB) on old & new!)
            const tid = 1 + rand(8);
            await tx.query("update j_teams set name = $2, active = true where id = $1", [tid, `both_${tid}_${round}`]);
            await tx.query("update j_players set score = score + 17 where team_id = $1", [tid]);
          } else if (kind === 6) {
            // Delete a team (and optionally leave orphan players)
            const tid = 9 + rand(Math.max(1, nextTeamId - 9));
            await tx.query("delete from j_teams where id = $1", [tid]);
          } else {
            // Multi-row score bump
            await tx.query("update j_players set score = score + 1 where id % 4 = $1", [rand(4)]);
          }
        }
      });

      const sAgg = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(301) as s"))[0]!.s);
      const sList = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(302) as s"))[0]!.s);
      assert.equal(sAgg.overrun, false, `round ${round} agg overrun`);
      assert.equal(sList.overrun, false, `round ${round} list overrun`);

      const gtAgg = await writer.query<Record<string, string | null>>(
        "select t.name, count(*)::text as cnt, sum(p.score)::text as total, min(p.score)::text as lo, max(p.score)::text as hi, count(distinct p.tag)::text as dtags " +
          "from j_players p inner join j_teams t on t.id = p.team_id where t.active " +
          "group by t.name having count(*) >= 1 order by sum(p.score) desc, t.name asc",
      );
      const gtList = await writer.query<Record<string, string | null>>(
        "select p.id::text as id, t.name, p.score::text as score, p.tag " +
          "from j_players p inner join j_teams t on t.id = p.team_id where t.active " +
          "order by p.score desc, p.id asc limit 12",
      );

      assert.deepEqual(
        sAgg.rows,
        gtAgg.map((r) => [r.name, r.cnt, r.total, r.lo, r.hi, r.dtags]),
        `round ${round} agg mismatch`,
      );
      assert.deepEqual(
        sList.rows,
        gtList.map((r) => [r.id, r.name, r.score, r.tag]),
        `round ${round} list mismatch`,
      );
    }

    await ivmSession.query("select kyber.ivm_sql_unregister(301)");
    await ivmSession.query("select kyber.ivm_sql_unregister(302)");
  });

  test("kyber-proxy --ivm routes parameterized aggs & 2-table joins via ivm_sql and re-hydrates on TRUNCATE overrun", async (t) => {
    if (!fs.existsSync(proxyBin)) {
      t.skip("kyber-proxy binary is not built");
      return;
    }
    proxyPort = await freePort();
    proxy = spawn(
      proxyBin,
      [
        "--pg",
        dbUrl,
        "--listen",
        `127.0.0.1:${proxyPort}`,
        "--mode",
        "ring",
        "--ivm",
        "--executors",
        "2",
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    await waitForProxy(proxyPort);

    await writer.query("create table px_teams (id int primary key, name text not null)");
    await writer.query("create table px_scores (id int primary key, team_id int not null, pts int not null)");
    await writer.query("create index on px_scores (team_id)");
    await writer.query("insert into px_teams values (1, 'red'), (2, 'blue')");
    await writer.query("insert into px_scores values (1, 1, 10), (2, 1, 20), (3, 2, 5)");

    const client = await KyberProxyClient.connect("127.0.0.1", proxyPort, { user: "postgres" });
    try {
      const sub = await client.watch(
        "select t.name, count(*) as n, sum(s.pts) as total from px_scores s join px_teams t on t.id = s.team_id where s.pts >= $1 group by t.name order by total desc, t.name asc",
        ["5"],
      );
      assert.deepEqual(sub.rows, [["red", "2", "30"], ["blue", "1", "5"]]);
      const st0 = await client.stats();

      // Update BOTH tables -> must sync via IVM (every rerun is an IVM sync, 0 watch_exec fallbacks!)
      await writer.transaction(async (tx) => {
        await tx.query("update px_teams set name = 'crimson' where id = 1");
        await tx.query("insert into px_scores values (4, 2, 50)");
      });
      await client.sync();
      const st1 = await client.stats();
      const ivm1 = (st1.ivm_syncs ?? 0) - (st0.ivm_syncs ?? 0);
      assert.ok(ivm1 > 0, `expected ivm_syncs to increment: ${JSON.stringify({ st0, st1 })}`);
      assert.equal(st1.reruns - st0.reruns, ivm1, `2-table join agg should not fall back to watch_exec: ${JSON.stringify({ st0, st1 })}`);
      assert.deepEqual(sub.rows, [["blue", "2", "55"], ["crimson", "2", "30"]]);

      // TRUNCATE triggers overrun -> proxy MUST re-hydrate ONCE in IVM and stay ON IVM for subsequent writes!
      await writer.query("truncate px_scores");
      await client.sync();
      assert.deepEqual(sub.rows, []);
      const st2 = await client.stats();
      const ivm2 = (st2.ivm_syncs ?? 0) - (st1.ivm_syncs ?? 0);
      assert.ok(ivm2 > 0, `overrun should re-hydrate via IVM: ${JSON.stringify({ st1, st2 })}`);
      assert.equal(st2.reruns - st1.reruns, ivm2, `overrun should not demote to watch_exec: ${JSON.stringify({ st1, st2 })}`);

      await writer.query("insert into px_scores values (10, 2, 77)");
      await client.sync();
      const st3 = await client.stats();
      const ivm3 = (st3.ivm_syncs ?? 0) - (st2.ivm_syncs ?? 0);
      assert.ok(ivm3 > 0, `view must stay on IVM after re-hydration: ${JSON.stringify({ st2, st3 })}`);
      assert.equal(st3.reruns - st2.reruns, ivm3, "post-overrun write must still use IVM");
      assert.deepEqual(sub.rows, [["blue", "1", "77"]]);
      sub.close();
    } finally {
      client.close();
    }
  });

  test("audit regressions: JOIN MIN/MAX register, ivm.c NaN/TOAST/>2MB/TRUNCATE/NULL-group, float cancel/overflow, GROUP BY rep, rolled-back savepoint", async () => {
    // 1. CRITICAL-3: 2-table INNER JOIN with MIN/MAX returns exact values immediately on register and across no-op syncs
    await writer.query("create table jmm_a (id int primary key, grp text, v int)");
    await writer.query("create table jmm_b (id int primary key, grp text, w int)");
    await writer.query("insert into jmm_a values (1, 'g1', 10), (2, 'g1', 30)");
    await writer.query("insert into jmm_b values (1, 'g1', 5), (2, 'g1', 9)");
    const regJmm = JSON.parse(
      (await ivmSession.query<{ s: string }>(
        "select kyber.ivm_sql_register(401, 'select a.grp, min(a.v), max(b.w) from jmm_a a join jmm_b b on a.grp = b.grp group by a.grp order by a.grp') as s",
      ))[0]!.s,
    );
    assert.equal(regJmm.supported, true);
    assert.deepEqual(regJmm.rows, [["g1", "10", "9"]]);
    const syncJmm = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(401) as s"))[0]!.s);
    assert.equal(syncJmm.overrun, false);
    assert.deepEqual(syncJmm.rows, [["g1", "10", "9"]]);
    await ivmSession.query("select kyber.ivm_sql_unregister(401)");

    // 2. HIGH-6 & HIGH-9: ivm.c deleting NaN/Inf (float8 + numeric) and TRUNCATE set overrun=true and poison view
    await writer.query("create table ivm_nan_f (id int primary key, grp text, v float8)");
    await writer.query("insert into ivm_nan_f values (1, 'a', 10), (2, 'a', 'NaN'), (3, 'only', 'NaN')");
    await ivmSession.query("select kyber.ivm_agg_register(402, 'ivm_nan_f'::regclass, 'sum', 'v', 'grp', null)");
    await writer.query("delete from ivm_nan_f where id in (2, 3)");
    const nanF1 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(402) as s"))[0]!.s);
    assert.equal(nanF1.overrun, true, "deleting float8 NaN must trigger overrun");
    const nanF2 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(402) as s"))[0]!.s);
    assert.equal(nanF2.overrun, true, "poisoned ivm_agg view must keep returning overrun=true");
    await ivmSession.query("select kyber.ivm_agg_unregister(402)");

    await writer.query("create table ivm_nan_n (id int primary key, grp text, v numeric)");
    await writer.query("insert into ivm_nan_n values (1, 'a', 10.5), (2, 'a', 'NaN')");
    await ivmSession.query("select kyber.ivm_agg_register(403, 'ivm_nan_n'::regclass, 'sum', 'v', 'grp', null)");
    await writer.query("delete from ivm_nan_n where id = 2");
    const nanN = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(403) as s"))[0]!.s);
    assert.equal(nanN.overrun, true, "deleting numeric NaN must trigger overrun");
    await ivmSession.query("select kyber.ivm_agg_unregister(403)");

    await writer.query("create table ivm_trunc (id int primary key, v int)");
    await writer.query("insert into ivm_trunc values (1, 100)");
    await ivmSession.query("select kyber.ivm_agg_register(404, 'ivm_trunc'::regclass, 'sum', 'v', null, null)");
    await writer.query("truncate ivm_trunc");
    await writer.query("insert into ivm_trunc values (2, 7)");
    const tr1 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(404) as s"))[0]!.s);
    const tr2 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(404) as s"))[0]!.s);
    assert.equal(tr1.overrun, true);
    assert.equal(tr2.overrun, true, "2nd sync after TRUNCATE must stay overrun=true");
    await ivmSession.query("select kyber.ivm_agg_unregister(404)");

    // 3. HIGH-7: ivm.c TOAST + VACUUM between DELETE and ivm_agg_sync() returns overrun=true cleanly without error or stale state
    await writer.query("create table ivm_toast (id int primary key, grp text, v int, big text)");
    await writer.query("alter table ivm_toast alter column big set storage external");
    await writer.query("insert into ivm_toast values (1, 'g1', 100, repeat('a', 12000)), (2, 'g2', 200, repeat('b', 12000))");
    await ivmSession.query("select kyber.ivm_agg_register(405, 'ivm_toast'::regclass, 'sum', 'v', 'grp', 'length(big) > 10')");
    await writer.query("delete from ivm_toast where id = 1");
    await writer.query("vacuum ivm_toast");
    const toast1 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(405) as s"))[0]!.s);
    const toast2 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(405) as s"))[0]!.s);
    assert.equal(toast1.overrun, true, "TOAST + VACUUM must overrun cleanly without crashing");
    assert.equal(toast2.overrun, true, "2nd sync after TOAST + VACUUM must stay overrun=true");
    await ivmSession.query("select kyber.ivm_agg_unregister(405)");

    // 4. HIGH-8: ivm.c >2 MB burst (~3 MB across 60 commits) must NOT truncate
    await writer.query("create table ivm_bigburst (id int primary key, v int, pad text)");
    await writer.query("insert into ivm_bigburst values (0, 1, repeat('p', 400))");
    await ivmSession.query("select kyber.ivm_agg_register(406, 'ivm_bigburst'::regclass, 'sum', 'v', null, null)");
    for (let b = 0; b < 60; b++) {
      await writer.query(
        "insert into ivm_bigburst select $1 + g, 1, repeat('x', 400) from generate_series(1, 100) g",
        [b * 100],
      );
    }
    const burst = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(406) as s"))[0]!.s);
    assert.equal(burst.overrun, false, "3 MB ring burst must drain incrementally without truncation");
    assert.equal(burst.groups[""], 6001);
    await ivmSession.query("select kyber.ivm_agg_unregister(406)");

    // 5. HIGH-10 & HIGH-11: float8 catastrophic cancellation on DELETE + float4/float8 overflow 22003
    await writer.query("create table ivm_fcancel (id int primary key, v float8)");
    await writer.query("insert into ivm_fcancel values (1, 1e16), (2, 1.0)");
    await ivmSession.query("select kyber.ivm_agg_register(407, 'ivm_fcancel'::regclass, 'sum', 'v', null, null)");
    await ivmSession.query("select kyber.ivm_sql_register(408, 'select sum(v), avg(v) from ivm_fcancel')");
    await writer.query("delete from ivm_fcancel where id = 1");
    const fcAgg = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_agg_sync(407) as s"))[0]!.s);
    const fcSql = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(408) as s"))[0]!.s);
    assert.equal(fcAgg.overrun, true, "ivm.c float8 delete must overrun to avoid cancellation drift");
    assert.equal(fcSql.overrun, true, "ivm_sql.c float8 delete must overrun to avoid cancellation drift");
    const fcRe = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(408, 'select sum(v), avg(v) from ivm_fcancel') as s"))[0]!.s,
    );
    assert.deepEqual(fcRe.rows, [["1", "1"]]);
    await ivmSession.query("select kyber.ivm_agg_unregister(407)");
    await ivmSession.query("select kyber.ivm_sql_unregister(408)");

    await writer.query("create table ivm_f4_ovf (id int primary key, v float4)");
    await writer.query("insert into ivm_f4_ovf values (1, 3e38::float4), (2, 3e38::float4), (3, -3e38::float4)");
    await assert.rejects(
      ivmSession.query("select kyber.ivm_sql_register(409, 'select sum(v) from ivm_f4_ovf')"),
      /overflow|out of range/i,
      "SUM(float4) overflow must raise 22003 matching Postgres",
    );
    await writer.query("create table ivm_f8_ovf (id int primary key, v float8)");
    await writer.query("insert into ivm_f8_ovf values (1, 1e308::float8), (2, 1e308::float8)");
    await assert.rejects(
      ivmSession.query("select kyber.ivm_sql_register(410, 'select sum(v) from ivm_f8_ovf')"),
      /overflow|out of range/i,
      "SUM(float8) overflow must raise 22003 matching Postgres",
    );

    // 6. MEDIUM-12: ivm.c GROUP BY numeric/float normalization and NULL vs literal '\x01NULL'
    await writer.query("create table ivm_grp_norm (id int primary key, gn numeric, gf float8, gt text, v int)");
    await writer.query("insert into ivm_grp_norm values (1, 1.0, '-0.0'::float8, null, 10), (2, 1.00, '0.0'::float8, E'\\x01NULL', 20)");
    const gnReg = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_agg_register(411, 'ivm_grp_norm'::regclass, 'sum', 'v', 'gn', null) as s"))[0]!.s,
    );
    assert.deepEqual(gnReg.groups, { "1": 30 }, "numeric 1.0 and 1.00 must merge into one group");
    const gfReg = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_agg_register(412, 'ivm_grp_norm'::regclass, 'sum', 'v', 'gf', null) as s"))[0]!.s,
    );
    assert.deepEqual(gfReg.groups, { "0": 30 }, "float8 -0.0 and 0.0 must merge into one group");
    const gtReg = JSON.parse(
      (await ivmSession.query<{ s: string }>("select kyber.ivm_agg_register(413, 'ivm_grp_norm'::regclass, 'sum', 'v', 'gt', null) as s"))[0]!.s,
    );
    assert.equal(gtReg.null_group, 10, "SQL NULL must be tracked in null_group");
    assert.deepEqual(gtReg.groups, { "\u0001NULL": 20 }, "literal \\x01NULL must stay separate from SQL NULL");
    await ivmSession.query("select kyber.ivm_agg_unregister(411)");
    await ivmSession.query("select kyber.ivm_agg_unregister(412)");
    await ivmSession.query("select kyber.ivm_agg_unregister(413)");

    // 7. MEDIUM-13: ivm_sql.c GROUP BY representative retention on numeric scale and float8 -0.0
    await writer.query("create table ivm_rep (id int primary key, gn numeric, gf float8, v int)");
    await writer.query("insert into ivm_rep values (1, 1.00, '-0.0'::float8, 10), (2, 1.0, '0.0'::float8, 20)");
    await ivmSession.query("select kyber.ivm_sql_register(414, 'select gn, sum(v) from ivm_rep group by gn order by gn')");
    await ivmSession.query("select kyber.ivm_sql_register(415, 'select gf, sum(v) from ivm_rep group by gf order by gf')");
    await writer.query("delete from ivm_rep where id = 1");
    const repN = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(414) as s"))[0]!.s);
    const repF = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(415) as s"))[0]!.s);
    assert.equal(repN.overrun, true, "deleting 1.00 from mixed 1.00/1.0 group must overrun");
    assert.equal(repF.overrun, true, "deleting -0.0 from mixed -0.0/0.0 group must overrun");
    const repN2 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(414, 'select gn, sum(v) from ivm_rep group by gn order by gn') as s"))[0]!.s);
    const repF2 = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_register(415, 'select gf, sum(v) from ivm_rep group by gf order by gf') as s"))[0]!.s);
    assert.deepEqual(repN2.rows, [["1.0", "20"]]);
    assert.deepEqual(repF2.rows, [["0", "20"]]);
    await ivmSession.query("select kyber.ivm_sql_unregister(414)");
    await ivmSession.query("select kyber.ivm_sql_unregister(415)");

    // 8. LOW-17: rolled-back SAVEPOINT with DDL or >1 MB bulk writes must NOT trigger overrun when parent commits
    await writer.query("create table ivm_sp (id int primary key, v int, pad text)");
    await writer.query("insert into ivm_sp values (1, 10, 'a')");
    await ivmSession.query("select kyber.ivm_sql_register(416, 'select sum(v) from ivm_sp')");
    await writer.transaction(async (tx) => {
      await tx.query("insert into ivm_sp values (2, 5, 'b')");
      await tx.query("savepoint sp_big");
      await tx.query("create temp table sp_tmp (x int)");
      await tx.query("insert into ivm_sp select 100 + g, 1, repeat('z', 2000) from generate_series(1, 700) g");
      await tx.query("rollback to savepoint sp_big");
      await tx.query("release savepoint sp_big");
    });
    const spSync = JSON.parse((await ivmSession.query<{ s: string }>("select kyber.ivm_sql_sync(416) as s"))[0]!.s);
    assert.equal(spSync.overrun, false, "aborted savepoint DDL/overflow must not leak into parent commit");
    assert.deepEqual(spSync.rows, [["15"]]);
    await ivmSession.query("select kyber.ivm_sql_unregister(416)");
  });
});
