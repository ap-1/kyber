// The oracle for awaitTxId(): writers each own their rows, and after awaiting each of their own commits,
// every live query of theirs must show exactly what they wrote. Under concurrent DDL, queries the worker
// defers to a later batch for their cost, queries put off by their share, two-table transactions,
// rollbacks, asynchronous commits and handles that join a shared query late. In a database of its own,
// so that a build with -DKYBER_FAULTS can plant each weakening of the worker's proof and see the oracle
// catch it. KYBER_ORACLE multiplies the operations.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import postgres, { type LiveQuery } from "../src/index.ts";
import { Postgres, type Transaction } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, randomFrom, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const scale = Math.max(1, Number(process.env.KYBER_ORACLE ?? 1));
const name = "kyber_test_progress";

describe("awaitTxId's oracle", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const restart = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
  };
  before(async () => {
    await restart();
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    const setup = new Postgres(db, { max: 1 });
    try {
      await setup.query("create extension kyber");
    } finally {
      await setup.end();
    }
  });
  after(async () => {
    await restart();
    await dropWithWorker(admin, name);
    await admin.end();
  });

  /**
   * A term that costs a run about 20 ms on the server under test, past the 10 ms that makes a query expensive: the worker
   * defers it behind cheap ones to a later batch, and a low share puts it off. A fixed one costs a slow server many times
   * that, where every restart and every catalog change reruns it for each writer, and the writers' awaits starve.
   */
  let heavy: string | undefined;
  async function calibrate(sql: Postgres): Promise<string> {
    const term = (n: number) => `(select count(*) > -1 from generate_series(1, ${n}) g where md5(g::text) <> '')`;
    let n = 20_000;
    for (let i = 0; i < 4; i++) {
      const took: number[] = [];
      for (let j = 0; j < 3; j++) {
        const started = performance.now();
        await sql.query(`select ${term(n)}`);
        took.push(performance.now() - started);
      }
      const median = took.sort((a, b) => a - b)[1]!;
      n = Math.min(1_000_000, Math.max(2_000, Math.round((n * 20) / median)));
    }
    return term(n);
  }

  type Options = { writers: number; ops: number; seed: number; share?: number; restarts?: boolean; signal: AbortSignal };
  type Outcome = { violations: string[]; awaits: number; proved: number };
  /** The case running now. One whose test timed out still has writers, so the next waits for them to stop before it drops their tables. */
  let running: Promise<unknown> = Promise.resolve();
  function oracle(options: Options): Promise<Outcome> {
    const run = running.then(() => attempt(options));
    running = run.catch(() => {});
    return run;
  }

  /** One run: violations found, each a writer's await that resolved before a live query showed its commit. */
  async function attempt(options: Options): Promise<Outcome> {
    await admin.query(`alter database ${name} set kyber.rerun_max_share = ${options.share ?? 100}`);
    await restart();
    const sql = new Postgres(db, { max: options.writers + 6, connection: { lock_timeout: "5s" } });
    const violations: string[] = [];
    let awaits = 0;
    let fallbacks = 0;
    faults.status = () => void fallbacks++;
    let stop = false;
    // A writer, the DDL or the restarts failing stops the rest, and the case returns only once all of them have:
    // a writer left running would write into the next case's tables.
    const failures: unknown[] = [];
    const fail = (e: unknown) => {
      failures.push(e);
      stop = true;
    };
    options.signal.addEventListener("abort", () => fail(options.signal.reason), { once: true });
    let twoPhase: ReturnType<typeof postgres> | undefined;
    try {
      await sql.query("drop table if exists po_rows, po_side");
      await sql.query("create table po_rows(owner int, k int, v int, primary key (owner, k))");
      await sql.query("create table po_side(owner int primary key, v int)");
      await sql.query(`insert into po_side select g, 0 from generate_series(1, ${options.writers}) g`);
      heavy ??= await calibrate(sql);
      const shared = await sql.watch<{ owner: number; n: number; s: number }>("select owner, count(*)::int as n, coalesce(sum(v), 0)::int as s from po_rows group by owner order by owner");
      // Catalog changes the worker must take in. A dropped column keeps its number, of the 1,600 a table may have, so
      // most rounds set and drop a default, which invalidates the table and spends none.
      const ddl = (async () => {
        for (let round = 0; !stop; round++) {
          if (round % 8 === 0 && round < 8 * 800) {
            await sql.query("alter table po_rows add column spare integer");
            await sql.query("alter table po_rows drop column spare");
          } else {
            await sql.query("alter table po_rows alter column v set default 0");
            await sql.query("alter table po_rows alter column v drop default");
          }
          await sleep(20);
        }
      })().catch(fail);
      // A worker that ends: every client subscribes again to the next, under a new epoch.
      const restarts = (async () => {
        while (options.restarts && !stop) {
          await sleep(700);
          await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
        }
      })().catch(fail);
      const [{ prepared }] = (await sql.query<{ prepared: number }>("select current_setting('max_prepared_transactions')::int as prepared")) as [{ prepared: number }];
      // PREPARE TRANSACTION ends a transaction outside its function, which transaction() refuses: a connection of its own.
      twoPhase = postgres(db, { max: options.writers, onnotice: () => {} });
      const prepare = twoPhase;
      const writer = async (w: number) => {
        const random = randomFrom(options.seed * 1000 + w);
        type Row = { k: number; v: number };
        const model = new Map<number, number>();
        let side = 0;
        const own = await sql.watch<Row>("select k, v from po_rows where owner = $1 order by k", [w]);
        const slow = await sql.watch<Row>(`select k, v from po_rows where owner = $1 and ${heavy} order by k`, [w]);
        const both = await sql.watch<{ rows: number; side: number }>("select (select coalesce(sum(v), 0)::int from po_rows where owner = $1) as rows, (select v from po_side where owner = $1) as side", [w]);
        const mine = await sql.watch<{ owner: number; n: number; s: number }>("select owner, count(*)::int as n, coalesce(sum(v), 0)::int as s from po_rows group by owner order by owner");
        const expected = () => [...model].sort(([a], [b]) => a - b).map(([k, v]) => ({ k, v }));
        const check = async (txid: string, what: string) => {
          const rows = expected();
          const sum = rows.reduce((s, r) => s + r.v, 0);
          const handles: [LiveQuery<any>, (data: any) => boolean, string][] = [
            [own, (d: Row[]) => JSON.stringify(d) === JSON.stringify(rows), "own"],
            [slow, (d: Row[]) => JSON.stringify(d) === JSON.stringify(rows), "deferred"],
            [both, (d: { rows: number; side: number }[]) => d[0]?.rows === sum && d[0]?.side === side, "two tables"],
            [mine, (d: { owner: number; n: number; s: number }[]) => {
              const row = d.find((r) => r.owner === w);
              return rows.length === 0 ? row === undefined : row?.n === rows.length && row?.s === sum;
            }, "shared"],
          ];
          if (random(4) === 0) {
            // A handle that joins the shared query late, then awaits.
            const late = await sql.watch<{ owner: number; n: number; s: number }>("select owner, count(*)::int as n, coalesce(sum(v), 0)::int as s from po_rows group by owner order by owner");
            handles.push([late, handles[3]![1], "late"]);
          }
          for (const [handle, ok, label] of handles) {
            awaits++;
            await handle.awaitTxId(txid, { timeout: 30_000 });
            if (!ok(handle.data)) violations.push(`writer ${w}, ${what} ${txid}: ${label} shows ${JSON.stringify(handle.data)}`);
          }
          if (handles.length > 4) await handles[4]![0].close();
        };
        for (let i = 0; i < options.ops && !stop; i++) {
          const op = random(prepared > 0 ? 7 : 6);
          const async = random(2) === 0;
          const begin = async (tx: Transaction) => {
            if (async) await tx.query("set local synchronous_commit = off");
          };
          if (op === 5) {
            // A rollback: its await rejects, and its write is nowhere.
            let x = "";
            await assert.rejects(sql.transaction(async (tx) => {
              await begin(tx);
              x = (await tx.query<{ x: string }>("insert into po_rows values ($1, -1, -1) returning pg_current_xact_id()::text as x", [w]))[0]!.x;
              throw new Error("undo");
            }), /undo/);
            await assert.rejects(own.awaitTxId(x, { timeout: 30_000 }), /rolled back/);
            continue;
          }
          const k = random(8);
          const v = random(1000);
          if (op === 6) {
            // Two-phase: decoded at COMMIT PREPARED, whose cleanup gives up the transaction's lock last.
            const gid = `po_${options.seed}_${w}_${i}`;
            model.set(k, v);
            const reserved = await prepare.reserve();
            let txid = "";
            try {
              await reserved.unsafe("begin");
              const rows = await reserved<{ x: string }[]>`insert into po_rows values (${w}, ${k}, ${v}) on conflict (owner, k) do update set v = excluded.v returning pg_current_xact_id()::text as x`;
              txid = rows[0]!.x;
              await reserved.unsafe(`prepare transaction '${gid}'`);
            } finally {
              reserved.release();
            }
            await prepare.unsafe(`commit prepared '${gid}'`);
            await check(txid, "op 6 prepared");
            continue;
          }
          const txid = await sql.transaction(async (tx) => {
            await begin(tx);
            if (op === 4) {
              side = v;
              await tx.query("update po_side set v = $2 where owner = $1", [w, v]);
            }
            if (op === 0 || op === 4) {
              model.set(k, v);
              return (await tx.query<{ x: string }>("insert into po_rows values ($1, $2, $3) on conflict (owner, k) do update set v = excluded.v returning pg_current_xact_id()::text as x", [w, k, v]))[0]!.x;
            }
            if (op === 1 && model.size > 0) {
              const key = [...model.keys()][random(model.size)]!;
              model.set(key, v);
              return (await tx.query<{ x: string }>("update po_rows set v = $3 where owner = $1 and k = $2 returning pg_current_xact_id()::text as x", [w, key, v]))[0]!.x;
            }
            if (op === 2 && model.size > 0) {
              const key = [...model.keys()][random(model.size)]!;
              model.delete(key);
              return (await tx.query<{ x: string }>("delete from po_rows where owner = $1 and k = $2 returning pg_current_xact_id()::text as x", [w, key]))[0]!.x;
            }
            // Nothing of its own to change: a commit that reaches none of its queries.
            return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
          });
          await check(txid, `op ${op}${async ? " async" : ""}`);
        }
        await Promise.all([own.close(), slow.close(), both.close(), mine.close()]);
      };
      await Promise.all(Array.from({ length: options.writers }, (_, i) => writer(i + 1).catch(fail)));
      stop = true;
      await ddl;
      await restarts;
      if (failures.length > 0) throw failures[0];
      await shared.close();
      return { violations, awaits, proved: awaits - fallbacks };
    } finally {
      stop = true;
      faults.status = undefined;
      await twoPhase?.end();
      await sql.end();
    }
  }

  test("every writer's await shows its own commit in every live query", { timeout: 600_000 }, async (t) => {
    const { violations, awaits, proved } = await oracle({ writers: 6, ops: 30 * scale, seed: Number(process.env.KYBER_ORACLE_SEED ?? 7), signal: t.signal });
    assert.deepEqual(violations, []);
    assert.ok(proved > 0, `none of ${awaits} awaits was answered by a proof`);
  });

  test("and with the worker restarting under them", { timeout: 600_000 }, async (t) => {
    const { violations } = await oracle({ writers: 4, ops: 20 * scale, seed: 17, restarts: true, signal: t.signal });
    assert.deepEqual(violations, []);
  });

  test("and with queries put off by their share", { timeout: 600_000 }, async (t) => {
    const { violations } = await oracle({ writers: 6, ops: 20 * scale, seed: 11, share: 10, signal: t.signal });
    assert.deepEqual(violations, []);
  });

  // A build with -DKYBER_FAULTS plants each weakening of the proof the oracle must catch.
  for (const [fault, what, share] of [[2, "a proof while a deferred query still owes a run", 100], [3, "a proof that excepts no query put off", 10]] as const) {
    test(`the oracle catches ${what} (KYBER_FAULTS)`, { timeout: 600_000 }, async (t) => {
      const [{ setting }] = (await admin.query<{ setting: string | null }>("select current_setting('kyber.progress_faults', true) as setting")) as [{ setting: string | null }];
      if (setting === null) return t.skip("kyber was built without -DKYBER_FAULTS, which plants the fault this needs");
      await admin.query(`alter database ${name} set kyber.progress_faults = ${fault}`);
      try {
        const { violations, awaits, proved } = await oracle({ writers: 6, ops: 30, seed: 13, share, signal: t.signal });
        assert.ok(violations.length > 0, `the planted fault went unnoticed: ${proved} of ${awaits} awaits were answered by a proof`);
      } finally {
        await admin.query(`alter database ${name} reset kyber.progress_faults`);
      }
    });
  }
});
