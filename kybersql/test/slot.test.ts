// The worker's logical slot on a server with default settings: what it costs, and what ends it.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "../src/index.ts";
import { liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skipped = await liveSkip(url);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const at = (db: string) => Object.assign(new URL(url!), { pathname: `/${db}` }).href;

describe("the worker's slot", { skip: skipped }, () => {
  const admin = new Postgres(url ?? "", { max: 2 });
  const dropDatabase = (name: string) => admin.query(`drop database if exists ${name} with (force)`);
  const fresh = async (name: string): Promise<Postgres> => {
    await dropDatabase(name);
    await admin.query(`create database ${name} template template0`);
    const sql = new Postgres(at(name), { max: 4 });
    await sql.query("create extension kyber");
    return sql;
  };

  after(async () => {
    await admin.end();
  });

  describe("a transaction past logical_decoding_work_mem", () => {
    const name = "kyber_test_streamed";
    let sql: Postgres;
    /** Every stream the worker's slot has started. */
    const streams = async (): Promise<number> => {
      await admin.query("select pg_stat_clear_snapshot()");
      const [row] = (await admin.query<{ n: number }>(`select coalesce(sum(s.stream_txns), 0)::int4 as n from pg_stat_replication_slots s join pg_replication_slots r using (slot_name) where r.database = '${name}'`)) as [{ n: number }];
      return row.n;
    };
    const reruns = async (): Promise<number> => {
      const [row] = (await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }];
      return JSON.parse(row.s).reruns as number;
    };
    /** Runs `then` with a transaction open that wrote the last `rows` rows of the table, and was streamed. */
    const whileStreamed = async (rows: number, then: () => Promise<void>, end: "commit" | "rollback"): Promise<void> => {
      const before = await streams();
      const rolledBack = new Error("rolled back");
      const open = new Postgres(at(name), { max: 1 });
      try {
        await open.transaction(async (tx) => {
          await tx.query(`update t set v = v + 1 where id >= ${5001 - rows}`);
          for (let i = 0; i < 200 && (await streams()) === before; i++) await sleep(50);
          assert.ok((await streams()) > before, "the worker streamed the transaction");
          await then();
          if (end === "rollback") throw rolledBack;
        });
      } catch (e) {
        if (e !== rolledBack) throw e;
      } finally {
        await open.end();
      }
    };

    before(async () => {
      sql = await fresh(name);
      await admin.query(`alter database ${name} set logical_decoding_work_mem = '64kB'`);
      await sql.end();
      sql = new Postgres(at(name), { max: 4 });
      await sql.query("create table t (id int primary key, v int not null)");
      await sql.query("insert into t select g, 0 from generate_series(1, 5000) g");
    });
    after(async () => {
      await sql.end();
      await dropDatabase(name);
    });

    test("reaches a query only when it commits", async () => {
      const live = await sql.watch<{ v: number }>("select v from t where id = 1001", []);
      const reader = new Reader(live);
      await reader.next();
      const before = live.data[0]!.v;
      await whileStreamed(
        4000,
        async () => {
          const ran = await reruns();
          await reader.none(300);
          assert.equal(await reruns(), ran, "no rerun while it is open");
        },
        "commit",
      );
      await live.sync();
      assert.equal(live.data[0]!.v, before + 1);
      await live.close();
    });

    test("that rolls back reaches nothing", async () => {
      const live = await sql.watch<{ v: number }>("select v from t where id = 1002", []);
      const reader = new Reader(live);
      await reader.next();
      const before = live.data[0]!.v;
      await whileStreamed(4000, async () => {}, "rollback");
      const ran = await reruns();
      await sql.query("update t set v = v where id = 5");
      await live.sync();
      await reader.none(200);
      assert.equal(await reruns(), ran, "the rollback reran nothing");
      assert.equal(live.data[0]!.v, before);
      await live.close();
    });

    test("a savepoint of it rolled back, its child too, reaches nothing; one released reaches", async () => {
      const live = await sql.watch<{ v: number }>("select v from t where id = 1004", []);
      const before = live.data[0]!.v;
      const streamedIn = async (body: (tx: { query: (text: string) => PromiseLike<unknown> }) => Promise<void>): Promise<void> => {
        const was = await streams();
        const open = new Postgres(at(name), { max: 1 });
        try {
          await open.transaction(async (tx) => {
            await body(tx);
            for (let i = 0; i < 200 && (await streams()) === was; i++) await sleep(50);
            assert.ok((await streams()) > was, "the worker streamed the transaction");
          });
        } finally {
          await open.end();
        }
      };
      const ran = await reruns();
      await streamedIn(async (tx) => {
        await tx.query("savepoint a");
        await tx.query("update t set v = v + 1 where id >= 1001");
        await tx.query("rollback to a");
        await tx.query("update t set v = v + 1 where id = 1");
      });
      await streamedIn(async (tx) => {
        await tx.query("savepoint a");
        await tx.query("savepoint b");
        await tx.query("update t set v = v + 1 where id >= 1001");
        await tx.query("release b");
        await tx.query("rollback to a");
        await tx.query("update t set v = v + 1 where id = 2");
      });
      await live.sync();
      assert.equal(await reruns(), ran, "what rolled back reran nothing");
      assert.equal(live.data[0]!.v, before);
      await streamedIn(async (tx) => {
        await tx.query("savepoint a");
        await tx.query("update t set v = v + 1 where id >= 1001");
        await tx.query("release a");
      });
      await live.sync();
      assert.equal(live.data[0]!.v, before + 1);
      assert.ok((await reruns()) > ran, "a streamed commit reruns the query, off the delta path");
      await live.close();
    });

    test("reaches a query subscribed while it was open, though its changes were matched before the query existed", async () => {
      let live: Awaited<ReturnType<typeof subscribe>> | undefined;
      const subscribe = () => sql.watch<{ v: number }>("select v from t where id = 1003", []);
      let before = 0;
      await whileStreamed(
        4000,
        async () => {
          live = await subscribe();
          before = live.data[0]!.v;
        },
        "commit",
      );
      await live!.sync();
      assert.equal(live!.data[0]!.v, before + 1);
      await live!.close();
    });
  });

  test("a server that lists no plugin but the defaults: the worker loads its own, for itself", async () => {
    const sql = await fresh("kyber_test_default");
    try {
      const [{ list }] = (await sql.query<{ list: string | null }>("select current_setting('output_plugin_libraries', true) as list")) as [{ list: string | null }];
      assert.ok(list === null || !/kyber/.test(list), `the test needs a default install, but the list is ${list}`);
      // A live query runs in the worker: only for its own decoding contexts does the worker's session list the plugin.
      const live = await sql.watch<{ s: string | null }>("select current_setting('output_plugin_libraries', true) as s", []);
      assert.deepEqual(live.initialData, [{ s: list }]);
      await live.close();
    } finally {
      await sql.end();
      await dropDatabase("kyber_test_default");
    }
  });
});
