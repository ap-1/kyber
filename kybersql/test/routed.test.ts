// A server in front of Postgres that routes live queries itself, to a standby, as a host can: it
// announces kyber.live = routed in each connection's startup reply, and a connection that asks with
// the startup setting kyber.live = on is one to route. A proxy plays that server here, in front of
// the test database: it records the startup settings each connection asked with, and takes
// kyber.live out before it forwards them, as a routing server does.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { after, before, describe, test } from "node:test";
import { promisify } from "node:util";
import postgres from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { liveSkip, proxy } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

describe("a server that routes live queries", { skip }, () => {
  const admin = new Postgres(url!, { max: 1 });
  const table = "routed_todos";
  before(async () => {
    await admin.query(`drop table if exists ${table}`);
    await admin.query(`create table ${table} (id int primary key, title text not null)`);
  });
  after(async () => {
    await admin.query(`drop table if exists ${table}`);
    await admin.end();
  });

  /** A live query through `p`, one write, and `sync()`: the write is in the result. */
  async function watchAndWrite(db: Postgres, id: number): Promise<void> {
    await using live = await db.watch<{ id: number; title: string }>(`select id, title from ${table} where id = $1 order by id`, [id], { key: (r) => r.id });
    assert.deepEqual(live.data, []);
    await db.query(`insert into ${table} values ($1, 'written')`, [id]);
    await live.sync();
    assert.deepEqual(live.data, [{ id, title: "written" }]);
  }

  for (const hint of [true, false]) {
    test(`the first watch takes one flight on one listener with ${hint ? "a route in the URL" : "an announcement on the primary"}`, { timeout: 10_000 }, async () => {
      const p = await proxy(url!, true, true);
      const target = new URL(p.url);
      if (hint) target.searchParams.set("options", "-c kyber.live=routed");
      const sql = postgres(target.href, { ssl: false });
      try {
        if (!hint) await sql`select 1`;
        await using live = await sql`select 42 as n`.watch();
        assert.deepEqual(live.initialData, [{ n: 42 }]);
        assert.deepEqual(p.seen.map((s) => s["kyber.live"]), hint ? ["on"] : [undefined, "on"]);
      } finally {
        await sql.end();
        await p.close();
      }
    });
  }

  test("a script awaiting only its first watch stays alive across the switch to the routed connection", async () => {
    const p = await proxy(url!, true, true);
    try {
      const script = `
        import postgres from "${new URL("../src/index.ts", import.meta.url).href}";
        const sql = postgres(process.env.KYBER_TEST_PG);
        const live = await sql.watch("select 42 as n");
        console.log(live.initialData[0].n);
        await live.close();
        await sql.end();
      `;
      const { stdout } = await promisify(execFile)(process.execPath, ["--input-type=module", "-e", script], { env: { ...process.env, KYBER_TEST_PG: p.url }, timeout: 15_000 });
      assert.equal(stdout.trim(), "42");
    } finally {
      await p.close();
    }
  });

  test("announced, live queries go on connections that carry kyber.live = on, and nothing else does", async () => {
    const p = await proxy(url!, true);
    const db = new Postgres(p.url, { max: 2 });
    try {
      await watchAndWrite(db, 1);
      const marked = p.seen.filter((s) => s["kyber.live"] === "on");
      assert.ok(marked.length >= 1, "a live query's connection carried the marker");
      assert.equal(p.seen[0]?.["kyber.live"], undefined, "the first connection, before any announcement, carried none");
      assert.ok(p.seen.some((s) => s["kyber.live"] === undefined), "the client's own statements went unmarked");
      assert.ok(p.seen.every((s) => s["kyber.live"] === undefined || s["kyber.live"] === "on"));
    } finally {
      await db.end();
      await p.close();
    }
  });

  test("not announced, no connection carries the marker", async () => {
    const p = await proxy(url!, false);
    const db = new Postgres(p.url, { max: 2 });
    try {
      await watchAndWrite(db, 2);
      assert.ok(p.seen.length >= 2);
      assert.deepEqual(p.seen.filter((s) => "kyber.live" in s), []);
    } finally {
      await db.end();
      await p.close();
    }
  });

  test("a watchUrl given wins over the announcement", async () => {
    const p = await proxy(url!, true);
    const db = new Postgres(p.url, { max: 2, watchUrl: p.url });
    try {
      await watchAndWrite(db, 3);
      assert.deepEqual(p.seen.filter((s) => "kyber.live" in s), []);
    } finally {
      await db.end();
      await p.close();
    }
  });
});
