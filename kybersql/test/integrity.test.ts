// The change stream, checked: a body a client misses or sees twice, or edits that
// rebuild another result than the worker's, are caught by the delivery numbers and the digest, and
// the subscription is made again. Faults are injected in the driver (`faults` in src/live.ts).
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import { Digest, rowHash } from "../src/digest.ts";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { later, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const hex = (h: [number, number]) => h[0].toString(16).padStart(8, "0") + h[1].toString(16).padStart(8, "0");

test("a row's hash is FNV-1a 64 over its values, each with its length in front, NULL its own marker", () => {
  // Pinned against an independent computation in BigInt, and against the worker's C below.
  assert.equal(hex(rowHash([])), "cbf29ce484222325");
  assert.equal(hex(rowHash(["1", "x"])), "57af0ca22f2c9cc2");
  assert.equal(hex(rowHash([null])), "994f76653e2a3951");
  assert.equal(hex(rowHash(["", null, "café", "日本"])), "0d31612a100deb2c");
  // A NULL and an empty string differ, and so do values that split one text differently.
  assert.notEqual(hex(rowHash([null])), hex(rowHash([""])));
  assert.notEqual(hex(rowHash(["ab", "c"])), hex(rowHash(["a", "bc"])));
});

test("a row's hash is the same as FNV-1a 64 computed in BigInt, on random rows", () => {
  const encoder = new TextEncoder();
  const fnv = (row: readonly (string | null)[]) => {
    let h = 0xcbf29ce484222325n;
    const take = (b: number) => (h = ((h ^ BigInt(b)) * 0x100000001b3n) & 0xffffffffffffffffn);
    for (const v of row) {
      const bytes = v === null ? undefined : encoder.encode(v);
      const n = bytes ? bytes.length : 0xffffffff;
      for (let i = 0; i < 4; i++) take((n >>> (8 * i)) & 0xff);
      for (const b of bytes ?? []) take(b);
    }
    return h.toString(16).padStart(16, "0");
  };
  // Code units from every range the encoding treats apart: ASCII, two and three UTF-8 bytes, surrogates paired and lone.
  const units = [0, 0x41, 0x7f, 0x80, 0xe9, 0x7ff, 0x800, 0x65e5, 0xd83c, 0xdf89, 0xd800, 0xdfff, 0xfffd, 0xffff];
  let seed = 1;
  const random = (n: number) => ((seed = (seed * 48271) % 0x7fffffff) % n);
  const value = () => {
    const kind = random(10);
    if (kind === 0) return null;
    // Lengths past 255 and 65,535 put bytes in the length's second and third.
    const length = kind === 1 && random(40) === 0 ? 65_536 + random(1000) : kind === 1 ? 256 + random(500) : random(40);
    let s = "";
    for (let i = 0; i < length; i++) s += String.fromCharCode(random(4) ? 0x20 + random(0x5f) : units[random(units.length)]!);
    return s;
  };
  for (let r = 0; r < 2000; r++) {
    const row = Array.from({ length: random(6) }, value);
    assert.equal(hex(rowHash(row)), fnv(row), JSON.stringify(row).slice(0, 200));
  }
});

describe("the change stream", { skip }, () => {
  const sql = new Postgres(url!, { max: 4 });
  before(async () => {
    await sql.query("drop table if exists integ_rows, integ_hash");
    await sql.query("create table integ_rows (id int primary key, owner int not null, title text not null)");
    await sql.query("create index on integ_rows (owner)");
    await sql.query("create table integ_hash (k int primary key, a text, b text)");
    await sql.query(`insert into integ_hash values (1, '1', 'x'), (2, null, null), (3, '', 'café 日本')`);
  });
  afterEach(() => {
    faults.body = undefined;
  });
  after(async () => {
    faults.body = undefined;
    await sql.query("drop table if exists integ_rows, integ_hash");
    await sql.end();
  });

  test("the worker's digest is the client's, byte for byte", async () => {
    const channel = String(1_000_000 + Math.floor(Math.random() * 1_000_000));
    const [{ id, epoch }] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, 'select a, b from integ_hash order by k')", [channel])) as [{ id: string; epoch: string }];
    try {
      let body: { rows?: (string | null)[][]; digest?: string; n?: number } | undefined;
      for (let i = 0; i < 50 && !body; i++) {
        const rows = await sql.query<{ sub: string; body: string }>("select sub::text, body from kyber.next($1, 0, 200, $2)", [channel, epoch]);
        const mine = rows.find((r) => r.sub === id);
        if (mine) body = JSON.parse(mine.body);
      }
      assert.ok(body, "the first result arrived");
      assert.deepEqual(body.rows, [["1", "x"], [null, null], ["", "café 日本"]]);
      assert.equal(body.n, 1);
      assert.equal(body.digest, Digest.of(body.rows!).of(body.rows!));
      assert.equal(body.digest, "3:fa9f710bcc1f8f88:57af0ca22f2c9cc2:21c567221f909b77");
    } finally {
      await sql.query("select kyber.unsubscribe($1)", [id]);
    }
  });

  test("the worker's edits match rows by content, a repeated row by its occurrence, each index as the edits before it left the list", async () => {
    await sql.query("drop table if exists integ_dup");
    // No key, so no change says which row it was and the statement stays off the delta path: each commit runs it, and the edits are the worker's diff of two results.
    await sql.query("create table integ_dup (id int not null, pos int not null, v text not null)");
    await sql.query("insert into integ_dup values (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'a'), (4, 4, 'c'), (5, 5, 'e')");
    const channel = String(1_000_000 + Math.floor(Math.random() * 1_000_000));
    const [{ id, epoch }] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, 'select v from integ_dup order by pos, id')", [channel])) as [{ id: string; epoch: string }];
    let after = "0";
    const next = async () => {
      for (let i = 0; i < 50; i++) {
        const rows = await sql.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 200, $3)", [channel, after, epoch]);
        const mine = rows.find((r) => r.sub === id);
        if (rows.length) after = rows.at(-1)!.seq;
        if (mine) return JSON.parse(mine.body) as { rows?: string[][]; edits?: unknown[]; digest?: string };
      }
      throw new Error("no body arrived");
    };
    try {
      const first = await next();
      assert.deepEqual(first.rows, [["a"], ["b"], ["a"], ["c"], ["e"]]);
      // a b a c e -> c a a d b: e removed, c moved to the front, the second a moved up to the first, d added.
      await sql.transaction(async (tx) => {
        await tx.query("delete from integ_dup where id = 5");
        await tx.query("update integ_dup set pos = 0 where id = 4");
        await tx.query("update integ_dup set pos = 10 where id = 2");
        await tx.query("insert into integ_dup values (6, 5, 'd')");
      });
      const second = await next();
      assert.deepEqual(second.edits, [["r", 4], ["m", 3, 0], ["m", 3, 2], ["a", 3, ["d"]]]);
      const rows = [["c"], ["a"], ["a"], ["d"], ["b"]];
      assert.equal(second.digest, Digest.of(rows).of(rows));
    } finally {
      await sql.query("select kyber.unsubscribe($1)", [id]);
      await sql.query("drop table if exists integ_dup");
    }
  });

  /** A live list of one owner's rows, its handle and a reader of its batches. */
  const watch = async (owner: number) => {
    const live = await sql.watch<{ id: number; title: string }>("select id, title from integ_rows where owner = $1 order by id", [owner], { key: (r) => r.id });
    const reader = new Reader(live);
    await reader.next();
    return { live, reader };
  };
  const fresh = (owner: number) => sql.query<{ id: number; title: string }>("select id, title from integ_rows where owner = $1 order by id", [owner]);

  /** The subscription id of the bodies `fault` acts on: the first that arrives after it is set. */
  const once = (fault: (body: Record<string, unknown>) => Record<string, unknown> | null) => {
    let done = false;
    faults.body = (_, body) => {
      if (done || !Array.isArray(body.edits) || (body.edits as unknown[]).length === 0) return body;
      done = true;
      return fault(body);
    };
  };

  test("a lost delivery is caught by the next one's number, and the result is made again", async () => {
    const { live, reader } = await watch(1);
    once(() => null);
    await sql.query("insert into integ_rows values (1, 1, 'lost')");
    // The second write waits until the worker has run the query for the first: written while it
    // ran, both would be one body, and the lost body would leave no gap to find.
    await live.sync();
    await sql.query("insert into integ_rows values (2, 1, 'after')");
    await live.sync();
    const batches = reader.drain();
    assert.equal(live.repairCount, 1);
    assert.ok(batches.at(-1)!.resynced, "the batch after the repair is marked resynced");
    assert.deepEqual(
      batches.flatMap((b) => b.events.map((e) => [e.kind, (e as { row: { id: number } }).row.id])),
      [["added", 1], ["added", 2]],
    );
    assert.deepEqual(live.data, await fresh(1));
    await live.close();
  });

  test("a delivery seen twice is caught by its number", async () => {
    const { live, reader } = await watch(2);
    once((body) => ({ ...body, n: (body.n as number) - 1 }));
    await sql.query("insert into integ_rows values (10, 2, 'twice')");
    await live.sync();
    assert.equal(live.repairCount, 1);
    assert.deepEqual(live.data, await fresh(2));
    assert.ok(reader.drain().at(-1)!.resynced);
    await live.close();
  });

  test("an edit that rebuilds another row is caught by the digest, and the handlers turn the old result into the right one", async () => {
    const { live } = await watch(3);
    const seen: string[] = [];
    // Rebuilt rows the handlers saw since the handle was made: the corrupted row never shows. A subscription of its own, so that the fault reaches one of the two.
    const tracker = await sql.watch<{ id: number; title: string }>("select id, title from integ_rows where owner = $1 order by id", [3], {
      share: false,
      key: (r) => r.id,
      onAdded: (e) => seen.push(`added ${e.row.title}`),
      onChanged: (e) => seen.push(`changed ${e.row.title}`),
      onRemoved: (e) => seen.push(`removed ${e.row.title}`),
    });
    once((body) => ({ ...body, edits: (body.edits as [string, number, (string | null)[]][]).map((e) => (e[0] === "a" ? [e[0], e[1], [e[2]![0], "corrupted"]] : e)) }));
    await sql.query("insert into integ_rows values (20, 3, 'right')");
    await live.sync();
    await tracker.sync();
    assert.equal(live.repairCount + tracker.repairCount, 1);
    assert.deepEqual(live.data, [{ id: 20, title: "right" }]);
    assert.deepEqual(tracker.data, [{ id: 20, title: "right" }]);
    assert.deepEqual(seen, ["added right"]);
    await live.close();
    await tracker.close();
  });

  test("an edit at the wrong position is caught by the first and last rows", async () => {
    await sql.query("insert into integ_rows values (30, 4, 'a'), (31, 4, 'b')");
    const { live } = await watch(4);
    // The worker adds row 32 at the end; misapplied at the start, the count and the XOR still agree.
    once((body) => ({ ...body, edits: (body.edits as [string, number, unknown][]).map((e) => (e[0] === "a" ? [e[0], 0, e[2]] : e)) }));
    await sql.query("insert into integ_rows values (32, 4, 'c')");
    await live.sync();
    assert.equal(live.repairCount, 1);
    assert.deepEqual(live.data.map((r) => r.id), [30, 31, 32]);
    await live.close();
  });

  test("a row crafted to collide with the last under the digest's hash is delivered as the change it is", async () => {
    // Found by a cycle search of FNV-1a 64 over these rows' encoding, as anyone who writes a row can find them.
    const [from, to] = ["ilfgkknfenieokok", "mmgcjokmmlncnogl"];
    assert.equal(hex(rowHash([from])), hex(rowHash([to])));
    await sql.query("drop table if exists integ_collide");
    await sql.query("create table integ_collide (id int primary key, v text not null)");
    await sql.query("insert into integ_collide values (1, $1), (2, 'next')", [from]);
    const live = await sql.watch<{ v: string }>("select v from integ_collide order by id", []);
    await sql.query("update integ_collide set v = $1 where id = 1", [to]);
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.v), [to, "next"]);
    assert.equal(live.repairCount, 0);
    await live.close();
    await sql.query("drop table integ_collide");
  });

  test("a whole result whose digest never agrees ends the live query with the reason, where it would be made again for ever", async () => {
    const wrongDigest = (_: number, body: Record<string, unknown>) => (Array.isArray(body.cols) ? { ...body, digest: "0:0:0:0" } : body);
    faults.body = wrongDigest;
    await assert.rejects(sql.watch("select id, title from integ_rows where owner = 90 order by id"), /digest/);
    faults.body = undefined;
    // Once it is live too, when it comes to read its result whole again.
    const live = await sql.watch<{ id: number; title: string }>("select id, title from integ_rows where owner = 91 order by id");
    const reading = later(live[Symbol.asyncIterator]().next());
    faults.body = (_, body) => (Array.isArray(body.edits) ? { ...body, digest: "0:0:0:0" } : wrongDigest(_, body));
    await sql.query("insert into integ_rows values (9100, 91, 'x')");
    await assert.rejects(reading, /digest/);
    assert.equal(live.status, "error");
    assert.ok(live.repairCount >= 1);
    faults.body = undefined;
    await sql.query("delete from integ_rows where owner = 91");
  });

  test("a warning the worker sends about a query is a process warning, once a minute, and the query goes on", async () => {
    const live = await sql.watch<{ id: number; title: string }>("select id, title from integ_rows where owner = 92 order by id");
    const warnings: Error[] = [];
    const onWarning = (w: Error) => w.name === "KyberWarning" && warnings.push(w);
    process.on("warning", onWarning);
    // As the worker sends one: no delivery number and no result, so the stream's checks never see it.
    faults.body = (_, body) => (Array.isArray(body.edits) ? { warning: { kind: "slow", ms: 1234, message: "its rerun took 1234 ms" } } : body);
    try {
      for (let i = 0; i < 3; i++) {
        await sql.query("insert into integ_rows values ($1, 92, 'w')", [9200 + i]);
        await live.sync();
      }
      await new Promise((r) => setImmediate(r));
    } finally {
      faults.body = undefined;
      process.off("warning", onWarning);
    }
    assert.deepEqual(warnings.map((w) => w.message), ["A live query (select id, title from integ_rows where owner = 92 order by id): its rerun took 1234 ms"]);
    assert.equal(live.status, "live");
    assert.equal(live.repairCount, 0);
    await sql.query("delete from integ_rows where owner = 92");
    await live.close();
  });

  test("a clean stream needs no repair", async () => {
    const { live } = await watch(5);
    for (let i = 0; i < 30; i++) await sql.query("insert into integ_rows values ($1, 5, $2)", [100 + i, `t${i}`]);
    await sql.query("update integ_rows set title = title || '!' where owner = 5 and id % 3 = 0");
    await sql.query("delete from integ_rows where owner = 5 and id % 4 = 0");
    await live.sync();
    assert.equal(live.repairCount, 0);
    assert.deepEqual(live.data, await fresh(5));
    await live.close();
  });
});
