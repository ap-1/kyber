import assert from "node:assert/strict";
import net from "node:net";
import { test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { liveSkip, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

interface Message {
  type: string;
  /** A DataRow's values, or a RowDescription's column names. */
  cols?: (string | null)[];
}

/** A proxy in front of the test server that records what each connection reads from it, message by message. */
async function wire(target: string): Promise<{ url: string; sockets: Message[][]; close(): Promise<void> }> {
  const sockets: Message[][] = [];
  const open = new Set<net.Socket>();
  const to = new URL(target);
  const server = net.createServer({ noDelay: true }, (client) => {
    const messages: Message[] = [];
    sockets.push(messages);
    const upstream = net.connect({ port: Number(to.port || 5432), host: to.hostname, noDelay: true });
    for (const s of [client, upstream]) {
      open.add(s);
      s.on("error", () => {});
      s.on("close", () => {
        open.delete(s);
        client.destroy();
        upstream.destroy();
      });
    }
    client.pipe(upstream);
    let buf = Buffer.alloc(0);
    let first = true;
    upstream.on("data", (chunk: Buffer) => {
      client.write(chunk);
      buf = Buffer.concat([buf, chunk]);
      // A refused SSLRequest is answered with one byte.
      if (first && buf[0] === 0x4e) buf = buf.subarray(1);
      first = false;
      while (buf.length >= 5 && buf.length >= buf.readInt32BE(1) + 1) {
        const end = buf.readInt32BE(1) + 1;
        const type = String.fromCharCode(buf[0]!);
        const body = buf.subarray(5, end);
        messages.push(type === "D" ? { type, cols: values(body) } : type === "T" ? { type, cols: names(body) } : { type });
        buf = buf.subarray(end);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const url = new URL(target);
  url.hostname = "127.0.0.1";
  url.port = String((server.address() as net.AddressInfo).port);
  return {
    url: url.href,
    sockets,
    close: () => {
      for (const s of open) s.destroy();
      return new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

function values(body: Buffer): (string | null)[] {
  const out: (string | null)[] = [];
  let at = 2;
  for (let i = body.readUInt16BE(0); i > 0; i--) {
    const length = body.readInt32BE(at);
    at += 4;
    out.push(length < 0 ? null : body.subarray(at, (at += length)).toString());
  }
  return out;
}

function names(body: Buffer): string[] {
  const out: string[] = [];
  let at = 2;
  for (let i = body.readUInt16BE(0); i > 0; i--) {
    const end = body.indexOf(0, at);
    out.push(body.subarray(at, end).toString());
    at = end + 1 + 18;
  }
  return out;
}

const isRead = (m: Message) => m.type === "T" && m.cols!.join() === "seq,sub,body";
const isProof = (m: Message) => m.type === "D" && m.cols![1] === "-1" && m.cols![2]!.startsWith('{"serial"');

/** The listener's connection: the one that reads kyber.next's three columns. */
function listenerOf(sockets: Message[][]): Message[] {
  const found = sockets.filter((s) => s.some(isRead));
  assert.equal(found.length, 1, "one connection reads the live queries");
  return found[0]!;
}

async function waitFor(what: string, check: () => boolean | Promise<boolean>, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`Not within ${ms} ms: ${what}`);
    await sleep(10);
  }
}

test("the listener prepares its read once, and past placing a live query asks for proofs only once an await waits", { skip }, async () => {
  const capture = await wire(url!);
  const db = new Postgres(capture.url, { max: 2 });
  let proofs = 0;
  faults.progress = () => proofs++;
  try {
    await db.query("drop table if exists wire_reads, wire_elsewhere");
    await db.query("create table wire_reads(id int primary key, n int)");
    await db.query("create table wire_elsewhere(id int primary key)");
    await db.query("insert into wire_reads values (1, 0)");
    const live = await db.watch<{ id: number; n: number }>("select id, n from wire_reads order by id");
    const reader = new Reader(live);
    await reader.next();
    // It asks until the worker has sent one, which shows it sends them, and for one after a first result it read with none,
    // which places its live query: by the second change's data at the latest.
    await waitFor("a first proof", () => proofs > 0);
    for (const n of [-2, -1]) {
      await db.query("update wire_reads set n = $1 where id = 1", [n]);
      assert.deepEqual((await reader.next()).value, [{ id: 1, n }]);
    }
    const listener = listenerOf(capture.sockets);
    const quiet = listener.length;
    for (let n = 1; n <= 10; n++) {
      await db.query("update wire_reads set n = $1 where id = 1", [n]);
      assert.deepEqual((await reader.next()).value, [{ id: 1, n }]);
    }
    const before = listener.slice(quiet);
    assert.ok(before.filter((m) => m.type === "D" && !isProof(m)).length >= 10, "each change reached the listener");
    assert.deepEqual(before.filter(isProof), [], "no proof rides on a reply before an await");
    // Prepared after the generic plan's five custom ones too, its wait lets go of its snapshot.
    await waitFor("the listener waiting with no snapshot", async () => {
      const rows = await db.query<{ xmin: string | null }>("select backend_xmin::text as xmin from pg_stat_activity where application_name = 'kybersql live' and datname = current_database() and wait_event_type = 'Extension' and state = 'active'");
      return rows.length === 1 && rows[0]!.xmin === null;
    });
    // An await no delivery answers waits, and from then on proofs come: each await is right whichever answers it.
    const asked = listener.length;
    for (let i = 1; i <= 10; i++) {
      const [elsewhere] = await db.query<{ x: string }>("insert into wire_elsewhere values ($1) returning pg_current_xact_id()::text as x", [i]);
      await live.awaitTxId(elsewhere!.x);
      const [here] = await db.query<{ x: string }>("update wire_reads set n = $1 where id = 1 returning pg_current_xact_id()::text as x", [100 + i]);
      await live.awaitTxId(here!.x);
      assert.deepEqual(live.data, [{ id: 1, n: 100 + i }], "an await resolves once the result shows its commit");
    }
    assert.ok(listener.slice(asked).some(isProof), "proofs ride once an await has waited");
    assert.equal(listener.filter(isRead).length, 1, "the read is described once, then only bound and executed");
    await live.close();
  } finally {
    faults.progress = undefined;
    await db.end();
    await capture.close();
  }
});

test("a client that prepares nothing reads its live queries unnamed", { skip }, async () => {
  const capture = await wire(url!);
  const db = new Postgres(capture.url, { max: 2, prepare: false });
  try {
    await db.query("drop table if exists wire_unnamed");
    await db.query("create table wire_unnamed(id int primary key, n int)");
    await db.query("insert into wire_unnamed values (1, 0)");
    const live = await db.watch<{ id: number; n: number }>("select id, n from wire_unnamed order by id");
    const reader = new Reader(live);
    await reader.next();
    for (let n = 1; n <= 5; n++) {
      await db.query("update wire_unnamed set n = $1 where id = 1", [n]);
      assert.deepEqual((await reader.next()).value, [{ id: 1, n }]);
    }
    assert.ok(listenerOf(capture.sockets).filter(isRead).length >= 5, "each read is parsed and described again");
    await live.close();
  } finally {
    await db.end();
    await capture.close();
  }
});
