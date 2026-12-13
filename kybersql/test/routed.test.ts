// A server in front of Postgres that routes live queries itself, to a standby, as a host can: it
// announces kyber.live = routed in each connection's startup reply, and a connection that asks with
// the startup setting kyber.live = on is one to route. A proxy plays that server here, in front of
// the test database: it records the startup settings each connection asked with, and takes
// kyber.live out before it forwards them, as a routing server does.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import net from "node:net";
import { after, before, describe, test } from "node:test";
import { promisify } from "node:util";
import postgres, { Postgres } from "../src/index.ts";
import { liveSkip } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

const SSL_REQUEST = 80877103;
const GSS_REQUEST = 80877104;
const CANCEL_REQUEST = 80877102;

function startup(code: number, params: Record<string, string>): Buffer {
  const body = Buffer.concat([...Object.entries(params).flatMap(([k, v]) => [Buffer.from(`${k}\0${v}\0`)]), Buffer.from([0])]);
  const head = Buffer.alloc(8);
  head.writeInt32BE(body.length + 8, 0);
  head.writeInt32BE(code, 4);
  return Buffer.concat([head, body]);
}

function parameterStatus(name: string, value: string): Buffer {
  const body = Buffer.from(`${name}\0${value}\0`);
  const head = Buffer.alloc(5);
  head.write("S", 0, "latin1");
  head.writeInt32BE(body.length + 4, 1);
  return Buffer.concat([head, body]);
}

interface Proxy {
  url: string;
  /** Each connection's startup settings, as the client sent them. */
  seen: Record<string, string>[];
  close(): Promise<void>;
}

async function proxy(target: string, announce: boolean, oneFlight = false): Promise<Proxy> {
  const to = new URL(target);
  const seen: Record<string, string>[] = [];
  const sockets = new Set<net.Socket>();
  const server = net.createServer((client) => {
    const upstream = net.connect(Number(to.port || 5432), to.hostname);
    for (const s of [client, upstream]) {
      sockets.add(s);
      s.on("error", () => {});
      s.on("close", () => {
        sockets.delete(s);
        client.destroy();
        upstream.destroy();
      });
    }
    // The client's side: an SSL or GSS request refused, so the startup comes in the clear, then the startup packet, rewritten without kyber.live, then everything as it is.
    let pending = Buffer.alloc(0);
    let started = false;
    // For the startup budget test, forward neither statement until both Syncs are in.
    // Count protocol messages, not TCP packets: a single flight can span several writes.
    let hold = false;
    let offset = 0;
    let syncs = 0;
    client.on("data", (d) => {
      if (hold) {
        pending = Buffer.concat([pending, Buffer.from(d)]);
        while (pending.length >= offset + 5) {
          const end = offset + 1 + pending.readInt32BE(offset + 1);
          if (pending.length < end) return;
          if (pending[offset] === 0x53 && ++syncs === 2) {
            hold = false;
            upstream.write(pending);
            pending = Buffer.alloc(0);
            return;
          }
          offset = end;
        }
        return;
      }
      if (started) return void upstream.write(d);
      pending = Buffer.concat([pending, Buffer.from(d)]);
      while (!started && pending.length >= 8 && pending.length >= pending.readInt32BE(0)) {
        const length = pending.readInt32BE(0);
        const code = pending.readInt32BE(4);
        const packet = pending.subarray(0, length);
        pending = pending.subarray(length);
        if (code === SSL_REQUEST || code === GSS_REQUEST) {
          client.write("N");
          continue;
        }
        started = true;
        if (code === CANCEL_REQUEST) upstream.write(packet);
        else {
          const words = packet.subarray(8).toString().split("\0");
          const params: Record<string, string> = {};
          for (let i = 0; i + 1 < words.length && words[i] !== ""; i += 2) params[words[i]!] = words[i + 1]!;
          seen.push({ ...params });
          hold = oneFlight && params["kyber.live"] === "on" && params.application_name === "kybersql live";
          delete params["kyber.live"];
          upstream.write(startup(code, params));
        }
        if (pending.length) upstream.write(pending);
      }
    });
    // The server's side: each message passed on as it arrives, the authentication exchange's included, with the announcement put in before the first ReadyForQuery.
    let reply = Buffer.alloc(0);
    let announced = !announce;
    upstream.on("data", (d) => {
      if (announced) return void client.write(d);
      reply = Buffer.concat([reply, Buffer.from(d)]);
      while (!announced && reply.length >= 5 && reply.length >= reply.readInt32BE(1) + 1) {
        const length = reply.readInt32BE(1) + 1;
        if (reply[0] === 0x5a) {
          client.write(parameterStatus("kyber.live", "routed"));
          announced = true;
          client.write(reply);
          reply = Buffer.alloc(0);
          return;
        }
        client.write(reply.subarray(0, length));
        reply = reply.subarray(length);
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const via = new URL(target);
  via.hostname = "127.0.0.1";
  via.port = String((server.address() as net.AddressInfo).port);
  return {
    url: via.toString(),
    seen,
    close: () =>
      new Promise<void>((resolve) => {
        for (const s of sockets) s.destroy();
        server.close(() => resolve());
      }),
  };
}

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
