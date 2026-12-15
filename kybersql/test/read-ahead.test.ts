// Reading ahead: a read of a channel's results sent on one connection before the reply to the read before it, so that
// a read waits at the server while results come faster than a round trip (docs/protocol.md, Reading ahead).
import assert from "node:assert/strict";
import net from "node:net";
import { after, before, describe, test } from "node:test";
import postgres from "../src/index.ts";
import { faults } from "../src/live.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Row = { seq: string; sub: string; body: string };
const MARKER = '{"ahead":false}';

/** Calls `each` with the type of every message in one direction of a connection, after the untyped packets a client opens with. */
function messages(client: boolean, each: (type: number) => void): (chunk: Buffer) => void {
  let buffered = Buffer.alloc(0);
  let opening = client;
  return (chunk) => {
    buffered = Buffer.concat([buffered, chunk]);
    for (;;) {
      if (opening) {
        if (buffered.length < 8 || buffered.length < buffered.readInt32BE(0)) return;
        // An SSL or GSSAPI request comes before the startup packet.
        opening = [80877103, 80877104].includes(buffered.readInt32BE(4));
        buffered = buffered.subarray(buffered.readInt32BE(0));
        continue;
      }
      if (buffered.length < 5 || buffered.length < 1 + buffered.readInt32BE(1)) return;
      each(buffered[0]!);
      buffered = buffered.subarray(1 + buffered.readInt32BE(1));
    }
  };
}

/**
 * A TCP proxy that holds every chunk `oneWay` ms in each direction, in order: a network path of that round trip. It
 * counts the most statements one connection had in flight: each ends its request with a Sync or is a simple Query, and
 * its reply with ReadyForQuery. It counts the errors the server sent, too.
 */
async function delayed(target: URL, oneWay: number): Promise<{ url: string; most: () => number; errors: () => number; close: () => Promise<void> }> {
  const sockets = new Set<net.Socket>();
  let most = 0;
  let errors = 0;
  const pipe = (from: net.Socket, to: net.Socket, count: (chunk: Buffer) => void) =>
    from.on("data", (chunk: Buffer) => {
      count(chunk);
      const t = setTimeout(() => to.write(chunk), oneWay);
      t.unref();
    });
  const server = net.createServer({ noDelay: true }, (client) => {
    const upstream = net.connect({ port: Number(target.port), host: target.hostname, noDelay: true });
    for (const s of [client, upstream]) {
      sockets.add(s);
      s.on("error", () => {});
      s.on("close", () => {
        sockets.delete(s);
        client.destroy();
        upstream.destroy();
      });
    }
    let inFlight = 0;
    pipe(client, upstream, messages(true, (type) => void ((type === 0x53 || type === 0x51) && (most = Math.max(most, ++inFlight)))));
    pipe(upstream, client, messages(false, (type) => void (type === 0x5a ? inFlight-- : type === 0x45 && errors++)));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const port = (server.address() as net.AddressInfo).port;
  return {
    url: Object.assign(new URL(target.href), { hostname: "127.0.0.1", port: String(port) }).href,
    most: () => most,
    errors: () => errors,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

describe("reading ahead", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_read_ahead" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 2 });
  before(async () => {
    await dropWithWorker(admin, "kyber_test_read_ahead");
    await admin.query("create database kyber_test_read_ahead template template0");
    // A first result larger than half a channel's budget, for a channel with no room for it (delivery.test.ts covers the limit).
    await admin.query("alter database kyber_test_read_ahead set kyber.max_result_bytes = 0");
    await sql.query("create extension kyber");
    await sql.query("create table ticks (id int primary key, v int not null)");
    await sql.query("insert into ticks values (1, 0), (2, 0)");
  });
  after(async () => {
    await sql.end();
    await dropWithWorker(admin, "kyber_test_read_ahead");
    await admin.end();
  });

  /** One connection, whose statements are pipelined: a read sent while another waits waits behind it, on its server connection. */
  const reader = () => postgres(db, { max: 1, onnotice: () => {} });
  const next = (pg: ReturnType<typeof reader>, channel: string, after: string, wait: number, epoch: string, known: string | null = null) =>
    pg.unsafe<Row[]>("select seq::text as seq, sub::text as sub, body from kyber.next($1, $2, $3, $4, null, $5::int8)", [channel, after, wait, epoch, known]).then((rows) => [...rows]);
  const bodies = (rows: Row[]) => rows.filter((r) => r.sub !== "0" && r.sub !== "-1").map((r) => r.seq);
  /** A subscription on a channel of its own, and the seq of its first result. */
  const subscribe = async (pg: ReturnType<typeof reader>, id: number) => {
    const channel = String(1 + Math.floor(Math.random() * 2 ** 52));
    const [row] = await pg.unsafe<{ epoch: string }[]>("select epoch::text as epoch from kyber.subscribe($1, $2)", [channel, `select v from ticks where id = ${id}`]);
    const epoch = row!.epoch;
    for (const deadline = Date.now() + 60_000; Date.now() < deadline;) {
      const seqs = bodies(await next(pg, channel, "0", 200, epoch));
      if (seqs.length) return { channel, epoch, first: seqs.at(-1)! };
    }
    throw new Error("no first result within 60 s");
  };
  const bump = (id: number) => sql.query("update ticks set v = v + 1 where id = $1", [id]);

  test("the server says its library reads ahead, once a call has loaded it, and a connection can say it does not", async () => {
    const setting = async (options: Record<string, string>) => {
      const pg = postgres(db, { max: 1, onnotice: () => {}, connection: options });
      try {
        await pg`select kyber.position()`;
        return (await pg<{ setting: string }[]>`select setting from pg_settings where name = 'kyber.read_ahead'`)[0]?.setting;
      } finally {
        await pg.end();
      }
    };
    assert.equal(await setting({}), "on");
    assert.equal(await setting({ "kyber.read_ahead": "off" }), "off");
  });

  test("a read sent ahead of a reply that brings results takes up after them, and waits; a plain read reads from its own after", async () => {
    const pg = reader();
    try {
      const { channel, epoch, first } = await subscribe(pg, 1);
      // Both sent before either reply: the second's after is the first's.
      const plain = next(pg, channel, first, 5000, epoch);
      const ahead = next(pg, channel, first, -5000, epoch);
      await sleep(100);
      await bump(1);
      const one = bodies(await plain);
      assert.equal(one.length, 1);
      await sleep(300);
      const sent = Date.now();
      await bump(1);
      const rows = await ahead;
      const two = bodies(rows);
      // It returned the second commit's body alone, and only once it came: no body twice, and no marker.
      assert.equal(two.length, 1);
      assert.ok(BigInt(two[0]!) > BigInt(one[0]!));
      assert.ok(Date.now() - sent < 2000);
      assert.ok(!rows.some((r) => r.body === MARKER));
      // Neither acknowledged them: a plain read from the first result returns both again.
      assert.deepEqual(bodies(await next(pg, channel, first, 0, epoch)), [...one, ...two]);
    } finally {
      await pg.end();
    }
  });

  test("a read sent ahead of a reply that brings nothing returns at once, saying it did not wait", async () => {
    const pg = reader();
    try {
      const { channel, epoch, first } = await subscribe(pg, 1);
      const plain = next(pg, channel, first, 200, epoch);
      const ahead = next(pg, channel, first, -5000, epoch);
      assert.deepEqual(bodies(await plain), []);
      const done = Date.now();
      assert.deepEqual(await ahead, [{ seq: "0", sub: "0", body: MARKER }]);
      assert.ok(Date.now() - done < 1000, "it waited");
    } finally {
      await pg.end();
    }
  });

  // A channel holds a quarter of kyber.delivery_memory, 16 MB by default.
  const MB = 1024 * 1024;
  /** Subscribes a query whose first result is `mb` megabytes, on `channel`. */
  const padded = async (channel: string, mb: number, i: number) =>
    (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [channel, `select repeat('x', ${mb * MB}) as pad, ${i} as i from ticks where id = 1`]))[0]!;
  /** Reads from the start until `n` bodies have come, acknowledging none of them. */
  const arrived = async (pg: ReturnType<typeof reader>, channel: string, epoch: string, n: number) => {
    for (const deadline = Date.now() + 60_000; Date.now() < deadline; ) {
      const seqs = bodies(await next(pg, channel, "0", 200, epoch));
      if (seqs.length >= n) return seqs;
    }
    throw new Error(`${n} bodies did not come within 60 s`);
  };

  test("a read sent ahead does not wait on a channel whose bodies, every one already read, hold more than half its budget", async () => {
    const pg = reader();
    const channel = String(1 + Math.floor(Math.random() * 2 ** 52));
    const made = await padded(channel, 9, 0);
    const { epoch } = made;
    try {
      const seqs = await arrived(pg, channel, epoch, 1);
      // Only an acknowledgement in a read behind it makes room, so it takes up after them and returns with nothing.
      const sent = Date.now();
      const rows = await next(pg, channel, "0", -5000, epoch);
      assert.ok(Date.now() - sent < 2000, `it waited ${Date.now() - sent} ms`);
      assert.deepEqual(rows, []);
      // The channel is the read's to empty, and empties: an acknowledgement frees what was read.
      assert.deepEqual(bodies(await next(pg, channel, seqs.at(-1)!, 0, epoch)), []);
    } finally {
      await sql.query("select kyber.unsubscribe($1)", [made.id]);
      await pg.end();
    }
  });

  test("a read sent ahead that waits returns once the worker holds a first result back for room, which only the reads behind it make", async () => {
    const pg = reader();
    const channel = String(1 + Math.floor(Math.random() * 2 ** 52));
    const small = await padded(channel, 7, 0);
    const { epoch } = small;
    let large: { id: string } | undefined;
    try {
      const [first] = await arrived(pg, channel, epoch, 1);
      // Seven megabytes read and not acknowledged leave room for anything up to nine: the read sent ahead waits.
      const ahead = next(pg, channel, "0", -5000, epoch);
      await sleep(300);
      const asked = Date.now();
      large = await padded(channel, 10, 1);
      assert.deepEqual(await ahead, []);
      assert.ok(Date.now() - asked < 2500, `it waited ${Date.now() - asked} ms`);
      // The read behind it acknowledges the first result, which makes the room.
      const seqs = bodies(await next(pg, channel, first!, 10_000, epoch));
      assert.equal(seqs.length, 1);
      assert.deepEqual(bodies(await next(pg, channel, seqs[0]!, 0, epoch)), []);
    } finally {
      await sql.query("select kyber.unsubscribe($1)", [small.id]);
      if (large) await sql.query("select kyber.unsubscribe($1)", [large.id]);
      await pg.end();
    }
  });

  test("a read sent ahead follows only a read of its own channel, on its own server connection", async () => {
    const pg = reader();
    const other = reader();
    try {
      const a = await subscribe(pg, 1);
      const b = await subscribe(pg, 2);
      // The read before it brought another channel's results.
      await bump(2);
      assert.equal(bodies(await next(pg, b.channel, b.first, 5000, b.epoch)).length, 1);
      assert.deepEqual(await next(pg, a.channel, a.first, -5000, a.epoch), [{ seq: "0", sub: "0", body: MARKER }]);
      // Another connection's read, as a pooler that hands statements to several server connections would send it.
      await bump(1);
      assert.equal(bodies(await next(pg, a.channel, a.first, 5000, a.epoch)).length, 1);
      assert.deepEqual(await next(other, a.channel, a.first, -5000, a.epoch), [{ seq: "0", sub: "0", body: MARKER }]);
    } finally {
      await pg.end();
      await other.end();
    }
  });

  test("a read sent ahead returns no proof its client has from the read before it", async () => {
    const pg = reader();
    try {
      const { channel, epoch, first } = await subscribe(pg, 1);
      // Woken for proofs, knowing none: -1 - (0 << 1 | 1). The commit's body is queued first, so the reply brings both.
      await bump(1);
      await sleep(300);
      const rows = await next(pg, channel, first, 5000, epoch, "-2");
      const proof = rows.find((r) => r.sub === "-1");
      assert.equal(bodies(rows).length, 1);
      assert.ok(proof, "a proof rides on the reply");
      const serial = BigInt(JSON.parse(proof.body).serial);
      // Sent ahead with the same stale knowledge, it waits for a newer proof or a body rather than returning this one again.
      const ahead = next(pg, channel, first, -400, epoch, "-2");
      const again = await ahead;
      for (const r of again) if (r.sub === "-1") assert.ok(BigInt(JSON.parse(r.body).serial) > serial, "the same proof came back");
      assert.ok(!bodies(again).some((s) => BigInt(s) <= BigInt(bodies(rows).at(-1)!)), "a body came back");
    } finally {
      await pg.end();
    }
  });

  test("a read whose statement or savepoint fails once it has returned its rows leaves nothing for a read sent after it to follow", async () => {
    const pg = reader();
    try {
      const { channel, epoch, first } = await subscribe(pg, 1);
      await bump(1);
      await sleep(300);
      // The function returns the commit's body, and the statement then divides by zero on it: its client has nothing.
      await assert.rejects(pg.unsafe("select seq, 1 / (sub - sub) as x from kyber.next($1, $2, 5000, $3)", [channel, first, epoch]), /division by zero/);
      assert.deepEqual(await next(pg, channel, first, -5000, epoch), [{ seq: "0", sub: "0", body: MARKER }]);
      // A savepoint rolled back, in a transaction that commits.
      await pg.begin(async (tx) => {
        await tx
          .savepoint(async (s) => {
            assert.equal(bodies(await s.unsafe<Row[]>("select seq::text as seq, sub::text as sub, body from kyber.next($1, $2, 5000, $3)", [channel, first, epoch])).length, 1);
            throw new Error("rolled back");
          })
          .catch(() => {});
      });
      assert.deepEqual(await next(pg, channel, first, -5000, epoch), [{ seq: "0", sub: "0", body: MARKER }]);
      // Its rows read and committed, the next read sent ahead follows them.
      const [one] = bodies(await next(pg, channel, first, 5000, epoch));
      const ahead = next(pg, channel, first, -1000, epoch);
      await bump(1);
      const [two] = bodies(await ahead);
      assert.ok(BigInt(two!) > BigInt(one!));
    } finally {
      await pg.end();
    }
  });

  test("a negative wait for a position is no read ahead", async () => {
    const pg = reader();
    try {
      const { channel, epoch, first } = await subscribe(pg, 1);
      const rows = await pg.unsafe<Row[]>("select seq::text as seq, sub::text as sub, body from kyber.next($1, $2, -5000, $3, kyber.position())", [channel, first, epoch]);
      assert.ok(!rows.some((r) => r.body === MARKER));
      assert.equal(rows.at(-1)!.sub, "-1");
    } finally {
      await pg.end();
    }
  });

  /**
   * Watches the counter through a path of an 80 ms round trip, and writes `n` commits `gap` ms apart, calling `midway`
   * halfway: how many replies brought them, the most statements a connection had in flight, and the errors the server
   * sent. Each commit is its own delivery, so the deliveries one reply brought come within a millisecond of each other.
   * Unless `remade`, where `midway` makes the result again, each commit's result arrives once.
   */
  async function stream(options: Record<string, string>, n: number, gap = 10, midway?: () => Promise<unknown>, remade = false): Promise<{ replies: number; most: number; errors: number }> {
    const path = await delayed(new URL(db), 40);
    const client = postgres(path.url, { max: 2, onnotice: () => {}, connection: options });
    const values: number[] = [];
    const times: number[] = [];
    try {
      const [{ v: start }] = (await sql.query<{ v: number }>("select v from ticks where id = 1")) as [{ v: number }];
      const last = start + 3 + n;
      let arrived!: () => void;
      const done = new Promise<void>((resolve) => (arrived = resolve));
      const live = await client`select v from ticks where id = 1`.watch({
        onValue: (rows: { v: number }[]) => {
          values.push(rows[0]!.v);
          times.push(performance.now());
          if (rows[0]!.v === last) arrived();
        },
      });
      // A first batch of commits, so that results come and the listener is past its first reads.
      for (let i = 0; i < 3; i++) {
        await bump(1);
        await sleep(100);
      }
      values.length = 0;
      times.length = 0;
      for (let i = 0; i < n; i++) {
        if (i === n / 2) await midway?.();
        await bump(1);
        await sleep(gap);
      }
      await Promise.race([done, sleep(20_000).then(() => assert.fail(`the last commit never arrived: ${values.join(",")}`))]);
      void live;
      // In order, each once, ending at the last; a result made again may show one already delivered.
      for (let i = 1; i < values.length; i++) assert.ok(remade ? values[i]! >= values[i - 1]! : values[i]! > values[i - 1]!, `out of order: ${values.join(",")}`);
      assert.equal(values.at(-1), last);
      return { replies: times.filter((t, i) => i === 0 || t - times[i - 1]! > 1).length, most: path.most(), errors: path.errors() };
    } finally {
      await client.end({ timeout: 0 });
      await path.close();
    }
  }

  test("over an 80 ms round trip, a listener that reads ahead delivers commits 10 ms apart as they come, not a batch a round trip", async () => {
    const n = 80;
    const ahead = await stream({}, n);
    const one = await stream({ "kyber.read_ahead": "off" }, n);
    // A read at a time: about a reply a round trip, over the 800 ms the commits take and the round trip after.
    assert.ok(one.replies <= n / 4, `one read at a time took ${one.replies} replies`);
    assert.ok(one.most <= 2, `${one.most} statements in flight`);
    // Reading ahead: most commits in a reply of their own once the listener has counted their rate, whatever the worker folds
    // into one pass, with about a read for each of the eight commits a round trip brings.
    assert.ok(ahead.replies >= 2 * one.replies && ahead.replies >= n / 2, `reading ahead took ${ahead.replies} replies, one read at a time ${one.replies}`);
    assert.ok(ahead.most >= 5 && ahead.most <= 17, `${ahead.most} statements in flight`);
  });

  test("a listener whose commits come slower than one a round trip reads one at a time", async () => {
    // The read, and once, the question whether the connection reads ahead.
    assert.ok((await stream({}, 8, 250)).most <= 2);
  });

  test("a client that lets go of its listener with reads in flight acknowledges what it applied, and leaves nothing in shared memory", async () => {
    const held = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s).undelivered_bytes as number;
    await sql.query("create table pads (id int primary key, v int not null, pad text not null)");
    await sql.query("insert into pads values (1, 0, repeat('p', 10000))");
    const path = await delayed(new URL(db), 40);
    const client = postgres(path.url, { max: 2, onnotice: () => {} });
    try {
      const base = await held();
      let last = 0;
      const live = await client<{ v: number }[]>`select v, pad from pads where id = 1`.watch({ onValue: (rows) => void (last = rows[0]!.v) });
      for (let i = 1; i <= 80; i++) {
        await sql.query("update pads set v = $1 where id = 1", [i]);
        await sleep(10);
      }
      for (let i = 0; i < 200 && last !== 80; i++) await sleep(50);
      assert.equal(last, 80);
      assert.ok(path.most() >= 4, `${path.most()} statements in flight`);
      // Its last live query closed, the listener stops with the reads it sent ahead still waiting.
      await live.close();
      for (let i = 0; i < 40 && (await held()) > base; i++) await sleep(50);
      assert.ok((await held()) <= base, `${(await held()) - base} bytes still held`);
    } finally {
      await client.end({ timeout: 0 });
      await path.close();
      await sql.query("drop table pads");
    }
  });

  test("a worker that restarts while reads are in flight: the live query is made again, and every commit after arrives", { timeout: 60_000 }, async () => {
    const worker = async () => (await admin.query<{ pid: number }>("select pid from pg_stat_activity where datname = 'kyber_test_read_ahead' and backend_type = 'kyber worker'"))[0]?.pid;
    let ended: number | undefined;
    const end = async () => {
      ended = await worker();
      await admin.query("select pg_terminate_backend($1)", [ended]);
    };
    const { most } = await stream({}, 80, 10, end, true);
    assert.ok(most >= 4, `${most} statements in flight`);
    const now = await worker();
    assert.ok(ended && now && now !== ended, "the worker restarted");
  });

  test("DISCARD ALL on the listener's session with reads in flight behind it: each read refused runs again, and every commit arrives once", async () => {
    let conn: { unsafe(text: string, args: unknown[], options: { prepare: boolean }): PromiseLike<unknown> } | undefined;
    let discarded: PromiseLike<unknown> | undefined;
    faults.listener = async (c) => void (conn = c as never);
    try {
      const { most, errors } = await stream({}, 80, 10, async () => {
        faults.listener = undefined;
        // Not awaited, so the commits go on: it runs once the reads ahead of it return, and the server refuses the
        // reads sent after it, whose prepared statement it dropped.
        discarded = conn!.unsafe("discard all", [], { prepare: false }).then(() => {});
      });
      await discarded;
      assert.ok(most >= 4, `${most} statements in flight`);
      // More than the one postgres.js runs again itself, which it does only with nothing behind it.
      assert.ok(errors >= 2, `${errors} reads refused`);
    } finally {
      faults.listener = undefined;
    }
  });
});
