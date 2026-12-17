// Delivery inside the server, in shared memory: what bounds it, and what a client at the bound sees.
// The defaults hold: kyber.delivery_memory is 64 MB, so a channel holds 16 MB.
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const KB100 = 100_000;

describe("delivery in shared memory", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: "/kyber_test_delivery" }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 8 });
  type State = { queries: number; subscriptions: number; reruns: number; epoch: number; undelivered_bytes: number; evictions: number };
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as State;
  const drop = async () => {
    await admin.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = 'kyber_test_delivery' and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await admin.query("select 1 from pg_replication_slots where database = 'kyber_test_delivery' and active")).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, "kyber_test_delivery");
  };
  /** Rewrites one row with a value 100 KB long, its edit about that long too. */
  const rewrite = (owner: number, i: number) => sql.query("update things set body = repeat(chr(65 + $2::int % 26), $3) where id = $1", [owner, i, KB100]);
  const next = (channel: string, after: string, wait: number, epoch: number) =>
    sql.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, $3, $4)", [channel, after, wait, String(epoch)]);
  const subscribe = async (channel: string, query: string) => {
    const [row] = (await sql.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [channel, query])) as [{ id: string; epoch: string }];
    return { id: row.id, epoch: Number(row.epoch) };
  };
  const first = async (channel: string, epoch: number, after = "0") => {
    const deadline = Date.now() + 60_000;
    for (;;) {
      const rows = await next(channel, after, 200, epoch);
      // A worker still making its slot says so in a row of its own, which is no body: the subscription's comes later.
      if (rows.some((r) => r.sub !== "0" || JSON.parse(r.body).waiting === undefined)) return rows;
      if (Date.now() > deadline) throw new Error("no body within 60 s");
    }
  };

  before(async () => {
    await drop();
    await admin.query("create database kyber_test_delivery template template0");
    // Delivery's limits alone: a query's share of the worker would fold the writes below into fewer bodies, and a result of tens of megabytes can take longer than a rerun's timeout (limits.test.ts covers both).
    await admin.query("alter database kyber_test_delivery set kyber.rerun_max_share = 100");
    await admin.query("alter database kyber_test_delivery set kyber.rerun_timeout = 0");
    // And past kyber.max_result_bytes, 8 MB by default, so that a result can meet delivery's own limits (memory.test.ts covers that one).
    await admin.query("alter database kyber_test_delivery set kyber.max_result_bytes = 0");
    // And past kyber.max_worker_memory: three hundred statements each with a 100 kB literal hold 30 MB of plans, twice that with the delta path's classifications (memory.test.ts tests the limit).
    await admin.query("alter database kyber_test_delivery set kyber.max_worker_memory = 0");
    await sql.query("create extension kyber");
    await sql.query("create table things (id int primary key, body text not null)");
    await sql.query("insert into things select g, 'start' from generate_series(1, 1000) g");
    await sql.query("alter table things alter body set storage external");
  });
  afterEach(() => {
    faults.listen = undefined;
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  test("a channel that stops reading is told once past its budget, its memory is freed, and others never notice", { timeout: 300_000 }, async () => {
    const stalled = "7700000001";
    const { epoch } = await subscribe(stalled, "select id, body from things where id = 1");
    await first(stalled, epoch);
    const healthy = await sql.watch<{ id: number; body: string }>("select id, body from things where id = 2", []);
    const before = await server();

    // 16 MB at 100 KB an edit: past the channel's budget, while another query keeps being served. A worker behind its writes takes several in one rerun, so how many it takes is not known.
    let highest = 0;
    const deadline = Date.now() + 240_000;
    let state = await server();
    for (let i = 0; state.evictions === before.evictions; i++) {
      assert.ok(Date.now() < deadline, "the stalled channel lost its lease");
      await rewrite(1, i);
      await rewrite(2, i);
      await healthy.sync({ timeout: 60_000 });
      assert.equal(healthy.data[0]!.body[0], String.fromCharCode(65 + (i % 26)));
      state = await server();
      highest = Math.max(highest, state.undelivered_bytes);
    }
    assert.equal(state.evictions, before.evictions + 1, "the stalled channel, once");
    assert.ok(highest <= 17 * 1024 * 1024, `never much past a channel's budget: ${highest}`);
    assert.ok(state.undelivered_bytes < 1024 * 1024, `its memory came back: ${state.undelivered_bytes}`);

    assert.deepEqual((await next(stalled, "0", 10, epoch)).map((r) => [r.sub, { ...JSON.parse(r.body), told: undefined }]), [["0", { expired: true, told: undefined, epoch }]]);
    assert.deepEqual(await next(stalled, "0", 10, epoch), [], "told once");
    while ((await server()).queries > 1 && Date.now() < deadline) await sleep(50);
    assert.equal((await server()).queries, 1, "its subscription is gone");

    assert.equal(healthy.repairCount, 0);
    await healthy.close();
  });

  test("the area full, a channel that stopped reading gives way before those that are reading, though it holds the least", { timeout: 180_000 }, async () => {
    await admin.query("alter system set kyber.delivery_memory = '8MB'");
    await admin.query("select pg_reload_conf()");
    // The worker takes the setting at its next pass.
    await sql.query("update things set body = body where id = 200");
    await sleep(500);
    const reading: { channel: string; epoch: number; after: string; row: number }[] = [];
    const ids: string[] = [];
    const made: { channel: string; epoch: number; after: string }[] = [];
    let touching = true;
    let toucher: Promise<void> | undefined;
    try {
      const make = async (channel: string, row: number) => {
        const { id, epoch } = await subscribe(channel, `select id, body from things where id = ${row}`);
        ids.push(id);
        const rows = await first(channel, epoch);
        return { channel, epoch, after: rows.at(-1)!.seq, row };
      };
      for (let i = 0; i < 4; i++) reading.push(await make(String(7700000200n + BigInt(i)), 201 + i));
      const silent = await make("7700000210", 210);
      const late = await make("7700000211", 211);
      made.push(late);
      // The reading ones keep calling, and acknowledge nothing.
      toucher = (async () => {
        while (touching) {
          for (const r of reading) assert.ok(!(await next(r.channel, r.after, 1, r.epoch)).some((b) => b.sub === "0"), "a reading channel was evicted");
          await sleep(200);
        }
      })();
      // A body at a time, each waited for, since commits a batch finds together make one: the four up to most of their 2 MB shares, the silent one a tenth of that.
      const one = async (row: number, i: number) => {
        const held = (await server()).undelivered_bytes;
        await rewrite(row, i);
        const until = Date.now() + 30_000;
        while ((await server()).undelivered_bytes === held && Date.now() < until) await sleep(5);
      };
      for (let i = 0; i < 3; i++) await one(silent.row, i);
      for (const r of reading) for (let i = 0; i < 19; i++) await one(r.row, i);
      await sleep(5500);
      const before = await server();
      // Past the limit with this one, by less than the silent channel holds: a channel with nothing queued takes it whatever its size.
      const over = 8 * 1024 * 1024 - before.undelivered_bytes + 50_000;
      await sql.query("update things set body = repeat('L', $2) where id = $1", [late.row, over]);
      const deadline = Date.now() + 60_000;
      while ((await server()).evictions === before.evictions && Date.now() < deadline) await sleep(50);
      assert.equal((await server()).evictions, before.evictions + 1, "the silent channel alone");
      assert.deepEqual((await next(silent.channel, silent.after, 10, silent.epoch)).map((b) => JSON.parse(b.body).expired), [true]);
      touching = false;
      await toucher;
      assert.ok((await next(late.channel, late.after, 100, late.epoch)).some((b) => b.body.length >= over), "the body it made room for arrived");
    } finally {
      touching = false;
      await toucher?.catch(() => {});
      for (const id of ids) await sql.query("select kyber.unsubscribe($1)", [id]);
      // What is queued stays until its client acknowledges it, or for a lease: each is read to its end and acknowledged, for the tests after this one.
      for (const c of [...reading, ...made]) {
        for (let rows = await next(c.channel, c.after, 1, c.epoch); rows.length > 0; rows = await next(c.channel, c.after, 1, c.epoch)) c.after = rows.at(-1)!.seq;
      }
      await admin.query("alter system reset kyber.delivery_memory");
      await admin.query("select pg_reload_conf()");
      await sql.query("update things set body = body where id = 200");
      await sleep(500);
    }
  });

  test("a client told it lagged subscribes again and catches up, with a result Postgres returned", { timeout: 300_000 }, async () => {
    const live = await sql.watch<{ id: number; body: string }>("select id, body from things where id = 3", []);
    const reader = new Reader(live);
    await reader.next();
    const before = await server();
    let resume!: () => void;
    const paused = new Promise<void>((r) => (resume = r));
    faults.listen = () => paused;
    try {
      // Its listener may be waiting in kyber.next: that call returns with a first edit, and the next waits here. A worker behind its writes takes several in one rerun, so how many it takes is not known.
      const deadline = Date.now() + 240_000;
      for (let i = 0; (await server()).evictions === before.evictions; i++) {
        assert.ok(Date.now() < deadline, "the channel that stopped reading lost its lease");
        await rewrite(3, i);
        await sleep(i % 200 === 199 ? 500 : 0);
      }
    } finally {
      resume();
    }
    await live.sync({ timeout: 20_000 });
    const [fresh] = (await sql.query<{ id: number; body: string }>("select id, body from things where id = 3")) as [{ id: number; body: string }];
    assert.equal(live.data[0]!.body, fresh.body);
    const batches = reader.drain();
    assert.ok(batches.some((b) => b.resynced), "delivered as a resync");
    assert.equal(live.repairCount, 0, "nothing was wrong with the stream");
    await live.close();
  });

  test("a sync() that reads a position before it hears its channel was evicted waits for the result made again", { timeout: 300_000 }, async () => {
    let channel = "";
    faults.channel = (c) => void (channel = c);
    const live = await sql.watch<{ id: number; body: string }>("select id, body from things where id = 4", []);
    faults.channel = undefined;
    const before = await server();
    let resume!: () => void;
    const paused = new Promise<void>((r) => (resume = r));
    faults.listen = () => paused;
    try {
      const deadline = Date.now() + 240_000;
      for (let i = 0; (await server()).evictions === before.evictions; i++) {
        assert.ok(Date.now() < deadline, "the channel that stopped reading lost its lease");
        await rewrite(4, i);
        await sleep(i % 200 === 199 ? 500 : 0);
      }
      // Another of the client's reads takes the notice: its reply is still on its way when the position's comes, or never comes.
      const reply = await sql.query<{ body: string }>("select body from kyber.next($1::bigint, 0, 0, $2::bigint)", [channel, String((await server()).epoch)]);
      assert.equal(JSON.parse(reply[0]!.body).expired, true);
    } finally {
      faults.listen = undefined;
      resume();
    }
    await live.sync({ timeout: 30_000 });
    const [fresh] = (await sql.query<{ id: number; body: string }>("select id, body from things where id = 4")) as [{ id: number; body: string }];
    assert.equal(live.data[0]!.body, fresh.body);
    assert.equal(live.repairCount, 0, "nothing was wrong with the stream");
    await live.close();
  });

  test("first results larger than a channel holds arrive at the client's pace, and evict nobody", { timeout: 120_000 }, async () => {
    const before = await server();
    // 300 queries of 100 KB: 30 MB of first results, twice a channel's budget.
    const lives = await Promise.all(
      Array.from({ length: 300 }, (_, i) => sql.watch<{ n: number; body: string }>(`select ${i} as n, repeat('x', ${KB100}) as body from things where id = ${100 + i}`, [])),
    );
    lives.forEach((l, i) => assert.equal(l.data[0]!.n, i));
    assert.equal((await server()).evictions, before.evictions);
    assert.ok(lives.every((l) => l.repairCount === 0));
    await Promise.all(lives.map((l) => l.close()));
  });

  test("first results the area cannot hold at once come in the order they were asked for, whatever each costs to run", { timeout: 180_000 }, async () => {
    await admin.query("alter system set kyber.delivery_memory = '8MB'");
    await admin.query("select pg_reload_conf()");
    // The worker takes the setting at its next pass.
    await sql.query("update things set body = body where id = 200");
    await sleep(500);
    await sql.query("create table firsts (id int primary key, body text not null)");
    await sql.query("insert into firsts select g, repeat('f', 100000) from generate_series(1, 15) g");
    const lives: { id: string; channel: string; epoch: number; after: string }[] = [];
    try {
      // Thirty results of 1.5 MB, each on a channel of its own, all asked for before any is read: five fill the area. The sixth to the twentieth take longer to run than the
      // worker counts as cheap, so its batches list them after the rest, which a room freed by a read used to go to.
      for (let i = 0; i < 30; i++) {
        const channel = String(7700003000 + i);
        const cost = i >= 5 && i < 20 ? ", (select count(*) from generate_series(1, 400000)) as cost" : "";
        lives.push({ channel, ...(await subscribe(channel, `select id, body, ${i} as who${cost} from firsts order by id`)), after: "0" });
      }
      await sleep(1000);
      const before = await server();
      // Each read in that order, one channel at a time: a later one given the room an earlier one waits for waits in turn for a read that comes after its own.
      for (const [who, l] of lives.entries()) {
        let body: string | undefined;
        for (const until = Date.now() + 20_000; body === undefined && Date.now() < until; ) {
          for (const r of await next(l.channel, l.after, 200, l.epoch)) {
            l.after = r.seq;
            if (r.sub === l.id) body = r.body;
          }
        }
        assert.ok(body?.includes('"rows"'), `who ${who}'s first result, with ${(await server()).undelivered_bytes} bytes undelivered: ${body?.slice(0, 100)}`);
        await sql.query("select kyber.unsubscribe($1)", [l.id]);
        await next(l.channel, l.after, 0, l.epoch);
      }
      assert.equal((await server()).evictions, before.evictions);
    } finally {
      for (const l of lives) {
        await sql.query("select kyber.unsubscribe($1)", [l.id]);
        for (let rows = await next(l.channel, l.after, 1, l.epoch); rows.length > 0; rows = await next(l.channel, l.after, 1, l.epoch)) l.after = rows.at(-1)!.seq;
      }
      await sql.query("drop table firsts");
      await admin.query("alter system reset kyber.delivery_memory");
      await admin.query("select pg_reload_conf()");
      await sql.query("update things set body = body where id = 200");
      await sleep(500);
    }
  });

  test("a first result going to many new subscribers of one query is stored once", { timeout: 120_000 }, async () => {
    // Five times shared memory's size, were each given its own copy.
    const channels = Array.from({ length: 40 }, (_, i) => String(7700001000 + i));
    const query = `select repeat('y', ${8 * 1024 * 1024}) as body, id from things where id = 9`;
    // Each channel has its place in the table before the count is taken. A server that has named 4,096 channels since it started has no free place, so a new channel takes another's, which counts as an eviction as one for memory does.
    const { epoch } = await server();
    for (const c of channels) await next(c, "0", 0, epoch);
    const before = await server();
    // One transaction, whose requests reach the worker together at its commit: a subscription that arrives once the query has run causes a run of its own, for a first result as new as it is.
    const made = await sql.transaction(async (tx) => {
      const rows: { id: string; epoch: number }[] = [];
      for (const c of channels) {
        const [row] = (await tx.query<{ id: string; epoch: string }>("select id::text, epoch::text from kyber.subscribe($1, $2)", [c, query])) as [{ id: string; epoch: string }];
        rows.push({ id: row.id, epoch: Number(row.epoch) });
      }
      return rows;
    });
    const deadline = Date.now() + 20_000;
    let state = await server();
    while (state.undelivered_bytes < 8 * 1024 * 1024 && Date.now() < deadline) {
      await sleep(25);
      state = await server();
    }
    await sleep(200);
    state = await server();
    assert.ok(state.undelivered_bytes < 9 * 1024 * 1024, `one copy: ${state.undelivered_bytes} bytes`);
    assert.equal(state.reruns - before.reruns, 1, "and one run");
    assert.equal(state.evictions, before.evictions);
    for (const [i, c] of channels.entries()) {
      const rows = await first(c, made[i]!.epoch);
      assert.equal((JSON.parse(rows[0]!.body).rows as string[][])[0]![0]!.length, 8 * 1024 * 1024);
      await next(c, rows[0]!.seq, 0, made[i]!.epoch);
      await sql.query("select kyber.unsubscribe($1)", [made[i]!.id]);
    }
    await sleep(100);
    assert.ok((await server()).undelivered_bytes < 1024 * 1024, "the last to read it frees it");
  });

  test("a change going to subscribers that joined at different times is stored once, each with its own delivery number", { timeout: 120_000 }, async () => {
    const channels = Array.from({ length: 24 }, (_, i) => String(7700002000 + i));
    const query = "select id, body from things where id = 11";
    // Another query of the first channel's, so that one of its bodies is not its publication's last.
    const beside = "select id, length(body) as size from things where id = 11";
    const read = new Map<string, { seq: string; n: number; epoch: number }>();
    const take = async (channel: string, epoch: number, after: string) => {
      const rows = (await first(channel, epoch, after)).filter((r) => r.sub !== "0");
      return { rows, seq: rows.at(-1)!.seq };
    };
    const subs = new Map<string, string>();
    for (const [i, channel] of channels.entries()) {
      const { id, epoch } = await subscribe(channel, query);
      if (i === 0) await subscribe(channel, beside);
      subs.set(channel, id);
      // Every first result before the next change: two may come apart, and a read ends with the first body there is.
      let { rows, seq } = await take(channel, epoch, "0");
      while (rows.length < (i === 0 ? 2 : 1)) {
        const more = await take(channel, epoch, seq);
        rows = [...rows, ...more.rows];
        seq = more.seq;
      }
      read.set(channel, { seq, n: 1, epoch });
      // Each one before has had one more result than the next.
      await rewrite(11, i);
      for (const [c, at] of read) {
        const got = await take(c, at.epoch, at.seq);
        const mine = got.rows.filter((r) => r.sub === subs.get(c));
        read.set(c, { seq: got.seq, n: at.n + mine.length, epoch: at.epoch });
      }
    }
    assert.ok(new Set([...read.values()].map((r) => r.n)).size > 20, "nearly every one has a number of its own");
    for (const [c, at] of read) await next(c, at.seq, 0, at.epoch);
    const before = await server();
    await rewrite(11, 25);
    const deadline = Date.now() + 20_000;
    let state = await server();
    while (state.undelivered_bytes < before.undelivered_bytes + KB100 && Date.now() < deadline) {
      await sleep(5);
      state = await server();
    }
    await sleep(100);
    state = await server();
    assert.ok(state.undelivered_bytes - before.undelivered_bytes < 2 * KB100, `one copy for 24 numbers: ${state.undelivered_bytes - before.undelivered_bytes} bytes`);
    const bodies = new Set<string>();
    for (const [c, at] of read) {
      const { rows } = await take(c, at.epoch, at.seq);
      const { n, continues, ...rest } = JSON.parse(rows.find((r) => r.sub === subs.get(c))!.body) as { n: number; continues?: boolean; digest: string };
      assert.equal(n, at.n + 1, "its own next number");
      assert.equal(typeof rest.digest, "string");
      assert.equal(continues === true, rows.length > 1 && rows[0]!.sub === subs.get(c), "what follows it on its channel");
      bodies.add(JSON.stringify(rest));
    }
    assert.equal(bodies.size, 1, "and the same body otherwise");
    for (const id of subs.values()) await sql.query("select kyber.unsubscribe($1)", [id]);
  });

  test("a result larger than a channel's budget still arrives, and one larger than shared memory is refused with the reason", { timeout: 300_000 }, async () => {
    const big = await sql.watch<{ body: string }>(`select repeat('x', ${20 * 1024 * 1024}) as body from things where id = 5`, []);
    assert.equal(big.data[0]!.body.length, 20 * 1024 * 1024);
    await big.close();
    await assert.rejects(async () => await sql.watch(`select repeat('x', ${70 * 1024 * 1024}) as body from things where id = 5`), /kyber\.delivery_memory/);
    // The worker went on.
    const after = await sql.watch<{ id: number }>("select id from things where id = 5", []);
    assert.deepEqual(after.data, [{ id: 5 }]);
    await after.close();
  });

  test("a client waiting for a position is answered while its own open transaction has WAL the worker can see only part of", { timeout: 120_000 }, async () => {
    const channel = "7700000009";
    const { epoch } = await subscribe(channel, "select id from things where id = 10");
    const after = (await first(channel, epoch)).at(-1)!.seq;
    const flushed = async (start: string, end: string) =>
      ((await admin.query<{ inside: boolean; past: boolean }>("select pg_current_wal_flush_lsn() > $1::pg_lsn and pg_current_wal_flush_lsn() < $2::pg_lsn as inside, pg_current_wal_flush_lsn() >= $2::pg_lsn as past", [start, end])) as [{ inside: boolean; past: boolean }])[0];
    // Another commit may flush the whole record before the WAL writer flushes part of it, and then there is nothing to prove: the transaction is made again, a few times at most.
    const again = new Error("flushed whole");
    let waited: number | undefined;
    for (let attempt = 0; attempt < 5 && waited === undefined; attempt++) {
      await sql
        .transaction(async (tx) => {
          const [{ pos }] = (await tx.query<{ pos: string }>("select kyber.position()::text as pos")) as [{ pos: string }];
          const [{ start }] = (await tx.query<{ start: string }>("select pg_current_wal_insert_lsn()::text as start")) as [{ start: string }];
          // One record many pages long, inserted and not flushed: the WAL writer flushes the pages it has filled, within its hibernation of 5 s, so the flush position comes to rest inside it, past the position this client waits for.
          await tx.query("select pg_logical_emit_message(true, 'kyber-test', repeat('x', 400000))");
          const [{ end }] = (await tx.query<{ end: string }>("select pg_current_wal_insert_lsn()::text as end")) as [{ end: string }];
          let state = await flushed(start, end);
          for (let i = 0; i < 400 && !state.inside && !state.past; i++) {
            await sleep(25);
            state = await flushed(start, end);
          }
          // Past it, the worker may have read the part flushed and flushed the rest itself, which is what this is about, and what it answers next is the same.
          if (!state.inside && !state.past) throw again;
          await sleep(300);
          const started = Date.now();
          let from = after;
          let processed = "0/0";
          let past = false;
          while (!past && Date.now() - started < 15_000) {
            const rows = await tx.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 15000, $3, $4::pg_lsn)", [channel, from, String(epoch), pos]);
            const last = rows.at(-1)!;
            assert.equal(last.sub, "-1");
            from = rows.at(-2)?.seq ?? from;
            processed = (JSON.parse(last.body) as { processed: string }).processed;
            past = ((await admin.query<{ past: boolean }>("select $1::pg_lsn >= $2::pg_lsn as past", [processed, pos])) as [{ past: boolean }])[0].past;
          }
          waited = Date.now() - started;
          assert.ok(past, `past the position: ${processed} for ${pos}`);
        })
        .catch((e) => {
          if (e !== again) throw e;
        });
    }
    assert.ok(waited !== undefined, "the WAL writer never flushed part of the record before a commit flushed all of it");
    assert.ok(waited < 5000, `answered in ${waited} ms`);
  });

  test("a client waiting for a position, while commits reach its own query without a pause, is answered once the worker gets there", { timeout: 120_000 }, async () => {
    const channel = "7700000011";
    const { epoch } = await subscribe(channel, "select id, body from things where id = 11");
    let from = (await first(channel, epoch)).at(-1)!.seq;
    let stop = false;
    let n = 0;
    const writing = (async () => {
      while (!stop) await sql.query("update things set body = $1 where id = 11", [`w${++n}`]);
    })();
    try {
      // Each pass writes a body to the channel: answered at the first one, the call would come back before the pass that takes in its ask, every time.
      // Twenty calls at least, and on until the writer has committed past twenty times, however fast the calls are answered.
      for (let i = 0; i < 20 || n <= 20; i++) {
        assert.ok(i < 2000, `the writer wrote ${n} times in ${i} calls`);
        const [{ pos }] = (await sql.query<{ pos: string }>("select kyber.position()::text as pos")) as [{ pos: string }];
        const rows = await sql.query<{ seq: string; sub: string; body: string }>("select seq::text, sub::text, body from kyber.next($1, $2, 30000, $3, $4::pg_lsn)", [channel, from, String(epoch), pos]);
        const last = rows.at(-1)!;
        assert.equal(last.sub, "-1");
        const { processed } = JSON.parse(last.body) as { processed: string };
        const [{ past }] = (await sql.query<{ past: boolean }>("select $1::pg_lsn >= $2::pg_lsn as past", [processed, pos])) as [{ past: boolean }];
        assert.ok(past, `call ${i + 1}, ${rows.length - 1} bodies: ${processed} for ${pos}`);
        from = rows.at(-2)?.seq ?? from;
      }
    } finally {
      stop = true;
      await writing;
    }
  });

  test("a subscription follows its transaction: rolled back it never was, and its first result shows what the commit wrote", async () => {
    const channel = "7700000002";
    const rollback = new Error("rolled back");
    await assert.rejects(
      sql.transaction(async (tx) => {
        await tx.query("select * from kyber.subscribe($1, 'select 1 as rolled_back')", [channel]);
        throw rollback;
      }),
      (e) => e === rollback,
    );
    await sql.transaction(async (tx) => {
      await tx.query("savepoint s");
      await tx.query("select * from kyber.subscribe($1, 'select 2 as to_savepoint')", [channel]);
      await tx.query("rollback to s");
      await tx.query("update things set body = 'in the transaction' where id = 6");
      await tx.query("select * from kyber.subscribe($1, 'select body from things where id = 6')", [channel]);
    });
    const epoch = (await server()).epoch;
    const rows = await first(channel, epoch);
    assert.equal(rows.length, 1, "one subscription was made");
    assert.deepEqual(JSON.parse(rows[0]!.body).rows, [["in the transaction"]]);
    assert.deepEqual(await next(channel, rows[0]!.seq, 100, epoch), []);
  });

  test("a request made while the worker is in a slow batch is answered, and one that fails says why on the channel", { timeout: 60_000 }, async () => {
    const channel = "7700000003";
    const slow = await subscribe(channel, "select count(*) from generate_series(1, 5000000) g, things where id = 7");
    const good = await subscribe(channel, "select id from things where id = 8");
    const bad = await subscribe(channel, "select from nowhere_at_all");
    const clock = await subscribe(channel, "select now()");
    const seen = new Map<string, Record<string, unknown>>();
    let after = "0";
    const deadline = Date.now() + 20_000;
    while (seen.size < 4 && Date.now() < deadline) {
      for (const r of await next(channel, after, 200, slow.epoch)) {
        // Each one's first: a rerun that changes nothing, as an autovacuum's ANALYZE causes, can follow it as an empty edit.
        if (!seen.has(r.sub)) seen.set(r.sub, JSON.parse(r.body));
        after = r.seq;
      }
    }
    assert.deepEqual(seen.get(good.id)!.rows, [["8"]]);
    assert.match(seen.get(bad.id)!.error as string, /nowhere_at_all/);
    assert.equal(seen.get(bad.id)!.code, "42P01");
    assert.match(seen.get(clock.id)!.error as string, /now/);
    assert.ok(seen.get(slow.id)!.rows);
    await sql.query("select kyber.unsubscribe($1)", [slow.id]);
    await sql.query("select kyber.unsubscribe($1)", [good.id]);
  });

  test("a role reads only its own channel, and its own use of the number has no bearing on another's", async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_delivery_other') then create role kyber_delivery_other; end if; end $$");
    await sql.query("grant usage on schema kyber to kyber_delivery_other");
    const channel = "7700000004";
    const mine = await subscribe(channel, "select 41 as answer");
    const rows = await first(channel, mine.epoch);
    await sql.transaction(async (tx) => {
      await tx.query("set local role kyber_delivery_other");
      const theirs = await tx.query<{ sub: string; body: string }>("select sub::text, body from kyber.next($1, 0, 10, $2)", [channel, String(mine.epoch)]);
      assert.ok(theirs.every((r) => r.sub === "0"), "another role reads none of its bodies");
      await tx.query("select from kyber.next($1, $2, 10, $3)", [channel, rows[0]!.seq, String(mine.epoch)]);
    });
    assert.deepEqual((await next(channel, "0", 10, mine.epoch)).map((r) => r.seq), [rows[0]!.seq], "nor acknowledges them");
    await sql.query("select kyber.unsubscribe($1)", [mine.id]);
  });

  test("a reader begun as watch() resolves sees every change since initialData, even one in the reply that held it", async () => {
    await sql.query("create table if not exists early (id int primary key, v int)");
    await sql.query("truncate early");
    await sql.query("insert into early values (1, 1)");
    let release!: () => void;
    const paused = new Promise<void>((r) => (release = r));
    faults.listen = () => paused;
    const client = new Postgres(db, { max: 4 });
    try {
      const reruns = (await server()).reruns;
      const watching = client.watch<{ id: number; v: number }>("select id, v from early order by id", []);
      for (let i = 0; i < 100 && (await server()).reruns === reruns; i++) await sleep(50);
      await sql.query("insert into early values (2, 2)");
      const [{ pos }] = (await sql.query<{ pos: string }>("select kyber.position()::text as pos")) as [{ pos: string }];
      for (let i = 0; i < 100 && (await sql.query("select 1 where ((kyber.server()::json)->>'processed')::pg_lsn >= $1::pg_lsn", [pos])).length === 0; i++) await sleep(50);
      release();
      const live = await watching;
      const reader = new Reader(live);
      await live.sync();
      assert.deepEqual(live.initialData, [{ id: 1, v: 1 }]);
      assert.deepEqual(live.data, [{ id: 1, v: 1 }, { id: 2, v: 2 }]);
      await reader.next();
      assert.equal((await reader.next(2000)).events.length, 1, "the change in the reply with the first result reached the reader");
      await live.close();
    } finally {
      release();
      faults.listen = undefined;
      await client.end();
    }
  });

  test("a worker that ended holds nothing, and kyber.server() says so", async () => {
    const mine = await subscribe("7700000098", "select 43 as answer");
    await first("7700000098", mine.epoch);
    assert.ok((await server()).subscriptions > 0);
    const [{ pid }] = (await sql.query<{ pid: number }>("select (kyber.server()::json->>'worker')::int as pid")) as [{ pid: number }];
    await sql.query("select pg_terminate_backend($1)", [pid]);
    let state = await server();
    for (let i = 0; i < 100 && (state as State & { worker: number }).worker === pid; i++) {
      await sleep(50);
      state = await server();
    }
    assert.equal(state.subscriptions, 0);
    assert.equal(state.queries, 0);
  });

  test("a role that names thousands of channels pushes out its own, not another role's", async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_delivery_many') then create role kyber_delivery_many; end if; end $$");
    await sql.query("grant usage on schema kyber to kyber_delivery_many");
    const channel = "7700000099";
    const mine = await subscribe(channel, "select 42 as answer");
    const rows = await first(channel, mine.epoch);
    await sql.transaction(async (tx) => {
      await tx.query("set local role kyber_delivery_many");
      await tx.query("select count(*) from generate_series(8000000001, 8000005000) g, lateral (select * from kyber.next(g, 0, 0, $1)) n", [String(mine.epoch)]);
    });
    assert.deepEqual(await next(channel, rows[0]!.seq, 10, mine.epoch), [], "it still holds its lease");
    await sql.query("select kyber.unsubscribe($1)", [mine.id]);
  });

  test("a channel silent past its lease gives its place in a full table to a new one, which counts as no eviction, and a client that comes back by subscribing makes its live queries again", { timeout: 240_000 }, async () => {
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_delivery_many') then create role kyber_delivery_many; end if; end $$");
    await sql.query("grant usage on schema kyber to kyber_delivery_many");
    // A subscription this test goes on reading, for the worker: a read names its channel only while one runs.
    const channel = "7700000097";
    const mine = await subscribe(channel, "select 44 as answer");
    let after = (await first(channel, mine.epoch)).at(-1)!.seq;
    const expired: string[] = [];
    const read = async (wait: number) => {
      const rows = await next(channel, after, wait, mine.epoch);
      for (const r of rows) if (JSON.parse(r.body).expired === true) expired.push(r.body);
      if (rows.length > 0 && rows.at(-1)!.seq !== "0") after = rows.at(-1)!.seq;
    };
    /** Names `count` channels from `from`, each by one read, as another role. */
    const name = (from: number, count: number) =>
      sql.transaction(async (tx) => {
        await tx.query("set local role kyber_delivery_many");
        await tx.query("select count(*) from generate_series($1::int8, $2::int8) g, lateral (select * from kyber.next(g, 0, 0, $3)) n", [String(from), String(from + count - 1), String(mine.epoch)]);
      });
    // A client with a live query that stops reading here, as a paused process does: its channel is one of those that lose their place below.
    await sql.query("create table if not exists kept (id int primary key, v int not null)");
    await sql.query("truncate kept");
    await sql.query("insert into kept values (1, 1)");
    const client = new Postgres(db, { max: 4 });
    let resume!: () => void;
    const paused = new Promise<void>((r) => (resume = r));
    try {
      const live = await client.watch<{ id: number; v: number }>("select id, v from kept order by id", []);
      let parked!: () => void;
      const stopped = new Promise<void>((r) => (parked = r));
      faults.listen = () => (parked(), paused);
      // Its listener is waiting in kyber.next: that call returns with this edit, and the next waits here.
      await sql.query("update kept set v = 2 where id = 1");
      await stopped;
      // More channels than the table holds, each read once: their clients are gone from here on.
      await name(8100000001, 5000);
      // A lease is 60 seconds.
      for (const until = Date.now() + 61_500; Date.now() < until; ) await read(1000);
      const before = await server();
      await name(8200000001, 4000);
      assert.equal((await server()).evictions, before.evictions, "each took the place of a channel that was lost already");
      // The table over again, so that every place is a channel's inside its lease: a new one then takes a client's, and that counts.
      await name(8300000001, 4096);
      const full = await server();
      await name(8400000001, 10);
      assert.equal((await server()).evictions, full.evictions + 10, "each took a channel from its client");
      await read(10);
      assert.deepEqual(expired, [], "and the channel that went on reading kept its lease");

      // The client's channel is in no place now, its live query dropped with its lease, and no read of its own has said so. The first thing it says to the server is another subscription, which gives the channel a place again: nothing in the table remembers that it had one.
      const subscriptions = (await server()).subscriptions;
      const watching = client.watch<{ answer: number }>("select 45 as answer", []);
      for (let i = 0; i < 200 && (await server()).subscriptions === subscriptions; i++) await sleep(50);
      faults.listen = undefined;
      resume();
      const other = await watching;
      await sql.query("update kept set v = 3 where id = 1");
      // With no sync(), whose reply would name the new lease too: a live query nobody asks after hears of the change by itself.
      for (const until = Date.now() + 30_000; live.data[0]?.v !== 3 && Date.now() < until; ) await sleep(50);
      assert.deepEqual(live.data, [{ id: 1, v: 3 }], "the live query it held was made again");
      await live.sync({ timeout: 30_000 });
      assert.deepEqual(live.data, [{ id: 1, v: 3 }]);
      assert.equal(live.repairCount, 0, "nothing was wrong with the stream");
      await other.close();
      await live.close();
    } finally {
      resume();
      await client.end();
    }
    await sql.query("select kyber.unsubscribe($1)", [mine.id]);
  });

  test("a subscription runs only as a role the caller could SET ROLE to, one that exists, and a live query cannot call kyber's functions", async () => {
    const [{ v }] = (await sql.query<{ v: number }>("select current_setting('server_version_num')::int as v")) as [{ v: number }];
    await sql.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_delivery_member') then create role kyber_delivery_member; end if; if not exists (select from pg_roles where rolname = 'kyber_delivery_secret') then create role kyber_delivery_secret; end if; end $$");
    await sql.query("grant usage on schema kyber to kyber_delivery_member");
    await assert.rejects(async () => await sql.query("select * from kyber.subscribe(7700000005, 'select 1', null, null, 99999::oid::regrole)"), /role with OID 99999 does not exist/);
    if (v >= 160000) {
      await sql.query("grant kyber_delivery_secret to kyber_delivery_member with set false, inherit false");
      await assert.rejects(
        sql.transaction(async (tx) => {
          await tx.query("set local role kyber_delivery_member");
          await tx.query("select * from kyber.subscribe(7700000005, 'select 1', null, null, 'kyber_delivery_secret')");
        }),
        /permission to subscribe as role/,
      );
    }
    // Each would have the worker wait on itself, or reads what changes with no write.
    for (const [channel, text] of [
      ["7700000006", "select * from kyber.next(1, 0, 2147483647, 0)"],
      ["7700000007", "select kyber.position()"],
      ["7700000008", "select kyber.server()"],
      ["7700000010", "select kyber.log_standby_snapshot()"],
    ] as const) {
      const { id, epoch } = await subscribe(channel, text);
      const rows = await first(channel, epoch);
      assert.equal(rows[0]!.sub, id, text);
      assert.match(JSON.parse(rows[0]!.body).error, /cannot call kyber's own functions/, text);
    }
  });
});
