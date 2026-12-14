import assert from "node:assert/strict";
import net from "node:net";
import { test } from "node:test";
import { type LiveQuery } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { faults } from "../src/live.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

test("list and count handlers read the same publication across independent subscriptions", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_list");
    await db.query("create table pub_list(id integer primary key)");
    const observations: [number, number][] = [];
    let together = false;
    const read = () => {
      if (together) observations.push([list.data.length, count.data[0]!.n]);
    };
    const list = await db.watch<{ id: number }>("select id from pub_list order by id", [], { onValue: read });
    const count = await db.watch<{ n: number }>("select count(*)::int as n from pub_list", [], { onValue: read });
    // Only a shared snapshot promises agreement. Distinguish it from two consecutive
    // snapshots in a single read without depending on the worker's scheduling.
    let first = true;
    faults.body = (_, body) => {
      if (first) together = body.continues === true;
      first = body.continues !== true;
      return body;
    };
    for (let i = 1; i <= 50; i++) {
      await db.query("insert into pub_list values ($1)", [i]);
      await Promise.all([list.sync(), count.sync()]);
    }
    assert.ok(observations.length > 0);
    for (const [length, n] of observations) assert.equal(length, n);
    await Promise.all([list.close(), count.close()]);
  } finally {
    faults.body = undefined;
    await db.end();
  }
});

test("the first handler sees every handle of the snapshot, even across next pages", { skip }, async () => {
  const db = new Postgres(url!, { max: 8 });
  try {
    await db.query("drop table if exists pub_page");
    await db.query("create table pub_page(v integer)");
    await db.query("insert into pub_page values (0)");
    const handles: LiveQuery<{ v: number }[]>[] = [];
    const seen: number[] = [];
    // One worker query, more independent subscriptions than a read takes, and two handles
    // on the last subscription. Every one of them is in the same publication by construction.
    const watch = (share: boolean) => db.watch<{ v: number }>("select v from pub_page", [], {
      share,
      onValue() {
        if (!seen.length) seen.push(...handles.map((h) => h.data[0]!.v));
      },
    });
    for (let i = 0; i < 10; i++) handles.push(...await Promise.all(Array.from({ length: 100 }, () => watch(false))));
    handles.push(...await Promise.all([watch(true), watch(true)]));
    await db.query("update pub_page set v=1");
    await handles[0]!.sync();
    assert.equal(seen.length, handles.length);
    assert.equal(seen.filter((n) => n !== 1).length, 0);
    await Promise.all(handles.map((h) => h.close()));
  } finally {
    await db.end();
  }
});

test("a list and its count, and both sides of transfers in a single live statement", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_accounts");
    await db.query("create table pub_accounts(id integer primary key, balance integer)");
    await db.query("insert into pub_accounts values (1,0), (2,100)");
    type Summary = { ids: number[]; n: number; debit: number; credit: number };
    const seen: Summary[] = [];
    const live = await db.watch<Summary>(`
      select array(select id from pub_accounts where balance > 0 order by id) as ids,
             (select count(*)::int from pub_accounts where balance > 0) as n,
             (select balance from pub_accounts where id = 1) as debit,
             (select balance from pub_accounts where id = 2) as credit`, [], {
      onValue: (rows) => seen.push(rows[0]!),
    });
    for (let i = 1; i <= 100; i++) {
      const [row] = await db.query<{ x: string }>("update pub_accounts set balance = balance + case id when 1 then 1 else -1 end returning pg_current_xact_id()::text as x");
      await live.awaitTxId(row!.x);
      assert.equal(live.data[0]!.debit, i);
    }
    assert.equal(seen.length, 100);
    for (const row of seen) {
      assert.equal(row.ids.length, row.n);
      assert.equal(row.debit + row.credit, 100);
    }
    await live.close();
  } finally {
    await db.end();
  }
});

test("a transaction that writes two tables reaches both queries' handles before either handler runs", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_left, pub_right");
    await db.query("create table pub_left(id integer primary key, n integer)");
    await db.query("create table pub_right(id integer primary key, n integer)");
    await db.query("insert into pub_left values (1, 0)");
    await db.query("insert into pub_right values (1, 0)");
    const seen: [string, number, number][] = [];
    let together = false;
    const read = (side: string) => () => {
      if (together) seen.push([side, left.data[0]!.n, right.data[0]!.n]);
    };
    const left = await db.watch<{ n: number }>("select n from pub_left where id = 1", [], { onValue: read("left") });
    const right = await db.watch<{ n: number }>("select n from pub_right where id = 1", [], { onValue: read("right") });
    // A batch can end between the two queries (a slow run makes one expensive), and then
    // each has its own snapshot. Check the publications whose bodies share one.
    let first = true;
    faults.body = (_, body) => {
      if (first) together = body.continues === true;
      first = body.continues !== true;
      return body;
    };
    for (let i = 1; i <= 30; i++) {
      const x = await db.transaction(async (tx) => {
        await tx.query("update pub_left set n = $1 where id = 1", [i]);
        await tx.query("update pub_right set n = $1 where id = 1", [i]);
        return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
      });
      await Promise.all([left.awaitTxId(x), right.awaitTxId(x)]);
    }
    // Each handler, on either side, read both handles' data from the same commit.
    assert.ok(seen.length >= 2);
    for (const [side, l, r] of seen) assert.equal(l, r, `the ${side} handler saw ${l} beside ${r}`);
    await Promise.all([left.close(), right.close()]);
  } finally {
    faults.body = undefined;
    await db.end();
  }
});

test("a batch that ends between a commit's queries still brings them to their client together (KYBER_FAULTS)", { skip }, async (t) => {
  const db = new Postgres(url!, { max: 4 });
  const [{ setting, name }] = (await db.query<{ setting: string | null; name: string }>("select current_setting('kyber.batch_faults', true) as setting, current_database() as name")) as [{ setting: string | null; name: string }];
  if (setting === null) {
    await db.end();
    return t.skip("kyber was built without -DKYBER_FAULTS, which ends batches early for this");
  }
  try {
    await db.query("drop table if exists pub_a, pub_b, pub_c");
    for (const table of ["pub_a", "pub_b", "pub_c"]) {
      await db.query(`create table ${table}(id integer primary key, n integer)`);
      await db.query(`insert into ${table} values (1, 0)`);
    }
    // Every batch ends after one run, so each of a commit's three queries is in a batch of its own unless they join.
    // The worker reads the setting as it starts.
    await db.query(`alter database "${name}" set kyber.batch_faults = 1`);
    await db.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database() and backend_type = 'kyber worker'");
    for (let i = 0; i < 100 && (await db.query("select 1 from pg_replication_slots where database = current_database() and active")).length > 0; i++) await new Promise((r) => setTimeout(r, 50));
    const seen: number[][] = [];
    const handles: LiveQuery<{ n: number }[]>[] = [];
    const read = () => seen.push(handles.map((h) => h.data[0]!.n));
    for (const table of ["pub_a", "pub_b", "pub_c"]) handles.push(await db.watch<{ n: number }>(`select n from ${table} where id = 1`, [], { onValue: read }));
    seen.length = 0;
    for (let i = 1; i <= 20; i++) {
      const x = await db.transaction(async (tx) => {
        for (const table of ["pub_a", "pub_b", "pub_c"]) await tx.query(`update ${table} set n = $1 where id = 1`, [i]);
        return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
      });
      await Promise.all(handles.map((h) => h.awaitTxId(x)));
    }
    assert.equal(seen.length, 60);
    for (const values of seen) assert.ok(values.every((v) => v === values[0]), `a handler saw ${values.join(", ")}`);
    await Promise.all(handles.map((h) => h.close()));
  } finally {
    await db.query(`alter database "${name}" reset kyber.batch_faults`);
    await db.end();
  }
});

test("a commit the batch's catch-up brought to some of its queries still reaches their client together (KYBER_FAULTS)", { skip, timeout: 120_000 }, async (t) => {
  const admin = new Postgres(url!, { max: 1 });
  const name = "kyber_test_together";
  try {
    const [{ setting }] = (await admin.query<{ setting: string | null }>("select current_setting('kyber.snapshot_pause', true) as setting")) as [{ setting: string | null }];
    if (setting === null) return t.skip("kyber was built without -DKYBER_FAULTS, which has the pause and the early ends this needs");
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    // Each batch stops before its snapshot, so a commit made then reaches its queries through the batch's catch-up, after the batch made its list;
    // and ends after one run, so the others take their turns in it only by joining. None is put off by its share, which would hold the others back with it.
    // The worker reads the settings as it starts.
    for (const each of ["kyber.snapshot_pause = 1000", "kyber.batch_faults = 1", "kyber.delta_path = off", "kyber.rerun_max_share = 100"]) await admin.query(`alter database ${name} set ${each}`);
    const db = new Postgres(Object.assign(new URL(url!), { pathname: `/${name}` }).href, { max: 4 });
    try {
      await db.query("create extension kyber");
      const tables = ["tg_x", "tg_a", "tg_b", "tg_c"];
      for (const table of tables) {
        await db.query(`create table ${table} (id int primary key, n int not null)`);
        await db.query(`insert into ${table} values (1, 0)`);
      }
      const seen: number[][] = [];
      const handles: LiveQuery<{ n: number }[]>[] = [];
      const read = () => seen.push(handles.map((h) => h.data[0]!.n));
      for (const table of tables) handles.push(await db.watch<{ n: number }>(`select n from ${table} where id = 1`, [], { onValue: read }));
      /** Until the worker stops before a batch's snapshot. */
      const paused = async () => {
        for (let i = 0; i < 1000; i++) {
          const [row] = await admin.query<{ query: string }>(`select query from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker' and wait_event = 'PgSleep'`);
          if (/^kyber\.snapshot_pause \d+$/.test(row?.query ?? "")) return;
          await sleep(10);
        }
        assert.fail("the worker never stopped before a batch's snapshot");
      };
      // A commit to the first table alone: the batch that runs its query stops before its snapshot.
      await db.query("update tg_x set n = 1 where id = 1");
      await paused();
      // One made during that stop, to all four: the snapshot shows it, and only the catch-up brings it to the last three.
      const x = await db.transaction(async (tx) => {
        for (const table of tables) await tx.query(`update ${table} set n = 2 where id = 1`);
        return (await tx.query<{ x: string }>("select pg_current_xact_id()::text as x"))[0]!.x;
      });
      await Promise.all(handles.map((h) => h.awaitTxId(x)));
      assert.deepEqual(handles.map((h) => h.data[0]!.n), [2, 2, 2, 2]);
      for (const values of seen) assert.ok(!values.includes(2) || values.every((v) => v === 2), `a handler saw ${values.join(", ")}`);
      await Promise.all(handles.map((h) => h.close()));
    } finally {
      await db.end();
    }
  } finally {
    await dropWithWorker(admin, name);
    await admin.end();
  }
});

test("a live query with together: false delivers a commit without waiting for a slower one, and shares with none that waits", { skip }, async () => {
  const db = new Postgres(url!, { max: 4 });
  try {
    await db.query("drop table if exists pub_apart");
    await db.query("create table pub_apart(id integer primary key, n integer)");
    await db.query("insert into pub_apart values (1, 0)");
    // A run of a millisecond or more, which kyber.rerun_max_share puts off for nine times as long: the commits below come faster.
    const slow = "select max(a.n) as n from pub_apart a, generate_series(1, 30000) g where a.id = 1 and g > 0";
    const cheap = "select n from pub_apart where id = 1";
    const ahead: number[] = [];
    let medium!: LiveQuery<{ n: number }[]>;
    const fast = await db.watch<{ n: number }>(cheap, [], {
      together: false,
      onValue: (rows) => {
        if (rows[0]!.n > medium.data[0]!.n) ahead.push(rows[0]!.n);
      },
    });
    medium = await db.watch<{ n: number }>(slow, []);
    const queries = async () => ((await db.query<{ n: number }>("select (kyber.server()::jsonb->>'queries')::int as n")) as [{ n: number }])[0].n;
    const before = await queries();
    // The same statement, waiting: a query of its own in the worker.
    const waits = await db.watch<{ n: number }>(cheap, []);
    assert.equal(await queries(), before + 1);
    for (let i = 1; i <= 20; i++) {
      const [{ x }] = (await db.query<{ x: string }>("with w as (update pub_apart set n = $1 where id = 1 returning 1) select pg_current_xact_id()::text as x from (select count(*) from w) c", [i])) as [{ x: string }];
      await fast.awaitTxId(x);
    }
    const [{ x }] = (await db.query<{ x: string }>("select pg_current_xact_id()::text as x")) as [{ x: string }];
    await Promise.all([medium.awaitTxId(x), waits.awaitTxId(x)]);
    assert.ok(ahead.length > 0, "the cheap query never delivered a commit before the slow one");
    assert.deepEqual([fast.data, medium.data, waits.data], [[{ n: 20 }], [{ n: 20 }], [{ n: 20 }]]);
    await Promise.all([fast.close(), medium.close(), waits.close()]);
    // For every live query of a client, by the setting on its connections.
    const apart = new Postgres(url!, { max: 2, connection: { "kyber.deliver_together": "off" } });
    try {
      const seen: number[] = [];
      let other!: LiveQuery<{ n: number }[]>;
      const one = await apart.watch<{ n: number }>(cheap, [], {
        onValue: (rows) => {
          if (rows[0]!.n > other.data[0]!.n) seen.push(rows[0]!.n);
        },
      });
      other = await apart.watch<{ n: number }>(slow, []);
      for (let i = 21; i <= 40; i++) {
        const [{ x }] = (await db.query<{ x: string }>("with w as (update pub_apart set n = $1 where id = 1 returning 1) select pg_current_xact_id()::text as x from (select count(*) from w) c", [i])) as [{ x: string }];
        await one.awaitTxId(x);
      }
      assert.ok(seen.length > 0, "with the setting off on its connections, the cheap query never delivered a commit before the slow one");
      await Promise.all([one.close(), other.close()]);
    } finally {
      await apart.end();
    }
  } finally {
    await db.end();
  }
});

test("queries on one client whose results are the same text receive it once, and each has its own copy", { skip }, async () => {
  // The server's bytes to the watching client, counted on the way.
  const target = new URL(url!);
  let received = 0;
  const counter = net.createServer({ noDelay: true }, (client) => {
    const server = net.connect({ port: Number(target.port || 5432), host: target.hostname, noDelay: true });
    client.on("data", (d) => server.write(d));
    server.on("data", (d: Buffer) => {
      received += d.length;
      client.write(d);
    });
    const end = () => {
      client.destroy();
      server.destroy();
    };
    client.on("close", end).on("error", end);
    server.on("close", end).on("error", end);
  });
  await new Promise<void>((resolve) => counter.listen(0, "127.0.0.1", resolve));
  const counted = new URL(url!);
  counted.hostname = "127.0.0.1";
  counted.port = String((counter.address() as net.AddressInfo).port);
  const db = new Postgres(url!, { max: 2 });
  const watcher = new Postgres(counted.toString(), { max: 2 });
  try {
    await db.query("drop table if exists pub_same");
    await db.query("create table pub_same(id integer primary key, title text not null)");
    await db.query("insert into pub_same select g, repeat('x', 2000) from generate_series(1, 3) g");
    // Forty statements with a parameter each, so forty subscriptions: thirty whose results are the same and ten whose are not.
    const text = "select id, title from pub_same where id <= $2 and $1::int >= 0 order by id";
    let heard = 0;
    let wake = () => {};
    const handles = await Promise.all(
      Array.from({ length: 40 }, (_, i) =>
        watcher.watch<{ id: number; title: string }>(text, [i, i < 30 ? 3 : 2], {
          onValue() {
            heard++;
            wake();
          },
        }),
      ),
    );
    const check = async () => {
      const all = await db.query<{ id: number; title: string }>("select id, title from pub_same order by id");
      for (const [i, h] of handles.entries()) assert.deepEqual(h.data, all.slice(0, i < 30 ? 3 : 2), `query ${i}`);
    };
    // Every row, then one row of all forty, then one row of the thirty only: each a commit whose changes are the same for every query it reaches.
    // Each with the bytes of the rows it changes, sent to every query it reaches.
    const writes: [string, number, number][] = [
      ["update pub_same set title = repeat('y', 2000)", 40, 30 * 3 * 2000 + 10 * 2 * 2000],
      ["update pub_same set title = repeat('z', 2000) where id = 1", 40, 40 * 2000],
      ["update pub_same set title = repeat('w', 2000) where id = 3", 30, 30 * 2000],
    ];
    for (const [write, reached, each] of writes) {
      heard = 0;
      const all = new Promise<void>((resolve) => (wake = () => heard === reached && resolve()));
      const before = received;
      const x = (await db.query<{ x: string }>(`with w as (${write} returning 1) select pg_current_xact_id()::text as x`))[0]!.x;
      await all;
      const bytes = received - before;
      // Shared, a body goes once for each batch the forty run in: a slow server's batch stops at its time cap partway through them, and the rest run in the next.
      assert.ok(bytes < each / 4, `${write} took ${bytes} bytes, against ${each} sent to every query`);
      await Promise.all(handles.map((h) => h.awaitTxId(x)));
      await check();
    }
    // A handle's rows are its own.
    handles[0]!.data[0]!.title = "mine";
    assert.notEqual(handles[1]!.data[0]!.title, "mine");
    await Promise.all(handles.map((h) => h.close()));
  } finally {
    await watcher.end();
    await db.end();
    counter.close();
  }
});

test("queries whose first results are the same text, then a commit that changes one: the others hold what they held", { skip }, async () => {
  const db = new Postgres(url!, { max: 2 });
  const watcher = new Postgres(url!, { max: 2 });
  try {
    await db.query("drop table if exists pub_apart");
    await db.query("create table pub_apart(id integer primary key, title text not null)");
    await db.query("insert into pub_apart select g, 't' || g from generate_series(1, 3) g");
    // Twenty results of the same three rows, started together so that one publication can carry them all as one.
    const text = "select id, title from pub_apart where id <= 3 or id = $1 order by id";
    const handles = await Promise.all(Array.from({ length: 20 }, (_, i) => watcher.watch<{ id: number; title: string }>(text, [100 + i])));
    // A held result another query's edits had changed would fail its digest at its next edits, and be run again: no repair.
    const check = async (what: string) => {
      for (const [i, h] of handles.entries()) {
        assert.deepEqual(h.data, await db.query(text, [100 + i]), `${what}: query ${100 + i}`);
        assert.equal(h.repairCount, 0, `${what}: query ${100 + i} needed no repair`);
      }
    };
    await check("first results");
    // A row only the first query reads, then a change to it, then one every query reads.
    for (const [write, what] of [
      ["insert into pub_apart values (100, 'only the first')", "a row comes into one"],
      ["update pub_apart set title = 'changed' where id = 100", "it changes in that one"],
      ["update pub_apart set title = 'all' where id = 2", "a row of every one changes"],
      ["delete from pub_apart where id = 100", "the one's row goes"],
    ] as const) {
      const x = (await db.query<{ x: string }>(`with w as (${write} returning 1) select pg_current_xact_id()::text as x`))[0]!.x;
      await Promise.all(handles.map((h) => h.awaitTxId(x)));
      await check(what);
    }
    await Promise.all(handles.map((h) => h.close()));
  } finally {
    await watcher.end();
    await db.end();
  }
});
