// The reserve: an ordered LIMIT's window that a change leaves short takes the rows just past it, which the run before read
// and kept as their keys and sort values, each read again under its key at the change's snapshot, rather than running again.
// Which statements keep one, that a window filled from it delivers what a run delivers, every event and every row object
// alike, and that whatever it cannot show sends the statement to a run. A database of its own, so that the worker's counters
// count these tests alone.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, faultsTest, liveSkip, onRing, probationBuilt, restartWorker, sameAsRun, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Server = { reruns: number; deltas: number; delta_checks: number; delta_mismatches: number; delta_revalidations: number; probation_passes: number; probation_failures: number; off_path: number };
type Row = { id: number };
type Client = Pick<Postgres, "watch" | "query">;

describe("the reserve past an ordered LIMIT's window", { skip }, () => {
  const name = "kyber_test_reserve";
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
  };
  /** Whether the worker reads commits from a patched Postgres's commit ring, where no window keeps a reserve and a window left short runs. */
  let ring = false;
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    ring = await onRing(sql);
    await sql.query(`alter database ${name} set kyber.delta_check_seconds = 1`);
    // What these tests count is the path's own: no change is run on probation, nor checked in spare time, but where a test asks.
    await sql.query(`alter database ${name} set kyber.delta_probation = 0`);
    await sql.query(`alter database ${name} set kyber.delta_scrub_share = 0`);
    await sql.query(`alter database ${name} set kyber.rerun_max_share = 25`);
    await sql.query(`do $$ begin if not exists (select from pg_roles where rolname = 'kyber_reserve_reader') then create role kyber_reserve_reader; end if; end $$`);
    await sql.query("grant usage on schema public to kyber_reserve_reader");
  });
  after(async () => {
    try {
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  let tables = 0;
  /** A table of its own: `id`, a score `k` (id × 10) and `v`, under an index of the score and the key, the order every window here reads in. */
  const table = async (rows = 2000, columns = "") => {
    const t = `reserve_${++tables}`;
    // No autovacuum: its message makes a classification stale, which costs one run.
    await sql.query(`create table ${t} (id int primary key, k int not null, v int not null default 0${columns}) with (autovacuum_enabled = false)`);
    await sql.query(`create index ${t}_k on ${t} (k, id)`);
    await sql.query(`insert into ${t} (id, k) select g, g * 10 from generate_series(1, ${rows}) g`);
    await sql.query(`analyze ${t}`);
    return t;
  };
  /**
   * A client whose queries may return one row more than `window`: a run of one may not read past it, so it keeps no reserve, and a change that leaves its window short runs, as every window's did before the reserve. Its statements are another's with a comment before them: one statement's queries that differ only in their limits share a run where both need one, and a query run with its control would show nothing.
   */
  const capped = (window: number) => new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": String(window + 1) } as never });
  const stock = "/* stock */ ";

  /**
   * What a write cost, once every result reflects it. A cache invalidation the worker took in costs each statement it reaches one run before it applies changes again, and a check of a result an invalidation met adds a run of its own, each counted: a run may stand for a delta then and only then, one for each it counted.
   */
  const costs = async (lives: { sync(): Promise<unknown> }[], write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
    await Promise.all(lives.map((l) => l.sync()));
    const a = await server();
    await write();
    await Promise.all(lives.map((l) => l.sync()));
    const b = await server();
    const got = { reruns: b.reruns - a.reruns, deltas: b.deltas - a.deltas };
    const [extra, lost] = [got.reruns - cost.reruns, cost.deltas - got.deltas];
    if (extra > 0 && extra <= b.delta_revalidations - a.delta_revalidations && lost >= 0 && lost <= extra) return;
    assert.deepEqual(got, cost, what);
  };
  const delta = { reruns: 0, deltas: 1 };
  const rerun = { reruns: 1, deltas: 0 };

  /**
   * A live query whose events are kept as a consumer gets them: each event's fields, and each row object's identity, numbered in the order the query first showed it (its first result's rows, then each event's), so that two queries over the same rows compare object for object.
   */
  const traced = async (client: Client, text: string) => {
    if (client !== sql) text = stock + text;
    const ids = new Map<object, number>();
    const id = (row: object | undefined) => (row === undefined ? null : (ids.get(row) ?? (ids.set(row, ids.size + 1), ids.size)));
    let events: unknown[] = [];
    const on = (e: { row: object; previous?: object; txids: string[] }) => {
      const { txids: _, ...rest } = e;
      events.push({ ...rest, objects: [id(e.row), id(e.previous)] });
    };
    const live = await client.watch<Row>(text, [], { key: (r: Row) => r.id, onAdded: on, onChanged: on, onRemoved: on } as never);
    for (const row of live.data as object[]) id(row);
    return {
      live,
      take: () => {
        const out = events;
        events = [];
        return out;
      },
    };
  };
  type Traced = Awaited<ReturnType<typeof traced>>;
  /** Asserts each pair's last events agree, and that each query holds what a run returns now. */
  const agree = async (pairs: [Traced, Traced, string][], what: string) => {
    for (const [path, run, text] of pairs) {
      await Promise.all([path.live.sync(), run.live.sync()]);
      assert.deepEqual(path.take(), run.take(), `${what}: ${text}: the events and row objects a run delivers`);
      await sameAsRun(path.live.data, sql, text, `${what}: ${text}: a fresh run's`);
      assert.equal(path.live.repairCount, 0, `${what}: no repair`);
    }
  };

  test("a window a change leaves short runs once, then takes each row it lacks from the rows just past it, until they run out and a run reads past it again", async () => {
    const t = await table();
    const text = `select id, k, v from ${t} order by k, id limit 200`;
    const live = await sql.watch<Row>(text, [], { key: (r) => r.id });
    const step = async (write: () => PromiseLike<unknown>, cost: { reruns: number; deltas: number }, what: string) => {
      await costs([live], write, cost, what);
      await sameAsRun(live.data, sql, text, `${what}: a fresh run's`);
    };
    const fill = ring ? rerun : delta;
    let next = 1;
    const demote = () => sql.query(`update ${t} set k = k + 1000000 where id = ${next++}`);
    await step(() => sql.query(`update ${t} set v = v + 1 where id = 5`), delta, "a row in the window changed");
    // The first row to leave finds nothing kept past the window: a run, which from then on reads 32 rows past a window of 200.
    await step(demote, rerun, "the first row to leave");
    for (let i = 1; i <= 32; i++) await step(demote, fill, `a row left, and reserve row ${i} took its place`);
    await step(demote, rerun, "a row left with the reserve spent");
    for (let i = 1; i <= 32; i++) await step(demote, fill, `a row left, and row ${i} of the next reserve took its place`);
    // Rows that go, rather than move, and several at once.
    await step(() => sql.query(`delete from ${t} where id = ${next++}`), rerun, "a row deleted with the reserve spent");
    await step(() => sql.query(`delete from ${t} where id in (${next++}, ${next++}, ${next++})`), ring ? rerun : delta, "three rows deleted at once");
    assert.equal(live.repairCount, 0);
    assert.equal(live.data.length, 200);
    await live.close();
  });

  test("a window of 2,048 that loses eight rows at a time keeps 512 rows past it, and one under 128 rows keeps none", async () => {
    const t = await table(4000);
    const wide = `select id, k from ${t} order by k, id limit 2048`;
    const live = await sql.watch<Row>(wide, [], { key: (r) => r.id });
    let next = 1;
    const demote = (n: number) => () => sql.query(`update ${t} set k = k + 1000000 where id between ${next} and ${(next += n) - 1}`);
    // The first change that leaves it eight short runs, and that run reads 512 rows past it: 64 more changes like it.
    await costs([live], demote(8), rerun, "eight rows left");
    for (let i = 1; i <= 64; i++) await costs([live], demote(8), ring ? rerun : delta, `eight rows left, ${i} of 64 filled from the reserve`);
    await costs([live], demote(8), rerun, "eight rows left with the reserve spent");
    await sameAsRun(live.data, sql, wide, "a fresh run's");
    await live.close();

    const small = `select id, k from ${t} order by k, id limit 127`;
    const smallLive = await sql.watch<Row>(small, [], { key: (r) => r.id });
    for (let i = 1; i <= 3; i++) await costs([smallLive], demote(1), rerun, `a window of 127, row ${i} left`);
    await sameAsRun(smallLive.data, sql, small, "a fresh run's");
    await smallLive.close();
  });

  test("each event a filled window delivers, and each row object it hands over, is what a run would deliver, with the score shown or not", { timeout: 300_000 }, async () => {
    const t = await table(5000);
    // A window of 620, which keeps 128 rows past it.
    const n = 620;
    const shown = `select id, k, v from ${t} order by k, id limit ${n}`;
    // A score the result does not show: a row that moves within the window is no change a client sees, and a run says nothing of it, so a fill that would place one runs instead.
    const hidden = `select id, v from ${t} order by k, id limit ${n}`;
    const control = capped(n);
    try {
      const pairs: [Traced, Traced, string][] = [];
      for (const text of [shown, hidden]) pairs.push([await traced(sql, text), await traced(control, text), text]);
      const a = await server();
      const steps = 96;
      for (let i = 0; i < steps; i++) {
        const old = await sql.query<{ id: number; k: number }>(`select id, k from ${t} order by k, id limit ${n + 200}`);
        const at = (j: number) => old[j]!;
        const ids = (from: number, to: number) => old.slice(from, to).map((r) => r.id).join(", ");
        const code = i % 16;
        const statements = [`update ${t} set k = k + 1000000 where id in (${ids(0, code === 0 ? 1 : 3)})`];
        // Alongside the rows that leave: a row in the window changed, moved within it, moved past it, a row from past the window moved into it, rows the reserve holds changed, moved and deleted, and a new row among them.
        if (code === 2) statements.push(`update ${t} set v = v + 1 where id = ${at(300).id}`);
        if (code === 3) statements.push(`update ${t} set k = ${at(n - 20).k + 1} where id = ${at(10).id}`);
        if (code === 4) statements.push(`update ${t} set k = ${at(20).k - 1} where id = ${at(n + 10).id}`);
        if (code === 5) statements.push(`update ${t} set k = ${at(300).k + 1} where id = ${at(300).id}`);
        if (code === 6) statements.push(`update ${t} set k = k + 1 where id in (${ids(100, 112)})`);
        if (code === 7) statements.push(`update ${t} set v = v + 1 where id = ${at(n + 30).id}`);
        if (code === 8) statements.push(`update ${t} set k = ${at(n - 1).k - 3} where id = ${at(n + 7).id}`);
        if (code === 9) statements.push(`update ${t} set k = ${at(n + 2).k + 1} where id = ${at(17).id}`);
        if (code === 10) statements[0] = `delete from ${t} where id in (${ids(0, 3)})`;
        if (code === 11) statements[0] = `update ${t} set k = k + 1000000 where id in (${ids(120, 150)})`;
        if (code === 12) statements.push(`delete from ${t} where id = ${at(n + 40).id}`);
        if (code === 13) statements.push(`insert into ${t} (id, k) values (${100000 + i}, ${at(n + 50).k + 1})`);
        if (code === 14) statements.push(`update ${t} set k = ${at(n + 190).k + 1} where id = ${at(n + 60).id}`);
        if (code === 15) statements.push(`update ${t} set k = ${at(n + 80).k + 1} where id = ${at(n + 5).id}`);
        await sql.transaction(async (tx) => {
          for (const s of statements) await tx.query(s);
        });
        await agree(pairs, `step ${i + 1} (${statements.join("; ")})`);
      }
      // Every step leaves each window short, which the controls fill by a run: only a window filled from its reserve counts a delta.
      const b = await server();
      assert.ok(ring || b.deltas - a.deltas >= steps, `windows filled from their reserves: ${b.deltas - a.deltas} over ${steps} steps of two queries, and ${b.reruns - a.reruns} runs`);
      for (const [path, run] of pairs) await Promise.all([path.live.close(), run.live.close()]);
    } finally {
      await control.end();
    }
  });

  test("a row the reserve brought into the window is watched by its key: it leaves, goes, changes and moves as a row a run brought in would", async () => {
    const t = await table();
    const text = `select id, k, v from ${t} order by k, id limit 200`;
    const control = capped(200);
    try {
      const pairs: [Traced, Traced, string][] = [[await traced(sql, text), await traced(control, text), text]];
      const write = async (statement: string, what: string) => {
        await sql.query(statement);
        await agree(pairs, what);
      };
      const a = await server();
      for (let id = 1; id <= 6; id++) await write(`update ${t} set k = k + 1000000 where id = ${id}`, `row ${id} left`);
      // Rows 201 to 205 came from the reserve. The run that read them knew their scores, so the range it read covers them where they were, but a row that moves past every score that run read is reached only by its key.
      await write(`update ${t} set k = k + 1000000 where id = 201`, "a filled row left the window, past everything the run read");
      await write(`delete from ${t} where id = 202`, "a filled row deleted");
      await write(`update ${t} set v = v + 7 where id = 203`, "a filled row changed in place");
      await write(`update ${t} set k = 1 where id = 204`, "a filled row moved to the front");
      await write(`update ${t} set k = k + 2000000 where id in (204, 205)`, "two filled rows left at once");
      await write(`update ${t} set k = 205 where id = 205`, "and one came back");
      await write(`update ${t} set k = k + 1000000 where id = 7`, "a row left after them");
      const b = await server();
      // Eleven of the steps leave the path's window as a change on it, nine of them filled from the reserve.
      assert.ok(ring || b.deltas - a.deltas >= 11, `the window took its rows from the reserve: ${b.deltas - a.deltas} deltas`);
      for (const [path, run] of pairs) await Promise.all([path.live.close(), run.live.close()]);
    } finally {
      await control.end();
    }
  });

  test("a throttled window that loses several rows within a tick takes them all from the reserve at once, and runs where the reserve has too few", async () => {
    const t = await table();
    const text = `select id, k, v from ${t} order by k, id limit 200`;
    const live = await sql.watch<Row>(text, [], { key: (r) => r.id, throttle: 250 });
    let next = 1;
    const demote = () => sql.query(`update ${t} set k = k + 1000000 where id = ${next++}`);
    await costs([live], demote, rerun, "the first row to leave");
    /** What `n` rows leaving in quick commits cost, which the throttle takes in a turn or a few. */
    const burst = async (n: number) => {
      const a = await server();
      for (let i = 0; i < n; i++) await demote();
      await live.sync();
      const b = await server();
      await sameAsRun(live.data, sql, text, `${n} rows left within a tick or so: a fresh run's`);
      return { reruns: b.reruns - a.reruns, deltas: b.deltas - a.deltas, revalidations: b.delta_revalidations - a.delta_revalidations };
    };
    const five = await burst(5);
    if (!ring) assert.ok(five.reruns <= five.revalidations && five.deltas >= 1, `five rows left in a few turns, each filled from the reserve: ${JSON.stringify(five)}`);
    // 27 rows are left past the window, and 40 leave it.
    const forty = await burst(40);
    assert.ok(forty.reruns >= 1, `forty rows left, more than the reserve holds: ${JSON.stringify(forty)}`);
    assert.equal(live.repairCount, 0);
    assert.equal(live.data.length, 200);
    await live.close();
  });

  test("scores and keys of eight bytes read backward, NULL scores last, tied scores, and columns of text, booleans and times", async () => {
    const t = `reserve_${++tables}`;
    await sql.query(`create table ${t} (id bigint primary key, k bigint, name text, active boolean not null default true, at timestamptz not null default '2026-01-01') with (autovacuum_enabled = false)`);
    await sql.query(`create index ${t}_k on ${t} (k, id)`);
    // 240 rows with a score, ten to each, and 60 with none, which sort last read forward and first read backward.
    await sql.query(`insert into ${t} (id, k, name) select g, case when g <= 240 then g / 10 end, 'n' || g from generate_series(1, 300) g`);
    await sql.query(`analyze ${t}`);
    const forward = `select id, k, name, active, at from ${t} order by k, id limit 200`;
    const backward = `select id, k, name from ${t} order by k desc, id desc limit 150`;
    const controls = [capped(200), capped(150)];
    try {
      const pairs: [Traced, Traced, string][] = [
        [await traced(sql, forward), await traced(controls[0]!, forward), forward],
        [await traced(sql, backward), await traced(controls[1]!, backward), backward],
      ];
      const write = async (statement: string, what: string) => {
        await sql.query(statement);
        await agree(pairs, what);
      };
      const a = await server();
      // Each step deletes each window's first row, a commit apiece, and changes the name of a row tied with others: read forward, the reserve runs into the rows with no score, and read backward, the window runs out of them.
      for (let i = 0; i < 70; i++) {
        await write(`delete from ${t} where id = (select id from ${t} order by k, id limit 1)`, `step ${i + 1}: the forward window lost its first row`);
        await write(`delete from ${t} where id = (select id from ${t} order by k desc, id desc limit 1)`, `step ${i + 1}: the backward window lost its first row`);
        await write(`update ${t} set name = name || '.' where id = (select max(id) from ${t} where k = ${(i % 18) + 4})`, `step ${i + 1}: a tied row renamed`);
      }
      await write(`update ${t} set k = null where id in (select id from ${t} where k is not null order by k, id limit 2)`, "two rows lost their scores");
      await write(`update ${t} set active = false, at = '2026-06-01' where id in (select id from ${t} order by k, id limit 3)`, "booleans and times changed");
      const b = await server();
      // The controls run at each of the 140 deletions: the windows the reserve fills ran at fewer than half of theirs.
      assert.ok(ring || b.reruns - a.reruns < 140 + 70, `the windows took their rows from the reserve: ${b.reruns - a.reruns} runs`);
      for (const [path, run] of pairs) await Promise.all([path.live.close(), run.live.close()]);
    } finally {
      await Promise.all(controls.map((c) => c.end()));
    }
  });

  test("writers at once, and a transaction open on rows the reserve holds while the window takes them, give what a run returns", { timeout: 120_000 }, async () => {
    const t = await table(4000);
    const text = `select id, k, v from ${t} order by k, id limit 200`;
    const live = await sql.watch<Row>(text, [], { key: (r) => r.id });
    await sql.query(`update ${t} set k = k + 1000000 where id = 1`);
    await live.sync();
    // A transaction changes rows the reserve holds and deletes one, and holds them; meanwhile rows leave the window one commit at a time, taking those rows in as they were.
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    let opened!: () => void;
    const open = new Promise<void>((r) => (opened = r));
    const pending = sql.transaction(async (tx) => {
      await tx.query(`update ${t} set v = v + 100 where id between 202 and 206`);
      await tx.query(`delete from ${t} where id = 207`);
      await tx.query(`update ${t} set k = 3 where id = 208`);
      await tx.query(`insert into ${t} (id, k) values (90000, 2015)`);
      opened();
      await held;
    });
    await open;
    for (let id = 2; id <= 12; id++) {
      await sql.query(`update ${t} set k = k + 1000000 where id = ${id}`);
      await live.sync();
      await sameAsRun(live.data, sql, text, `row ${id} left with the transaction open`);
    }
    release();
    await pending;
    await live.sync();
    await sameAsRun(live.data, sql, text, "the transaction committed");
    // Four writers, each moving its own rows out of the window, past it, and back into it.
    const writer = async (w: number) => {
      for (let i = 0; i < 25; i++) {
        const [row] = await sql.query<{ id: number }>(`select id from ${t} where id % 4 = ${w} and k < 1000000 order by k, id limit 1 offset ${i % 3}`);
        if (i % 5 === 4) await sql.query(`update ${t} set k = ${10 + i} where id = ${row!.id}`);
        else await sql.query(`update ${t} set k = k + 1000000 where id = ${row!.id}`);
      }
    };
    const a = await server();
    await Promise.all([0, 1, 2, 3].map(writer));
    await live.sync();
    await sameAsRun(live.data, sql, text, "four writers at once");
    // Checks hold what the path built against runs: none may differ.
    for (let now = a, deadline = Date.now() + 30_000; now.delta_checks === a.delta_checks && Date.now() < deadline; await sleep(100)) now = await server();
    await sql.query(`update ${t} set v = v + 1 where id = (select id from ${t} order by k, id limit 1)`);
    await live.sync();
    const b = await server();
    if (!ring) assert.ok(b.delta_checks > a.delta_checks, "checks ran");
    assert.equal(b.delta_mismatches, a.delta_mismatches, "no check found a difference");
    assert.equal(live.repairCount, 0);
    await live.close();
  });

  test("kyber.max_result_rows and kyber.max_result_bytes: a run reads past the window only as far as the row cap lets it, counts none of those rows against the byte cap, and never fails for them", async () => {
    const t = await table();
    const text = `select id, k from ${t} order by k, id limit 200`;
    let next = 1;
    const demote = () => sql.query(`update ${t} set k = k + 1000000 where id = ${next++}`);
    for (const [cap, fills] of [[232, true], [231, false], [200, false]] as const) {
      const client = new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": String(cap) } as never });
      try {
        const live = await client.watch<Row>(text, [], { key: (r) => r.id });
        await costs([live], demote, rerun, `a cap of ${cap}: the first row to leave`);
        for (let i = 1; i <= 3; i++) await costs([live], demote, fills && !ring ? delta : rerun, `a cap of ${cap}: row ${i} left`);
        await sameAsRun(live.data, sql, text, `a cap of ${cap}: a fresh run's`);
        await live.close();
      } finally {
        await client.end();
      }
    }
    // A run the cap stops fails as it always has.
    const tight = new Postgres(db, { max: 2, connection: { "kyber.max_result_rows": "199" } as never });
    try {
      await assert.rejects(tight.watch(text, []), (e) => e instanceof LiveError && /max_result_rows/.test(e.message));
    } finally {
      await tight.end();
    }

    // Rows of about 110 bytes: 200 fit under 24kB, and the 232 a run reads for a window of 200 would not, were they the result's.
    const padded = await table(2000, ", pad text not null default repeat('x', 100)");
    const window = `select id, k, pad from ${padded} order by k, id limit 200`;
    const bytes = new Postgres(db, { max: 2, connection: { "kyber.max_result_bytes": "24kB" } as never });
    try {
      await assert.rejects(bytes.watch(`select id, k, pad from ${padded} order by k, id limit 232`, []), (e) => e instanceof LiveError && /max_result_bytes/.test(e.message));
      const live = await bytes.watch<Row>(window, [], { key: (r) => r.id });
      let gone = 1;
      const leave = () => sql.query(`update ${padded} set k = k + 1000000 where id = ${gone++}`);
      await costs([live], leave, rerun, "a byte cap: the first row to leave");
      for (let i = 1; i <= 3; i++) await costs([live], leave, ring ? rerun : delta, `a byte cap: row ${i} left`);
      await sameAsRun(live.data, sql, window, "a byte cap: a fresh run's");
      assert.equal(live.repairCount, 0);
      await live.close();
    } finally {
      await bytes.end();
    }
  });

  test("row-level security, an index dropped and made again, a score retyped and TRUNCATE: a run reads past the window only where the plan and the table let it, and the window takes rows from the reserve only while they are the rows just past it", { timeout: 120_000 }, async () => {
    const t = await table();
    await sql.query(`grant select on ${t} to kyber_reserve_reader`);
    const text = `select id, k, v from ${t} order by k, id limit 200`;
    const reader = sql.as({ role: "kyber_reserve_reader" });
    const live = await reader.watch<Row>(text, [], { key: (r) => r.id });
    const fresh = async (what: string) => {
      await live.sync();
      assert.deepEqual(live.data, await reader.query(text), `${what}: a fresh run's, as the role`);
      assert.equal(live.repairCount, 0, `${what}: no repair`);
    };
    const demote = () => sql.query(`update ${t} set k = k + 1000000 where id = (select id from ${t} where k < 1000000 order by k, id limit 1)`);
    const fill = ring ? rerun : delta;
    /** Two rows leave: the first runs unless the run since the statement changed read past the window already, and the second takes its row from the reserve. */
    const refills = async (what: string) => {
      await demote();
      await fresh(`${what}: a row left`);
      await costs([live], demote, fill, `${what}: a row filled from the reserve`);
      await fresh(`${what}: a row filled from the reserve`);
    };
    await costs([live], demote, rerun, "the first row to leave");
    await costs([live], demote, fill, "a row filled from the reserve");
    // A policy: the role sees even scores alone, and a run under it reads no further than its window.
    await sql.query(`create policy even on ${t} using (k % 20 = 0)`);
    await sql.query(`alter table ${t} enable row level security`);
    await fresh("row-level security enabled");
    for (let i = 1; i <= 3; i++) {
      await costs([live], () => sql.query(`update ${t} set k = k + 1000000 where id = (select id from ${t} where k % 20 = 0 order by k, id limit 1)`), rerun, `under the policy, row ${i} left`);
      await fresh(`under the policy, row ${i} left`);
    }
    await sql.query(`alter table ${t} disable row level security`);
    await sql.query(`drop policy even on ${t}`);
    await fresh("row-level security disabled");
    await refills("with no policy");
    // With no index of the score and the key: the rows the reserve holds are still the rows just past the window, and what reaches them reaches the query, so the window takes what is left of them. Then a run sorts, and reads no further than its window.
    await sql.query(`drop index ${t}_k`);
    await fresh("the index dropped");
    for (let i = 1; ; i++) {
      const a = await server();
      await demote();
      await fresh(`with no index, row ${i} left`);
      if ((await server()).reruns > a.reruns) break;
      assert.ok(i < 32, "a run once the reserve was spent");
    }
    for (let i = 1; i <= 3; i++) {
      await costs([live], demote, rerun, `with no index and no reserve, row ${i} left`);
      await fresh(`with no index and no reserve, row ${i} left`);
    }
    await sql.query(`create index ${t}_k on ${t} (k, id)`);
    await sql.query(`analyze ${t}`);
    await fresh("the index made again");
    await refills("the index made again");
    // A score of eight bytes is one a reserve keeps too.
    await sql.query(`alter table ${t} alter column k type bigint`);
    await sql.query(`analyze ${t}`);
    await fresh("the score retyped");
    await refills("the score retyped");
    await costs([live], () => sql.query(`truncate ${t}`), rerun, "TRUNCATE");
    await fresh("TRUNCATE");
    await sql.query(`insert into ${t} (id, k) select g, g * 10 from generate_series(1, 400) g`);
    await fresh("the table filled again");
    await refills("the table filled again");
    await live.close();
  });

  test("statements the reserve leaves alone run where a change leaves their windows short, as before", async () => {
    const t = await table(2000, ", owner int not null default 0, t text");
    await sql.query(`update ${t} set owner = id % 3, t = 'x' || id`);
    await sql.query(`create view ${t}_v as select * from ${t}`);
    await sql.query(`analyze ${t}`);
    const texts = [
      `select id, k from ${t} where owner = 1 order by k, id limit 200`, // a filter
      `select id, k from ${t} order by k limit 200`, // no key to break ties
      `select k, v from ${t} order by k, id limit 200`, // a key the result does not show
      `select id, k + 0 as k from ${t} order by k, id limit 200`, // an expression
      `select id, k, upper(t) as t from ${t} order by k, id limit 200`, // a function
      `select id, k from ${t} order by k, id limit 200 offset 1`, // an OFFSET
      `select id, k from ${t} order by k, id fetch first 200 rows with ties`, // ties
      `select id, k from ${t}_v order by k, id limit 200`, // a view
    ];
    const lives = await Promise.all(texts.map((text) => sql.watch<Row>(text, [], { key: (r: Record<string, unknown>) => (r.id ?? r.k) as number })));
    for (let i = 0; i < 6; i++) {
      await sql.query(`update ${t} set k = k + 1000000 where id = (select id from ${t} where owner = ${i % 3} order by k, id limit 1)`);
      await Promise.all(lives.map((l) => l.sync()));
      for (const [j, text] of texts.entries()) await sameAsRun(lives[j]!.data, sql, text, `step ${i + 1}: ${text}`);
    }
    await Promise.all(lives.map((l) => l.close()));
  });

  test("the probation runs hold filled windows to runs at the same snapshot, where a build has it", async () => {
    const probation = await probationBuilt(admin);
    const t = await table();
    const text = `select id, k, v from ${t} order by k, id limit 200`;
    if (probation) await admin.query(`alter database ${name} set kyber.delta_probation = 64`);
    await restartWorker(admin, name);
    try {
      const live = await sql.watch<Row>(text, [], { key: (r) => r.id });
      const a = await server();
      for (let id = 1; id <= 20; id++) {
        await sql.query(`update ${t} set k = k + 1000000 where id = ${id}`);
        await live.sync();
        await sameAsRun(live.data, sql, text, `row ${id} left`);
      }
      const b = await server();
      assert.equal(b.probation_failures, a.probation_failures, "every fill agreed with its run");
      if (probation && !ring) assert.ok(b.probation_passes - a.probation_passes >= 19, `the fills were held to runs: ${b.probation_passes - a.probation_passes} passes`);
      await live.close();
    } finally {
      if (probation) await admin.query(`alter database ${name} set kyber.delta_probation = 0`);
      await restartWorker(admin, name);
    }
  });

  // A wrong value in a row the reserve brought in is the path's own bug, which only the check can find: a build for tests plants one in a probe's text.
  faultsTest("a row a fill brought in built wrong is found by the check, repaired, and its statement runs from then on", { timeout: 60_000 }, async () => {
    const t = await table(2000, ", t text");
    await sql.query(`update ${t} set t = 'x' || id`);
    const text = `select id, k, t from ${t} order by k, id limit 200`;
    const live = await sql.watch<Row & { t: string }>(text, [], { key: (r) => r.id });
    await costs([live], () => sql.query(`update ${t} set k = k + 1000000 where id = 1`), rerun, "the first row to leave");
    if (ring) {
      // On the commit ring no run reads past the window, so no row comes from a reserve to be built wrong: each row that leaves runs.
      for (let id = 2; id <= 4; id++) await costs([live], () => sql.query(`delete from ${t} where id = ${id}`), rerun, `on the commit ring, row ${id} deleted`);
      await sameAsRun(live.data, sql, text, "on the commit ring, a fresh run's");
      await live.close();
      return;
    }
    await admin.query(`alter database ${name} set kyber.delta_faults = 1`);
    await restartWorker(admin, name);
    try {
      // Rows deleted: a probe of a key with no row builds no text, so the planted fault waits for the row the reserve brings in.
      await live.sync();
      await costs([live], () => sql.query(`delete from ${t} where id = 2`), rerun, "the first row to leave in the new worker");
      const a = await server();
      await costs([live], () => sql.query(`delete from ${t} where id = 3`), delta, "a row filled from the reserve, built wrong");
      assert.equal(live.data.at(-1)!.t, `x${live.data.at(-1)!.id}~`, "the planted fault: the row filled in is not the row");
      const deadline = Date.now() + 20_000;
      let b = await server();
      while (b.delta_mismatches === a.delta_mismatches && Date.now() < deadline) {
        await sleep(100);
        b = await server();
      }
      assert.equal(b.delta_mismatches - a.delta_mismatches, 1, "the check found it");
      assert.equal(b.off_path - a.off_path, 1, "and took the statement off the path");
      await live.sync();
      await sameAsRun(live.data, sql, text, "the run that followed repaired it");
      await costs([live], () => sql.query(`update ${t} set k = k + 1000000 where id = 4`), rerun, "off the path, a row that leaves runs");
      await live.close();
    } finally {
      await admin.query(`alter database ${name} reset kyber.delta_faults`);
      await restartWorker(admin, name);
    }
  });
});
