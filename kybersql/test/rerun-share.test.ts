// kyber.rerun_max_share: after a run, a live query is put off by (100 - share) / share times what the run took, and the worker
// waits that long, to the microsecond, not to the next whole millisecond that WaitLatch counts (wait_latch in
// extension/src/worker.c). One whose runs take under 1 ms waits only while another query waits for the worker (share_waived),
// which limits.test.ts tests. A database of its own, whose settings each test sets and whose worker it restarts to take them.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, restartWorker, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Server = { preloaded: boolean; reruns: number; deltas: number; run_ms: number; run_wait_ms: number; probe_ms: number; probe_wait_ms: number };

describe("kyber.rerun_max_share", { skip }, () => {
  const name = "kyber_test_rerun_share";
  const at = () => Object.assign(new URL(url!), { pathname: `/${name}` }).href;
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(at(), { max: 4 });
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
  /** The database's settings, then a worker that takes them. */
  const settings = async (values: Record<string, string>) => {
    for (const [k, v] of Object.entries(values)) await admin.query(`alter database ${name} set ${k} = '${v}'`);
    await restartWorker(admin, name);
  };
  const pct = (xs: number[], p: number) => [...xs].sort((a, b) => a - b)[Math.min(xs.length - 1, Math.floor(xs.length * p))]!;

  before(async () => {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    await sql.query("create extension kyber");
    // Off the delta path: what each test counts is runs, and the expensive statement's probes would stand in for some of them.
    await admin.query(`alter database ${name} set kyber.delta_path = off`);
    await sql.query("create table t (id int primary key, v int not null)");
    await sql.query("insert into t select g, 0 from generate_series(1, 100) g");
    await sql.query("vacuum analyze t");
  });
  after(async () => {
    try {
      await sql.end();
      await dropWithWorker(admin, name);
    } finally {
      await admin.end();
    }
  });

  /**
   * Pairs of writes to a cheap live query, the second made as soon as the first's delivery has come, while another
   * connection reads how long that delivery's run put the query off for. The second's run waits for that, so its delivery
   * comes that long after the first's, plus its own run: what it comes later than that is how far the worker's wait overran
   * what was charged, plus the difference between the two deliveries' own journeys to the client, which the median cancels.
   * The worker's own figures, so that the only time the client measures is the overrun. Up to `count` pairs, until `enough`
   * second writes have landed inside the wait: a runner whose writes come back slowly lands few, 30 of 250 once on an
   * assertion build, where 200 of 250 land on a quick one.
   */
  const pairs = async (count: number, row: number, enough = Infinity, text = `select v from t where id = ${row}`) => {
    let latest = -1;
    let want = Infinity;
    let wake: (() => void) | undefined;
    const reader = new Postgres(at(), { max: 1 });
    const live = await sql.watch<{ v: number }>(text, [], {
      onValue: (rows) => {
        latest = rows[0]!.v;
        if (latest >= want) wake?.();
      },
    });
    try {
      const write = async () => {
        const [w] = (await sql.query<{ v: number }>("update t set v = v + 1 where id = $1 returning v", [row])) as [{ v: number }];
        const ack = performance.now();
        want = w.v;
        if (latest < want) await new Promise<void>((r) => (wake = r));
        wake = undefined;
        return { ack, seen: performance.now() };
      };
      const read = async () => JSON.parse(((await reader.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as Server;
      for (let i = 0; i < 20; i++) await write();
      const excess: number[] = [];
      const waits: number[] = [];
      let missed = 0;
      for (let i = 0; i < count && waits.length < enough; i++) {
        const s0 = await server();
        const first = await write();
        const [s1, second] = await Promise.all([read(), write()]);
        const s2 = await server();
        const wait = s1.run_wait_ms - s0.run_wait_ms;
        // One run each, read between them, and the second write in before three quarters of the first's wait had passed, so that the wait held it.
        if (s1.reruns - s0.reruns !== 1 || s2.reruns - s1.reruns !== 1 || second.ack - first.seen > 0.75 * wait) {
          missed++;
          continue;
        }
        waits.push(wait);
        excess.push(second.seen - first.seen - wait - (s2.run_ms - s1.run_ms));
      }
      return { excess, waits, missed };
    } finally {
      await live.close();
      await reader.end();
    }
  };

  test("a query's wait is the size it was charged, never rounded up to a millisecond", { timeout: 180_000 }, async (t) => {
    // The second write's commit must wake the worker, which marks the query dirty and waits for its time. Not preloaded, no
    // backend wakes it: from Postgres 16 a flush does, through the condition variable a logical walsender waits on, which only
    // max_wal_senders above 0 broadcasts; otherwise the worker finds the commit at its next look, every 10 ms.
    const [{ v, senders }] = (await sql.query<{ v: number; senders: number }>("select current_setting('server_version_num')::int as v, current_setting('max_wal_senders')::int as senders")) as [{ v: number; senders: number }];
    if (!(await server()).preloaded && (v < 160000 || senders === 0)) return t.skip("not preloaded, the worker finds a commit by looking every 10 ms, not when it lands");
    // At 50 percent a run of some 3 ms puts its query off by as long, which the next write lands inside: a run of 1 ms or
    // more, which the share holds back with no other query waiting, and one of 3 stays above that where the machine speeds up
    // once it is measured. WaitLatch counts whole milliseconds: waiting in them, rounded up, the worker slept to the next
    // millisecond, and a delivery the wait held came up to 1 ms after the wait was over. The timer ends it on time, but for its
    // own lateness and the worker's waiting for a core: on an M1 Max under load, 0.33 to 0.38 ms at the median with the timer
    // and 1.1 to 1.4 ms without it.
    await settings({ "kyber.rerun_max_share": "50" });
    const { excess, waits, missed } = await pairs(1500, 2, 100, await calibrate(2, 3));
    const what = `${excess.length} waits of ${pct(waits, 0.5).toFixed(3)} ms at the median overran by ${pct(excess, 0.5).toFixed(3)} ms at the median and ${pct(excess, 0.9).toFixed(3)} ms at the 90th percentile; ${missed} second writes missed the wait`;
    t.diagnostic(what);
    assert.ok(excess.length >= 40, `enough second writes landed inside the wait: ${what}`);
    // A query the share let through, as it does one whose runs take under 1 ms, would show no overrun at all.
    assert.ok(pct(waits, 0.5) >= 1, `the share held it back: ${what}`);
    assert.ok(pct(excess, 0.5) < 0.7, `no wait overran to the next millisecond: ${what}`);
  });

  /** A statement over t's row `row` that takes about `target` ms, by a generate_series bound, as kybersql/bench/commit-to-event.ts calibrates. */
  const calibrate = async (row: number, target: number) => {
    const text = (n: number) => `select count(*)::int as n, max(t.v) as v from t, generate_series(1, ${n}) g where t.id = ${row} and g > 0`;
    const cost = async (n: number) => {
      const times: number[] = [];
      for (let i = 0; i < 5; i++) {
        const rows = (await sql.query<{ "QUERY PLAN": string }>(`explain (analyze, timing off) ${text(n)}`)) as { "QUERY PLAN": string }[];
        times.push(Number(/Execution Time: ([\d.]+)/.exec(rows.at(-1)!["QUERY PLAN"])![1]));
      }
      return pct(times, 0.5);
    };
    let n = 10_000;
    for (let i = 0; i < 6; i++) n = Math.max(100, Math.round((n * target) / Math.max(await cost(n), 0.05)));
    return text(n);
  };

  /**
   * An expensive live query under constant writes, which do not wait for it, for `ms`: how much of that time its runs took,
   * and how many it had. `client` subscribes it.
   */
  const constant = async (client: Postgres, text: string, row: number, ms: number) => {
    const live = await client.watch(text, []);
    try {
      await live.sync({ timeout: 30_000 });
      const a = await server();
      const started = performance.now();
      while (performance.now() - started < ms) {
        await sql.query("update t set v = v + 1 where id = $1", [row]);
        await sleep(1);
      }
      const b = await server();
      const wall = performance.now() - started;
      const runs = b.reruns - a.reruns;
      return { wall, runs, spent: b.run_ms - a.run_ms + (b.probe_ms - a.probe_ms), mean: runs > 0 ? (b.run_ms - a.run_ms) / runs : 0 };
    } finally {
      await live.close();
    }
  };

  test("an expensive query under constant writes is held to its share", { timeout: 300_000 }, async (t) => {
    const text = await calibrate(10, 5);
    await settings({ "kyber.rerun_max_share": "10" });
    const { wall, runs, spent, mean } = await constant(sql, text, 10, 2000);
    // 10 percent of the clock, and a run at each end of the window, one charged before it and one whose charge falls after:
    // with half as much again, since a run a loaded machine stalls past twice the last one's and 10 ms is charged only that
    // (charge_rerun). A query not held to its share would take most of the window.
    const bound = 1.5 * (0.1 * wall + 2 * mean);
    const what = `${runs} runs of ${mean.toFixed(2)} ms took ${spent.toFixed(1)} ms of ${wall.toFixed(0)} ms (${((100 * spent) / wall).toFixed(1)}%)`;
    t.diagnostic(what);
    assert.ok(runs >= 2, `it ran: ${what}`);
    assert.ok(spent <= bound, `at most ${bound.toFixed(1)} ms: ${what}`);
  });
});
