// Who may start a live query, and what one role's live queries may cost the others. Every login role may by default; a lock-down is Postgres's own grant, REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC and a GRANT to the roles that may, and a superuser bounds a role's reruns with kyber.rerun_timeout and kyber.rerun_max_share set for it. Needs kyber in the test database; the dump needs the test server's pg_dump on this machine.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { bindir, dropWithWorker, liveSkip, Reader } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const dumps = skip ? false : existsSync(`${await bindir(url!)}/pg_dump`);
const name = "kyber_test_lockdown";
const restored = "kyber_test_lockdown_restored";
const role = (s: string) => `kyberlock_${s}`;
const [APP, APP2, OTHER, IDENT, INHERITS, NOINHERIT, SLOW] = ["app", "app2", "other", "ident", "inherits", "noinherit", "slow"].map(role) as [string, string, string, string, string, string, string];
const roles = [INHERITS, NOINHERIT, APP, APP2, OTHER, IDENT, SLOW];
const subscribe = "kyber.subscribe(bigint, text, text[], text[], regrole)";
const refused = (who: string, fn = "subscribe") => (e: unknown) =>
  e instanceof LiveError && e.message.includes(`permission denied for kyber.${fn}()`) && e.message.includes(`GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber TO ${who}`);

describe("who may start a live query", { skip }, () => {
  const at = (db: string, user?: string) => Object.assign(new URL(url!), { pathname: `/${db}`, ...(user ? { username: user } : {}) }).href;
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(at(name), { max: 3 });
  const clients = new Map<string, Postgres>();
  const as = (r: string, db = name) => {
    const k = `${db}/${r}`;
    if (!clients.has(k)) clients.set(k, new Postgres(at(db, r), { max: 3 }));
    return clients.get(k)!;
  };
  const drop = async () => {
    for (const db of [name, restored]) await dropWithWorker(admin, db);
    for (const r of roles) await admin.query(`drop role if exists ${r}`);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    for (const r of [APP, APP2, OTHER, INHERITS, SLOW]) await admin.query(`create role ${r} login`);
    await admin.query(`create role ${NOINHERIT} login noinherit`);
    await admin.query(`create role ${IDENT}`);
    await admin.query(`grant ${IDENT} to ${APP}`);
    await admin.query(`grant ${APP} to ${INHERITS}, ${NOINHERIT}`);
    await sql.query("create extension kyber");
    await sql.query("create table notes (id int primary key, owner text not null)");
    await sql.query(`insert into notes values (1, '${APP}'), (2, '${IDENT}'), (3, '${OTHER}'), (4, '${APP2}'), (5, '${SLOW}')`);
    await sql.query("alter table notes enable row level security");
    await sql.query("create policy mine on notes using (owner = current_user)");
    await sql.query(`grant select on notes to public`);
    await sql.query("create function nap(seconds float8) returns int language plpgsql as $$ declare slept text; begin slept := pg_sleep(seconds)::text; return 1; end $$");
    // The lock-down.
    await sql.query("revoke execute on all functions in schema kyber from public");
    await sql.query(`grant execute on all functions in schema kyber to ${APP}, ${APP2}, ${SLOW}`);
  });
  after(async () => {
    try {
      await Promise.all([...clients.values()].map((c) => c.end()));
      await sql.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  const mine = "select current_user::text as who, id from notes order by id";

  test("a role the grant leaves out is refused, told what to grant, and its queries go on", async () => {
    await assert.rejects(as(OTHER).watch(mine), refused(OTHER));
    assert.deepEqual(await as(OTHER).query(mine), [{ who: OTHER, id: 3 }]);
  });

  test("a granted role's live query runs as that role, and follows its writes", async () => {
    const live = await as(APP).watch<{ who: string; id: number }>(mine);
    try {
      assert.deepEqual(live.data, [{ who: APP, id: 1 }]);
      await sql.query(`insert into notes values (11, '${APP}'), (12, '${OTHER}')`);
      await live.sync();
      assert.deepEqual(live.data, [{ who: APP, id: 1 }, { who: APP, id: 11 }]);
    } finally {
      await live.close();
    }
  });

  test("through db.as(), the right counted is the role that calls kyber.subscribe, and the query runs as the other", async () => {
    // The granted role, as one with no grant of its own.
    const live = await as(APP).as({ role: IDENT }).watch<{ who: string; id: number }>(mine);
    assert.deepEqual(live.data, [{ who: IDENT, id: 2 }]);
    await live.close();
    // A role that may SET ROLE to the granted one, without inheriting its rights: refused, as SET ROLE first would not be.
    await assert.rejects(as(NOINHERIT).as({ role: APP }).watch(mine), refused(NOINHERIT));
    // A role that inherits the grant has it.
    const inherited = await as(INHERITS).watch<{ who: string; id: number }>(mine);
    assert.deepEqual(inherited.data, []);
    await inherited.close();
  });

  test("revoked, a role's live queries end with the reason, another's go on, and a grant lets it start again", async () => {
    const lost = new Reader(await as(APP2).watch<{ who: string; id: number }>(mine));
    const kept = await as(APP).watch<{ who: string; id: number }>(mine);
    await lost.next();
    await sql.query(`revoke execute on function ${subscribe} from ${APP2}`);
    await assert.rejects(
      async () => {
        for (;;) await lost.next(5000);
      },
      (e) => e instanceof LiveError && e.code === "42501" && /may no longer start live queries/.test(e.message) && e.message.includes(`GRANT EXECUTE ON FUNCTION kyber.subscribe TO ${APP2}`),
    );
    await sql.query(`insert into notes values (13, '${APP}')`);
    await kept.sync();
    assert.ok(kept.data.some((r) => r.id === 13));
    await kept.close();
    await sql.query(`grant execute on function ${subscribe} to ${APP2}`);
    const again = await as(APP2).watch(mine);
    await again.close();
  });

  test("a role that loses the membership its grant came through loses its live queries", async () => {
    const lost = new Reader(await as(INHERITS).watch(mine));
    await lost.next();
    await sql.query(`revoke ${APP} from ${INHERITS}`);
    try {
      await assert.rejects(
        async () => {
          for (;;) await lost.next(5000);
        },
        // The membership gave it kyber.next too, so its listener's next call can be refused before the worker's pass ends the query: either says what it lost.
        (e) => e instanceof LiveError && e.code === "42501" && (/may no longer start live queries/.test(e.message) || /permission denied for kyber\.next\(\)/.test(e.message)),
      );
    } finally {
      await sql.query(`grant ${APP} to ${INHERITS}`);
    }
  });

  test("each function the driver calls, revoked alone from a granted role", async () => {
    const one = async (fn: string, signature: string, f: () => Promise<void>) => {
      await sql.query(`revoke execute on function kyber.${signature} from ${APP2}`);
      try {
        await f();
      } finally {
        await sql.query(`grant execute on function kyber.${signature} to ${APP2}`);
      }
    };
    // Without kyber.next it never reads a result.
    await one("next", "next(bigint, bigint, integer, bigint, pg_lsn, bigint)", () => assert.rejects(as(APP2).watch(mine), refused(APP2, "next")));
    // Without kyber.position it cannot catch up.
    await one("position", "position()", async () => {
      const live = await as(APP2).watch(mine);
      try {
        await assert.rejects(live.sync(), refused(APP2, "position"));
      } finally {
        await live.close();
      }
    });
    // Without kyber.server and kyber.unsubscribe it goes on: the first only finds a standby's worker waiting, and the worker drops a subscription its client stops reading.
    for (const signature of ["server()", "unsubscribe(bigint)"])
      await one(signature, signature, async () => {
        const live = await as(APP2).watch(mine);
        await live.sync();
        await live.close();
      });
  });

  test("pg_dump and pg_restore keep the lock-down", { skip: dumps ? false : "the test server's pg_dump is not on this machine" }, async () => {
    const bin = await bindir(url!);
    const dir = mkdtempSync(join(tmpdir(), "kyber-lockdown-"));
    try {
      const u = new URL(url!);
      const conn = ["-h", u.hostname, "-p", u.port, "-U", decodeURIComponent(u.username)];
      execFileSync(`${bin}/pg_dump`, [...conn, "-Fc", "-f", join(dir, "dump"), name]);
      await admin.query(`create database ${restored} template template0`);
      execFileSync(`${bin}/pg_restore`, [...conn, "-d", restored, join(dir, "dump")]);
      const there = new Postgres(at(restored), { max: 1 });
      try {
        const [rights] = await there.query<Record<string, boolean>>(`select has_function_privilege('${OTHER}', '${subscribe}', 'execute') as other, has_function_privilege('${APP}', '${subscribe}', 'execute') as app, has_function_privilege('${OTHER}', 'kyber.next(bigint, bigint, integer, bigint, pg_lsn, bigint)', 'execute') as other_next`);
        assert.deepEqual(rights, { other: false, app: true, other_next: false });
      } finally {
        await there.end();
      }
      await assert.rejects(as(OTHER, restored).watch(mine), refused(OTHER));
      const live = await as(APP, restored).watch<{ who: string }>(mine);
      assert.equal(live.data[0]?.who, APP);
      await live.close();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("ALTER EXTENSION kyber UPDATE keeps the lock-down; DROP and CREATE EXTENSION start it over", async () => {
    const other = async () => (await sql.query<{ may: boolean }>(`select has_function_privilege('${OTHER}', '${subscribe}', 'execute') as may`))[0]!.may;
    await sql.query("alter extension kyber update");
    assert.equal(await other(), false);
    await sql.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    await sql.query("drop extension kyber");
    await sql.query("create extension kyber");
    // The install's own grants: every role may again, until the lock-down is applied again.
    assert.equal(await other(), true);
    await sql.query("revoke execute on all functions in schema kyber from public");
    await sql.query(`grant execute on all functions in schema kyber to ${APP}, ${APP2}, ${SLOW}`);
    assert.equal(await other(), false);
  });
});

describe("what one role's live queries may cost the others", { skip }, () => {
  // Each test has a database, a worker and statements of its own, and the roles' settings start empty: a rerun one test's limit ended, or one that overran it, says nothing to the next.
  const db = "kyber_test_lockdown_limits";
  const [GATE, PERSON, FREE] = ["gate", "person", "free"].map(role) as [string, string, string];
  const at = (user?: string) => Object.assign(new URL(url!), { pathname: `/${db}`, ...(user ? { username: user } : {}) }).href;
  const admin = new Postgres(url!, { max: 1 });
  let sql: Postgres;
  let clients: Postgres[] = [];
  const as = (r: string) => {
    const c = new Postgres(at(r), { max: 3 });
    clients.push(c);
    return c;
  };
  let tag = 0;
  const slow = (seconds: number) => `select nap(${seconds}) as n, id from t where id = 1 /* ${tag} */`;
  const timedOut = (ms: number) => (e: unknown) => e instanceof LiveError && e.message.includes(`ran past kyber.rerun_timeout (${ms} ms)`);
  const server = async () => JSON.parse((await sql.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { run_ms: number; run_wait_ms: number };
  const resetRoles = async () => {
    for (const r of [GATE, FREE, PERSON]) await admin.query(`alter role ${r} reset all`);
  };
  before(async () => {
    await dropWithWorker(admin, db);
    for (const r of [GATE, FREE, PERSON]) await admin.query(`drop role if exists ${r}`);
    await admin.query(`create role ${GATE} login`);
    await admin.query(`create role ${FREE} login`);
    await admin.query(`create role ${PERSON}`);
    await admin.query(`grant ${PERSON} to ${GATE}, ${FREE}`);
  });
  beforeEach(async () => {
    tag++;
    await resetRoles();
    await dropWithWorker(admin, db);
    await admin.query(`create database ${db} template template0`);
    // The worker's own share, whatever the server's: the tests compare a role's against it.
    await admin.query(`alter database ${db} set kyber.rerun_max_share = 10`);
    sql = new Postgres(at(), { max: 2 });
    await sql.query("create extension kyber");
    await sql.query("create table t (id int primary key, n int not null default 0)");
    await sql.query("insert into t values (1), (2)");
    await sql.query("grant select on t to public");
    await sql.query("create function nap(seconds float8) returns int language plpgsql as $$ declare slept text; begin slept := pg_sleep(seconds)::text; return 1; end $$");
  });
  afterEach(async () => {
    await Promise.all(clients.map((c) => c.end()));
    clients = [];
    await sql.end();
    await resetRoles();
  });
  after(async () => {
    try {
      await dropWithWorker(admin, db);
      for (const r of [GATE, FREE, PERSON]) await admin.query(`drop role if exists ${r}`);
    } finally {
      await admin.end();
    }
  });

  test("kyber.rerun_timeout set for the role that subscribes bounds its reruns, and no one else's", async () => {
    await admin.query(`alter role ${GATE} in database ${db} set kyber.rerun_timeout = '300ms'`);
    await assert.rejects(as(GATE).watch(slow(1)), timedOut(300));
    const free = await as(FREE).watch(slow(0.6));
    await free.close();
  });

  test("kyber.rerun_timeout set for the role a query runs as bounds it, whoever subscribed", async () => {
    await admin.query(`alter role ${PERSON} set kyber.rerun_timeout = '300ms'`);
    await assert.rejects(as(FREE).as({ role: PERSON }).watch(slow(1)), timedOut(300));
    const own = await as(FREE).watch(slow(0.6));
    await own.close();
  });

  test("a role's limit only tightens: a looser one, or the server's, leaves the tighter", async () => {
    await admin.query(`alter role ${GATE} in database ${db} set kyber.rerun_timeout = '300ms'`);
    await admin.query(`alter role ${PERSON} set kyber.rerun_timeout = '1h'`);
    await assert.rejects(as(GATE).as({ role: PERSON }).watch(slow(1)), timedOut(300));
  });

  test("a subscriber cannot lift kyber.rerun_timeout; statement_timeout, which it can, is no bound", async () => {
    await admin.query(`alter role ${GATE} in database ${db} set kyber.rerun_timeout = '300ms'`);
    await assert.rejects(as(GATE).as({ settings: { "kyber.rerun_timeout": "0" } }).watch(slow(1)), (e) => e instanceof LiveError && /kyber.rerun_timeout/.test(e.message));
    await admin.query(`alter role ${GATE} in database ${db} reset kyber.rerun_timeout`);
    await admin.query(`alter role ${GATE} in database ${db} set statement_timeout = '300ms'`);
    await assert.rejects(as(GATE).watch(slow(1)), (e) => e instanceof LiveError && /statement_timeout/.test(e.message));
    const lifted = await as(GATE).as({ settings: { statement_timeout: "0" } }).watch(slow(0.6));
    await lifted.close();
  });

  test("nor by setting it in its session before kyber's library is loaded there, where it is still a placeholder", async () => {
    await admin.query(`alter role ${GATE} in database ${db} set kyber.rerun_timeout = '300ms'`);
    const one = as(GATE);
    // Preloaded, the setting is defined and this fails at once; not, it sets a placeholder, which the library's load refuses.
    await one.query("set kyber.rerun_timeout = 0").catch(() => {});
    // As a role with no limit of its own, so that only the subscribing session's holds it.
    await assert.rejects(one.as({ role: PERSON }).watch(slow(1)), timedOut(300));
  });

  test("kyber.rerun_max_share set for a role holds each of its queries back by that share", { timeout: 60_000 }, async () => {
    await admin.query(`alter role ${GATE} in database ${db} set kyber.rerun_max_share = 2`);
    // A run puts its query off for (100 - share) / share times what it was charged, which is what it took once it has run before at about that cost: 9 at the worker's 10 percent, 49 at the role's 2. The counters add up both over the runs of one query alone in its database.
    const ratio = async (c: Postgres, who: string) => {
      const live = await c.watch(`select nap(0.005) as n, t.n as v from t where id = 2 /* ${tag} ${who} */`);
      try {
        const write = async () => {
          await sql.query("update t set n = n + 1 where id = 2");
          await live.sync({ timeout: 20_000 });
        };
        await write();
        const a = await server();
        for (let i = 0; i < 5; i++) await write();
        const b = await server();
        assert.ok(b.run_ms > a.run_ms, "it ran");
        return (b.run_wait_ms - a.run_wait_ms) / (b.run_ms - a.run_ms);
      } finally {
        await live.close();
      }
    };
    const free = await ratio(as(FREE), "free");
    const held = await ratio(as(GATE), "held");
    // No charge is more than a run took, so at 10 percent the wait is at most 9 times the runs; at 2 percent it passes that unless the runs were charged less than a fifth of what they took.
    assert.ok(free <= 9 + 1e-6, `at the worker's share: ${free}`);
    assert.ok(held > 9.5, `at the role's share: ${held}`);
  });
});
