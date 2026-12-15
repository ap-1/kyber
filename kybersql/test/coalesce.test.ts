// Coalesced writes (extension/src/coalesce.c): a table's INSERTs and DELETEs by key held and written once per window by its database's sweeper, the newest row for each key. A server of its own: it sweeps every 20 ms, takes prepared transactions, reloads a memory limit, and restarts.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { after, before, describe, test } from "node:test";
import { postgres } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { type OwnServer, ownServer, ownServerSkip, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await ownServerSkip(url);
const quick = { "kyber.sweep_interval": "20", max_worker_processes: "24", max_prepared_transactions: "2" };

const until = async (what: string, ms: number, check: () => Promise<boolean>): Promise<void> => {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail(`Not within ${ms} ms: ${what}`);
    await sleep(20);
  }
};

type Coalesced = { waiting: number; written: number; dropped: number };

describe("coalesced writes", { skip, concurrency: false }, () => {
  let server: OwnServer;
  let admin: Postgres;
  const clients: Postgres[] = [];
  const client = (...args: ConstructorParameters<typeof Postgres>): Postgres => {
    const c = new Postgres(...args);
    clients.push(c);
    return c;
  };
  before(async () => {
    server = await ownServer(url!);
    server.restart(quick);
    admin = client(server.url, { max: 2 });
  });
  after(async () => {
    for (const c of clients) await c.end().catch(() => {});
    server?.stop();
  });

  const failure = async (db: Pick<Postgres, "query">, statement: string): Promise<{ message: string; detail?: string; hint?: string }> => {
    try {
      await db.query(statement);
    } catch (e) {
      return e as { message: string; detail?: string; hint?: string };
    }
    return { message: "" };
  };
  const refusal = async (db: Pick<Postgres, "query">, statement: string) => (await failure(db, statement)).message;
  const rows = async (db: Pick<Postgres, "query">, sql: string) => await db.query<Record<string, unknown>>(sql);
  const coalesced = async () => (JSON.parse((await admin.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { coalesced: Coalesced }).coalesced;
  /** Waits for every coalesced write to be written: none waiting, and the count of written ones moved past `from` by `n`. */
  const landed = async (from: Coalesced, n: number, ms = 3000) =>
    until(`${n} coalesced writes written`, ms, async () => {
      const now = await coalesced();
      return now.waiting === 0 && now.written + now.dropped - from.written - from.dropped >= n;
    });
  const logged = (pattern: RegExp) => pattern.test(readFileSync(server.log, "utf8"));

  test("a table's owner coalesces it with its window; it needs a primary key, an immediate one, and no inheritance", async () => {
    await admin.query("create table co_keyless (x int)");
    await admin.query("create table co_deferred (id int primary key deferrable)");
    await admin.query("create table co_parent (id int primary key)");
    await admin.query("create table co_child (primary key (id)) inherits (co_parent)");
    await admin.query("create table co_ok (id int primary key, x int)");
    assert.match(await refusal(admin, "select kyber.loss_window('co_keyless', '50 ms', coalesced => true)"), /"co_keyless" has no primary key, which a coalesced table keeps its rows by/);
    assert.match(await refusal(admin, "select kyber.loss_window('co_deferred', '50 ms', coalesced => true)"), /primary key is deferrable, which ON CONFLICT cannot take as its arbiter/);
    assert.match(await refusal(admin, "select kyber.loss_window('co_parent', '50 ms', coalesced => true)"), /inherits or is inherited from/);
    assert.match(await refusal(admin, "select kyber.loss_window('co_child', '50 ms', coalesced => true)"), /inherits or is inherited from/);
    assert.match(await refusal(admin, "select kyber.loss_window('co_ok', null, coalesced => true)"), /a coalesced table needs a loss window/);
    await admin.query("select kyber.loss_window('co_ok', '50 ms', coalesced => true)");
    assert.deepEqual(await rows(admin, "select loss_window::text, coalesced from kyber.loss_windows where relid = 'co_ok'::regclass"), [{ loss_window: "00:00:00.05", coalesced: true }]);
    // Declared again without it, its writes are written at once; ended, the row goes.
    await admin.query("select kyber.loss_window('co_ok', '50 ms')");
    assert.deepEqual(await rows(admin, "select coalesced from kyber.loss_windows where relid = 'co_ok'::regclass"), [{ coalesced: false }]);
    await admin.query("insert into co_ok values (1, 1)");
    assert.deepEqual(await rows(admin, "select id from co_ok"), [{ id: 1 }]);
    await admin.query("select kyber.loss_window('co_ok', null)");
    assert.deepEqual(await rows(admin, "select relid from kyber.loss_windows where relid = 'co_ok'::regclass"), []);
  });

  test("an INSERT's rows are reported as written and land once the window passes: the newest row for each key, in one commit a live query sees", async () => {
    await admin.query("create table co_pos (id int primary key, x int not null, note text default 'n')");
    await admin.query("select kyber.loss_window('co_pos', '200 ms', coalesced => true)");
    const live = await admin.watch<{ id: number; x: number }>("select id, x from co_pos order by id");
    const reader = new Reader(live);
    assert.deepEqual((await reader.next()).value, []);
    const sql = postgres(server.url, { max: 4 });
    try {
      const from = await coalesced();
      const result = await sql`insert into co_pos (id, x) values (1, 1), (2, 2), (3, 3)`;
      assert.equal(result.count, 3, "INSERT 0 3");
      assert.deepEqual(await rows(admin, "select id from co_pos"), [], "nothing before the window passes");
      // Many writes to one key, from many transactions and connections, within the window.
      await Promise.all(Array.from({ length: 50 }, (_, i) => sql`insert into co_pos (id, x) values (1, ${100 + i}) on conflict (id) do update set x = excluded.x, note = excluded.note`));
      await sql`insert into co_pos (id, x) values (1, 999) on conflict (id) do update set x = excluded.x, note = excluded.note`;
      await landed(from, 3);
      const batch = await reader.next();
      assert.deepEqual(batch.value, [
        { id: 1, x: 999 },
        { id: 2, x: 2 },
        { id: 3, x: 3 },
      ]);
      assert.equal(batch.txids.length, 1, "one commit");
      assert.equal((await coalesced()).written - from.written, 3, "one write for each key");
      assert.deepEqual(await rows(admin, "select count(distinct xmin::text)::int as commits from co_pos"), [{ commits: 1 }]);
      await reader.none(300);
    } finally {
      await sql.end();
      await live.close();
    }
  });

  test("a DELETE names one row by its whole key, against values the statement fixes, and is held in order with the writes around it", async () => {
    await admin.query("create table co_cells (board bigint, cell text, v int, primary key (board, cell))");
    await admin.query("select kyber.loss_window('co_cells', '100 ms', coalesced => true)");
    const from = await coalesced();
    await admin.transaction(async (tx) => {
      await tx.query("insert into co_cells values (1, 'a', 1), (1, 'b', 2), (2, 'a', 3)");
      // An int literal for a bigint column, and a text one for each.
      await tx.query("delete from co_cells where board = 1 and cell = 'a'");
      await tx.query("insert into co_cells values (1, 'a', 10)");
      await tx.query("delete from co_cells where cell = 'b' and board = 1");
    });
    await landed(from, 3);
    assert.deepEqual(await rows(admin, "select board::int, cell, v from co_cells order by 1, 2"), [
      { board: 1, cell: "a", v: 10 },
      { board: 2, cell: "a", v: 3 },
    ]);
    // A prepared one, planned once for every value.
    const sql = postgres(server.url, { max: 1, prepare: true });
    try {
      const f2 = await coalesced();
      await sql`set plan_cache_mode = force_generic_plan`;
      for (const board of [1, 2]) await sql`delete from co_cells where board = ${board} and cell = ${"a"}`;
      await landed(f2, 2);
      assert.deepEqual(await rows(admin, "select * from co_cells"), []);
    } finally {
      await sql.end();
    }
  });

  test("refused, each with what to write instead: UPDATE, MERGE, a DELETE by anything else, an ON CONFLICT that keeps a column or does nothing, RETURNING, and a statement that writes another table too", async () => {
    await admin.query("create table co_r (id int primary key, x int, y int)");
    await admin.query("create table co_other (id int)");
    await admin.query("select kyber.loss_window('co_r', '50 ms', coalesced => true)");
    const update = await failure(admin, "update co_r set x = 1 where id = 1");
    assert.match(update.message, /"co_r" is coalesced, so it takes no UPDATE/);
    assert.match(update.hint!, /INSERT … ON CONFLICT/);
    if ((await admin.query<{ v: number }>("select current_setting('server_version_num')::int as v"))[0]!.v >= 150000)
      assert.match(await refusal(admin, "merge into co_r using (select 1 as id) s on co_r.id = s.id when matched then delete"), /it takes no MERGE/);
    for (const where of ["x = 1", "id > 1", "id = 1 and x = 2", "id = 1 and id = 2", "id = 1 or id = 2", "id = any(array[1, 2])", "id = (select 1)", "id = random()::int"])
      assert.match(await refusal(admin, `delete from co_r where ${where}`), /a DELETE names one row by every column of its primary key/, where);
    assert.match(await refusal(admin, "delete from co_r using co_other where co_r.id = co_other.id"), /a DELETE names one row/);
    assert.match(await refusal(admin, "insert into co_r values (1, 1, 1) on conflict do nothing"), /ON CONFLICT is on its primary key, and sets every column from EXCLUDED/);
    assert.match((await failure(admin, "insert into co_r values (1, 1, 1) on conflict (id) do update set x = excluded.x")).detail!, /"y" must be set to EXCLUDED.y/);
    assert.match(await refusal(admin, "insert into co_r values (1, 1, 1) on conflict (id) do update set x = excluded.x, y = excluded.y where co_r.x < excluded.x"), /ON CONFLICT is on its primary key/);
    assert.match(await refusal(admin, "insert into co_r values (1, 1, 1) on conflict (id) do update set x = co_r.x + 1, y = excluded.y"), /ON CONFLICT is on its primary key/);
    assert.match(await refusal(admin, "insert into co_r values (1, 1, 1) returning id"), /a write to it returns no rows/);
    assert.match(await refusal(admin, "with w as (insert into co_other values (1)) insert into co_r values (1, 1, 1)"), /a statement that writes it writes nothing else/);
    assert.match(await refusal(admin, "with w as (insert into co_r values (1, 1, 1)) select 1"), /a statement that writes it writes nothing else/);
    assert.deepEqual(await rows(admin, "select * from co_other"), [], "each refused whole");
  });

  test("a transaction that holds coalesced writes writes no other table, locks no row, runs no DDL and is not prepared; a sequence it advances is no write, and a rolled-back savepoint takes back its own", async () => {
    await admin.query("create table co_t (id int primary key)");
    await admin.query("create table co_t_other (id int primary key)");
    await admin.query("insert into co_t_other values (1)");
    await admin.query("select kyber.loss_window('co_t', '50 ms', coalesced => true)");
    // A DO block's statements share its transaction, refused at its commit.
    assert.match(await refusal(admin, "do $$ begin insert into co_t values (1); insert into co_t_other values (2); end $$"), /a transaction that writes the coalesced table "co_t" writes nothing else/);
    const tx = async (statements: string[]) => {
      try {
        await admin.transaction(async (t) => {
          for (const s of statements) await t.query(s);
        });
      } catch (e) {
        return `${(e as Error).message}\n${(e as { detail?: string }).detail ?? ""}`;
      }
      return "";
    };
    assert.deepEqual(await rows(admin, "select * from co_t_other order by id"), [{ id: 1 }], "the DO block wrote nothing");
    assert.match(await tx(["insert into co_t values (1)", "insert into co_t_other values (3)"]), /a transaction that writes the coalesced table "co_t" writes nothing else\nIt also wrote "co_t_other"/);
    assert.match(await tx(["select * from co_t_other for update", "insert into co_t values (1)"]), /writes nothing else\nIt also locked rows of "co_t_other"/);
    assert.match(await tx(["insert into co_t values (1)", "create table co_t_ddl (id int)"]), /writes nothing else\nIt also ran CREATE TABLE/);
    assert.match(await tx(["savepoint a", "insert into co_t_other values (4)", "release a", "insert into co_t values (1)"]), /It also wrote "co_t_other"/);
    const prepared = (() => {
      try {
        server.psql("begin; insert into co_t values (1); prepare transaction 'co_t';");
        return "";
      } catch (e) {
        return String((e as { stderr: Buffer }).stderr);
      }
    })();
    assert.match(prepared, /a transaction that writes the coalesced table "co_t" cannot be prepared/);
    assert.deepEqual(await rows(admin, "select gid from pg_prepared_xacts"), []);
    // A write rolled back with its savepoint is none; nor is a sequence advanced, or a transaction id taken.
    await admin.query("create table co_t_ident (id int primary key, n bigint generated always as identity)");
    await admin.query("select kyber.loss_window('co_t_ident', '50 ms', coalesced => true)");
    const f0 = await coalesced();
    assert.equal(await tx(["insert into co_t values (20)", "savepoint a", "insert into co_t_other values (5)", "rollback to a"]), "");
    assert.equal(await tx(["select pg_current_xact_id()", "insert into co_t values (21)"]), "");
    // Past the 32 advances a sequence logs at once, so that some log, and take a transaction id.
    for (let i = 0; i < 100; i++) await admin.query("insert into co_t_ident (id) values ($1)", [i]);
    await landed(f0, 102);
    assert.deepEqual(await rows(admin, "select count(*)::int as n from co_t_ident"), [{ n: 100 }]);
    assert.deepEqual(await rows(admin, "select * from co_t_other order by id"), [{ id: 1 }]);
    const from = await coalesced();
    assert.equal(
      await tx(["insert into co_t values (10)", "savepoint a", "insert into co_t values (11)", "savepoint b", "insert into co_t values (12)", "release b", "rollback to a", "insert into co_t values (13)"]),
      "",
    );
    await landed(from, 2);
    assert.deepEqual(await rows(admin, "select id from co_t order by id"), [{ id: 10 }, { id: 13 }, { id: 20 }, { id: 21 }]);
  });

  test("a write lands as the role that wrote it, under its settings: its privileges, a policy's WITH CHECK, and kyber.connection", async () => {
    await admin.query("create role co_app");
    await admin.query("grant usage on schema public to co_app");
    await admin.query("grant execute on function kyber.connection_id() to co_app");
    await admin.query(
      "create table co_cursor (conn uuid not null default kyber.connection_id() references kyber.connections on delete cascade, doc bigint not null, x int, tenant text not null default current_setting('app.tenant'), primary key (conn, doc))",
    );
    await admin.query("alter table co_cursor enable row level security");
    await admin.query(
      "create policy own on co_cursor using (conn = kyber.connection_id() and tenant = current_setting('app.tenant', true)) with check (conn = kyber.connection_id() and tenant = current_setting('app.tenant', true))",
    );
    await admin.query("grant select, insert, delete on co_cursor to co_app");
    await admin.query("select kyber.loss_window('co_cursor', '50 ms', coalesced => true)");
    const sql = postgres(server.url, { max: 1 });
    const conn = await sql.openConnection();
    const app = admin.as({ role: "co_app", settings: { ...conn.settings, "app.tenant": "acme" } });
    // An INSERT replaces the row of its key, so it needs UPDATE, as an upsert does.
    const denied = await failure(app, "insert into co_cursor (doc, x) values (1, 1)");
    assert.match(denied.message, /"co_cursor" is coalesced, so an INSERT on it needs UPDATE on "x"/);
    await admin.query("grant update on co_cursor to co_app");
    const from = await coalesced();
    await app.query("insert into co_cursor (doc, x) values (1, 10), (2, 20)");
    // Its policy refuses this one when it is written, where the role and settings are the writer's.
    await app.query("insert into co_cursor (doc, x, tenant) values (3, 30, 'other')");
    await landed(from, 3);
    assert.deepEqual(await rows(admin, "select doc::int, x, tenant from co_cursor order by doc"), [
      { doc: 1, x: 10, tenant: "acme" },
      { doc: 2, x: 20, tenant: "acme" },
    ]);
    assert.equal((await coalesced()).dropped - from.dropped, 1);
    assert.ok(logged(/dropped 1 coalesced writes to public\.co_cursor: new row violates row-level security policy/));
    // A delete by key under the policy, whose own conditions the plan adds to it.
    const f2 = await coalesced();
    await app.query("delete from co_cursor where conn = kyber.connection_id() and doc = 2");
    await landed(f2, 1);
    assert.deepEqual(await rows(admin, "select doc::int from co_cursor"), [{ doc: 1 }]);
    // A foreign key's cascade writes at once: closing the connection takes its rows.
    await conn.close();
    assert.deepEqual(await rows(admin, "select * from co_cursor"), []);
    await sql.end();
  });

  test("a write carries the custom settings with a value at its statement: one made between two writes of a transaction, and none back at its default", async () => {
    await admin.query("create table co_zone (id int primary key, zone text, tenant text)");
    await admin.query(
      "create function co_zone_seen() returns trigger language plpgsql as $$ begin new.zone := current_setting('app.co_zone', true); new.tenant := current_setting('app.co_tenant', true); return new; end $$",
    );
    await admin.query("create trigger seen before insert or update on co_zone for each row execute function co_zone_seen()");
    await admin.query("select kyber.loss_window('co_zone', '50 ms', coalesced => true)");
    const one = client(server.url, { max: 1 });
    const from = await coalesced();
    await one.transaction(async (t) => {
      await t.query("select set_config('app.co_tenant', 'acme', true)");
      await t.query("insert into co_zone (id) values (1)");
      // A setting no statement of the session has named before, made between two writes.
      await t.query("select set_config('app.co_zone', 'north', true)");
      await t.query("insert into co_zone (id) values (2)");
    });
    // Both settings exist in the session now, back at their defaults, which a write does not carry: the sweeper reads each as
    // empty, where an earlier write named it, or as missing, as a parallel worker reads its leader's.
    await one.query("insert into co_zone (id) values (3)");
    await landed(from, 3);
    const seen = await rows(admin, "select id, zone, tenant from co_zone order by id");
    assert.deepEqual(seen.slice(0, 2), [
      { id: 1, zone: null, tenant: "acme" },
      { id: 2, zone: "north", tenant: "acme" },
    ]);
    assert.ok([null, ""].includes(seen[2]!.zone as string | null) && [null, ""].includes(seen[2]!.tenant as string | null), JSON.stringify(seen[2]));
  });

  test("a lock or an error that passes holds back its own table's writes, never another's, and they land once it is gone", async () => {
    await admin.query("create table co_held_row (id int primary key, x int)");
    await admin.query("create table co_held_whole (id int primary key, x int)");
    await admin.query("create table co_free (id int primary key, x int)");
    await admin.query("create table co_flaky (id int primary key, x int)");
    await admin.query("create table co_flaky_on (on_ boolean)");
    await admin.query("insert into co_flaky_on values (true)");
    await admin.query(
      "create function co_flaky() returns trigger language plpgsql as $$ begin if new.id = 3 and exists (select 1 from co_flaky_on) then raise exception 'not yet' using errcode = '40001'; end if; return new; end $$",
    );
    await admin.query("create trigger co_flaky before insert on co_flaky for each row execute function co_flaky()");
    // Its writes wait a second, for a lock taken after them; the other tables' are written the moment theirs pass.
    for (const t of ["co_held_row", "co_held_whole"]) await admin.query(`select kyber.loss_window('${t}', '1 second', coalesced => true)`);
    for (const t of ["co_free", "co_flaky"]) await admin.query(`select kyber.loss_window('${t}', '50 ms', coalesced => true)`);
    const from = await coalesced();
    await admin.query("insert into co_held_row values (1, 1)");
    await admin.query("insert into co_held_whole values (1, 1)");
    await landed(from, 2);
    const count = async (table: string) => Number((await rows(admin, `select count(*)::int as n from ${table}`))[0]!.n);
    // A session holding a row of it, then the whole of it, as a role that may lock it can, between a write and its window.
    for (const [table, lock] of [
      ["co_held_row", "select * from co_held_row where id = 1 for update"],
      ["co_held_whole", "lock table co_held_whole in share mode"],
    ] as const) {
      const f = await coalesced();
      await admin.query(`insert into ${table} values (1, 2), (2, 2)`);
      const locker = client(server.url, { max: 1 });
      let locked!: () => void;
      let release!: () => void;
      const taken = new Promise<void>((r) => (locked = r));
      const go = new Promise<void>((r) => (release = r));
      const holding = locker.transaction(async (tx) => {
        await tx.query(lock);
        locked();
        await go;
      });
      try {
        await taken;
        await admin.query("insert into co_free values (1, 1)");
        await until("the other table's write", 5000, async () => (await count("co_free")) === 1);
        assert.deepEqual(await rows(admin, `select id, x from ${table} order by id`), [{ id: 1, x: 1 }], `held back: ${lock}`);
        assert.ok((await coalesced()).waiting > 0);
      } finally {
        release();
        await holding;
        await locker.end();
      }
      await landed(f, 3, 5000);
      assert.deepEqual(await rows(admin, `select id, x from ${table} order by id`), [
        { id: 1, x: 2 },
        { id: 2, x: 2 },
      ]);
      const back = await coalesced();
      await admin.query("delete from co_free where id = 1");
      await landed(back, 1);
    }
    assert.ok(logged(/kept \d+ coalesced writes to public\.co_held_row for its next try: canceling statement due to lock timeout/));
    assert.ok(logged(/kept \d+ coalesced writes to public\.co_held_whole for its next try: another session holds or waits for a lock on it/));
    // A trigger's error that passes keeps its own write, and the table's others land.
    const f = await coalesced();
    await admin.query("insert into co_flaky values (1, 1), (2, 2), (3, 3), (4, 4)");
    await until("the writes but one", 5000, async () => (await count("co_flaky")) === 3);
    assert.ok((await coalesced()).waiting > 0);
    assert.ok(logged(/kept 1 coalesced writes to public\.co_flaky for its next try: not yet/));
    await admin.query("delete from co_flaky_on");
    await landed(f, 4, 5000);
    assert.deepEqual(await rows(admin, "select id from co_flaky order by id"), [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }]);
  });

  test("a table with rules is not coalesced: refused at its declaration and at a write, and a held write that meets one is dropped with the reason", async () => {
    await admin.query("create table co_ruled (id int primary key, x int)");
    await admin.query("create rule co_ruled_r as on insert to co_ruled do also notify co_ruled");
    assert.match(await refusal(admin, "select kyber.loss_window('co_ruled', '50 ms', coalesced => true)"), /"co_ruled" has rules, which a coalesced table may not/);
    await admin.query("drop rule co_ruled_r on co_ruled");
    await admin.query("select kyber.loss_window('co_ruled', '300 ms', coalesced => true)");
    const from = await coalesced();
    await admin.query("insert into co_ruled values (1, 1)");
    await admin.query("create rule co_ruled_r as on insert to co_ruled do also notify co_ruled");
    assert.match(await refusal(admin, "insert into co_ruled values (2, 2)"), /"co_ruled" is coalesced, so it takes no writes while it has rules/);
    await landed(from, 1);
    assert.equal((await coalesced()).dropped - from.dropped, 1);
    assert.ok(logged(/dropped 1 coalesced writes to public\.co_ruled: INSERT with ON CONFLICT clause cannot be used with table that has INSERT or UPDATE rules/));
    assert.deepEqual(await rows(admin, "select * from co_ruled"), []);
  });

  test("COPY and TRUNCATE write at once; a value stored out of line is copied in, and lands after its source is gone", async () => {
    await admin.query("create table co_doc (id int primary key, body text)");
    await admin.query("create table co_source (id int primary key, body text)");
    // A trigger's error that passes keeps the write until the source is gone and the table truncated, which a window alone can outlast.
    await admin.query("create table co_doc_held (on_ boolean)");
    await admin.query(
      "create function co_doc_held() returns trigger language plpgsql as $$ begin if exists (select 1 from co_doc_held) then raise exception 'held' using errcode = '40001'; end if; return new; end $$",
    );
    await admin.query("create trigger co_doc_held before insert on co_doc for each row execute function co_doc_held()");
    await admin.query("select kyber.loss_window('co_doc', '300 ms', coalesced => true)");
    server.psql("copy co_doc from stdin;\n1\tcopied\n\\.\n");
    assert.deepEqual(await rows(admin, "select id, body from co_doc"), [{ id: 1, body: "copied" }]);
    await admin.query("insert into co_source select 2, string_agg(md5(g::text), '') from generate_series(1, 20000) g");
    await admin.query("insert into co_doc_held values (true)");
    const from = await coalesced();
    await admin.query("insert into co_doc select id, body from co_source");
    await admin.query("delete from co_source");
    await admin.query("vacuum co_source");
    await admin.query("truncate co_doc");
    assert.deepEqual(await rows(admin, "select id from co_doc"), []);
    assert.ok((await coalesced()).waiting > 0);
    await admin.query("delete from co_doc_held");
    await landed(from, 1);
    assert.deepEqual(await rows(admin, "select id, length(body) as n, body = (select string_agg(md5(g::text), '') from generate_series(1, 20000) g) as same from co_doc"), [{ id: 2, n: 640000, same: true }]);
  });

  test("a write whose table changed before its window passed is dropped, and the log says why", async () => {
    await admin.query("create table co_shape (id int primary key, x int)");
    await admin.query("select kyber.loss_window('co_shape', '1 minute', coalesced => true)");
    await admin.query("insert into co_shape values (1, 1)");
    await admin.query("alter table co_shape add column y int");
    // A minute is long: a clean restart writes what is held, which shows the drop now.
    const from = await coalesced();
    server.restart(quick);
    admin = client(server.url, { max: 2 });
    await until("the log line", 5000, async () => logged(/dropped 1 coalesced writes to public\.co_shape: its columns or its primary key changed after the write/));
    assert.deepEqual(await rows(admin, "select * from co_shape"), []);
    assert.ok(from.waiting > 0);
  });

  test("a clean shutdown writes what is held; DROP DATABASE drops it", async () => {
    await admin.query("create table co_held (id int primary key)");
    await admin.query("select kyber.loss_window('co_held', '1 minute', coalesced => true)");
    await admin.query("insert into co_held values (1), (2)");
    assert.ok((await coalesced()).waiting > 0);
    server.restart(quick);
    admin = client(server.url, { max: 2 });
    assert.deepEqual(await rows(admin, "select id from co_held order by id"), [{ id: 1 }, { id: 2 }]);
    assert.equal((await coalesced()).waiting, 0);

    await admin.query("create database co_dropped");
    const there = client(server.url.replace(/\/postgres$/, "/co_dropped"), { max: 1 });
    await there.query("create extension kyber");
    await there.query("create table held (id int primary key)");
    await there.query("select kyber.loss_window('held', '1 minute', coalesced => true)");
    await there.query("insert into held select generate_series(1, 100)");
    assert.ok((await coalesced()).waiting > 0);
    await there.end();
    await admin.query("drop database co_dropped");
    assert.equal((await coalesced()).waiting, 0);
  });

  test("kyber.coalesce_memory: a transaction whose writes would pass it fails, and takes nothing", async () => {
    await admin.query("create table co_mem (id int primary key, body text)");
    await admin.query("select kyber.loss_window('co_mem', '50 ms', coalesced => true)");
    await admin.query("alter system set kyber.coalesce_memory = '1MB'");
    await admin.query("select pg_reload_conf()");
    try {
      await until("the reload", 2000, async () => (await rows(admin, "select current_setting('kyber.coalesce_memory') as v"))[0]!.v === "1MB");
      const message = await refusal(admin, "insert into co_mem select g, repeat(md5(g::text), 1000) from generate_series(1, 64) g");
      assert.match(message, /kyber has no room for this transaction's coalesced writes/);
      assert.equal((await coalesced()).waiting, 0);
      const from = await coalesced();
      await admin.query("insert into co_mem values (1, 'small')");
      await landed(from, 1);
    } finally {
      await admin.query("alter system reset kyber.coalesce_memory");
      await admin.query("select pg_reload_conf()");
    }
  });
});
