// Expiry and connections as rows (extension/src/sweep.c): the column a table's rows expire by, the sweeper that deletes them, proxies that lapse and the connections and rows that end with them. A server of its own: it sweeps every 20 ms, restarts, and makes, copies, renames and drops databases.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { after, before, describe, test } from "node:test";
import { postgres } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { bindir, type OwnServer, ownServer, ownServerSkip, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await ownServerSkip(url);
// Every database with work holds a sweeper, beside its live queries' worker.
const quick = { "kyber.sweep_interval": "20", max_worker_processes: "24" };
/** A row that refused is tried again after a wait that doubles from a second up to a minute, so once freed it goes within that. */
const heldWait = 65_000;

const until = async (what: string, ms: number, check: () => Promise<boolean>): Promise<void> => {
  const deadline = Date.now() + ms;
  while (!(await check())) {
    if (Date.now() > deadline) assert.fail(`Not within ${ms} ms: ${what}`);
    await sleep(20);
  }
};

describe("expiry and connections", { skip, concurrency: false }, () => {
  let server: OwnServer;
  let admin: Postgres;
  let bin = "";
  const clients: Postgres[] = [];
  const at = (db: string) => server.url.replace(/\/postgres$/, `/${db}`);
  const client = (...args: ConstructorParameters<typeof Postgres>): Postgres => {
    const c = new Postgres(...args);
    clients.push(c);
    return c;
  };
  before(async () => {
    bin = await bindir(url!);
    server = await ownServer(url!);
    server.restart(quick);
    admin = client(server.url, { max: 2 });
  });
  after(async () => {
    for (const c of clients) await c.end().catch(() => {});
    server?.stop();
  });

  const failure = async (db: Postgres, statement: string): Promise<{ message: string; hint?: string }> => {
    try {
      await db.query(statement);
    } catch (e) {
      return e as { message: string; hint?: string };
    }
    return { message: "" };
  };
  const refusal = async (db: Postgres, statement: string) => (await failure(db, statement)).message;
  const expiry = async (db: Postgres, table: string) => (await db.query<{ c: string | null }>("select kyber.expiry($1::regclass)::text as c", [table]))[0]!.c;
  const count = async (db: Postgres, table: string) => Number((await db.query<{ n: string }>(`select count(*)::text as n from ${table}`))[0]!.n);
  const sweeper = async (db: Postgres) => (JSON.parse((await db.query<{ s: string }>("select kyber.server() as s"))[0]!.s) as { expiry: { sweeper: number | null; swept: number } }).expiry;
  /** The databases whose sweeper has connected. */
  const sweepers = async () => (await admin.query<{ datname: string }>("select datname from pg_stat_activity where backend_type = 'kyber sweeper' and datname is not null order by datname")).map((r) => r.datname);
  /** A database of the test's own, with kyber. */
  const database = async (name: string) => {
    await admin.query(`drop database if exists ${name} with (force)`);
    await admin.query(`create database ${name}`);
    const db = client(at(name), { max: 2 });
    await db.query("create extension kyber");
    return db;
  };

  test("a table's owner names a timestamptz column an index leads with; null ends it", async () => {
    await admin.query("create table ex_rules (id int primary key, ends timestamptz, at_local timestamp, n int)");
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'ends')"), /no index of "ex_rules" leads with "ends", so each sweep would read the whole table/);
    await admin.query("create index on ex_rules (n, ends)");
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'ends')"), /no index of "ex_rules" leads with "ends"/, "an index that does not lead with it");
    await admin.query("create index on ex_rules (ends) where n > 0");
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'ends')"), /no index of "ex_rules" leads with "ends"/, "a partial index");
    await admin.query("create index on ex_rules (ends)");
    assert.deepEqual(await admin.query("select kyber.expiry('ex_rules', 'ends')::text as c"), [{ c: "ends" }]);
    assert.equal(await expiry(admin, "ex_rules"), "ends");
    await admin.query("create index on ex_rules (at_local)");
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'at_local')"), /column "at_local" is timestamp without time zone, and a row's time to expire is a timestamptz/);
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'n')"), /column "n" is integer/);
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'nope')"), /column "nope" of relation "ex_rules" does not exist/);
    assert.match(await refusal(admin, "select kyber.expiry('ex_rules', 'xmin')"), /is a system column/);
    assert.equal(await expiry(admin, "ex_rules"), "ends", "a refusal changes nothing");
    await admin.query("select kyber.expiry('ex_rules', null)");
    assert.equal(await expiry(admin, "ex_rules"), null);

    // A domain over timestamptz is one; a partitioned table sweeps its partitions.
    await admin.query("create domain ex_moment as timestamptz");
    await admin.query("create table ex_domain (ends ex_moment)");
    await admin.query("create index on ex_domain (ends)");
    await admin.query("select kyber.expiry('ex_domain', 'ends')");
    await admin.query("create table ex_parted (id int, ends timestamptz) partition by range (id)");
    await admin.query("create table ex_part partition of ex_parted for values from (0) to (100)");
    await admin.query("create index on ex_parted (ends)");
    await admin.query("select kyber.expiry('ex_parted', 'ends')");

    await admin.query("create view ex_view as select * from ex_rules");
    assert.match(await refusal(admin, "select kyber.expiry('ex_view', 'ends')"), /"ex_view" is not a table/);
    assert.match(await refusal(admin, "select kyber.expiry('pg_class', 'relname')"), /is a system catalog/);
    assert.match(await refusal(admin, "select kyber.expiry('kyber.proxies', 'expires_at')"), /"proxies" is kyber's own/);
    assert.match(await refusal(admin, "select kyber.expiry(null, 'ends')"), /needs a table/);
    await admin.query("create table ex_forced (ends timestamptz)");
    await admin.query("create index on ex_forced (ends)");
    await admin.query("alter table ex_forced enable row level security, force row level security");
    assert.match(await refusal(admin, "select kyber.expiry('ex_forced', 'ends')"), /forces row-level security, so its owner's deletes would go through its policies/);
    const one = client(server.url, { max: 1 });
    await one.query("create temp table ex_temp (ends timestamptz)");
    await one.query("create index on ex_temp (ends)");
    assert.match(await refusal(one, "select kyber.expiry('ex_temp', 'ends')"), /is temporary, which the sweeper, a session of its own, cannot see/);

    await admin.query("create role ex_other login");
    await admin.query("create role ex_owners");
    await admin.query("create table ex_owned (ends timestamptz)");
    await admin.query("create index on ex_owned (ends)");
    await admin.query("alter table ex_owned owner to ex_owners");
    const other = client(server.url.replace("postgres@", "ex_other@"), { max: 1 });
    assert.match(await refusal(other, "select kyber.expiry('ex_rules', 'ends')"), /must be owner of table ex_rules/);
    assert.match(await refusal(other, "select kyber.expiry('ex_owned', 'ends')"), /must be owner of table ex_owned/);
    await admin.query("grant ex_owners to ex_other");
    await other.query("select kyber.expiry('ex_owned', 'ends')");
    assert.equal(await expiry(admin, "ex_owned"), "ends");
    // The table itself is the extension owner's to write, through kyber.expiry; every role may read it.
    assert.match(await refusal(other, "delete from kyber.expirations"), /permission denied/);
    assert.deepEqual(await other.query("select attname::text from kyber.expirations where relid = 'ex_owned'::regclass"), [{ attname: "ends" }]);
    for (const t of ["ex_domain", "ex_parted", "ex_owned"]) await admin.query(`select kyber.expiry('${t}', null)`);
  });

  test("rows go once their time has passed, as the table's owner, and a live query sees them go", async () => {
    await admin.query("create role ex_app");
    await admin.query("create table ex_sessions (id int primary key, ends timestamptz not null)");
    await admin.query("create index on ex_sessions (ends)");
    await admin.query("create table ex_deleted_by (who text)");
    await admin.query("alter table ex_sessions owner to ex_app");
    await admin.query("grant insert on ex_deleted_by to ex_app");
    await admin.query("create function ex_note() returns trigger language plpgsql as $$ begin insert into public.ex_deleted_by values (current_user); return old; end $$");
    await admin.query("create trigger ex_note after delete on ex_sessions for each row execute function ex_note()");
    await admin.query("insert into ex_sessions select g, now() + interval '1 hour' from generate_series(1, 5) g");
    await admin.query("select kyber.expiry('ex_sessions', 'ends')");
    await until("a sweeper for the database", 5000, async () => (await sweeper(admin)).sweeper !== null);

    const live = await admin.watch<{ id: number; ends: string }>("select id, ends::text from ex_sessions order by id");
    const reader = new Reader(live);
    assert.deepEqual((await reader.next()).value.map((r) => r.id), [1, 2, 3, 4, 5]);
    await admin.query("update ex_sessions set ends = now() + interval '300 ms' where id in (2, 4)");
    assert.deepEqual((await reader.next()).value.map((r) => r.id), [1, 2, 3, 4, 5], "the update's own delivery");
    const started = Date.now();
    const gone = await reader.next(5000);
    assert.deepEqual(gone.value.map((r) => r.id), [1, 3, 5]);
    assert.deepEqual(gone.events.map((e) => e.kind), ["removed", "removed"]);
    assert.ok(Date.now() - started >= 200, "not before their time");
    assert.deepEqual(await admin.query("select distinct who from ex_deleted_by"), [{ who: "ex_app" }], "deleted as the table's owner");
    await reader.none(300);
    assert.ok((await sweeper(admin)).swept >= 2);
    await live.close();

    // A row inserted already expired goes at the next sweep.
    await admin.query("insert into ex_sessions values (6, now() - interval '1 second')");
    await until("the expired row swept", 2000, async () => (await count(admin, "ex_sessions where id = 6")) === 0);
    await admin.query("select kyber.expiry('ex_sessions', null)");
  });

  test("ALTER TABLE follows the column's rename, in inheritors too, and refuses a change that ends it or forces row-level security; a drop forgets it", async () => {
    await admin.query("create table ex_alter (id int, ends timestamptz)");
    await admin.query("create index on ex_alter (ends)");
    await admin.query("select kyber.expiry('ex_alter', 'ends')");
    await admin.query("alter table ex_alter rename column ends to expires");
    assert.equal(await expiry(admin, "ex_alter"), "expires");
    await admin.query("insert into ex_alter values (1, now() - interval '1 second')");
    await until("swept by its new name", 2000, async () => (await count(admin, "ex_alter")) === 0);
    assert.match(await refusal(admin, "alter table ex_alter alter column expires type timestamp"), /the rows of "ex_alter" expire by its column "expires", which would no longer be a timestamptz column/);
    assert.equal((await failure(admin, "alter table ex_alter alter column expires type timestamp")).hint, "End that first: SELECT kyber.expiry('public.ex_alter', null).");
    // Forced row-level security would put the owner's deletes through its policies, as kyber.expiry says.
    assert.match(await refusal(admin, "alter table ex_alter force row level security"), /the rows of "ex_alter" expire by its owner's deletes, which forced row-level security would put through its policies/);
    // Other changes pass, row-level security its owner bypasses among them.
    await admin.query("alter table ex_alter enable row level security");
    await admin.query("alter table ex_alter add column note text");
    await admin.query("alter table ex_alter rename column note to remark");
    assert.equal(await expiry(admin, "ex_alter"), "expires");
    await admin.query("alter table ex_alter drop column expires");
    assert.equal(await expiry(admin, "ex_alter"), null, "a dropped column's expiry goes with it");

    await admin.query("create table ex_parent (id int, ends timestamptz)");
    await admin.query("create table ex_child () inherits (ex_parent)");
    await admin.query("create index on ex_parent (ends)");
    await admin.query("create index on ex_child (ends)");
    await admin.query("select kyber.expiry('ex_parent', 'ends')");
    await admin.query("select kyber.expiry('ex_child', 'ends')");
    await admin.query("alter table ex_parent rename column ends to stops");
    assert.equal(await expiry(admin, "ex_parent"), "stops");
    assert.equal(await expiry(admin, "ex_child"), "stops");

    await admin.query("create table ex_dropped (ends timestamptz)");
    await admin.query("create index on ex_dropped (ends)");
    await admin.query("select kyber.expiry('ex_dropped', 'ends')");
    const [{ oid }] = (await admin.query<{ oid: string }>("select 'ex_dropped'::regclass::oid::text as oid")) as [{ oid: string }];
    await admin.query("drop table ex_dropped");
    assert.deepEqual(await admin.query("select 1 from kyber.expirations where relid::oid = $1::oid", [oid]), []);
    for (const t of ["ex_parent", "ex_child"]) await admin.query(`select kyber.expiry('${t}', null)`);
  });

  test("DROP INDEX refuses the last index that leads with the column, concurrently too; another made first lets it go", async () => {
    await admin.query("create table ex_indexed (id int primary key, ends timestamptz, n int)");
    await admin.query("create index ex_indexed_ends on ex_indexed (ends)");
    await admin.query("create index ex_indexed_n on ex_indexed (n)");
    await admin.query("select kyber.expiry('ex_indexed', 'ends')");
    const refused = await failure(admin, "drop index ex_indexed_ends");
    assert.equal(refused.message, 'the rows of "ex_indexed" expire by its column "ends", which no index would lead with');
    assert.equal(refused.hint, `Create another index on ("ends") first, or end its expiry: SELECT kyber.expiry('public.ex_indexed', null).`);
    assert.match(await refusal(admin, "drop index concurrently ex_indexed_ends"), /no index would lead with/);
    assert.match(await refusal(admin, "drop index ex_indexed_n, ex_indexed_ends"), /no index would lead with/, "with another index");
    // An index that does not lead with it goes; one made first takes its place.
    await admin.query("drop index ex_indexed_n");
    await admin.query("create index ex_indexed_ends_id on ex_indexed (ends, id)");
    await admin.query("drop index concurrently ex_indexed_ends");
    assert.match(await refusal(admin, "drop index ex_indexed_ends_id"), /no index would lead with/);
    await admin.query("select kyber.expiry('ex_indexed', null)");
    await admin.query("drop index ex_indexed_ends_id");

    // A partitioned table's own index.
    await admin.query("create table ex_indexed_parted (id int, ends timestamptz) partition by range (id)");
    await admin.query("create table ex_indexed_part partition of ex_indexed_parted for values from (0) to (100)");
    await admin.query("create index ex_indexed_parted_ends on ex_indexed_parted (ends)");
    await admin.query("select kyber.expiry('ex_indexed_parted', 'ends')");
    assert.match(await refusal(admin, "drop index ex_indexed_parted_ends"), /the rows of "ex_indexed_parted" expire by its column "ends", which no index would lead with/);
    await admin.query("select kyber.expiry('ex_indexed_parted', null)");
  });

  test("pg_dump keeps each table's column by name, which a restore can number differently", async () => {
    const source = await database("ex_dump");
    await source.query("create table t (id int, gone int, ends timestamptz)");
    await source.query("alter table t drop column gone");
    await source.query("create index on t (ends)");
    await source.query("select kyber.expiry('t', 'ends')");
    await source.query("insert into t values (1, now() + interval '1 hour'), (2, now() + interval '1 hour')");
    const dump = execFileSync(`${bin}/pg_dump`, ["-d", at("ex_dump")]).toString();
    await admin.query("drop database if exists ex_restored with (force)");
    await admin.query("create database ex_restored");
    execFileSync(`${bin}/psql`, ["-X", "-q", "-v", "ON_ERROR_STOP=1", at("ex_restored")], { input: dump, stdio: ["pipe", "ignore", "pipe"] });
    const restored = client(at("ex_restored"), { max: 1 });
    assert.deepEqual(await restored.query("select attnum from pg_attribute where attrelid = 't'::regclass and attname = 'ends'"), [{ attnum: 2 }], "renumbered");
    assert.equal(await expiry(restored, "t"), "ends");
    assert.deepEqual(await restored.query("select relid::text, attname::text from kyber.expirations order by 1"), [
      { relid: "kyber.proxies", attname: "expires_at" },
      { relid: "t", attname: "ends" },
    ]);
    // Its sweeper came with the commit that restored it.
    await restored.query("update t set ends = now() - interval '1 second' where id = 1");
    await until("swept in the restored database", 3000, async () => (await count(restored, "t")) === 1);
    await restored.end();
    await source.end();
    for (const d of ["ex_dump", "ex_restored"]) await admin.query(`drop database ${d} with (force)`);
  });

  test("the role that owns a database dumps it and restores it into another, with its expiry, loss windows, proxies and connections", async () => {
    const as = (role: string, db: string) => server.url.replace("postgres@", `${role}@`).replace(/\/postgres$/, `/${db}`);
    for (const d of ["ex_own_a", "ex_own_b"]) await admin.query(`drop database if exists ${d} with (force)`);
    for (const r of ["kyber_restorer", "kyber_stranger"]) await admin.query(`drop role if exists ${r}`);
    await admin.query("create role kyber_restorer login");
    await admin.query("create role kyber_stranger login");
    // As on a managed Postgres: a superuser makes the database and the extension, and the app's role owns both databases and everything in them.
    for (const d of ["ex_own_a", "ex_own_b"]) {
      await admin.query(`create database ${d} owner kyber_restorer`);
      const su = client(at(d), { max: 1 });
      await su.query("create extension kyber");
      await su.end();
    }
    const a = client(as("kyber_restorer", "ex_own_a"), { max: 1 });
    await a.query("create table t (id int primary key, ends timestamptz)");
    await a.query("create index on t (ends)");
    await a.query("select kyber.expiry('t', 'ends')");
    await a.query("insert into t values (1, now() + interval '1 hour'), (2, now() + interval '1 hour')");
    await a.query("create table w (id int primary key, v int)");
    await a.query("select kyber.loss_window('w', '1 second')");
    const [{ token }] = (await a.query<{ token: string }>("select kyber.open_proxy('1 hour') as token")) as [{ token: string }];
    const [{ id }] = (await a.query<{ id: string }>("select id::text from kyber.open_connection($1)", [token])) as [{ id: string }];
    await a.query("create table r (connection_id uuid references kyber.connections (id) on delete cascade)");
    await a.query("insert into r values ($1)", [id]);
    await a.end();

    const dump = execFileSync(`${bin}/pg_dump`, ["-Fc", "-d", as("kyber_restorer", "ex_own_a")]);
    // `--no-comments` leaves out COMMENT ON EXTENSION, which only an extension's owner may run, as for any extension.
    const restore = spawnSync(`${bin}/pg_restore`, ["--no-owner", "--no-comments", "-d", as("kyber_restorer", "ex_own_b")], { input: dump });
    assert.equal(restore.status, 0, restore.stderr.toString());
    const b = client(as("kyber_restorer", "ex_own_b"), { max: 1 });
    assert.equal(await expiry(b, "t"), "ends");
    assert.deepEqual(await b.query("select kyber.loss_window('w')::text as w"), [{ w: "00:00:01" }]);
    assert.deepEqual(await b.query("select r.connection_id::text as id from r join kyber.connections c on c.id = r.connection_id"), [{ id }]);
    assert.deepEqual(await b.query("select kyber.renew_proxy($1) as renewed", [token]), [{ renewed: true }], "its proxy, by the token it had");
    // Its sweeper came with the commit that restored it.
    await b.query("update t set ends = now() - interval '1 second' where id = 1");
    await until("swept in the restored database", 3000, async () => (await count(b, "t")) === 1);

    // A restore's INSERT and no more: a table's row is its owner's to write, and a proxy's or a connection's the database owner's.
    await b.query("create table u (ends timestamptz)");
    await b.query("grant all on u to kyber_stranger");
    assert.match(await refusal(b, "insert into kyber.loss_windows values ('u', '1 hour')"), /loss_windows_loss_window_check/, "a window kyber.loss_window would refuse");
    await b.end();
    // From Postgres 15 a host can let a role set session_replication_role, under which only triggers enabled ALWAYS fire.
    const replica = Number((await admin.query<{ v: string }>("select current_setting('server_version_num') as v"))[0]!.v) >= 150000;
    if (replica) await admin.query("grant set on parameter session_replication_role to kyber_stranger");
    const stranger = client(as("kyber_stranger", "ex_own_b"), { max: 1 });
    if (replica) await stranger.query("set session_replication_role = replica");
    assert.match(await refusal(stranger, "insert into kyber.expirations values ('u', 'ends')"), /must be owner of table u/);
    assert.match(await refusal(stranger, "insert into kyber.expirations values ('4000000000', 'ends')"), /must be owner of table 4000000000/, "an OID a table made later could take");
    assert.match(await refusal(stranger, "insert into kyber.loss_windows values ('u', '1 second')"), /must be owner of table u/);
    assert.match(await refusal(stranger, "insert into kyber.proxies (token_hash, lapse, expires_at) values ('\\x00', '1 hour', now() + interval '1 hour')"), /must be owner of database ex_own_b/);
    await stranger.end();
    if (replica) await admin.query("revoke set on parameter session_replication_role from kyber_stranger");
    for (const d of ["ex_own_a", "ex_own_b"]) await admin.query(`drop database ${d} with (force)`);
    for (const r of ["kyber_restorer", "kyber_stranger"]) await admin.query(`drop role ${r}`);
  });

  test("a proxy lapses unless renewed, and takes its connections and every row that references them", async () => {
    await admin.query("create table ex_presence (connection_id uuid not null default kyber.connection_id() references kyber.connections (id) on delete cascade, who text)");
    const [{ token: proxy }] = (await admin.query<{ token: string }>("select kyber.open_proxy('1 second') as token")) as [{ token: string }];
    assert.match(proxy, /^[0-9a-f]{64}$/);
    assert.deepEqual(await admin.query("select count(*)::int as n from kyber.proxies where token_hash = sha256(convert_to($1, 'UTF8'))", [proxy]), [{ n: 1 }], "only its hash is kept");
    const [alice] = (await admin.query<{ id: string; token: string }>("select id::text, token from kyber.open_connection($1)", [proxy])) as [{ id: string; token: string }];
    const [bob] = (await admin.query<{ id: string; token: string }>("select id::text, token from kyber.open_connection($1)", [proxy])) as [{ id: string; token: string }];
    const as = (who: { token: string }) => client(server.url, { max: 1, connection: { "kyber.connection": who.token } });
    await as(alice).query("insert into ex_presence (who) values ('alice')");
    await as(bob).query("insert into ex_presence (who) values ('bob')");
    assert.deepEqual(await admin.query("select who from ex_presence where connection_id = $1::uuid", [alice.id]), [{ who: "alice" }]);

    const live = await admin.watch<{ who: string }>("select who from ex_presence order by who");
    const reader = new Reader(live);
    assert.deepEqual((await reader.next()).value, [{ who: "alice" }, { who: "bob" }]);
    // A closed connection takes its rows; the proxy's other connections stay.
    assert.deepEqual(await admin.query("select kyber.close_connection($1) as closed", [bob.token]), [{ closed: true }]);
    assert.deepEqual((await reader.next()).value, [{ who: "alice" }]);
    assert.deepEqual(await admin.query("select kyber.close_connection($1) as closed", [bob.token]), [{ closed: false }]);
    // Renewed within its lapse, it stays.
    let renewing = 0;
    for (let i = 0; i < 4; i++) {
      await sleep(400);
      renewing = Date.now();
      assert.deepEqual(await admin.query("select kyber.renew_proxy($1) as renewed", [proxy]), [{ renewed: true }]);
    }
    assert.equal(await count(admin, "ex_presence"), 1);
    // Left alone, it lapses within its lapse and a sweep, counted from before the last renewal's transaction began.
    assert.deepEqual((await reader.next(3000)).value, []);
    const lapsed = Date.now() - renewing;
    assert.ok(lapsed >= 1000, `lapsed ${lapsed} ms after its last renewal`);
    assert.equal(await count(admin, "kyber.connections"), 0);
    assert.equal(await count(admin, "kyber.proxies"), 0);
    // A lapse is final.
    assert.deepEqual(await admin.query("select kyber.renew_proxy($1) as renewed", [proxy]), [{ renewed: false }]);
    assert.match(await refusal(admin, `select * from kyber.open_connection('${proxy}')`), /the proxy token names no open proxy/);
    await live.close();

    // A closed proxy takes its connections and their rows at once.
    const [{ token: second }] = (await admin.query<{ token: string }>("select kyber.open_proxy() as token")) as [{ token: string }];
    const [carol] = (await admin.query<{ id: string; token: string }>("select id::text, token from kyber.open_connection($1)", [second])) as [{ id: string; token: string }];
    await as(carol).query("insert into ex_presence (who) values ('carol')");
    assert.deepEqual(await admin.query("select lapse::text from kyber.proxies"), [{ lapse: "00:00:30" }]);
    assert.deepEqual(await admin.query("select kyber.close_proxy($1) as closed", [second]), [{ closed: true }]);
    assert.equal(await count(admin, "ex_presence"), 0);
    assert.equal(await count(admin, "kyber.connections"), 0);

    for (const lapse of ["0.5 seconds", "2 days", "null"]) assert.match(await refusal(admin, `select kyber.open_proxy(${lapse === "null" ? "null" : `'${lapse}'`})`), /a proxy's lapse is from 1 second to 1 day/, lapse);
  });

  test("kyber.connection_id(): null with no token, the connection's id, an error once it has ended, and a policy that holds a session to its own", async () => {
    await admin.query("create table ex_cursors (connection_id uuid default kyber.connection_id() references kyber.connections (id) on delete cascade, x int)");
    await admin.query("create role ex_writer login");
    await admin.query("grant select, insert on ex_cursors to ex_writer");
    await admin.query("alter table ex_cursors enable row level security");
    await admin.query("create policy ex_read on ex_cursors for select using (true)");
    await admin.query("create policy ex_own on ex_cursors for insert with check (connection_id = kyber.connection_id())");
    const [{ token: proxy }] = (await admin.query<{ token: string }>("select kyber.open_proxy() as token")) as [{ token: string }];
    const [mine] = (await admin.query<{ id: string; token: string }>("select id::text, token from kyber.open_connection($1)", [proxy])) as [{ id: string; token: string }];
    const [theirs] = (await admin.query<{ id: string; token: string }>("select id::text, token from kyber.open_connection($1)", [proxy])) as [{ id: string; token: string }];
    const writer = client(server.url.replace("postgres@", "ex_writer@"), { max: 1, connection: { "kyber.connection": mine.token } });

    assert.deepEqual(await admin.query("select kyber.connection_id() as id"), [{ id: null }]);
    assert.deepEqual(await writer.query("select kyber.connection_id()::text as id"), [{ id: mine.id }]);
    await writer.query("insert into ex_cursors (x) values (1)");
    assert.match(await refusal(writer, `insert into ex_cursors values ('${theirs.id}', 2)`), /new row violates row-level security policy/);
    assert.deepEqual(await admin.query("select connection_id::text as id, x from ex_cursors"), [{ id: mine.id, x: 1 }]);
    // Its token, not its id, names a connection, and the token is not stored.
    await writer.query(`set kyber.connection = '${mine.id}'`);
    assert.match(await refusal(writer, "select kyber.connection_id()"), /kyber.connection names no open connection/);
    await writer.query(`set kyber.connection = '${mine.token}'`);
    await admin.query("select kyber.close_connection($1)", [mine.token]);
    assert.equal(await count(admin, "ex_cursors"), 0);
    const message = await refusal(writer, "insert into ex_cursors (x) values (3)");
    assert.match(message, /kyber.connection names no open connection/);
    // Not RESET, which goes back to the token the session started with.
    await writer.query("set kyber.connection = ''");
    assert.match(await refusal(writer, "insert into ex_cursors (x) values (4)"), /new row violates row-level security policy/, "a session with no connection writes none under the policy");
    // A live query cannot read it: the worker reruns it in a session of its own, which would not learn of the connection's end.
    await assert.rejects(writer.watch("select kyber.connection_id() as id"), /a live query cannot call kyber's own functions/);
    await admin.query("select kyber.close_proxy($1)", [proxy]);
  });

  test("sql.openConnection(): one proxy for the client, renewed, closed by its end; rows written as a connection's settings end with it", async () => {
    await admin.query("create table ex_cursor (connection_id uuid not null default kyber.connection_id() references kyber.connections (id) on delete cascade, x int)");
    const sql = postgres(server.url, { max: 2, proxyLapse: 1 });
    const a = await sql.openConnection();
    const b = await sql.openConnection();
    assert.equal(await count(admin, "kyber.proxies"), 1, "one proxy for the client's connections");
    assert.deepEqual(a.settings, { "kyber.connection": a.token });
    await sql.as({ settings: a.settings })`insert into ex_cursor (x) values (1)`;
    await sql.as({ settings: b.settings })`insert into ex_cursor (x) values (2)`;
    const cursors = async () => (await admin.query<{ id: string; x: number }>("select connection_id::text as id, x from ex_cursor order by x")).map((r) => [r.id, r.x]);
    assert.deepEqual(await cursors(), [[a.id, 1], [b.id, 2]]);
    await sleep(2500);
    assert.deepEqual(await cursors(), [[a.id, 1], [b.id, 2]], "renewed past its lapse");
    await a.close();
    assert.equal(await a.ended, "closed");
    assert.deepEqual(await cursors(), [[b.id, 2]]);
    await sql.end();
    assert.equal(await b.ended, "closed");
    assert.equal(await count(admin, "kyber.proxies"), 0);
    assert.deepEqual(await cursors(), []);
    await assert.rejects(sql.openConnection(), /The client has ended/);

    // A proxy that lapsed, as one whose process paused past its lapse would: its connections end, and the next opens under another.
    const paused = postgres(server.url, { max: 1, proxyLapse: 1 });
    const c = await paused.openConnection();
    await admin.query("update kyber.proxies set expires_at = now()");
    assert.equal(await c.ended, "lapsed");
    const d = await paused.openConnection();
    assert.notEqual(d.id, c.id);
    assert.equal(await count(admin, "kyber.proxies"), 1);
    // And one that lapsed between renewals: the connection opens under a new proxy at once.
    const e = await paused.openConnection();
    await admin.query("delete from kyber.proxies");
    const f = await paused.openConnection();
    assert.equal(await d.ended, "lapsed");
    assert.equal(await e.ended, "lapsed");
    await paused.as({ settings: f.settings })`insert into ex_cursor (x) values (3)`;
    assert.deepEqual(await cursors(), [[f.id, 3]]);
    await paused.end();
    assert.throws(() => postgres(server.url, { proxyLapse: 0 }), /proxyLapse is a number of seconds, from 1 to 86,400/);
  });

  test("a sweeper for each database with work, which ends once there is none", async () => {
    const one = await database("ex_db_one");
    const two = await database("ex_db_two");
    assert.deepEqual((await sweepers()).filter((d) => d.startsWith("ex_db")), [], "an install alone asks for none");
    await one.query("create table t (ends timestamptz)");
    await one.query("create index on t (ends)");
    await one.query("select kyber.expiry('t', 'ends')");
    const [{ token }] = (await two.query<{ token: string }>("select kyber.open_proxy() as token")) as [{ token: string }];
    await until("a sweeper in each", 5000, async () => (await sweepers()).filter((d) => d.startsWith("ex_db")).join() === "ex_db_one,ex_db_two");
    await one.query("select kyber.expiry('t', null)");
    await two.query("select kyber.close_proxy($1)", [token]);
    await until("both ended", 5000, async () => (await sweepers()).filter((d) => d.startsWith("ex_db")).length === 0);
    assert.deepEqual(await sweeper(one), { sweeper: null, swept: 0 });
  });

  test("DROP DATABASE, CREATE DATABASE … TEMPLATE and ALTER DATABASE … RENAME with a sweeper running: it steps aside, and comes back", async () => {
    const tpl = await database("ex_tpl");
    await tpl.query("create table t (id int, ends timestamptz)");
    await tpl.query("create index on t (ends)");
    await tpl.query("select kyber.expiry('t', 'ends')");
    await tpl.query("insert into t values (1, now() + interval '1 hour'), (2, now() + interval '1 hour'), (3, now() + interval '1 hour')");
    await until("its sweeper", 5000, async () => (await sweepers()).includes("ex_tpl"));
    await tpl.end();
    await admin.query("drop database if exists ex_copy with (force)");
    await admin.query("create database ex_copy template ex_tpl");
    await until("its sweeper back", 5000, async () => (await sweepers()).includes("ex_tpl"));
    // The copy's sweeper came with the statement that made it: no commit of the copy's asked for one.
    await until("the copy's sweeper", 5000, async () => (await sweepers()).includes("ex_copy"));
    const copy = client(at("ex_copy"), { max: 1 });
    await copy.query("update t set ends = now() - interval '1 second' where id = 2");
    await until("swept in the copy", 5000, async () => (await count(copy, "t")) === 2);
    await copy.end();

    await admin.query("alter database ex_tpl rename to ex_renamed");
    await until("its sweeper back under the new name", 5000, async () => (await sweepers()).includes("ex_renamed"));
    const renamed = client(at("ex_renamed"), { max: 1 });
    await renamed.query("update t set ends = now() - interval '1 second' where id = 3");
    await until("swept after the rename", 5000, async () => (await count(renamed, "t")) === 2);
    await renamed.end();

    await admin.query("drop database ex_renamed");
    await admin.query("drop database ex_copy");
    await until("no sweeper left for them", 5000, async () => (await sweepers()).filter((d) => d.startsWith("ex_")).length === 0);
    await sleep(1500);
    assert.doesNotMatch(readFileSync(server.log, "utf8"), /database \d+ does not exist/, "no sweeper started for a database that was dropped");
  });

  test("ALTER DATABASE … RENAME in a transaction block: its sweeper comes back under the new name once the block commits, and under the old one if it rolls back", async () => {
    const db = await database("ex_block");
    await db.query("create table t (id int, ends timestamptz)");
    await db.query("create index on t (ends)");
    await db.query("select kyber.expiry('t', 'ends')");
    await db.query("insert into t values (1, now() + interval '1 hour'), (2, now() + interval '1 hour')");
    await until("its sweeper", 5000, async () => (await sweepers()).includes("ex_block"));
    await db.end();
    const one = client(server.url, { max: 1 });
    // A sweeper asked for before the commit reads the old name: Postgres 14 then finds no database by that name once it has the lock, and ends.
    await one.transaction(async (tx) => {
      await tx.query("alter database ex_block rename to ex_block_renamed");
      await tx.query("select pg_sleep(2)");
    });
    await until("its sweeper back under the new name", 5000, async () => (await sweepers()).includes("ex_block_renamed"));
    const renamed = client(at("ex_block_renamed"), { max: 1 });
    await renamed.query("update t set ends = now() - interval '1 second' where id = 1");
    await until("swept after the rename", 5000, async () => (await count(renamed, "t")) === 1);
    await renamed.end();

    await one
      .transaction(async (tx) => {
        await tx.query("alter database ex_block_renamed rename to ex_block_undone");
        await tx.query("select pg_sleep(1)");
        throw new Error("rolled back");
      })
      .catch(() => {});
    await until("its sweeper back under the name it kept", 5000, async () => (await sweepers()).includes("ex_block_renamed"));
    await one.end();
    await admin.query("drop database ex_block_renamed");
    await until("no sweeper left for it", 5000, async () => !(await sweepers()).includes("ex_block_renamed"));
  });

  test("a table locked past the lock timeout is passed over until the next sweep; the others are swept", async () => {
    await admin.query("create table ex_locked (ends timestamptz)");
    await admin.query("create table ex_free (ends timestamptz)");
    for (const t of ["ex_locked", "ex_free"]) {
      await admin.query(`create index on ${t} (ends)`);
      await admin.query(`select kyber.expiry('${t}', 'ends')`);
    }
    await admin.query("insert into ex_locked values (now() + interval '300 ms')");
    const holder = client(server.url, { max: 1 });
    await holder.transaction(async (tx) => {
      await tx.query("lock table ex_locked in access exclusive mode");
      await sleep(400);
      await admin.query("insert into ex_free values (now() - interval '1 second')");
      await until("the free table swept", 5000, async () => (await count(admin, "ex_free")) === 0);
      await sleep(1200);
    });
    await until("the locked table swept once free", 5000, async () => (await count(admin, "ex_locked")) === 0);
    assert.match(readFileSync(server.log, "utf8"), /kyber's sweeper could not delete the expired rows of public.ex_locked: canceling statement due to lock timeout/);
    for (const t of ["ex_locked", "ex_free"]) await admin.query(`select kyber.expiry('${t}', null)`);
  });

  test("a row another session holds locked past the lock timeout stays until the next sweep, its own or one its delete cascades to, and the rest go", async () => {
    // Expiring throughout, so that one sweeper runs the whole test, and its last check sees what the rest left it.
    await admin.query("create table ex_row_locked_after (ends timestamptz)");
    await admin.query("create index on ex_row_locked_after (ends)");
    await admin.query("select kyber.expiry('ex_row_locked_after', 'ends')");
    await admin.query("create table ex_row_locked (id int primary key, ends timestamptz not null)");
    await admin.query("create index on ex_row_locked (ends)");
    await admin.query("select kyber.expiry('ex_row_locked', 'ends')");
    await admin.query("insert into ex_row_locked select g, now() + interval '1500 ms' from generate_series(1, 10) g");
    const holder = client(server.url, { max: 1 });
    await holder.transaction(async (tx) => {
      await tx.query("select id from ex_row_locked where id = 3 for update");
      await until("every row but the locked one", 8000, async () => (await count(admin, "ex_row_locked")) === 1);
      assert.deepEqual(await admin.query("select id from ex_row_locked"), [{ id: 3 }]);
    });
    await until("the locked row once free", 5000, async () => (await count(admin, "ex_row_locked")) === 0);
    await admin.query("select kyber.expiry('ex_row_locked', null)");

    // A proxy whose connection a locked row references, with a cascade: it stays, and every other lapses.
    await admin.query("create table ex_row_locked_conn (connection_id uuid references kyber.connections (id) on delete cascade)");
    const [{ token: kept }] = (await admin.query<{ token: string }>("select kyber.open_proxy('2 seconds') as token")) as [{ token: string }];
    const [{ token: lapsing }] = (await admin.query<{ token: string }>("select kyber.open_proxy('2 seconds') as token")) as [{ token: string }];
    await admin.query("insert into ex_row_locked_conn select id from kyber.open_connection($1)", [kept]);
    await admin.query("select * from kyber.open_connection($1)", [lapsing]);
    await holder.transaction(async (tx) => {
      await tx.query("select * from ex_row_locked_conn for update");
      await until("the other proxy lapsed", 8000, async () => (await count(admin, "kyber.proxies")) === 1);
    });
    await until("the kept proxy once free", 5000, async () => (await count(admin, "kyber.proxies")) === 0);
    assert.equal(await count(admin, "ex_row_locked_conn"), 0, "its row went with it");
    await admin.query("drop table ex_row_locked_conn");

    // Giving up on a row at once is for those rows alone: a table locked whole is still waited on for the lock timeout.
    await holder.transaction(async (tx) => {
      await tx.query("lock table ex_row_locked_after in access exclusive mode");
      await until("the sweeper waiting on the table past half a second", 5000, async () =>
        (await admin.query("select 1 from pg_locks l join pg_stat_activity a using (pid) where a.backend_type = 'kyber sweeper' and not l.granted and clock_timestamp() - l.waitstart > interval '500 ms'")).length > 0,
      );
    });
    await admin.query("select kyber.expiry('ex_row_locked_after', null)");
  });

  /** The bytes the sweeper's TopMemoryContext holds itself, from its memory contexts written to the server's log. */
  const sweeperTopMemory = async () => {
    const [{ pid }] = (await admin.query<{ pid: number }>("select pid from pg_stat_activity where backend_type = 'kyber sweeper' and datname = current_database()")) as [{ pid: number }];
    const start = readFileSync(server.log, "utf8").length;
    await admin.query("select pg_log_backend_memory_contexts($1)", [pid]);
    let used = -1;
    await until("the sweeper's memory contexts logged", 5000, async () => {
      // Its level is 0 before Postgres 18, and 1 from it.
      const m = new RegExp(`\\[${pid}\\][^\\n]*level: [01]; TopMemoryContext: [^\\n]*?(\\d+) used`).exec(readFileSync(server.log, "utf8").slice(start));
      used = m ? Number(m[1]) : -1;
      return used >= 0;
    });
    return used;
  };

  test("a table that stays locked costs the sweeper no memory, sweep after sweep", async () => {
    await admin.query("create table ex_long_locked (ends timestamptz)");
    await admin.query("create index on ex_long_locked (ends)");
    await admin.query("select kyber.expiry('ex_long_locked', 'ends')");
    // Ended whatever happens: a table left expiring keeps this database's sweeper, which the test of one slot needs free.
    try {
      const holder = client(server.url, { max: 1 });
      const locked = (ms: number) =>
        holder.transaction(async (tx) => {
          await tx.query("lock table ex_long_locked in access exclusive mode");
          await sleep(ms);
        });
      // The first wait's allocations are kept for the next ones.
      await locked(2500);
      const before = await sweeperTopMemory();
      // Five sweeps or so, each passing the table over after the lock timeout.
      await locked(5500);
      assert.equal(await sweeperTopMemory(), before, "the sweeper's TopMemoryContext held more after the table was passed over again and again");
    } finally {
      await admin.query("select kyber.expiry('ex_long_locked', null)");
    }
  });

  test("a row a foreign key holds stays, and the rest go: a connection referenced without a cascade holds its proxy alone", async () => {
    await admin.query("create table ex_held (id int primary key, ends timestamptz not null)");
    await admin.query("create index on ex_held (ends)");
    await admin.query("create table ex_holder (held int references ex_held (id))");
    await admin.query("insert into ex_held select g, now() + interval '1 hour' from generate_series(1, 20) g");
    await admin.query("insert into ex_holder values (3), (7)");
    await admin.query("select kyber.expiry('ex_held', 'ends')");
    await admin.query("update ex_held set ends = now() - interval '1 second'");
    await until("every row but the two held", 5000, async () => (await count(admin, "ex_held")) === 2);
    assert.deepEqual(await admin.query("select id from ex_held order by id"), [{ id: 3 }, { id: 7 }]);
    await until("the refusal logged", 5000, async () => /kyber's sweeper could not delete the expired rows of public.ex_held: update or delete on table "ex_held" violates foreign key constraint/.test(readFileSync(server.log, "utf8")));
    await admin.query("delete from ex_holder");
    await until("the held rows once free", heldWait, async () => (await count(admin, "ex_held")) === 0);
    await admin.query("select kyber.expiry('ex_held', null)");

    // A table that references kyber.connections with no ON DELETE: the one proxy above its row stays, every other lapses.
    await admin.query("create table ex_stuck (connection_id uuid references kyber.connections (id))");
    const [{ token: stuck }] = (await admin.query<{ token: string }>("select kyber.open_proxy('1 second') as token")) as [{ token: string }];
    const [{ token: free }] = (await admin.query<{ token: string }>("select kyber.open_proxy('1 second') as token")) as [{ token: string }];
    await admin.query("insert into ex_stuck select id from kyber.open_connection($1)", [stuck]);
    await admin.query("select * from kyber.open_connection($1)", [free]);
    await until("the free proxy lapsed", 5000, async () => (await count(admin, "kyber.proxies")) === 1);
    assert.deepEqual(await admin.query("select kyber.renew_proxy($1) as renewed", [stuck]), [{ renewed: false }], "lapsed, though its row stays");
    await admin.query("drop table ex_stuck");
    await until("the stuck proxy once free", heldWait, async () => (await count(admin, "kyber.proxies")) === 0);
  });

  test("rows that refused wait out of the delete until each is due, so they cost a few transaction IDs, and the rest go together", async () => {
    await admin.query("create table ex_waiting (id int primary key, ends timestamptz not null)");
    await admin.query("create index on ex_waiting (ends)");
    await admin.query("create table ex_waiting_holder (held int references ex_waiting (id))");
    await admin.query("create index on ex_waiting_holder (held)");
    await admin.query("insert into ex_waiting select g, now() + interval '1 hour' from generate_series(1, 20000) g");
    await admin.query("insert into ex_waiting_holder select g from generate_series(20, 20000, 20) g");
    await admin.query("select kyber.expiry('ex_waiting', 'ends')");
    try {
      await admin.query("update ex_waiting set ends = now() - interval '1 second'");
      await until("every row but the thousand held", 60000, async () => (await count(admin, "ex_waiting")) === 1000);
      // An xid for each held row each time it is tried again; tried at each sweep, as before, they took about 100,000 in 5 s here.
      const xids = async () => Number((await admin.query<{ x: string }>("select pg_snapshot_xmax(pg_current_snapshot())::text as x"))[0]!.x);
      const before = await xids();
      await sleep(5000);
      const spent = (await xids()) - before;
      assert.ok(spent < 5000, `the held rows took ${spent} transaction IDs in 5 s`);
      assert.equal(await count(admin, "ex_waiting"), 1000, "every held row stays");
      await admin.query("delete from ex_waiting_holder");
      await until("the held rows once free", heldWait, async () => (await count(admin, "ex_waiting")) === 0);
    } finally {
      await admin.query("select kyber.expiry('ex_waiting', null)");
    }
  });

  /**
   * A table whose rows the sweeper deletes one at a time: `free` rows nothing holds, and 1,000 newer
   * ones, a full sweep's worth, each held by a foreign key with no ON DELETE. `ends` gives each
   * group's time, or one time for both. `parted` puts the groups in partitions of their own, the free
   * rows behind 3,000 that do not expire, at places past every held row's; `deferred` makes the
   * foreign key DEFERRABLE INITIALLY DEFERRED.
   */
  const heldPage = async (table: string, ends: { free: string; held: string }, { parted = false, deferred = false } = {}) => {
    if (parted) {
      await admin.query(`create table ${table} (id int primary key, ends timestamptz not null) partition by range (id)`);
      await admin.query(`create table ${table}_free partition of ${table} for values from (minvalue) to (100)`);
      await admin.query(`create table ${table}_held partition of ${table} for values from (100) to (10000)`);
      await admin.query(`insert into ${table} select g, now() + interval '1 hour' from generate_series(-3000, -1) g`);
    } else await admin.query(`create table ${table} (id int primary key, ends timestamptz not null)`);
    await admin.query(`create index on ${table} (ends)`);
    await admin.query(`create table ${table}_holder (held int references ${table} (id)${deferred ? " deferrable initially deferred" : ""})`);
    await admin.query(`insert into ${table} select g, now() + interval '1 hour' from generate_series(1, 10) g`);
    await admin.query(`insert into ${table} select g, now() + interval '1 hour' from generate_series(101, 1100) g`);
    await admin.query(`insert into ${table}_holder select g from generate_series(101, 1100) g`);
    await admin.query(`select kyber.expiry('${table}', 'ends')`);
    await admin.query(`update ${table} set ends = case when id < 100 then ${ends.free} else ${ends.held} end where id > 0`);
  };
  const rows = async (table: string, where: string) => Number((await admin.query<{ n: string }>(`select count(*)::text as n from ${table} where ${where}`))[0]!.n);
  const free = (table: string) => rows(table, "id between 1 and 99");
  const held = (table: string) => rows(table, "id >= 100");

  test("a full sweep's worth of held rows does not hide the older rows behind it, nor the ones that expire after", async () => {
    await admin.query("create table ex_progress (ends timestamptz)");
    await admin.query("create index on ex_progress (ends)");
    await admin.query("select kyber.expiry('ex_progress', 'ends')");
    await heldPage("ex_page", { free: "now() - interval '2 hours'", held: "now() - interval '1 hour'" });
    // Another table is swept meanwhile.
    await admin.query("insert into ex_progress select now() - interval '1 second' from generate_series(1, 5)");
    await until("the other table swept", 5000, async () => (await count(admin, "ex_progress")) === 0);
    await until("the ten older rows nothing holds", 5000, async () => (await free("ex_page")) === 0);
    assert.equal(await held("ex_page"), 1000, "every held row stays");

    // Rows that expire after the pass began, older and newer than the held ones, go too.
    await admin.query("insert into ex_page select g, now() - interval '3 hours' from generate_series(11, 15) g");
    await admin.query("insert into ex_page select g, now() - interval '1 second' from generate_series(16, 20) g");
    await until("the rows that expired since", 5000, async () => (await free("ex_page")) === 0);
    assert.equal(await held("ex_page"), 1000);

    await admin.query("delete from ex_page_holder");
    await until("the held rows once free", heldWait, async () => (await count(admin, "ex_page")) === 0);
    for (const t of ["ex_page", "ex_progress"]) await admin.query(`select kyber.expiry('${t}', null)`);
  });

  test("rows that expire at the same time as a full sweep's worth of held rows go, in one table and across partitions", async () => {
    await heldPage("ex_tied", { free: "timestamptz '2000-01-01'", held: "timestamptz '2000-01-01'" });
    await until("the rows nothing holds, at the held rows' time", 5000, async () => (await free("ex_tied")) === 0);
    assert.equal(await held("ex_tied"), 1000);

    // Partitions number their rows' places alike, so a place is told apart by its partition.
    await heldPage("ex_tied_parted", { free: "timestamptz '2000-01-01'", held: "timestamptz '2000-01-01'" }, { parted: true });
    await until("the partition's rows nothing holds", 5000, async () => (await free("ex_tied_parted")) === 0);
    assert.equal(await held("ex_tied_parted"), 1000);
    for (const t of ["ex_tied", "ex_tied_parted"]) await admin.query(`select kyber.expiry('${t}', null)`);
  });

  test("a deferred foreign key, or a deferred constraint trigger that raises, holds its own rows alone", async () => {
    // Postgres queues no deferred trigger in the owner's security-restricted operation: the sweeper checks each delete's at once.
    await heldPage("ex_deferred", { free: "now() - interval '2 hours'", held: "now() - interval '1 hour'" }, { deferred: true });
    await until("the ten older rows nothing holds", 5000, async () => (await free("ex_deferred")) === 0);
    assert.equal(await held("ex_deferred"), 1000, "every held row stays");
    await until("the refusal logged", 5000, async () => /kyber's sweeper could not delete the expired rows of public.ex_deferred: update or delete on table "ex_deferred" violates foreign key constraint/.test(readFileSync(server.log, "utf8")));
    await admin.query("delete from ex_deferred_holder");
    await until("the held rows once free", heldWait, async () => (await count(admin, "ex_deferred")) === 0);
    await admin.query("select kyber.expiry('ex_deferred', null)");

    await admin.query("create table ex_vetoed (id int primary key, ends timestamptz not null)");
    await admin.query("create index on ex_vetoed (ends)");
    await admin.query("create function ex_veto() returns trigger language plpgsql as $$ begin if old.id = 3 then raise exception 'row 3 stays'; end if; return null; end $$");
    await admin.query("create constraint trigger ex_veto after delete on ex_vetoed deferrable initially deferred for each row execute function ex_veto()");
    await admin.query("insert into ex_vetoed select g, now() + interval '1 hour' from generate_series(1, 10) g");
    await admin.query("select kyber.expiry('ex_vetoed', 'ends')");
    await admin.query("update ex_vetoed set ends = now() - interval '1 second'");
    await until("every row but the one the trigger holds", 5000, async () => (await count(admin, "ex_vetoed")) === 1);
    assert.deepEqual(await admin.query("select id from ex_vetoed"), [{ id: 3 }]);
    await admin.query("drop trigger ex_veto on ex_vetoed");
    await until("the held row once free", heldWait, async () => (await count(admin, "ex_vetoed")) === 0);
    await admin.query("select kyber.expiry('ex_vetoed', null)");
  });

  test("a trigger that fails an assertion, raises a code of its own or divides by zero holds its own row alone, a proxy's too", async () => {
    await admin.query("create table ex_failing (id int primary key, ends timestamptz not null)");
    await admin.query("create index on ex_failing (ends)");
    await admin.query(`create function ex_fail() returns trigger language plpgsql as $$ begin
      assert old.id <> 3, 'row 3 stays';
      if old.id = 5 then raise sqlstate 'KB001' using message = 'row 5 stays'; end if;
      perform 1 / (old.id - 7);
      return old;
    end $$`);
    await admin.query("create trigger ex_fail before delete on ex_failing for each row execute function ex_fail()");
    await admin.query("insert into ex_failing select g, now() + interval '1 hour' from generate_series(1, 10) g");
    await admin.query("select kyber.expiry('ex_failing', 'ends')");
    await admin.query("update ex_failing set ends = now() - interval '1 second'");
    await until("every row but the three the trigger holds", 5000, async () => (await count(admin, "ex_failing")) === 3);
    assert.deepEqual(await admin.query("select id from ex_failing order by id"), [{ id: 3 }, { id: 5 }, { id: 7 }]);
    await admin.query("drop trigger ex_fail on ex_failing");
    await until("the held rows once free", heldWait, async () => (await count(admin, "ex_failing")) === 0);
    await admin.query("select kyber.expiry('ex_failing', null)");

    // A row that cascades from a connection, whose trigger fails: its proxy stays, and every other lapses.
    await admin.query("create table ex_audited (connection_id uuid references kyber.connections (id) on delete cascade, kept bool)");
    await admin.query("create function ex_audit() returns trigger language plpgsql as $$ begin assert not old.kept; return old; end $$");
    await admin.query("create trigger ex_audit before delete on ex_audited for each row execute function ex_audit()");
    const [{ token: kept }] = (await admin.query<{ token: string }>("select kyber.open_proxy('1 second') as token")) as [{ token: string }];
    const [{ token: lapsing }] = (await admin.query<{ token: string }>("select kyber.open_proxy('1 second') as token")) as [{ token: string }];
    await admin.query("insert into ex_audited select id, true from kyber.open_connection($1)", [kept]);
    await admin.query("insert into ex_audited select id, false from kyber.open_connection($1)", [lapsing]);
    await until("the other proxy lapsed", 5000, async () => (await count(admin, "kyber.proxies")) === 1);
    assert.deepEqual(await admin.query("select kept from ex_audited"), [{ kept: true }]);
    await admin.query("drop table ex_audited");
    await until("the kept proxy once free", heldWait, async () => (await count(admin, "kyber.proxies")) === 0);
  });

  test("a deadlock between the sweeper and a client's statement ends the sweeper's delete, not the statement", async () => {
    await admin.query("create table ex_dropped (connection_id uuid references kyber.connections (id))");
    // The sweeper's delete holds kyber.connections half a second before it checks the foreign key: the DROP below waits first, as it did once on a slow runner.
    await admin.query("create function public.ex_slow() returns trigger language plpgsql as $$ begin perform pg_sleep(0.5); return old; end $$");
    await admin.query("create trigger ex_slow before delete on kyber.connections for each row execute function public.ex_slow()");
    try {
      const [{ token }] = (await admin.query<{ token: string }>("select kyber.open_proxy('1 second') as token")) as [{ token: string }];
      await admin.query("insert into ex_dropped select id from kyber.open_connection($1)", [token]);
      await until("the sweeper in the lapsed proxy's delete", 5000, async () => (await admin.query("select 1 from pg_stat_activity where backend_type = 'kyber sweeper' and wait_event = 'PgSleep'")).length > 0);
      await admin.query("drop table ex_dropped");
    } finally {
      await admin.query("drop trigger if exists ex_slow on kyber.connections");
      await admin.query("drop function if exists public.ex_slow()");
    }
    await until("the proxy lapsed once free", 5000, async () => (await count(admin, "kyber.proxies")) === 0);
  });

  test("a restart: the launcher asks every database, and its sweeper deletes what expires, with no commit to ask for it", async () => {
    const db = await database("ex_restart");
    await db.query("create table t (id int, ends timestamptz)");
    await db.query("create index on t (ends)");
    await db.query("select kyber.expiry('t', 'ends')");
    await db.query("insert into t values (1, now() + interval '4 seconds'), (2, now() + interval '1 hour')");
    const [{ token }] = (await db.query<{ token: string }>("select kyber.open_proxy('3 seconds') as token")) as [{ token: string }];
    await db.end();
    server.restart(quick);
    admin = client(server.url, { max: 2 });
    await until("its sweeper after the restart", 5000, async () => (await sweepers()).includes("ex_restart"));
    const again = client(at("ex_restart"), { max: 1 });
    await until("swept after the restart", 8000, async () => (await count(again, "t")) === 1);
    await until("the proxy lapsed", 8000, async () => (await count(again, "kyber.proxies")) === 0);
    assert.deepEqual(await again.query("select kyber.renew_proxy($1) as renewed", [token]), [{ renewed: false }]);
  });

  test("with every sweeper slot held, a database left waiting is logged by name, and swept once a slot comes free", async () => {
    server.restart({ ...quick, "kyber.max_databases": "1" });
    admin = client(server.url, { max: 2 });
    // ex_restart's row an hour from its time keeps its sweeper, in the one slot.
    await until("ex_restart's sweeper in the one slot", 15000, async () => (await sweepers()).join() === "ex_restart");
    const db = await database("ex_waiting");
    await db.query("create table t (id int, ends timestamptz)");
    await db.query("create index on t (ends)");
    await db.query("select kyber.expiry('t', 'ends')");
    await db.query("insert into t values (1, now() - interval '1 second')");
    await until("the waiting database logged", 20000, async () =>
      /databases? (?:"[^"]+", )*"ex_waiting"(?:, "[^"]+")*(?: and \d+ more)? ha(?:s|ve) no kyber sweeper: kyber.max_databases \(1\) databases with expiry or proxies hold every slot/.test(readFileSync(server.log, "utf8")),
    );
    assert.equal(await count(db, "t"), 1, "its expired row stays");
    server.restart(quick);
    admin = client(server.url, { max: 2 });
    const again = client(at("ex_waiting"), { max: 1 });
    await until("swept once there is a slot", 8000, async () => (await count(again, "t")) === 0);
  });
});
