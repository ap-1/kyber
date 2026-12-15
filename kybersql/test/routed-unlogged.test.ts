// A live query on an unlogged table, through a host that routes live queries to a standby: a standby has none of an
// unlogged table's rows, since the table writes no WAL, so the client runs that one on main, with kyber.live = main.
//
// The host is KYBER_TEST_ROUTED, the URL of a database on one (a Kyberbase box), which the test may write to. Without it,
// the test makes its own from KYBER_TEST_BIN, a Postgres install's bin directory with kyber installed, and
// KYBER_TEST_PORT, the first of two free ports: a primary, a streaming standby, and a proxy in front that routes as the
// host does (`proxy` in helpers.ts).
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, test } from "node:test";
import postgres from "../src/index.ts";
import { proxy, type Proxy } from "./helpers.ts";

const routed = process.env.KYBER_TEST_ROUTED;
const bin = process.env.KYBER_TEST_BIN;
const base = Number(process.env.KYBER_TEST_PORT ?? 0);
const run = (tool: string, ...args: string[]) => execFileSync(`${bin}/${tool}`, args, { env: { ...process.env, LANG: "en_US.UTF-8" }, stdio: ["ignore", "pipe", "pipe"] }).toString();
// A made standby before Postgres 16 refuses every live query, the ordinary table's too.
const version = !routed && bin ? Number(run("pg_config", "--version").match(/PostgreSQL (\d+)/)![1]) : 0;
const skip = routed
  ? false
  : !bin || !base
    ? "KYBER_TEST_BIN and KYBER_TEST_PORT name no Postgres to make clusters with"
    : version < 16 && "live queries on a standby need Postgres 16";
const table = `routed_unlogged_${process.pid}`;

const start = (dir: string, port: number) => {
  try {
    run("pg_ctl", "-D", dir, "-o", `-p ${port} -k /tmp`, "-l", `${dir}.log`, "-w", "start");
  } catch (e) {
    throw new Error(`${dir} did not start: ${readFileSync(`${dir}.log`, "utf8").split("\n").slice(-6).join("\n")}`, { cause: e });
  }
};
const conf = (dir: string, ...lines: string[]) => appendFileSync(join(dir, "postgresql.conf"), lines.join("\n") + "\n");

let url = routed ?? "";
let root: string | undefined;
let host: Proxy | undefined;

before(async () => {
  if (skip) return;
  if (!routed) {
    root = mkdtempSync(join(tmpdir(), "kyber-routed-"));
    const primary = join(root, "primary");
    const standby = join(root, "standby");
    run("initdb", "-D", primary, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C");
    conf(primary, "wal_level = logical", "max_wal_senders = 10", "max_replication_slots = 10", "listen_addresses = '127.0.0.1'");
    start(primary, base);
    run("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", String(base), "-U", "postgres", "-d", "postgres", "-c", "create extension kyber");
    run("pg_basebackup", "-h", "127.0.0.1", "-p", String(base), "-U", "postgres", "-D", standby, "-R", "-X", "stream");
    conf(standby, "hot_standby = on", "hot_standby_feedback = on");
    start(standby, base + 1);
    host = await proxy(`postgres://postgres@127.0.0.1:${base}/postgres`, true, false, `postgres://postgres@127.0.0.1:${base + 1}/postgres`);
    url = host.url;
  }
  const sql = postgres(url, { onnotice: () => {} });
  await sql.unsafe(`create unlogged table ${table} (id int primary key, v text); select kyber.track('${table}')`);
  await sql.unsafe(`create table ${table}_logged (id int primary key)`);
  await sql.end();
  // The made standby has the tables once it replays their creation.
  if (!routed) {
    const psql = (port: number, q: string) => run("psql", "-X", "-At", "-h", "127.0.0.1", "-p", String(port), "-U", "postgres", "-d", "postgres", "-c", q).trim();
    const lsn = psql(base, "select pg_current_wal_lsn()");
    for (let i = 0; psql(base + 1, `select pg_last_wal_replay_lsn() >= '${lsn}'`) !== "t"; i++) {
      if (i > 300) throw new Error("the standby did not replay the tables' creation");
      await new Promise((r) => setTimeout(r, 100));
    }
  }
});

after(async () => {
  if (skip) return;
  if (routed) {
    const sql = postgres(url, { onnotice: () => {} });
    await sql.unsafe(`drop table if exists ${table}, ${table}_logged`);
    await sql.end();
    return;
  }
  await host?.close();
  for (const dir of ["standby", "primary"]) {
    try {
      run("pg_ctl", "-D", join(root!, dir), "-m", "immediate", "-w", "stop");
    } catch {}
  }
  if (!process.env.KYBER_TEST_KEEP) rmSync(root!, { recursive: true, force: true });
});

test("a live query on a tracked unlogged table runs on main, and follows each write", { skip }, async () => {
  const sql = postgres(url, { onnotice: () => {} });
  try {
    const query = () => sql.unsafe<{ id: number; v: string }[]>(`select id, v from ${table} order by id`);
    const live = await query().watch({ key: (r) => r.id });
    assert.equal(live.data.length, 0);
    await sql.unsafe(`insert into ${table} values (1, 'a')`);
    await live.sync();
    assert.deepEqual(live.data.map((r) => r.v), ["a"]);

    // The same statement again goes to main at once, beside the first.
    const again = await query().watch({ key: (r) => r.id });
    assert.deepEqual(again.data.map((r) => r.v), ["a"]);
    await sql.unsafe(`update ${table} set v = 'b' where id = 1`);
    await live.sync();
    await again.sync();
    assert.deepEqual([live.data[0]!.v, again.data[0]!.v], ["b", "b"]);
    await live.close();
    await again.close();
  } finally {
    await sql.end();
  }
  // Only the made host says where each connection went: one asked for main, and one for the standby before it.
  if (host) {
    const asked = host.seen.map((s) => s["kyber.live"]).filter(Boolean);
    assert.ok(asked.includes("on") && asked.includes("main"), `kyber.live asked for: ${asked.join(", ")}`);
  }
});

test("a live query on an ordinary table still works beside one on main", { skip }, async () => {
  const sql = postgres(url, { onnotice: () => {} });
  const logged = `${table}_logged`;
  try {
    const unlogged = await sql.unsafe<{ id: number }[]>(`select id from ${table} order by id`).watch({ key: (r) => r.id });
    const ordinary = await sql.unsafe<{ id: number }[]>(`select id from ${logged} order by id`).watch({ key: (r) => r.id });
    await sql.unsafe(`insert into ${logged} values (7); insert into ${table} values (8, 'c')`);
    await ordinary.sync();
    await unlogged.sync();
    assert.deepEqual(ordinary.data.map((r) => r.id), [7]);
    assert.ok(unlogged.data.some((r) => r.id === 8));
    await ordinary.close();
    await unlogged.close();
  } finally {
    await sql.end();
  }
});

test("through the host, a live query's first result on the standby shows a table and a row made just before it was asked for", { skip }, async () => {
  // A made standby lags on purpose; a host's lags as it does.
  const delay = (value: string) =>
    host && run("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", String(base + 1), "-U", "postgres", "-d", "postgres", "-c", `alter system set recovery_min_apply_delay = '${value}'`, "-c", "select pg_reload_conf()");
  const sql = postgres(url, { onnotice: () => {} });
  const fresh = `${table}_fresh`;
  // With the standby's worker up, a first run comes as soon as the request does.
  const warm = await sql.unsafe<{ id: number }[]>(`select id from ${table}_logged`).watch();
  delay("500ms");
  try {
    await sql.unsafe(`create table ${fresh} (id int primary key)`);
    await sql.unsafe(`insert into ${fresh} values (1)`);
    const live = await sql.unsafe<{ id: number }[]>(`select id from ${fresh} order by id`).watch({ key: (r) => r.id });
    assert.deepEqual(live.data.map((r) => r.id), [1]);
    await live.close();
    await warm.close();
  } finally {
    delay("0");
    await sql.unsafe(`drop table if exists ${fresh}`);
    await sql.end();
  }
});
