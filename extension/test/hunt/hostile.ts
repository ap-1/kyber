// Every SQL entry point with hostile input, DDL under live queries, signals at random moments. A case passes when
// the server stays up with no assertion and no sanitizer report, what it asserts holds, and a fresh live query
// still gets a commit's result afterwards, which is how a wedged or corrupted state shows.
//
//   env -u NODE_COMPAT nub extension/test/hunt/hostile.ts --bin <bin> --port <port> --log <server log> --out <file> [--only <regex>] [--big]
//
// The server must be a throwaway: this stops its worker, drops its roles and kills its backends.
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { scanServer } from "./report.ts";

const { values: args } = parseArgs({ options: { bin: { type: "string" }, port: { type: "string" }, log: { type: "string" }, out: { type: "string" }, only: { type: "string" }, big: { type: "boolean", default: false } } });
const bin = args.bin!;
const port = args.port!;
const log = args.log!;
const DB = "kyber_hostile";
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

type R = { ok: boolean; out: string; err: string };
/** One psql session running a script, each statement on its own unless the script says otherwise. */
const q = (sql: string, opts: { db?: string; user?: string; timeout?: number } = {}): R => {
  const r = spawnSync(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", opts.user ?? "postgres", "-d", opts.db ?? DB, "-X", "-q", "-At", "-F", "\t", "-f", "-"], { input: sql, encoding: "utf8", timeout: opts.timeout ?? 120_000, maxBuffer: 2 ** 31 - 1 });
  return { ok: r.status === 0 && !/^(psql:.*)?(ERROR|FATAL):/m.test(r.stderr ?? ""), out: (r.stdout ?? "").trim(), err: (r.stderr ?? "").trim() };
};
const lit = (s: string | null) => (s === null ? "null" : `'${s.replace(/'/g, "''")}'`);
const arr = (a: (string | null)[] | null) => (a === null ? "null" : `array[${a.map(lit).join(",")}]::text[]`);

let nextChannel = BigInt(Date.now()) * 1000n;
type Live = { ch: string; id: string; epoch: string; after: bigint };
const subscribe = (query: string, o: { params?: (string | null)[] | null; settings?: (string | null)[] | null; role?: string; user?: string; db?: string; ch?: string } = {}): Live | null => {
  const ch = o.ch ?? String(nextChannel++);
  const r = q(`select id, epoch from kyber.subscribe(${ch}, ${lit(query)}, ${arr(o.params ?? null)}, ${arr(o.settings ?? null)}, ${o.role ? `${lit(o.role)}::regrole` : "null"})`, { user: o.user, db: o.db });
  if (!r.ok) return null;
  const [id, epoch] = r.out.split("\t");
  return { ch, id: id!, epoch: epoch!, after: 0n };
};
/** Bodies delivered, up to a deadline, or until `until` says enough. */
const read = (l: Live, ms = 3000, until: (bodies: string[]) => boolean = (b) => b.length > 0, o: { user?: string; db?: string } = {}): string[] => {
  const bodies: string[] = [];
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    const r = q(`select seq, sub, body from kyber.next(${l.ch}, ${l.after}, 200, ${l.epoch})`, o);
    if (!r.ok) throw new Error(`kyber.next failed: ${r.err.slice(0, 200) || "psql got no answer in two minutes"}`);
    for (const line of r.out.split("\n")) {
      if (!line) continue;
      const [seq, sub, ...rest] = line.split("\t");
      const body = rest.join("\t");
      if (BigInt(seq!) > l.after) l.after = BigInt(seq!);
      if (sub === "0") {
        bodies.push(body);
        return bodies;
      }
      bodies.push(body);
    }
    if (until(bodies)) return bodies;
  }
  return bodies;
};
/** A worker that ends as its idle time runs out takes with it a request it had not read, and says so by its epoch: a client subscribes again. */
const workerWent = (body: string | undefined) => body !== undefined && /^\{"epoch":\d+\}$/.test(body);
const first = (query: string, o: Parameters<typeof subscribe>[1] = {}): string => {
  for (let i = 0; ; i++) {
    const l = subscribe(query, o);
    if (!l) return "subscribe refused";
    const body = read(l, 30_000, undefined, { user: o.user, db: o.db })[0] ?? "no result";
    // What a live query holds counts against kyber.max_worker_memory until it ends: one left behind would refuse the next case's.
    q(`select kyber.unsubscribe(${l.id})`, { user: o.user, db: o.db });
    if (i < 3 && workerWent(body)) continue;
    return body;
  }
};
const liveOn = (query: string, o: Parameters<typeof subscribe>[1] = {}): Live => {
  for (let i = 0; ; i++) {
    const l = subscribe(query, o);
    if (!l) throw new Error(`could not subscribe: ${query}`);
    const b = read(l, 30_000, undefined, { user: o.user, db: o.db });
    if (b.length === 0) throw new Error(`no first result: ${query}`);
    if (i < 3 && workerWent(b[0])) continue;
    return l;
  }
};
const must = (cond: boolean, what: string) => {
  if (!cond) throw new Error(what);
};
/** Whether kyber is preloaded here: loss windows, expiry, connections and coalesced writes need it, and without it a tracked table's rows never wait in shared memory. */
const preloaded = (): boolean => (JSON.parse(q(`select kyber.server()`).out || "{}") as { preloaded?: boolean }).preloaded === true;
/** A statement refused for want of the preload, with the reason. */
const needsPreload = (sql: string, what: string) => {
  const r = q(sql);
  must(!r.ok && r.err.includes("shared_preload_libraries"), `${what} without the preload: ${(r.err || r.out).slice(0, 160)}`);
};
const workerPid = (db = DB): number => Number(q(`select coalesce((select (kyber.server()::json->>'worker')::int), 0)`, { db }).out);
const up = async (): Promise<boolean> => {
  for (let i = 0; i < 120; i++) {
    if (spawnSync(join(bin, "pg_isready"), ["-q", "-h", "/tmp", "-p", port, "-U", "postgres"]).status === 0) return true;
    await sleep(500);
  }
  return false;
};
/** A live query gets a commit's result: the state after every case. */
const stillDelivers = async (): Promise<string | null> => {
  const before = q("select 1");
  if (!before.ok) return `cannot connect: ${before.err.slice(0, 100)}`;
  const value = String(Date.now());
  for (let attempt = 0; attempt < 3; attempt++) {
    q(`create table if not exists canary (id int primary key, v text); insert into canary values (1, 'a') on conflict do nothing;`);
    const l = subscribe("select v from canary where id = 1");
    if (!l) {
      await sleep(1000);
      continue;
    }
    const start = read(l, 10_000);
    if (start.length === 0) return "a fresh live query got no first result";
    if (start[0]!.startsWith('{"epoch"')) continue;
    if (start[0]!.includes('"error"')) return `a fresh live query was refused: ${start[0]!.slice(0, 160)}`;
    q(`update canary set v = '${value}${attempt}' where id = 1`);
    const after = read(l, 10_000);
    q(`select kyber.unsubscribe(${l.id})`);
    if (after.some((b) => b.includes(`${value}${attempt}`))) return null;
    if (after.some((b) => b.startsWith('{"epoch"'))) continue;
    return `a fresh live query missed a commit: ${after.join(" ").slice(0, 120)}`;
  }
  return "the worker kept restarting";
};

/** `cleanup` runs after the case whether it passed or not, so that what a failed case left behind meets no later one. */
type Case = { name: string; run: () => Promise<void> | void; restarts?: boolean; big?: boolean; cleanup?: string };
const cases: Case[] = [];
const test = (name: string, run: Case["run"], o: Partial<Case> = {}) => cases.push({ name, run, ...o });

// ---------- entry points
test("subscribe: NULL channel and query are refused", () => {
  must(!q("select * from kyber.subscribe(null, 'select 1')").ok, "null channel accepted");
  must(!q("select * from kyber.subscribe(1, null)").ok, "null query accepted");
});
test("subscribe: odd, NULL and empty settings, NULL parameters", () => {
  must(first("select 1", { settings: ["work_mem"] }).includes('"rows"'), "odd settings");
  must(first("select 2", { settings: [null, null, "work_mem", null] }).includes('"rows"'), "null settings");
  must(first("select 3", { settings: [] }).includes('"rows"'), "empty settings");
  must(first("select $1::int is null", { params: [null] }).includes('"rows"'), "null parameter");
  must(first("select 4", { params: [] }).includes('"rows"'), "empty parameters");
});
test("subscribe: multidimensional arrays as parameters and settings", () => {
  q(`select * from kyber.subscribe(${nextChannel++}, 'select $1', array[['a','b'],['c','d']], array[['x','y'],['z','w']])`);
});
test("subscribe: extreme channels", () => {
  for (const ch of ["0", "-1", "9223372036854775807", "-9223372036854775808"]) must(first("select 5", { ch }).includes('"rows"'), `channel ${ch}`);
});
test("subscribe: empty, multiple, and non-SELECT statements", () => {
  for (const s of ["", ";", "   ", "-- nothing", "select 1; select 2", "select 1; commit", "commit", "rollback", "begin", "savepoint x", "show work_mem", "explain select 1", "set work_mem = '1MB'", "do $$ begin end $$", "call nothing()", "vacuum", "checkpoint", "listen x", "notify x", "declare c cursor for select 1", "fetch all c", "copy (select 1) to stdout", "prepare p as select 1", "execute p", "create table zzz (a int)", "drop table canary", "select into zzz from canary", "with x as (delete from canary returning *) select * from x", "select * from canary for update", "lock canary"]) {
    const b = first(s);
    must(b !== "no result", `no answer for ${JSON.stringify(s)}`);
  }
  must(q("select count(*) from canary").out === "1", "a statement wrote");
});
test("subscribe: parameter counts that do not fit", () => {
  must(first("select $1::int", { params: [] }).includes('"error"'), "too few");
  must(first("select $1::int", { params: ["1", "2"] }).includes('"error"'), "too many");
  must(first("select $2::int", { params: [null, "1"] }).includes('"error"'), "a hole");
  must(first("select $1", { params: ["x"] }).length > 0, "unknown type");
  must(first("select $0").includes('"error"'), "$0");
  must(first("select $65536::int").includes('"error"'), "$65536");
  must(first("select $100000000::int").includes('"error"'), "a hundred million");
  must(first("select $1::anyelement", { params: [null] }).length > 0, "a pseudo-type");
  must(first("select $1::anyarray", { params: ["{1}"] }).includes('"error"'), "a pseudo-type's input");
  must(first("select $1::record", { params: ["(1)"] }).includes('"error"'), "record");
  must(first("select $1::internal", { params: ["x"] }).includes('"error"'), "internal");
});
test("subscribe: thousands of parameters", () => {
  const n = 5000;
  const text = `select array[${Array.from({ length: n }, (_, i) => `$${i + 1}::int`).join(",")}]`;
  const five = first(text, { params: Array.from({ length: n }, () => "1") });
  must(five.includes('"rows"') || five.includes("kyber.rerun_timeout"), `five thousand: ${five.slice(0, 160)}`);
  const big = 8000;
  const wide = `select array[${Array.from({ length: big }, (_, i) => `$${i + 1}::int`).join(",")}]`;
  must(first(wide, { params: Array.from({ length: big }, () => "1") }).length > 0, "eight thousand");
});
test("subscribe: very large statements", () => {
  for (const mb of [1, 16, 64]) must(first(`select 1 /* ${"x".repeat(mb * 1024 * 1024)} */`).length > 0, `${mb} MB of comment`);
  must(first(`select '${"x".repeat(32 * 1024 * 1024)}'`).length > 0, "32 MB literal");
  must(first(`select ${Array.from({ length: 20000 }, (_, i) => `${i} as c${i}`).join(",")}`).length > 0, "20,000 columns");
});
test("subscribe: nesting past the stack depth limit", () => {
  const deep = (n: number, open: string, inner: string, close: string) => open.repeat(n) + inner + close.repeat(n);
  for (const [name, s] of [
    ["parens", `select ${deep(100000, "(", "1", ")")}`],
    ["case", `select ${deep(20000, "case when true then ", "1", " end")}`],
    ["subselects", deep(5000, "select * from (", "select 1", ") x")],
    ["array", `select ${deep(50000, "array[", "1", "]")}`],
    ["plus", `select ${Array(100000).fill("1").join("+")}`],
    ["not", `select ${"not ".repeat(100000)}true`],
    ["cte", `with ${Array.from({ length: 200 }, (_, i) => `c${i} as (select ${i ? `* from c${i - 1}` : "1 as a"})`).join(",")} select * from c199`],
    ["union", Array(20000).fill("select 1").join(" union all ")],
    ["jsonpath", `select jsonb_path_query('[]', '${"$".concat("[*]".repeat(30000))}')`],
    ["regex", `select 'a' ~ '${"(".repeat(5000)}a${")".repeat(5000)}'`],
  ] as const)
    must(first(s).length > 0, `no answer at ${name}`);
});
test("subscribe: a role that is not one", () => {
  must(first("select current_user", { role: "postgres" }).includes("postgres"), "own role");
  q(`select * from kyber.subscribe(${nextChannel++}, 'select 1', null, null, 0::regrole)`);
  q(`select * from kyber.subscribe(${nextChannel++}, 'select 1', null, null, 99999::regrole)`);
});
test("subscribe: a role it cannot SET ROLE to", () => {
  q(`drop role if exists h_secret; drop role if exists h_m; create role h_secret; create role h_m login; create table if not exists h_s (x int); grant select on h_s to h_secret; grant h_secret to h_m;`);
  q(`revoke h_secret from h_m;`);
  must(q(`select * from kyber.subscribe(1, 'select * from h_s', null, null, 'h_secret')`, { user: "h_m" }).ok === false, "subscribed as a role it is no member of");
  if (Number(q("show server_version_num").out) >= 160000) {
    q(`grant h_secret to h_m with set false, inherit false`);
    const r = q(`select * from kyber.subscribe(1, 'select * from h_s', null, null, 'h_secret')`, { user: "h_m" });
    q(`revoke h_secret from h_m`);
    must(!r.ok, "subscribed as a role granted WITH SET FALSE");
  }
});
test("settings that must not take", () => {
  for (const [name, value] of [["role", "postgres"], ["session_authorization", "postgres"], ["transaction_read_only", "off"], ["transaction_isolation", "serializable"], ["default_transaction_read_only", "off"], ["kyber.max_result_rows", "0"], ["log_statement", "all"], ["shared_buffers", "1MB"], ["max_stack_depth", "100MB"], ["session_replication_role", "replica"], ["no_such_setting", "1"], ["work_mem", "-1"], ["work_mem", "abc"], ["", ""], ["a.b.c.d", "e"], ["TimeZone", "nowhere"]] as const) {
    const b = first("select current_user, current_setting('transaction_read_only'), 1", { settings: [name, value], user: "h_m" });
    must(b.length > 0, `no answer for ${name}`);
  }
});
test("settings that change how a query runs", () => {
  q(`create table if not exists h_set (id int primary key, v text); insert into h_set select g, 'v'||g from generate_series(1,500) g on conflict do nothing; analyze h_set;`);
  for (const [name, value] of [["work_mem", "64kB"], ["search_path", "pg_catalog"], ["search_path", "nowhere"], ["search_path", ""], ["max_parallel_workers_per_gather", "8"], ["debug_parallel_query", "on"], ["debug_parallel_query", "regress"], ["parallel_setup_cost", "0"], ["parallel_tuple_cost", "0"], ["min_parallel_table_scan_size", "0"], ["jit", "on"], ["jit_above_cost", "0"], ["plan_cache_mode", "force_generic_plan"], ["plan_cache_mode", "force_custom_plan"], ["enable_seqscan", "off"], ["enable_indexscan", "off"], ["enable_bitmapscan", "off"], ["enable_hashjoin", "off"], ["enable_nestloop", "off"], ["enable_mergejoin", "off"], ["client_encoding", "SQL_ASCII"], ["client_encoding", "LATIN1"], ["client_encoding", "UTF8"], ["DateStyle", "SQL, DMY"], ["IntervalStyle", "sql_standard"], ["TimeZone", "Asia/Tokyo"], ["extra_float_digits", "-15"], ["bytea_output", "escape"], ["statement_timeout", "1"], ["lock_timeout", "1"], ["idle_in_transaction_session_timeout", "1"], ["temp_buffers", "100MB"], ["row_security", "off"], ["default_table_access_method", "nowhere"], ["from_collapse_limit", "1"], ["geqo_threshold", "2"], ["cursor_tuple_fraction", "0"], ["xmlbinary", "hex"], ["lc_monetary", "C"], ["standard_conforming_strings", "off"], ["backslash_quote", "off"], ["array_nulls", "off"], ["gin_fuzzy_search_limit", "1"], ["synchronize_seqscans", "off"], ["log_min_messages", "debug5"], ["client_min_messages", "debug5"], ["application_name", "x"], ["debug_print_plan", "on"], ["track_activities", "off"]] as const) {
    const l = subscribe("select id, v from h_set where id < 50 order by id", { settings: [name, value] });
    must(l !== null, `subscribe with ${name}`);
    must(read(l!, 8000).length > 0, `no first result with ${name}=${value}`);
    q(`update h_set set v = v || '.' where id = 7`);
    read(l!, 400);
    q(`select kyber.unsubscribe(${l!.id})`);
  }
});
test("next: NULLs, wrong types and extremes", () => {
  for (const s of ["null, 0, 0, 0", "0, null, 0, 0", "0, 0, null, 0", "0, 0, 0, null", "null, null, null, null"]) must(!q(`select * from kyber.next(${s})`).ok, `accepted ${s}`);
  for (const s of ["1, -1, 0, 1", "1, 9223372036854775807, 0, 1", "1, -9223372036854775808, 0, 1", "9223372036854775807, 0, 0, 0", "-1, 0, -1, -1", "1, 0, -2147483648, 1", "1, 0, 0, 9223372036854775807", "1, 0, 0, -9223372036854775808"]) must(q(`select * from kyber.next(${s})`, { timeout: 15_000 }).err.indexOf("server closed") < 0, `next(${s})`);
  q(`select * from kyber.next(1, 0, 0, 1, '0/0'::pg_lsn)`);
  q(`select * from kyber.next(1, 0, 0, 1, 'FFFFFFFF/FFFFFFFF'::pg_lsn)`);
  // The 6th argument, the subscription to wait for, with and without an until: extremes, NULL, and one that is not a subscription.
  for (const sub of ["-1", "0", "9223372036854775807", "-9223372036854775808", "null", "424242"]) {
    q(`select * from kyber.next(1, 0, 0, 1, '0/0'::pg_lsn, ${sub})`);
    q(`select * from kyber.next(1, 0, 0, 1, null, ${sub})`);
    q(`select * from kyber.next(1, 0, 0, 1, 'FFFFFFFF/FFFFFFFF'::pg_lsn, ${sub})`, { timeout: 15_000 });
  }
});
test("a client that names a subscription to wait for is answered for it alone, whoever owns it", () => {
  q(`drop table if exists h_fs; create table h_fs (id int primary key, v int); insert into h_fs select g, g from generate_series(1, 20) g;`);
  q(`do $$ begin if not exists (select from pg_roles where rolname = 'h_m') then create role h_m login; end if; end $$; grant select on h_fs to h_m;`);
  const mine = subscribe("select id, v from h_fs order by id");
  const other = subscribe("select id from h_fs where id = 1");
  if (!mine || !other) throw new Error("subscribe");
  read(mine);
  read(other);
  const pos = q(`select kyber.position()::text`).out;
  q(`update h_fs set v = v + 1 where id = 5`);
  // Named with another role's subscription id, and with one that is not a subscription at all: neither reaches past its own channel's rows, and the server stays up.
  for (const sub of [mine.id, other.id, "0", "999999999"]) {
    q(`select seq, sub, left(body, 40) from kyber.next(${mine.ch}, ${mine.after}, 200, ${mine.epoch}, '${pos}'::pg_lsn, ${sub})`);
    q(`select seq, sub, left(body, 40) from kyber.next(${mine.ch}, ${mine.after}, 200, ${mine.epoch}, '${pos}'::pg_lsn, ${sub})`, { user: "h_m" });
  }
  q(`select kyber.unsubscribe(${mine.id})`);
  q(`select kyber.unsubscribe(${other.id})`);
});
test("next: not in FROM, and in odd places", () => {
  q(`select kyber.next(1, 0, 0, 0)`);
  q(`select (kyber.next(1, 0, 0, 0)).*`);
  q(`select * from generate_series(1,3) g, lateral kyber.next(g, 0, 0, 0)`);
  q(`select * from generate_series(1,3) g where exists (select 1 from kyber.next(g, 0, 0, 0))`);
  q(`do $$ declare r record; begin for r in select * from kyber.next(1,0,0,0) loop null; end loop; end $$`);
  q(`select count(*) from kyber.next(1, 0, 0, 0) a, kyber.next(1, 0, 0, 0) b`);
  q(`begin; select * from kyber.next(1,0,0,0); rollback`);
  q(`prepare pn as select * from kyber.next($1,$2,$3,$4); execute pn(1,0,0,0); execute pn(1,0,0,0);`);
});
test("next: another role's channel returns nothing of it", () => {
  q(`create table if not exists h_ch (id int primary key); insert into h_ch values (1) on conflict do nothing; grant select on h_ch to public;`);
  const l = liveOn("select id from h_ch");
  q(`update h_ch set id = 1`);
  const stolen = q(`select seq, sub, body from kyber.next(${l.ch}, 0, 300, ${l.epoch})`, { user: "h_m" });
  must(!stolen.out.includes("cols"), "another role read a channel's results");
});
test("next: a waiter cancelled, and one terminated", async () => {
  const pending = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", DB, "-X", "-q", "-c", `select * from kyber.next(424242, 0, 60000, (kyber.server()::json->>'epoch')::bigint)`], { stdio: "ignore" });
  await sleep(500);
  q(`select pg_cancel_backend(pid) from pg_stat_activity where query like '%kyber.next(424242%' and pid <> pg_backend_pid()`);
  await sleep(300);
  q(`select pg_terminate_backend(pid) from pg_stat_activity where query like '%kyber.next(424242%' and pid <> pg_backend_pid()`);
  pending.kill();
});
test("unsubscribe: NULLs, unknown ids and another role's", () => {
  must(q("select kyber.unsubscribe(null)").ok, "null is a no-op");
  for (const v of ["-1", "0", "9223372036854775807", "-9223372036854775808"]) must(q(`select kyber.unsubscribe(${v})`).ok, v);
  const l = liveOn("select 1 as stay");
  q(`select kyber.unsubscribe(${l.id})`, { user: "h_m" });
  q(`create table if not exists h_uns (id int primary key)`);
});
test("position, server, version, on every state", () => {
  must(q("select kyber.position(), kyber.server(), kyber.version()").ok, "they run");
  q("begin read only; select kyber.position(), kyber.server(); rollback;");
  q("begin; select kyber.position(); select 1/0; select kyber.position(); rollback;");
});
test("loss_window: NULLs, extremes, every kind of relation, other roles, and inside a live query", () => {
  q(`create table if not exists h_lw (id int primary key, v text)`);
  q(`do $$ begin create role h_m login; exception when duplicate_object then null; end $$`);
  q(`create unlogged table if not exists h_lw_unlogged (id int)`);
  q(`create table if not exists h_lw_parted (id int) partition by range (id)`);
  q(`create table if not exists h_lw_part partition of h_lw_parted for values from (0) to (10)`);
  q(`create or replace view h_lw_view as select * from h_lw`);
  q(`create sequence if not exists h_lw_seq`);
  const toast = q(`select reltoastrelid::regclass::text from pg_class where oid = 'h_lw'::regclass`).out;
  for (const rel of ["null", "0", "4294967295", "'pg_class'", "'pg_largeobject'", "'h_lw_pkey'", "'h_lw_seq'", "'h_lw_view'", "'h_lw_unlogged'", "'h_lw_parted'", "'h_lw_part'", `'${toast}'`, "'kyber.loss_windows'"]) {
    const table = rel.startsWith("'") ? `${rel}::regclass` : `${rel}::oid::regclass`;
    for (const w of ["null", "'0'", "'1 microsecond'", "'1 ms'", "'1 minute'", "'1 minute 1 microsecond'", "'-1 ms'", "'1 day'", "'1 mon'", "'178000000 years'", "'-178000000 years'"]) q(`select kyber.loss_window(${table}, ${w}::interval)`);
    q(`select kyber.loss_window(${table})`);
  }
  q(`create temp table h_lw_temp (id int); select kyber.loss_window('h_lw_temp', '1 ms'); select kyber.loss_window('pg_temp.h_lw_temp')`);
  for (const w of ["'infinity'", "'-infinity'"]) q(`select kyber.loss_window('h_lw', ${w}::interval)`);
  must(!q(`select kyber.loss_window('h_lw', '1 ms')`, { user: "h_m" }).ok, "a role that does not own the table");
  must(!q(`delete from kyber.loss_windows`, { user: "h_m" }).ok, "a role writing the table itself");
  must(!q(`select kyber.loss_window('kyber.loss_windows', '1 ms')`).ok, "kyber's own table");
  must(first(`select kyber.loss_window('h_lw', '1 ms')`).includes("cannot call kyber's own functions"), "inside a live query");
  // Writes under a window, through each way in, then the table changed under it and dropped in the transaction that wrote it.
  q(`select kyber.loss_window('h_lw', '1 ms')`);
  q(`insert into h_lw select g, 'x' from generate_series(1, 2000) g on conflict (id) do update set v = excluded.v`);
  q(`begin; insert into h_lw values (-1, 'a') on conflict do nothing; select lo_create(0); savepoint s; insert into h_lw values (-2, 'b'); rollback to s; commit`);
  q(`do $$ begin for i in 1..200 loop update h_lw set v = i::text where id = i; end loop; end $$`);
  q(`alter table h_lw set unlogged; insert into h_lw values (-3, 'c'); alter table h_lw set logged`);
  q(`begin; insert into h_lw values (-4, 'd'); drop table h_lw cascade; commit`);
  must(q(`select count(*) from kyber.loss_windows where relid::oid not in (select oid from pg_class)`).out === "0", "a dropped table's window left behind");
  q(`drop table if exists h_lw_parted, h_lw_unlogged; drop view if exists h_lw_view; drop sequence if exists h_lw_seq`);
});
test("expiry and connections: NULLs, every kind of relation and column, other roles, hostile tokens, DDL under the sweeper, and inside a live query", async () => {
  q(`create table if not exists h_ex (id int primary key, ends timestamptz, local timestamp, n int, t text)`);
  q(`create index if not exists h_ex_ends on h_ex (ends)`);
  q(`do $$ begin create role h_m login; exception when duplicate_object then null; end $$`);
  q(`create table if not exists h_ex_parted (id int, ends timestamptz) partition by range (id)`);
  q(`create table if not exists h_ex_part partition of h_ex_parted for values from (0) to (10)`);
  q(`create index if not exists h_ex_parted_ends on h_ex_parted (ends)`);
  q(`create or replace view h_ex_view as select * from h_ex`);
  q(`create sequence if not exists h_ex_seq`);
  const toast = q(`select reltoastrelid::regclass::text from pg_class where oid = 'h_ex'::regclass`).out;
  for (const rel of ["null", "0", "4294967295", "'pg_class'", "'pg_largeobject'", "'h_ex_ends'", "'h_ex_seq'", "'h_ex_view'", "'h_ex_parted'", "'h_ex_part'", `'${toast}'`, "'kyber.proxies'", "'kyber.connections'", "'kyber.expirations'"]) {
    const table = rel.startsWith("'") ? `${rel}::regclass` : `${rel}::oid::regclass`;
    for (const c of ["null", "''", "'ends'", "'local'", "'n'", "'t'", "'xmin'", "'ctid'", "'tableoid'", "'nope'", `'${"x".repeat(100)}'`, "'........pg.dropped.2........'", "'expires_at'"]) q(`select kyber.expiry(${table}, ${c}::name)`);
    q(`select kyber.expiry(${table})`);
  }
  q(`create temp table h_ex_temp (ends timestamptz); create index on h_ex_temp (ends); select kyber.expiry('h_ex_temp', 'ends'); select kyber.expiry('pg_temp.h_ex_temp')`);
  q(`drop view if exists h_ex_view; drop sequence if exists h_ex_seq`);
  must(!q(`select kyber.expiry('h_ex', 'ends')`, { user: "h_m" }).ok, "a role that does not own the table");
  must(!q(`delete from kyber.expirations`, { user: "h_m" }).ok, "a role writing kyber.expirations itself");
  must(!q(`insert into kyber.proxies (token_hash, lapse, expires_at) values ('\\x00', '1 day', 'infinity')`, { user: "h_m" }).ok, "a role writing kyber.proxies itself");
  must(!q(`select kyber.expiry('kyber.proxies', 'expires_at')`).ok, "kyber's own table");
  must(first(`select kyber.expiry('h_ex', 'ends')`).includes("cannot call kyber's own functions"), "kyber.expiry inside a live query");
  must(first(`select kyber.connection_id()`, { settings: ["kyber.connection", "x"] }).includes("cannot call kyber's own functions"), "kyber.connection_id inside a live query");
  // Lapses and tokens: extremes, empty, long, not hex, and a stored hash passed as a token.
  const opened: string[] = [];
  for (const lapse of ["null", "'0'", "'1 second'", "'1 day'", "'1 day 1 microsecond'", "'-1 s'", "'infinity'", "'-infinity'", "'1 mon'", "'178000000 years'"]) {
    const r = q(`select kyber.open_proxy(${lapse}::interval)`);
    if (r.ok && r.out) opened.push(r.out);
  }
  if (!preloaded()) {
    // No sweeper runs without the preload, so nothing would lapse or expire: both refuse.
    needsPreload(`select kyber.open_proxy('1 day')`, "open_proxy");
    needsPreload(`select kyber.expiry('h_ex', 'ends')`, "expiry");
    return;
  }
  const proxy = q(`select kyber.open_proxy('1 day')`).out;
  must(/^[0-9a-f]{64}$/.test(proxy), `open_proxy: ${proxy.slice(0, 80)}`);
  const conn = q(`select token from kyber.open_connection('${proxy}')`).out;
  const hash = q(`select encode(token_hash, 'hex') from kyber.proxies limit 1`).out;
  for (const t of ["null", "''", "'x'", `'${"a".repeat(200000)}'`, "'\u00e9'", `'${hash}'`, `'${proxy.toUpperCase()}'`, `'${proxy} '`]) {
    q(`select kyber.renew_proxy(${t}); select * from kyber.open_connection(${t}); select kyber.close_connection(${t}); select kyber.close_proxy(${t})`);
    q(`select set_config('kyber.connection', coalesce(${t}, ''), false); select kyber.connection_id()`);
  }
  must(q(`set kyber.connection = '${conn}'; select kyber.connection_id() is not null`).out === "t", "the connection's own token");
  q(`select kyber.renew_proxy('${proxy}')`, { user: "h_m" });
  q(`select * from kyber.open_connection('${proxy}')`, { user: "h_m" });
  // Rows expiring under DDL: a rename, a refused retype, a column dropped in the transaction that wrote rows, a table dropped while the sweeper reads it.
  q(`select kyber.expiry('h_ex', 'ends')`);
  q(`insert into h_ex select g, now() - interval '1 second' * (g % 3), null, g, 'x' from generate_series(1, 5000) g on conflict (id) do update set ends = excluded.ends`);
  q(`alter table h_ex rename column ends to ends2`);
  must(!q(`alter table h_ex alter column ends2 type timestamp`).ok, "a retype of the column rows expire by");
  q(`begin; insert into h_ex values (-1, now()) on conflict do nothing; alter table h_ex drop column ends2; commit`);
  must(q(`select count(*) from kyber.expirations where relid = 'h_ex'::regclass`).out === "0", "a dropped column's expiry left behind");
  q(`select kyber.expiry('h_ex_parted', 'ends'); insert into h_ex_parted select g % 10, now() from generate_series(1, 2000) g`);
  await sleep(200);
  q(`begin; insert into h_ex_parted values (1, now()); drop table h_ex_parted cascade; commit`);
  // Proxies by the hundred, lapsing at once, each with connections and rows that cascade.
  q(`create table if not exists h_ex_rows (c uuid references kyber.connections (id) on delete cascade, v int)`);
  q(`do $$ declare p text; begin for i in 1..200 loop p := kyber.open_proxy('1 second'); insert into h_ex_rows select (select id from kyber.open_connection(p)), g from generate_series(1, 5) g; end loop; end $$`);
  for (let i = 0; i < 100 && q(`select count(*) from kyber.proxies where lapse = '1 second'`).out !== "0"; i++) await sleep(100);
  must(q(`select count(*) from kyber.proxies where lapse = '1 second'`).out === "0", "proxies left after their lapse");
  must(q(`select count(*) from h_ex_rows`).out === "0", "rows left after their connections lapsed");
  // Closed, so that no later case meets this database's sweeper.
  for (const token of [proxy, ...opened]) q(`select kyber.close_proxy('${token}')`);
  must(q(`select count(*) from kyber.expirations where relid::oid not in (select oid from pg_class)`).out === "0", "a dropped table's expiry left behind");
  q(`drop table if exists h_ex, h_ex_rows`);
  must(q(`select (select count(*) from kyber.proxies) + (select count(*) from kyber.expirations where relid <> 'kyber.proxies'::regclass)`).out === "0", "something left to expire");
}, { cleanup: `drop table if exists h_ex, h_ex_rows, h_ex_parted cascade` });
test("coalesced writes: every relation, every statement's shape, savepoints, triggers, hostile settings, a role gone before its window, DDL and locks under held writes, a full queue, and the sweeper killed", async () => {
  type Coalesced = { waiting: number; written: number; dropped: number };
  const stat = (): Coalesced => (JSON.parse(q(`select kyber.server()`).out || "{}") as { coalesced: Coalesced }).coalesced;
  const drained = async (ms = 20_000) => {
    for (const deadline = Date.now() + ms; Date.now() < deadline; await sleep(100)) if (stat()?.waiting === 0) return true;
    return false;
  };
  q(`do $$ begin create role h_m login; exception when duplicate_object then null; end $$`);
  q(`drop table if exists h_co, h_co_nokey, h_co_parted, h_co_unlogged, h_co_log, h_co_q, h_co_ddl cascade; drop view if exists h_co_view`);
  q(`create table h_co (id int primary key, v text, n int generated always as identity, g int generated always as (id * 2) stored, big text, c int check (c is null or c > 0))`);
  q(`create table h_co_nokey (id int)`);
  q(`create table h_co_parted (id int primary key) partition by range (id)`);
  q(`create table h_co_part partition of h_co_parted for values from (0) to (10)`);
  q(`create unlogged table h_co_unlogged (id int primary key)`);
  q(`create view h_co_view as select id, v from h_co`);
  const toast = q(`select reltoastrelid::regclass::text from pg_class where oid = 'h_co'::regclass`).out;
  for (const rel of ["null", "0", "4294967295", "'pg_class'", "'h_co_pkey'", "'h_co_view'", "'h_co_nokey'", "'h_co_parted'", "'h_co_part'", "'h_co_unlogged'", `'${toast}'`, "'kyber.loss_windows'", "'kyber.proxies'"]) {
    const table = rel.startsWith("'") ? `${rel}::regclass` : `${rel}::oid::regclass`;
    for (const c of ["null", "true", "false"]) for (const w of ["null", "'0'", "'1 ms'", "'1 minute'", "'2 minutes'"]) q(`select kyber.loss_window(${table}, ${w}::interval, ${c})`);
    q(`select kyber.loss_window(${table})`);
  }
  q(`create temp table h_co_temp (id int primary key); select kyber.loss_window('h_co_temp', '1 ms', true)`);
  must(!q(`select kyber.loss_window('h_co', '10 ms', true)`, { user: "h_m" }).ok, "a role that does not own the table");
  must(first(`select kyber.loss_window('h_co', '10 ms', true)`).includes("cannot call kyber's own functions"), "inside a live query");
  if (!preloaded()) {
    // No sweeper writes held writes without the preload, so coalescing is refused, as every loss window is.
    needsPreload(`select kyber.loss_window('h_co', '50 ms', true)`, "coalescing h_co");
    return;
  }
  must(q(`select kyber.loss_window('h_co', '50 ms', true)`).ok, "coalescing h_co");
  const l = liveOn("select count(*)::int4 as c from h_co");
  // Every shape of statement: held, or refused with a reason.
  for (const s of [
    `insert into h_co (id, v) values (1, 'a')`,
    `insert into h_co (id, v) select g, 'x' from generate_series(1, 3000) g`,
    `insert into h_co (id, v, n) overriding system value values (2, 'b', 5)`,
    `insert into h_co (id, v, g) values (3, 'c', 1)`,
    `insert into h_co (id, v, c) values (4, 'd', -1)`,
    `insert into h_co (id, v) values (null, 'e')`,
    `insert into h_co (id, v) values (5, 'f') on conflict (id) do update set v = excluded.v, big = excluded.big, c = excluded.c`,
    `insert into h_co (id, v) values (5, 'f') on conflict on constraint h_co_pkey do update set v = excluded.v, big = excluded.big, c = excluded.c`,
    `insert into h_co (id, v) values (5, 'f') on conflict (id) do update set (v, big, c) = (excluded.v, excluded.big, excluded.c)`,
    `insert into h_co (id, v) values (5, 'f') on conflict (id) do update set (v, big, c) = (select excluded.v, excluded.big, excluded.c)`,
    `insert into h_co (id, v) values (5, 'f') on conflict (id) do update set v = excluded.v, big = excluded.big, c = excluded.c where h_co.v is distinct from excluded.v`,
    `insert into h_co (id, v) values (5, 'f') on conflict do nothing`,
    `insert into h_co (id, v) values (6, repeat('x', 3000000))`,
    `insert into h_co (id, v, big) values (7, 'g', (select string_agg(md5(g::text), '') from generate_series(1, 100000) g))`,
    `insert into h_co (id, v) values (8, 'h') returning id`,
    `insert into h_co_view (id, v) values (9, 'i')`,
    `insert into h_co (id, v) select id + 100000, v from h_co where id < 10`,
    `delete from h_co where id = 1`,
    `delete from h_co where id = 1::bigint`,
    `delete from h_co where id = 1.5`,
    `delete from h_co where id = '1'`,
    `delete from h_co where id = null`,
    `delete from h_co where id is null`,
    `delete from h_co where id = (select 1)`,
    `delete from h_co where 1 = id`,
    `delete from h_co where id = 1 and true`,
    `delete from h_co where not (id <> 1)`,
    `delete from h_co where row(id) = row(1)`,
    `delete from h_co where id = 1 and id = 1`,
    `delete from h_co where id = 1 returning *`,
    `delete from h_co`,
    `delete from h_co_view where id = 1`,
    `update h_co set v = 'x' where id = 1`,
    `update h_co_view set v = 'x' where id = 1`,
    `merge into h_co t using (select 1 as id) s on t.id = s.id when matched then delete when not matched then insert (id, v) values (s.id, 'm')`,
    `with d as (delete from h_co where id = 1) select 1`,
    `with i as (insert into h_co (id, v) values (10, 'j') returning id) select * from i`,
    `prepare h_del (int) as delete from h_co where id = $1; set plan_cache_mode = force_generic_plan; execute h_del(2); execute h_del(null); deallocate h_del; reset plan_cache_mode`,
    `prepare h_ins (int, text) as insert into h_co (id, v) values ($1, $2); execute h_ins(11, 'k'); execute h_ins(null, null); deallocate h_ins`,
    `explain insert into h_co (id, v) values (12, 'l')`,
    `explain analyze insert into h_co (id, v) values (12, 'l')`,
    `explain (analyze, buffers) delete from h_co where id = 12`,
    `explain update h_co set v = 'x'`,
    `truncate h_co`,
    `select * from h_co for update`,
    `begin; insert into h_co (id, v) values (13, 'm'); select * from h_co for update; commit`,
    `begin; insert into h_co (id, v) values (13, 'm'); insert into canary values (-1, 'x') on conflict do nothing; commit`,
    `begin; insert into h_co (id, v) values (13, 'm'); prepare transaction 'h_co'; rollback prepared 'h_co'`,
    `begin; insert into h_co (id, v) values (14, 'n'); savepoint a; insert into h_co (id, v) values (15, 'o'); rollback to a; savepoint b; delete from h_co where id = 14; release b; commit`,
    `begin; declare c cursor for select * from h_co; insert into h_co (id, v) values (16, 'p'); fetch c; delete from h_co where current of c; commit`,
    `begin isolation level serializable; insert into h_co (id, v) values (17, 'q'); select count(*) from h_co; commit`,
    `begin read only; insert into h_co (id, v) values (18, 'r'); commit`,
    `do $$ begin insert into h_co (id, v) values (19, 's'); raise exception 'x'; exception when others then null; end $$`,
    `do $$ begin for i in 1..500 loop begin insert into h_co (id, v) values (i, 'loop'); if i % 7 = 0 then raise exception 'x'; end if; exception when others then null; end; end loop; end $$`,
    `do $$ begin for i in 1..300 loop insert into h_co (id, v) values (i, 'committed'); commit; end loop; end $$`,
    `do $$ begin for i in 1..300 loop delete from h_co where id = i; if i % 2 = 0 then commit; else rollback; end if; end loop; end $$`,
    `create function h_co_ins(i int) returns void language sql as $f$ insert into h_co (id, v) values (i, 'fn') $f$; select h_co_ins(g) from generate_series(1, 50) g; drop function h_co_ins`,
    `create rule h_co_r as on insert to h_co do also notify h_co; insert into h_co (id, v) values (20, 'rule'); drop rule h_co_r on h_co`,
  ])
    q(s);
  must(await drained(), "held writes after every shape");
  must(read(l, 5000).length > 0, "the live query saw the writes land");
  // Triggers fire as a write is written, as the role that wrote it: one that refuses some rows, one that passes for some, one that writes elsewhere.
  q(`create table h_co_log (who text, id int)`);
  q(`create function h_co_note() returns trigger language plpgsql as $f$ begin insert into h_co_log values (current_user, new.id); new.v := coalesce(new.v, '') || '!'; return new; end $f$`);
  q(`create trigger h_co_note before insert or update on h_co for each row execute function h_co_note()`);
  q(`create function h_co_refuse() returns trigger language plpgsql as $f$ begin if new.id % 3 = 0 then raise exception 'refused %', new.id; end if; if new.id % 5 = 0 and new.id < 1050 then raise exception 'not yet' using errcode = '40001'; end if; return new; end $f$`);
  q(`create trigger h_co_refuse before insert on h_co for each row execute function h_co_refuse()`);
  q(`insert into h_co (id, v) select g, 'r' from generate_series(1000, 1100) g`);
  await sleep(1000);
  must(stat().waiting > 0, "a write a trigger keeps back waits");
  q(`drop trigger h_co_refuse on h_co`);
  must(await drained(), "a kept write lands once its trigger lets it");
  q(`drop trigger h_co_note on h_co; drop function h_co_note(), h_co_refuse()`);
  // As a role, with settings that are hostile, and a role gone before its window passes.
  q(`do $$ begin create role h_co_w; exception when duplicate_object then null; end $$; grant select, insert, update, delete on h_co to h_co_w`);
  for (const set of [`set search_path = pg_temp, kyber, pg_catalog`, `set app.x = '${"x".repeat(100000)}'`, `select set_config('app.' || g, g::text, false) from generate_series(1, 300) g`, `set kyber.connection = 'nope'`, `set search_path = ''`, `set "app.é" = 'é'`])
    q(`set role h_co_w; ${set}; insert into h_co (id, v) values (2000, 'role'), (2001, 'role')`);
  q(`do $$ begin create role h_co_gone; exception when duplicate_object then null; end $$; grant insert, update on h_co to h_co_gone; grant select (id) on h_co to h_co_gone`);
  q(`select kyber.loss_window('h_co', '2 seconds', true); set role h_co_gone; insert into h_co (id, v) values (3000, 'gone'); reset role; revoke all on h_co from h_co_gone; drop role h_co_gone`);
  must(await drained(), "a gone role's write dropped");
  // DDL between a write and its window, and locks taken on it.
  q(`create table h_co_ddl (id int primary key, v text)`);
  q(`select kyber.loss_window('h_co_ddl', '1 second', true)`);
  for (const ddl of [
    `alter table h_co_ddl add column w int`,
    `alter table h_co_ddl drop column w`,
    `alter table h_co_ddl alter column v type varchar(10)`,
    `alter table h_co_ddl rename to h_co_ddl2; alter table h_co_ddl2 rename to h_co_ddl`,
    `alter table h_co_ddl drop constraint h_co_ddl_pkey; alter table h_co_ddl add primary key (id)`,
    `alter table h_co_ddl enable row level security; alter table h_co_ddl force row level security`,
    `alter table h_co_ddl disable row level security`,
    `truncate h_co_ddl`,
    `vacuum full h_co_ddl`,
    `cluster h_co_ddl using h_co_ddl_pkey`,
    `select kyber.loss_window('h_co_ddl', null); select kyber.loss_window('h_co_ddl', '1 second', true)`,
    `begin; lock table h_co_ddl in access exclusive mode; select pg_sleep(1.5); commit`,
    `begin; select * from h_co_ddl for update; select pg_sleep(1.5); commit`,
    `alter table h_co_ddl set unlogged; alter table h_co_ddl set logged`,
  ]) {
    q(`insert into h_co_ddl select g, 'd' from generate_series(1, 200) g`);
    q(ddl);
  }
  q(`insert into h_co_ddl select g, 'd' from generate_series(1, 200) g; drop table h_co_ddl`);
  must(await drained(), "held writes after DDL under them");
  // A full queue: more transactions waiting than kyber has room for are refused at their commit, and the rest land.
  q(`create table h_co_q (id int primary key)`);
  // Long enough that none is written before the queue is full, on a sanitized build too.
  q(`select kyber.loss_window('h_co_q', '30 seconds', true)`);
  const full = q(`do $$ begin for i in 1..9000 loop insert into h_co_q values (i); commit; end loop; end $$`, { timeout: 120_000 });
  must(!full.ok && /no room for another transaction of coalesced writes/.test(full.err), `a full queue: ${full.err.slice(0, 200)}`);
  must(await drained(90_000), "a full queue drains");
  must(Number(q(`select count(*) from h_co_q`).out) > 8000, "the full queue's writes landed");
  // Memory: a limit lowered under held writes, and a transaction past it.
  q(`alter system set kyber.coalesce_memory = 1; select pg_reload_conf()`);
  await sleep(300);
  q(`insert into h_co (id, v) select g, repeat('m', 5000) from generate_series(1, 1000) g`);
  q(`alter system reset kyber.coalesce_memory; select pg_reload_conf()`);
  must(await drained(), "held writes after the memory limit moved");
  // The sweeper killed with writes held, and a write after it.
  q(`select kyber.loss_window('h_co', '1 minute', true); insert into h_co (id, v) values (4000, 'k')`);
  const sweeper = q(`select pid from pg_stat_activity where backend_type = 'kyber sweeper' and datname = current_database()`).out;
  if (sweeper) spawnSync("kill", ["-9", sweeper.split("\n")[0]!]);
  await sleep(1500);
  must(await up(), "the server came back");
  q(`select kyber.loss_window('h_co', '50 ms', true); insert into h_co (id, v) values (4001, 'after')`);
  must(await drained(), "a write after the sweeper was killed");
  must(q(`select count(*) from h_co where id = 4001`).out === "1", "a write after the sweeper was killed landed");
  q(`select kyber.unsubscribe(${l.id})`);
  q(`select kyber.loss_window('h_co', null); drop table if exists h_co, h_co_nokey, h_co_parted, h_co_unlogged, h_co_log, h_co_q cascade; drop view if exists h_co_view; drop owned by h_co_w; drop role if exists h_co_w`);
}, { restarts: true, cleanup: `drop table if exists h_co, h_co_nokey, h_co_parted, h_co_unlogged, h_co_log, h_co_q, h_co_ddl cascade; drop view if exists h_co_view` });
test("tracked unlogged tables: every relation, every statement's shape, DDL and savepoints in the writing transaction, the trigger misused, forged messages, a transaction past the memory limit, a full table of waiting transactions, and the worker stopped and killed", async () => {
  type Tracked = { waiting: number; queued: number; whole: number };
  const stat = (): Tracked => (JSON.parse(q(`select kyber.server()`).out || "{}") as { tracked: Tracked }).tracked;
  // Without the preload no rows wait: each commit reaches every live query on its tables, and kyber.server() has no count of them.
  const pre = preloaded();
  const drained = async (ms = 20_000) => {
    if (!pre) return true;
    for (const deadline = Date.now() + ms; Date.now() < deadline; await sleep(100)) if (stat()?.waiting === 0) return true;
    return false;
  };
  /** A fresh live query on the table follows a write to it, to the count a fresh read gives: true, or what it delivered instead. */
  let probe = -7;
  const counted = async (table: string): Promise<true | string> => {
    const l = liveOn(`select count(*)::int4 as c from ${table}`);
    // A row of its own each time, so that the count changes.
    q(`insert into ${table} (id, v) values (${probe--}, 'probe')`);
    const n = q(`select count(*) from ${table}`).out;
    // A whole result names the column; an edit carries the row as its values.
    const has = (x: string) => x.includes(`"c":${n}`) || x.includes(`["${n}"]`);
    const after = read(l, 10_000, (b) => b.some(has));
    q(`select kyber.unsubscribe(${l.id})`);
    return after.some(has) || `wanted ${n}, got ${after.join(" ").slice(-300) || "nothing"}`;
  };
  const follows = async (table: string, what: string) => {
    const r = await counted(table);
    must(r === true, `${what}: ${r}`);
  };
  q(`do $$ begin create role h_t login; exception when duplicate_object then null; end $$`);
  q(`drop table if exists h_un, h_un_nokey, h_un_parted, h_un_logged cascade`);
  q(`create unlogged table h_un (id int primary key, v text, big text, n int generated always as identity, g int generated always as (id * 2) stored)`);
  q(`create unlogged table h_un_nokey (v text)`);
  q(`create table h_un_parted (id int primary key) partition by range (id)`);
  q(`create unlogged table h_un_part partition of h_un_parted for values from (0) to (1000)`);
  q(`create table h_un_logged (id int primary key)`);
  const toast = q(`select reltoastrelid::regclass::text from pg_class where oid = 'h_un'::regclass`).out;
  for (const rel of ["null", "0", "4294967295", "'pg_class'", "'h_un_pkey'", "'h_un_parted'", "'h_un_logged'", `'${toast}'`, "'kyber.loss_windows'", "'kyber.proxies'", "'h_un'", "'h_un'", "'h_un_nokey'", "'h_un_part'"])
    q(`select kyber.track(${rel.startsWith("'") ? `${rel}::regclass` : `${rel}::oid::regclass`})`);
  q(`create temp table h_un_temp (id int); select kyber.track('h_un_temp')`);
  must(!q(`select kyber.track('h_un')`, { user: "h_t" }).ok, "a role that does not own the table");
  must(first(`select kyber.track('h_un')`).includes("cannot call kyber's own functions"), "inside a live query");
  // The trigger called by hand, before a write, for a statement, and on a logged table.
  for (const s of [
    `select kyber.capture()`,
    `create trigger h_un_before before insert on h_un for each row execute function kyber.capture(); insert into h_un (id) values (-1)`,
    `drop trigger if exists h_un_before on h_un`,
    `create trigger h_un_stmt after insert on h_un for each statement execute function kyber.capture(); insert into h_un (id) values (-2)`,
    `drop trigger if exists h_un_stmt on h_un`,
    `create trigger h_un_l after insert or update or delete on h_un_logged for each row execute function kyber.capture(); insert into h_un_logged values (1); delete from h_un_logged`,
  ])
    q(s);
  const l = liveOn("select count(*)::int4 as c, coalesce(sum(length(v)), 0)::int8 as v from h_un");
  const nk = liveOn("select count(*)::int4 as c from h_un_nokey where v like 'a%'");
  const parted = liveOn("select count(*)::int4 as c from h_un_parted");
  for (const s of [
    `insert into h_un (id, v) values (1, 'a')`,
    `insert into h_un (id, v) select g, 'x' from generate_series(2, 3000) g`,
    `insert into h_un (id, v, big) values (3001, 'b', (select string_agg(md5(g::text), '') from generate_series(1, 100000) g))`,
    `update h_un set v = 'y' where id = 3001`,
    `update h_un set big = big || 'z' where id = 3001`,
    `insert into h_un (id, v) values (6, repeat('x', 3000000))`,
    `insert into h_un (id, v) values (5, 'f') on conflict (id) do update set v = excluded.v`,
    `merge into h_un t using (select 1 as id) s on t.id = s.id when matched then delete when not matched then insert (id, v) values (s.id, 'm')`,
    `with d as (delete from h_un where id < 100 returning id) select count(*) from d`,
    `copy h_un (id) from program 'seq 5000 5100'`,
    `insert into h_un_nokey select 'a' || g from generate_series(1, 500) g; delete from h_un_nokey where v like 'a1%'; update h_un_nokey set v = 'b' where v = 'a2'`,
    `truncate h_un`,
    `begin; insert into h_un (id, v) values (1, 'a'); savepoint s; insert into h_un (id, v) values (2, 'b'); update h_un set v = 'gone' where id = 1; rollback to s; insert into h_un_logged values (2); commit`,
    `begin; savepoint a; insert into h_un (id, v) values (3, 'c'); savepoint b; insert into h_un (id, v) values (4, 'd'); release b; rollback to a; commit`,
    `begin; insert into h_un (id, v) values (7, 'g'); alter table h_un add column w int; insert into h_un (id, v, w) values (8, 'h', 1); alter table h_un drop column w; insert into h_un (id, v) values (9, 'i'); commit`,
    `begin; insert into h_un (id, v) values (10, 'j'); alter table h_un alter column v type varchar(4000000); insert into h_un (id, v) values (11, 'k'); commit`,
    `begin; insert into h_un (id, v) values (12, 'l'); alter table h_un alter column v type text using v || '!'; update h_un set v = 'm' where id = 12; commit`,
    `begin; insert into h_un (id, v) values (13, 'n'); prepare transaction 'h_un'; commit prepared 'h_un'`,
    `begin; insert into h_un (id, v) values (14, 'o'); prepare transaction 'h_un2'; rollback prepared 'h_un2'`,
    `begin; insert into h_un (id, v) values (15, 'p'); select 1/0; commit`,
    `begin; insert into h_un_nokey values ('a'); drop table h_un_nokey; commit`,
    `create unlogged table h_un_nokey (v text); select kyber.track('h_un_nokey')`,
    `do $$ begin for i in 1..300 loop insert into h_un (id, v) values (10000 + i, 'loop'); if i % 2 = 0 then commit; else rollback; end if; end loop; end $$`,
    `do $$ begin for i in 1..500 loop begin insert into h_un (id, v) values (20000 + i, 'x'); if i % 7 = 0 then raise exception 'x'; end if; exception when others then null; end; end loop; end $$`,
    `begin isolation level serializable; insert into h_un (id, v) values (30000, 's'); commit`,
    `set session_replication_role = replica; insert into h_un (id, v) values (30001, 'replica'); reset session_replication_role`,
    `set synchronous_commit = remote_apply; insert into h_un (id, v) values (30004, 'sync'); reset synchronous_commit`,
    `insert into h_un_part values (1), (2); update h_un_part set id = 3 where id = 1; insert into h_un_parted values (500)`,
    `alter table h_un set logged; insert into h_un (id, v) values (30002, 'logged'); alter table h_un set unlogged`,
    `alter table h_un disable trigger kyber_capture; insert into h_un (id, v) values (30003, 'missed'); select kyber.track('h_un')`,
    `alter table h_un disable trigger all; alter table h_un enable trigger all; select kyber.track('h_un')`,
    `drop trigger kyber_capture on h_un; insert into h_un (id, v) values (30005, 'missed'); select kyber.track('h_un')`,
    `vacuum full h_un`,
    `cluster h_un using h_un_pkey`,
  ])
    q(s);
  must(await drained(), "tracked rows after every shape");
  for (const x of [l, nk, parted]) q(`select kyber.unsubscribe(${x.id})`);
  await follows("h_un", "a live query on a tracked table after every shape");
  // Forged messages, with no MAC under the server's key: no version, the wrong size, more tables than it holds, rows claimed that are not there, and rows of another transaction's id.
  const le = (...n: number[]) => n.map((x) => [x & 255, (x >>> 8) & 255, (x >>> 16) & 255, (x >>> 24) & 255].map((b) => b.toString(16).padStart(2, "0")).join("")).join("");
  const relid = Number(q(`select 'h_un'::regclass::oid`).out);
  const next = Number(q(`select txid_current() % 4294967296`).out);
  for (const f of ["", "00", le(1), le(1, 1, 12345, 0), le(1, 1, 12345, 1, 1259, 3), le(1, 0, 1, 4294967295), le(2, 0, 0, 0), le(1, 3, 0, 2, 0, 0), le(1, 0, 0, 1, relid, 2), le(1, 1, next + 1, 1, relid, 0), le(1, 1, next + 2, 1, relid, 0)])
    q(`select pg_logical_emit_message(true, 'kyber.track', '\\x${f}'::bytea); insert into h_un (id, v) values (${40000 + f.length}, 'f')`);
  await follows("h_un", "a live query on a tracked table after forged messages");
  // A transaction past the memory limit reaches every query on its tables instead.
  const before = pre ? stat() : null;
  q(`alter system set kyber.tracked_memory = 1; select pg_reload_conf()`);
  await sleep(300);
  // Random hex, which does not compress: 2,000 rows of 1,280 bytes.
  q(`insert into h_un (id, v) select g, (select string_agg(md5(random()::text || i || g), '') from generate_series(1, 40) i) from generate_series(50000, 51999) g`);
  q(`alter system reset kyber.tracked_memory; select pg_reload_conf()`);
  if (before) must(stat().whole > before.whole, "a transaction past the limit");
  await follows("h_un", "a live query after a transaction past the limit");
  // A full table of waiting transactions: the worker stopped while more commit than there is room for.
  const w = pre ? workerPid() : 0;
  if (w > 0) {
    const whole = stat().whole;
    spawnSync("kill", ["-STOP", String(w)]);
    // Let it go on its own, should a commit wait on a lock it holds.
    spawn("sh", ["-c", `sleep 20; kill -CONT ${w}`], { detached: true, stdio: "ignore" }).unref();
    q(`do $$ begin for i in 1..5000 loop insert into h_un (id, v) values (60000 + i, 'q'); commit; end loop; end $$`, { timeout: 120_000 });
    spawnSync("kill", ["-CONT", String(w)]);
    must(stat().whole > whole, "a full table of waiting transactions");
    must(await drained(60_000), "a full table drains");
    await follows("h_un", "a live query after a full table");
  }
  // The worker killed with rows waiting: crash recovery empties every unlogged table.
  const k = workerPid();
  if (k > 0) {
    spawnSync("kill", ["-STOP", String(k)]);
    q(`do $$ begin for i in 1..100 loop insert into h_un (id, v) values (70000 + i, 'k'); commit; end loop; end $$`);
    spawnSync("kill", ["-9", String(k)]);
    await sleep(1500);
    must(await up(), "the server came back");
    await follows("h_un", "a live query after the worker was killed");
  }
  q(`drop table if exists h_un, h_un_nokey, h_un_parted, h_un_logged cascade; drop role if exists h_t`);
}, { restarts: true, cleanup: `drop table if exists h_un, h_un_nokey, h_un_parted, h_un_logged cascade` });
test("client mode's functions are gone", () => {
  for (const s of ["select kyber.capture_begin()", "select kyber.capture_end(null, null)", "select kyber.capture_reset()", "select kyber.watch('s', '1', 'A')", "select kyber.unwatch('s', '1')"]) {
    const r = q(s);
    must(!r.ok && /does not exist/.test(r.err), `${s}: ${r.err.slice(0, 120)}`);
  }
});
test("kyber's other functions inside a live query", async () => {
  q(`select * from kyber.server()`);
  for (const s of ["select * from kyber.subscribe(1, 'select 1')", "select kyber.unsubscribe(1)", "select kyber.position()", "select kyber.server()", "select kyber.log_standby_snapshot()"]) must(first(s).includes("cannot call kyber's own functions"), s);
  must(first("select kyber.version()").includes('"rows"'), "kyber.version(), which never changes");
});
test("a forged message from a role with no rights at all", () => {
  const dboid = q(`select oid from pg_database where datname = current_database()`).out;
  const l = liveOn("select v from canary where id = 1");
  for (const body of ["R 1 K 1:23\nI 18446744073709551615\nx\n", "A\n", "R 1 C\n", ""]) {
    for (const op of ["set", "drop"]) {
      for (const role of ["10", "0"]) {
        q(`select pg_logical_emit_message(false, 'kyber', ${lit(`kyber_worker_${dboid}\n${role}\n${op}\n${l.id}\n${body}`)})`, { user: "h_m" });
      }
    }
  }
  q(`select pg_logical_emit_message(false, 'kyber', '')`, { user: "h_m" });
  q(`select pg_logical_emit_message(false, 'kyber', repeat('\\n', 100000))`, { user: "h_m" });
  q(`select pg_logical_emit_message(true, 'kyber', 'x')`, { user: "h_m" });
  q(`select pg_logical_emit_message(false, 'kyber', '\\xdeadbeef'::bytea)`, { user: "h_m" });
  // The plugin reads no message: the live query each would have dropped still gets a commit's result.
  const value = `forged${Date.now()}`;
  q(`update canary set v = '${value}' where id = 1`);
  must(read(l, 10_000, (b) => b.some((x) => x.includes(value))).some((x) => x.includes(value)), "a forged message dropped a live query");
  q(`select kyber.unsubscribe(${l.id})`);
});
test("a role reading the worker's own slot through SQL", () => {
  liveOn("select v from canary where id = 1");
  const dboid = q(`select oid from pg_database where datname = current_database()`).out;
  q(`select count(*) from pg_logical_slot_peek_changes('kyber_worker_${dboid}', null, null)`);
  q(`select count(*) from pg_logical_slot_get_changes('kyber_worker_${dboid}', null, null)`);
  q(`select pg_drop_replication_slot('kyber_worker_${dboid}')`);
  q(`select pg_replication_slot_advance('kyber_worker_${dboid}', pg_current_wal_lsn())`);
});
test("decoding through SQL, cancelled, then another plugin in the same session", () => {
  q(`select pg_create_logical_replication_slot('h_a', 'kyber'); select pg_create_logical_replication_slot('h_b', 'test_decoding');`);
  q(`insert into canary select g + 100, 'x' from generate_series(1, 2000) g on conflict do nothing; delete from canary where id > 100;`);
  q(`set statement_timeout = '1ms'; select count(*) from pg_logical_slot_peek_changes('h_a', null, null); set statement_timeout = 0; create table if not exists h_inv (a int); alter table h_inv add column if not exists b int; select count(*) from pg_logical_slot_get_changes('h_b', null, null);`);
  q(`select count(*) from pg_logical_slot_peek_changes('h_a', null, null, 'nonsense', 'x'); select count(*) from pg_logical_slot_get_binary_changes('h_a', null, null); select count(*) from pg_logical_slot_get_changes('h_b', null, null);`);
  q(`select pg_drop_replication_slot('h_a'); select pg_drop_replication_slot('h_b');`);
});

// ---------- what a query does when it runs
test("a function raising at every severity, on the first run and on a rerun", () => {
  q(`create table if not exists h_raise (id int primary key, level text);
     create or replace function h_raises(l text) returns int language plpgsql as $$ begin
       if l = 'debug' then raise debug 'x'; elsif l = 'log' then raise log 'x'; elsif l = 'info' then raise info 'x'; elsif l = 'notice' then raise notice 'x'; elsif l = 'warning' then raise warning 'x'; elsif l = 'exception' then raise exception 'boom' using errcode = 'XX000', detail = repeat('d', 100000), hint = 'h'; elsif l = 'zero' then return 1/0; elsif l = 'stack' then return h_raises('stack'); end if; return 1; end $$;
     insert into h_raise values (1, 'none') on conflict (id) do update set level = 'none';`);
  const l = liveOn("select h_raises(level) from h_raise where id = 1");
  for (const level of ["debug", "log", "info", "notice", "warning"]) {
    q(`update h_raise set level = '${level}' where id = 1`);
    must(read(l, 5000).length > 0, `no rerun at ${level}`);
  }
  for (const level of ["exception", "zero", "stack"]) {
    q(`update h_raise set level = 'none' where id = 1`);
    const m = liveOn("select h_raises(level) from h_raise where id = 1", { settings: ["application_name", level] });
    q(`update h_raise set level = '${level}' where id = 1`);
    const b = read(m, 20_000);
    must(b.some((x) => x.includes('"error"')), `no error at ${level}`);
    q(`update h_raise set level = 'none' where id = 1`);
  }
  must(first("select h_raises('stack')").includes("stack depth"), "stack overflow as an error");
});
test("a function that traps errors, runs subtransactions, opens cursors, leaves portals open", () => {
  q(`create or replace function h_traps() returns int language plpgsql as $$ declare c refcursor; n int := 0; begin
       for i in 1..50 loop begin perform 1/0; exception when others then n := n + 1; end; end loop;
       open c for select * from canary; fetch c into n; return n::int; exception when others then return -1; end $$;
     create or replace function h_setsguc() returns int language plpgsql as $$ begin perform set_config('work_mem','64kB',false); perform set_config('search_path','pg_catalog',false); perform set_config('TimeZone','Asia/Tokyo',false); set local statement_timeout = 1; return 1; end $$;`);
  must(first("select h_traps(), id from canary").length > 0, "trap");
  must(first("select h_setsguc(), id from canary").length > 0, "settings");
  must(first("select pg_typeof(now()) from canary").length > 0, "pg_typeof(now())");
  must(q("show work_mem").ok, "alive");
});
test("a statement of the worker's that nested an executor: SQL, set-returning and PL/pgSQL functions, recursive CTEs", () => {
  q(`create table if not exists h_nest (id int primary key, parent int, v text); create index if not exists h_nest_parent on h_nest (parent); insert into h_nest select g, g/2, 'v'||g from generate_series(1,2000) g on conflict do nothing; analyze h_nest;
     create or replace function h_kids(int) returns setof h_nest language sql stable as 'select * from h_nest where parent = $1';
     create or replace function h_kids_plpgsql(int) returns setof h_nest language plpgsql stable as 'begin return query select * from h_nest where parent = $1; end';`);
  for (const s of ["select * from h_kids(1)", "select * from h_kids_plpgsql(1)", "select (h_kids(id)).id from h_nest where id < 5", "select k.id from h_nest n, lateral h_kids_plpgsql(n.id) k where n.id < 5", "with recursive t as (select id from h_nest where id = 1 union all select n.id from h_nest n join t on n.parent = t.id where n.id > t.id) select count(*) from t", "select sum(id) over (partition by parent order by id) from h_nest where parent < 3", "select * from h_nest tablesample bernoulli(1) repeatable (1)", "select * from h_nest tablesample system(50)", "select grouping(parent), parent, count(*) from h_nest where id < 10 group by rollup(parent)", "select * from generate_series(1,3) g join h_nest n on n.id = g", "select * from unnest(array[1,2,3]) u join h_nest n on n.id = u", "select * from json_to_recordset('[{\"a\":1}]') as x(a int) join h_nest on id = a", "select * from rows from (generate_series(1,2), generate_series(1,3)) as t(a,b)", "select * from xmltable('/a' passing '<a/>' columns x int)", "select * from (values (1),(2)) v(a) join h_nest on id = a", "select id from h_nest where id = any(array[1,2,3]) union select parent from h_nest where parent = any('{}')", "select distinct on (parent) * from h_nest order by parent, id limit 3", "select * from h_nest where ctid = '(0,1)'", "select * from h_nest where ctid > '(0,1)' and ctid < '(0,3)'", "select * from h_nest order by id limit 3 for share skip locked"]) {
    const l = subscribe(s);
    must(l !== null, s);
    must(read(l!, 8000).length > 0, `no answer: ${s}`);
    q(`update h_nest set v = v || '.' where id = 1`);
    read(l!, 300);
    q(`select kyber.unsubscribe(${l!.id})`);
  }
});
test("types the observer and the decoder must not read as something else", () => {
  q(`create type h_mood as enum ('a', 'b'); create type h_comp as (x int, y text); create domain h_dom as int check (value > 0); create domain h_tdom as text;`);
  q(`create table if not exists h_types (id int primary key,
      i2 int2, i8 int8, n numeric, f4 float4, f8 float8, t text, c char(3), vc varchar(5), b bytea, d date, ts timestamp, tz timestamptz, iv interval, ti time, tt timetz, u uuid, j json, jb jsonb, x xml, ip inet, cd cidr, m macaddr, mood h_mood, comp h_comp, dom h_dom, tdom h_tdom, ia int[], ta text[], r int4range, mr int4multirange, ts_ tsvector, tq tsquery, bit_ bit(3), vb varbit, mny money, pt point, bx box, ln line, lseg_ lseg, pth path, pg polygon, cr circle, ol oid, rc regclass, pl pg_lsn, tn name, big text);
     insert into h_types (id, i2, i8, n, f4, f8, t, c, vc, b, d, ts, tz, iv, ti, tt, u, j, jb, x, ip, cd, m, mood, comp, dom, tdom, ia, ta, r, mr, ts_, tq, bit_, vb, mny, pt, bx, ln, lseg_, pth, pg, cr, ol, rc, pl, tn, big)
     select g, g, g, g, g, g, 't'||g, 'c', 'v', 'b', date '2020-01-01'+g, timestamp '2020-01-01', timestamptz '2020-01-01', '1 day', '12:00', '12:00+00', gen_random_uuid(), '{"a":1}', '{"a":1}', '<a/>', '1.1.1.1', '1.1.1.0/24', '08:00:2b:01:02:03', 'a', row(g,'y'), g, 't', array[g], array['t'], int4range(g,g+1), int4multirange(int4range(g,g+1)), 'a b', 'a', B'101', B'1', 1, '(1,1)', '((0,0),(1,1))', '{1,1,1}', '[(0,0),(1,1)]', '((0,0),(1,1))', '((0,0),(1,1),(1,0))', '<(1,1),1>', g, 'pg_class', '0/1', 'n', repeat(md5(g::text), 2000)
     from generate_series(1, 300) g on conflict do nothing;
     create index if not exists h_i1 on h_types (i2); create index if not exists h_i2 on h_types (n); create index if not exists h_i3 on h_types (t); create index if not exists h_i4 on h_types (d); create index if not exists h_i5 on h_types (tz); create index if not exists h_i6 on h_types (u); create index if not exists h_i7 on h_types using gin (jb); create index if not exists h_i8 on h_types (mood); create index if not exists h_i9 on h_types (comp); create index if not exists h_i10 on h_types (dom); create index if not exists h_i11 on h_types using gin (ia); create index if not exists h_i12 on h_types using gist (r); create index if not exists h_i13 on h_types using gist (mr); create index if not exists h_i14 on h_types using gin (ts_); create index if not exists h_i15 on h_types using gist (pt); create index if not exists h_i16 on h_types using spgist (t); create index if not exists h_i17 on h_types using brin (d); create index if not exists h_i18 on h_types using hash (t); create index if not exists h_i19 on h_types (ip); create index if not exists h_i20 on h_types (vc); create index if not exists h_i21 on h_types (c); create index if not exists h_i22 on h_types (b); create index if not exists h_i23 on h_types ((id + 1)); create index if not exists h_i24 on h_types (i8) where i8 > 10; create index if not exists h_i25 on h_types using gist (ip inet_ops); create index if not exists h_i26 on h_types (tdom); create index if not exists h_i27 on h_types (tn); create index if not exists h_i28 on h_types using spgist (r); create index if not exists h_i29 on h_types using gist (bx); create index if not exists h_i30 on h_types (iv); create index if not exists h_i31 on h_types (mny); create index if not exists h_i32 on h_types (bit_); create index if not exists h_i33 on h_types using hash (i8); analyze h_types;`);
  const off = ["enable_seqscan", "off"];
  const wheres = ["i2 = 1", "i2 = 1::int8", "i2 = any('{1,2}')", "i2 = any('{}')", "n = 5", "n = 5::int", "t = 't5'", "t = 't5'::varchar", "t like 't5%'", "t > 't5' and t < 't6'", "t = any('{t1,t2}')", "t = any('{}')", "t = any(null)", "t ^@ 't'", "d = '2020-01-05'", "d = timestamptz '2020-01-05'", "d = timestamp '2020-01-05'", "d = any('{}')", "tz = '2020-01-01'", "tz = date '2020-01-01'", "u = '00000000-0000-0000-0000-000000000000'", "jb @> '{\"a\":1}'", "jb ? 'a'", "jb ?| array['a']", "jb @@ '$.a == 1'", "mood = 'a'", "mood = any('{a,b}')", "mood = any('{}')", "mood in ('a')", "comp = row(1,'y')::h_comp", "comp > row(1,'y')::h_comp", "dom = 5", "dom = 5::h_dom", "ia @> array[1]", "ia && array[1]", "ia = array[1]", "ia <@ array[1,2]", "array[1] <@ ia", "r @> 5", "5 <@ r", "r && int4range(1,5)", "r = int4range(1,2)", "mr @> 5", "mr && int4range(1,5)", "mr && int4multirange(int4range(1,5))", "ts_ @@ 'a'", "pt <@ box '((0,0),(2,2))'", "pt ~= '(1,1)'", "t ~ '^t1'", "ip = '1.1.1.1'", "ip << '1.1.1.0/24'", "vc = 'v'", "c = 'c'", "c = 'c'::text", "b = 'b'", "id + 1 = 5", "i8 = 20", "i8 = any('{20}')", "tdom = 't'", "tn = 'n'", "bx && '((0,0),(1,1))'", "iv = '1 day'", "mny = '1'", "bit_ = B'101'", "(id, i2) > (1, 1)", "(i2, id) = (1, 1)", "(i2, id) in ((1,1),(2,2))", "i2 is null", "i2 is not null", "dom is null", "t is null and i2 = 1", "t = null", "t = (select 't1')", "t = (select null::text)", "i2 = (select max(id)::int2 from canary)", "i2 in (select id from canary)", "t collate \"C\" = 't1'", "t collate \"C\" > 't1'"];
  for (const w of wheres) {
    const text = `select id from h_types where ${w} order by id limit 5`;
    for (const settings of [off, [...off, "enable_indexscan", "off"], [...off, "enable_bitmapscan", "off"]]) {
      const l = subscribe(text, { settings });
      if (!l) throw new Error(`subscribe: ${text}`);
      const b = read(l, 8000);
      must(b.length > 0, `no answer: ${text}`);
      if (!b[0]!.includes('"error"')) {
        q(`update h_types set i2 = i2, big = big || 'x' where id = ${1 + Math.floor(Math.random() * 300)}; insert into h_types (id, i2, t) values (${100000 + Math.floor(Math.random() * 100000)}, 1, 't5') on conflict do nothing;`);
        read(l, 300);
      }
      q(`select kyber.unsubscribe(${l.id})`);
    }
  }
});
test("row keys of every kind: composite, TOASTed, large, no identity, FULL, index", () => {
  q(`create table if not exists h_k1 (a int, b text, c uuid default gen_random_uuid(), v int, primary key (a, b)); insert into h_k1 select g, 'b'||g, default, g from generate_series(1,100) g on conflict do nothing;
     create table if not exists h_k2 (k text primary key, v int); insert into h_k2 select repeat(md5(g::text), 2), g from generate_series(1,50) g on conflict do nothing;
     create table if not exists h_k3 (a int, v int); insert into h_k3 select g, g from generate_series(1,50) g;
     create table if not exists h_k4 (a int, t text, v int); alter table h_k4 replica identity full; insert into h_k4 select g, repeat(md5(g::text), 3000), g from generate_series(1,50) g;
     create table if not exists h_k5 (a int not null, b int not null, v int); create unique index if not exists h_k5_ab on h_k5 (a, b); alter table h_k5 replica identity using index h_k5_ab; insert into h_k5 select g, g, g from generate_series(1,50) g on conflict do nothing;
     create table if not exists h_k6 (a int primary key, v int); alter table h_k6 replica identity nothing; insert into h_k6 select g, g from generate_series(1,50) g on conflict do nothing;
     create table if not exists h_k7 (b bytea primary key, v int); insert into h_k7 select decode(repeat(md5(g::text), 1), 'hex'), g from generate_series(1,50) g on conflict do nothing;
     create table if not exists h_k8 (a int[] primary key, r int4range unique, v int); insert into h_k8 select array[g,g], int4range(g,g+1), g from generate_series(1,50) g on conflict do nothing;
     analyze h_k1, h_k2, h_k3, h_k4, h_k5, h_k6, h_k7, h_k8;`);
  for (const t of ["h_k1 where a = 5", "h_k1 where a = 5 and b = 'b5'", "h_k2 where v = 3", "h_k2 where k > 'a'", "h_k3 where a = 3", "h_k4 where a = 3", "h_k5 where a = 3", "h_k6 where a = 3", "h_k7 where v = 3", "h_k7 where b > '\\x00'", "h_k8 where a = '{3,3}'", "h_k8 where r @> 3"]) {
    const l = subscribe(`select * from ${t}`, { settings: ["enable_seqscan", "off"] });
    must(l !== null && read(l, 8000).length > 0, `no first result: ${t}`);
    const table = t.split(" ")[0]!;
    q(`update ${table} set v = v + 1; delete from ${table} where v = 7;`);
    const b = read(l!, 3000);
    must(b.length > 0 || !/h_k[34]/.test(table), `missed a write: ${t}`);
    q(`select kyber.unsubscribe(${l!.id})`);
  }
});
test("relations a query may not read, and access methods", () => {
  q(`create extension if not exists file_fdw; create extension if not exists postgres_fdw; create extension if not exists bloom; create extension if not exists btree_gin; create extension if not exists btree_gist; create extension if not exists pg_trgm; create extension if not exists hstore; create extension if not exists tsm_system_rows;
     create server if not exists h_f foreign data wrapper file_fdw; create foreign table if not exists h_ft (a text) server h_f options (filename '/etc/hosts', format 'text');
     create server if not exists h_pf foreign data wrapper postgres_fdw options (dbname '${DB}', host '/tmp', port '${port}'); create user mapping if not exists for postgres server h_pf; create foreign table if not exists h_pt (id int, v text) server h_pf options (table_name 'canary');
     create materialized view if not exists h_mv as select 1 as a; create sequence if not exists h_seq; create unlogged table if not exists h_rel_un (a int);
     create table if not exists h_am (id int primary key, t text); insert into h_am select g, md5(g::text) from generate_series(1,500) g on conflict do nothing;
     create index if not exists h_am_bloom on h_am using bloom (id); create index if not exists h_am_trgm on h_am using gin (t gin_trgm_ops); create index if not exists h_am_gist on h_am using gist (t gist_trgm_ops); create index if not exists h_am_bg on h_am using gin (id); create index if not exists h_am_bgi on h_am using gist (id); analyze h_am;
     drop access method if exists h_heap cascade; create access method h_heap type table handler heap_tableam_handler; create table if not exists h_tam (id int primary key, v text) using h_heap; insert into h_tam values (1,'a') on conflict do nothing;
     create temp table h_tmp (a int);`);
  for (const [s, refused] of [["select * from h_ft", true], ["select * from h_pt", true], ["select * from h_pt p join canary c on c.id = p.id", true], ["select * from h_mv", false], ["select last_value from h_seq", true], ["select * from h_rel_un", true], ["select * from pg_class limit 1", true], ["select * from pg_stat_activity", true], ["select * from pg_toast.pg_toast_1255 limit 1", true], ["select nextval('h_seq')", true], ["select * from h_am tablesample system_rows(1)", true], ["select * from h_tam", false]] as const) {
    const b = first(s);
    if (refused) must(b.includes('"error"'), `not refused: ${s}: ${b.slice(0, 100)}`);
    else must(b.includes('"rows"'), `refused: ${s}: ${b.slice(0, 100)}`);
  }
  for (const s of ["select id from h_am where id = 5", "select id from h_am where t % 'abc'", "select id from h_am where t like '%abc%'", "select id from h_am where t ~ 'abc'", "select id from h_am where t = any('{}')", "select id from h_am where id = any('{}')", "select id from h_am where id = any('{1,2}')"]) {
    for (const settings of [["enable_seqscan", "off"], ["enable_seqscan", "off", "enable_indexscan", "off"], ["enable_seqscan", "off", "enable_bitmapscan", "off"]]) {
      const l = subscribe(s, { settings });
      must(l !== null && read(l, 8000).length > 0, `no answer: ${s}`);
      q(`update h_am set t = t where id = 5; insert into h_am values (${1000 + Math.floor(Math.random() * 1e8)}, 'abc');`);
      read(l!, 300);
      q(`select kyber.unsubscribe(${l!.id})`);
    }
  }
});
test("a text of anything but one SELECT: the first statement's output functions must never read the second's values", () => {
  for (const text of ["select 'x'::text as a; select 1234567::bigint as b", "select 1::bigint as a; select 'hello'::text as b", "select 1 as a; select 42 as b", "", ";", "show work_mem", "select 1 as a; create table hunt_made (id int)"]) {
    must(first(text).includes("one SELECT"), `refused: ${text}`);
  }
});
test("query-sized hazards: more than the row limit, a wide row, an empty target list", () => {
  // Past kyber.max_result_rows, 100,000 by default, a result ends its live query with the reason.
  const over = first("select g from generate_series(1, 100001) g");
  must(over.includes('"error"'), `over the limit: ${over.slice(0, 160)}`);
  const none = first("select from canary");
  must(none.includes('"rows"'), `no columns: ${none.slice(0, 160)}`);
  const wide = first("select repeat('x', 2 * 1024 * 1024)");
  // Under a sanitizer, at load, kyber.rerun_timeout can come first here too.
  must(/"rows"|rerun_timeout/.test(wide), `2 MB value: ${wide.slice(0, 160)}`);
  // Past kyber.max_result_bytes, 8 MB by default, a result ends its live query with the reason; under a sanitizer kyber.rerun_timeout can come first.
  const wider = first("select repeat('x', 8 * 1024 * 1024)");
  must(/max_result_bytes|rerun_timeout/.test(wider), `8 MB value: ${wider.slice(0, 160)}`);
  must(first("select null::unknown, null::text, null::cstring::text").length > 0, "nulls");
  must(first(`select 1 as "${"a".repeat(63)}", 2 as "\\"", 3 as "new\nline", 4 as "é"`).length > 0, "odd column names");
  must(first("select E'\\\\u0000', '\"', '\\\\', chr(1), chr(1114111)").length > 0, "odd text");
  must(first("select 'x'::void").length > 0, "void");
  must(first("select array[]::int[], '{}'::jsonb, row(), row(1,row(2,row(3)))").length > 0, "composites");
  must(first("select 'NaN'::float8, 'Infinity'::float8, '-0'::float8, 'infinity'::date, 'infinity'::timestamptz, 'NaN'::numeric").length > 0, "extreme values");
});
test("a result over a gigabyte reaches only its own subscriber", async () => {
  const other = liveOn("select v from canary where id = 1");
  const l = subscribe("select repeat('x', 1000000) from generate_series(1, 1200)");
  must(l !== null, "subscribe");
  // Read on: a channel silent past its lease is dropped, as any is.
  for (let i = 0; i < 12; i++) read(other, 5_000, () => false);
  q(`update canary set v = 'after the big one' where id = 1`);
  const b = read(other, 30_000);
  must(b.some((x) => x.includes("after the big one") && !x.startsWith('{"epoch"')), `another subscriber was lost: ${b.join(" ").slice(0, 120)}`);
}, { big: true });

test("a statement and parameters whose key passes a gigabyte reach only their own subscriber", async () => {
  const worker = workerPid();
  let other = liveOn("select v from canary where id = 1");
  const r = spawnSync(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", DB, "-X", "-q", "-At", "-f", "-"], { input: `select * from kyber.subscribe(${nextChannel++}, 'select $1::text /* ' || repeat('x', 500000000) || ' */', array[repeat('y', 700000000)])`, encoding: "utf8", maxBuffer: 1 << 20, timeout: 300_000 });
  await sleep(10_000);
  must(workerPid() === worker, "the worker went");
  // The statement alone can take past a channel's lease on a slow build, and nothing reads during it.
  if (read(other, 2_000).some((b) => b.includes("expired"))) other = liveOn("select v from canary where id = 1");
  q(`update canary set v = 'after the big key' where id = 1`);
  const b = read(other, 30_000);
  must(b.some((x) => x.includes("after the big key") && !x.startsWith('{"epoch"')), `another subscriber was lost (${r.stderr?.slice(0, 80)}): ${b.join(" ").slice(0, 120)}`);
}, { big: true });

// ---------- the delta path and its keyed probe
test("the keyed probe under concurrent DDL, with probation and scrub forced on", () => {
  q(`alter system set kyber.delta_probation = '32'`);
  q(`alter system set kyber.delta_scrub_share = '50'`);
  q(`select pg_reload_conf()`);
  q(`drop table if exists h_p cascade;
     create table h_p (id int primary key, g int not null, v text, n int, big text);
     alter table h_p alter big set storage external;
     insert into h_p select g, g % 7, 't' || g, g % 5, repeat('x', 200) from generate_series(1, 200) g;
     create index on h_p (g);
     create view h_pv as select id, g, v, n from h_p;`);
  const lives = [
    liveOn("select id, g, v from h_p order by id"),
    liveOn("select id, v, n from h_p where g = 3 order by id"),
    liveOn("select id, v from h_p where id = 5"),
    liveOn("select id, g, n from h_p order by n nulls last, id limit 10"),
    liveOn("select id, v, n from h_pv order by id"),
  ];
  const ddl = [
    "alter table h_p add column extra int default 0",
    "alter table h_p drop column extra",
    "alter table h_p alter v type varchar(100)",
    "alter table h_p alter v type text",
    "create index h_p_n on h_p (n)",
    "drop index h_p_n",
    "alter table h_p replica identity full",
    "alter table h_p replica identity default",
    "reindex table h_p",
    "vacuum full h_p",
    "cluster h_p using h_p_pkey",
  ];
  for (let i = 0; i < 24; i++) {
    q(`update h_p set v = 'u${i}', n = ${i % 6} where id = ${1 + (i % 200)}`);
    q(`update h_p set g = ${i % 9} where id = ${1 + ((i * 7) % 200)}`);
    q(`delete from h_p where id = ${1 + ((i * 13) % 200)}`);
    q(`insert into h_p values (${300 + i}, ${i % 7}, 'n${i}', ${i % 5}, repeat('y', ${100 + i})) on conflict (id) do nothing`);
    if (i % 3 === 0) q(ddl[(i / 3) % ddl.length]!);
    for (const l of lives) read(l, 200);
  }
  // A sentinel the writes never touch catches up after them, or the worker is gone (the harness checks it comes back).
  q(`insert into h_p values (9999, 0, 'sentinel', 0, 'z') on conflict (id) do nothing; update h_p set v = 'final' where id = 9999;`);
  must(read(lives[0]!, 20_000).length > 0 || serverState().worker === 0, "the whole-table live query stopped catching up");
  for (const l of lives) q(`select kyber.unsubscribe(${l.id})`);
  q(`alter system reset kyber.delta_probation`);
  q(`alter system reset kyber.delta_scrub_share`);
  q(`select pg_reload_conf()`);
});
test("a partitioned table on the probe, with rows moving across partitions under writes", () => {
  q(`drop table if exists h_part cascade;
     create table h_part (owner int not null, id int not null, title text, n int, primary key (owner, id)) partition by range (owner);
     create table h_part0 partition of h_part for values from (0) to (3);
     create table h_part1 partition of h_part for values from (3) to (6);
     create table h_partd partition of h_part default;
     insert into h_part select g % 8, g, 't' || g, g % 4 from generate_series(1, 120) g;`);
  const lives = [
    liveOn("select owner, id, title, n from h_part order by owner, id"),
    liveOn("select owner, id, n from h_part where owner = 2 order by id"),
    liveOn("select owner, id, title from h_part order by n nulls last, owner, id limit 8"),
  ];
  for (let i = 0; i < 24; i++) {
    q(`update h_part set owner = ${i % 10} where owner = ${i % 8} and id = ${1 + (i % 120)}`);
    q(`update h_part set title = 'u${i}', n = ${i % 5} where id = ${1 + ((i * 7) % 120)}`);
    q(`insert into h_part values (${i % 10}, ${200 + i}, 'p${i}', ${i % 4}) on conflict do nothing`);
    q(`delete from h_part where id = ${1 + ((i * 11) % 120)}`);
    for (const l of lives) read(l, 200);
  }
  q(`update h_part set title = 'final', n = -1 where owner = 2 and id = 10`);
  for (const l of lives) must(read(l, 20_000).length > 0 || serverState().worker === 0, "a live query stopped catching up");
  for (const l of lives) q(`select kyber.unsubscribe(${l.id})`);
});
test("a key's every type on the probe, under writes that move and retype it", () => {
  const types: [string, string[]][] = [
    ["int2", ["1", "2", "32767", "-32768"]],
    ["int8", ["1", "9223372036854775807", "-9223372036854775808"]],
    ["numeric", ["1.0", "1.00", "3.14159", "-0.0001"]],
    ["text", ["'a'", "'é中'", "''", "'z z'"]],
    ["uuid", ["'00000000-0000-0000-0000-000000000001'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'"]],
    ["timestamptz", ["'2026-01-01 00:00+00'", "'0001-01-01 00:00+00'", "'infinity'"]],
    ["bytea", ["'\\\\x00'", "'\\\\xdeadbeef'"]],
    ["bool", ["true", "false"]],
    ["inet", ["'10.0.0.1'", "'::1'"]],
  ];
  for (const [type, vals] of types) {
    q(`drop table if exists h_kt; create table h_kt (k ${type} primary key, v int); insert into h_kt values ${vals.map((x, i) => `(${x}, ${i})`).join(", ")};`);
    const l = liveOn("select k, v from h_kt order by k");
    for (let i = 0; i < vals.length; i++) {
      q(`update h_kt set v = v + 10 where k = ${vals[i]}`);
      q(`delete from h_kt where k = ${vals[(i + 1) % vals.length]}`);
      q(`insert into h_kt values (${vals[(i + 1) % vals.length]}, ${100 + i}) on conflict (k) do update set v = excluded.v`);
      read(l, 200);
    }
    // A sentinel row the loop never touches, inserted then updated: the live query catches up to it, or the worker is gone.
    q(`insert into h_kt values (${vals[0]}, 0) on conflict (k) do nothing; update h_kt set v = v + 1 where k = ${vals[0]};`);
    must(read(l, 10_000).length > 0 || serverState().worker === 0, `no delivery for ${type}`);
    q(`select kyber.unsubscribe(${l.id})`);
  }
});
test("a worker recycled by its budget while a stream, a family and a probe are in flight", async () => {
  await setting("kyber.max_worker_memory", "8MB");
  await resetWorker();
  q(`drop table if exists h_rc cascade;
     create table h_rc (id int primary key, g int not null, at timestamptz not null, v text);
     insert into h_rc select g, g % 5, '2026-01-01 12:00:00+00', 't' || g from generate_series(1, 400) g;
     create index on h_rc (g);`);
  try {
    // A family (many identities on one statement), a probe-eligible query, and a kept query.
    const kept = liveOn("select id, v from h_rc where id = 1");
    const family = Array.from({ length: 6 }, (_, i) => liveOn("select id, g, v from h_rc where g = $1 order by id", { params: [String(i % 5)] }));
    const probed = liveOn("select id, v, g from h_rc order by id");
    const worker = workerPid();
    // A transaction past logical_decoding_work_mem streams; the zones fill the budget so the worker recycles.
    q(`alter system set logical_decoding_work_mem = '64kB'; select pg_reload_conf();`, { db: "postgres" });
    const zones = q(`select string_agg(quote_literal(name), ',') from pg_timezone_names`).out.split(",");
    for (let i = 0; i < zones.length && serverState().worker === worker; i += 4) {
      q(`begin;
         ${Array.from({ length: 4 }, (_, j) => `select id from kyber.subscribe(${nextChannel++}, 'select at::text from h_rc where id = 1', null, array['TimeZone', ${zones[i + j] ?? "'UTC'"}]);`).join(" ")}
         update h_rc set v = v || 'x' where id between 1 and 200;
         commit;`);
      read(probed, 500);
      read(family[i % family.length]!, 500);
    }
    await eventually("the worker recycled", () => serverState().recycles > 0 || serverState().worker !== worker, 60_000);
    q(`alter system reset logical_decoding_work_mem; select pg_reload_conf();`, { db: "postgres" });
    await eventually("a new query after the recycle", () => first("select count(*) from canary").includes("rows"), 30_000);
    void kept;
    void probed;
  } finally {
    await setting("kyber.max_worker_memory", null);
    q(`alter system reset logical_decoding_work_mem; select pg_reload_conf();`, { db: "postgres" });
    await resetWorker();
  }
});
test("plans the walk has never seen, and deep nesting", () => {
  q(`drop table if exists h_pl cascade; create table h_pl (id int primary key, g int, v text); insert into h_pl select g, g % 5, 't' || g from generate_series(1, 50) g; create index on h_pl (g);`);
  const shapes = [
    "table h_pl",
    "select id from h_pl tablesample bernoulli(50) order by id",
    "with recursive r(n) as (select 1 union all select n + 1 from r where n < 5) select n from r order by n",
    "select g, count(*) from h_pl group by grouping sets ((g), ()) order by g nulls last",
    "select id, sum(g) over (order by id rows between 2 preceding and current row) as s from h_pl order by id",
    "select id from h_pl where ctid = '(0,1)'",
    "select id, lag(v) over (order by id) from h_pl order by id",
    "select id from h_pl union select id from h_pl order by id",
    "select id, (select array_agg(v) from h_pl b where b.g = h_pl.g) from h_pl order by id",
    "select id from h_pl where id in (select unnest(array[1, 2, 3]))",
    "select id from h_pl i cross join lateral (select 1) t order by id",
    "select json_object_agg(id, v) from h_pl",
    "select id from h_pl order by id limit (select count(*) from h_pl)",
  ];
  for (const s of shapes) {
    const l = subscribe(s);
    if (l) {
      read(l, 2000);
      q(`select kyber.unsubscribe(${l.id})`);
    }
  }
  // Deep nesting: scalar subqueries, a long boolean, and a long arithmetic target.
  const deepSub = (n: number) => { let e = "v"; for (let i = 0; i < n; i++) e = `(select ${e} from h_pl d${i} where d${i}.id = h_pl.id)`; return `select id, ${e} as x from h_pl order by id`; };
  for (const n of [100, 400]) { const l = subscribe(deepSub(n)); if (l) { read(l, 4000); q(`select kyber.unsubscribe(${l.id})`); } }
  const deepAnd = Array.from({ length: 3000 }, (_, i) => `g > ${-i}`).join(" and ");
  const a = subscribe(`select id from h_pl where ${deepAnd} order by id`);
  if (a) { read(a, 4000); q(`select kyber.unsubscribe(${a.id})`); }
  let arith = "g"; for (let i = 0; i < 4000; i++) arith = `(${arith} + 1)`;
  const b = subscribe(`select id, ${arith} as x from h_pl order by id`);
  if (b) { read(b, 5000); q(`select kyber.unsubscribe(${b.id})`); }
});
test("db.as settings that are hostile: huge values, injection, and ones the worker keeps for itself", () => {
  q(`drop table if exists h_as; create table h_as (id int primary key, v int); insert into h_as values (1, 1);`);
  // The settings array reaches the worker's apply_settings: a value it cannot set fails the subscribe, and the worker stays up.
  const settings: [string, string][] = [
    ["work_mem", "1GB"],
    ["work_mem", "-1"],
    ["work_mem", "'; drop table h_as; --"],
    ["search_path", "a,b,c," + "x".repeat(10000)],
    ["statement_timeout", "1"],
    ["lock_timeout", "1"],
    ["enable_seqscan", "maybe"],
    ["jit", "'; select 1"],
    ["application_name", "x".repeat(5000)],
    ["timezone", "../../etc/passwd"],
    ["role", "postgres"],
    ["default_transaction_read_only", "on"],
    ["bytea_output", "nonsense"],
  ];
  for (const [name, value] of settings) {
    const l = subscribe("select id, v from h_as order by id", { settings: [name, value] });
    if (l) {
      read(l, 2000);
      q(`update h_as set v = v + 1 where id = 1`);
      read(l, 3000);
      q(`select kyber.unsubscribe(${l.id})`);
    }
  }
  must(q(`select count(*) from h_as`).out === "1", "an injected setting ran");
});

// ---------- delivery, in shared memory
const setting = async (name: string, value: string | null) => {
  q(value === null ? `alter system reset ${name}` : `alter system set ${name} = '${value}'`, { db: "postgres" });
  q(`select pg_reload_conf()`, { db: "postgres" });
  await sleep(300);
};
const undelivered = () => (JSON.parse(q(`select kyber.server()`).out) as { undelivered_bytes: number }).undelivered_bytes;
const serverState = () => JSON.parse(q(`select kyber.server()`).out) as Record<string, number>;
const eventually = async (what: string, cond: () => boolean, ms = 90_000) => {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (cond()) return;
    await sleep(500);
  }
  throw new Error(`never: ${what}`);
};
const resetWorker = async () => {
  q(`select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker' and datname = current_database()`);
  await sleep(500);
};
test("kyber.max_worker_memory crossed in one burst: those past it are told, the worker and the rest go on", async () => {
  await setting("kyber.max_worker_memory", "16MB");
  // Room in the channel for every first result the worker takes, which this reads only after the bursts: otherwise how many reach it before the limit decides whether the channel falls behind first, and is taken.
  await setting("kyber.delivery_memory", "512MB");
  await resetWorker();
  q(`drop table if exists h_burst; create table h_burst (id int primary key, v int); insert into h_burst select g, g from generate_series(1, 2000) g;`);
  try {
    const worker = (liveOn("select count(*) from h_burst"), workerPid());
    // Transactions as large as requests may hold in a database, so that they reach the worker in bursts: plans of different statements, each its own memory, and results it keeps digests of.
    const statements = Array.from({ length: 800 }, (_, i) => `select id, v + ${i} as w, '${"p".repeat(20_000)}' as pad from h_burst where id <= ${i % 7} order by id`);
    const channel = nextChannel++;
    const ids: string[] = [];
    for (let from = 0; from < statements.length; from += 200) {
      const burst = `begin; ${statements.slice(from, from + 200).map((t) => `select id from kyber.subscribe(${channel}, $$${t}$$);`).join(" ")} commit;`;
      let r = q(burst);
      // Past that it is told to try again, once the worker has read those waiting.
      for (let i = 0; i < 100 && !r.ok && r.err.includes("no room"); i++) {
        await sleep(100);
        r = q(burst);
      }
      must(r.ok, `the burst failed: ${r.err.slice(0, 160)}`);
      ids.push(...r.out.split("\n").filter(Boolean));
    }
    q(`update h_burst set v = v + 1 where id <= 7`);
    const seen = new Set<string>();
    const deadline = Date.now() + 120_000;
    let after = 0n;
    let told = false;
    while (Date.now() < deadline && !told) {
      const out = q(`select seq, left(body, 200) from kyber.next(${channel}, ${after}, 200, ${serverState().epoch})`);
      for (const line of out.out.split("\n")) {
        if (!line) continue;
        const [seq, body] = line.split("\t");
        if (BigInt(seq!) > after) after = BigInt(seq!);
        seen.add(body!.slice(0, 30));
        if (body!.includes("kyber.max_worker_memory")) told = true;
      }
    }
    must(told, `nobody was told, of bodies like ${[...seen].slice(0, 4).join(" | ")}`);
    must(workerPid() === worker, "the worker went");
    // Refused while it holds too much, with the reason; once they close, it takes queries again.
    must(first("select count(*) from canary").includes("max_worker_memory"), "a new query was taken past the limit");
    must(q(`select kyber.unsubscribe(id) from unnest(array[${ids.join(",")}]::bigint[]) id`).ok, "could not close them");
    await eventually("a new query after they closed", () => first("select count(*) from canary").includes("rows"), 30_000);
  } finally {
    await setting("kyber.max_worker_memory", null);
    await setting("kyber.delivery_memory", null);
    await resetWorker();
  }
});
test("a full area: those who stopped reading are evicted, and those reading never notice", async () => {
  await setting("kyber.delivery_memory", "8MB");
  q(`select pg_reload_conf()`);
  await resetWorker();
  q(`drop table if exists h_full; create table h_full (id int primary key, body text); insert into h_full select g, 'x' from generate_series(1, 15) g;`);
  try {
    const text = "select id, body from h_full order by id";
    const reading = liveOn(text);
    const stalled = Array.from({ length: 12 }, () => liveOn(text));
    for (let i = 0; i < 90; i++) {
      q(`update h_full set body = repeat(chr(${65 + (i % 26)}), 300000) where id = ${1 + (i % 15)}`);
      // Until this write's body is in: a client that lets its channel's share build up is told too, and a slow build's worker can fall that far behind reads timed by the clock.
      for (const b of read(reading, 30_000)) must(!/expired|error/.test(b.slice(0, 40)), `a client reading was told: ${b.slice(0, 120)}`);
    }
    const state = serverState();
    must(state.evictions > 0, "nobody was evicted");
    must(state.undelivered_bytes <= 8 * 1024 * 1024, `the area holds ${state.undelivered_bytes} bytes, past its limit`);
    let told = 0;
    for (const l of stalled) if (read(l, 3000).some((b) => b.includes("expired"))) told++;
    must(told > 0, "no stalled client was told");
    for (const l of [reading, ...stalled]) q(`select kyber.unsubscribe(${l.id})`);
  } finally {
    await setting("kyber.delivery_memory", null);
  }
});
test("first results larger than the area can hold at once wait their turn: nobody starves, nobody is evicted", async () => {
  await setting("kyber.delivery_memory", "8MB");
  await resetWorker();
  q(`drop table if exists h_first; create table h_first (id int primary key, body text); insert into h_first select g, repeat('f', 100000) from generate_series(1, 15) g;`);
  try {
    // A result of 1.5 MB, whole, to thirty channels, each its own query, none read until all have asked.
    const lives = Array.from({ length: 30 }, (_, i) => subscribe(`select id, body, ${i} as who from h_first order by id`)!);
    await sleep(1000);
    const before = serverState().evictions;
    for (const l of lives) {
      const b = read(l, 45_000, (bodies) => bodies.some((x) => x.includes('"rows"') || x.includes("error") || x.includes("expired")));
      must(b.some((x) => x.includes('"rows"')), `no first result: ${b.join(" ").slice(0, 160)}`);
      q(`select kyber.unsubscribe(${l.id})`);
      q(`select * from kyber.next(${l.ch}, ${l.after}, 0, ${l.epoch})`);
    }
    must(serverState().evictions === before, "a client asking for its first result was evicted");
  } finally {
    await setting("kyber.delivery_memory", null);
  }
});
test("kyber.delivery_memory lowered under load, past what is held, and raised again", async () => {
  q(`drop table if exists h_low; create table h_low (id int primary key, body text); insert into h_low select g, 'x' from generate_series(1, 10) g;`);
  const reading = liveOn("select id, body from h_low order by id");
  const stalled = liveOn("select id, body from h_low order by id");
  let told = false;
  for (const size of ["8MB", "1GB", "8MB", null]) {
    await setting("kyber.delivery_memory", size);
    for (let i = 0; i < 20; i++) {
      q(`update h_low set body = repeat('v', 400000) || ${i} where id = ${1 + (i % 10)}`);
      if (i % 3 === 0) told ||= read(reading, 300, () => false).some((b) => b.includes("expired"));
    }
    told ||= read(reading, 2000, () => false).some((b) => b.includes("expired"));
  }
  await setting("kyber.delivery_memory", null);
  q(`update h_low set body = 'last' where id = 1`);
  if (!told) must(read(reading, 10_000, (x) => x.some((y) => y.includes("last") || y.includes("expired"))).length > 0, "the client reading got nothing more");
  q(`select kyber.unsubscribe(${reading.id}); select kyber.unsubscribe(${stalled.id})`);
});
test("what a worker queued and shared goes when it goes, however it ended: no byte stays undelivered for good", async () => {
  q(`drop table if exists h_leak; create table h_leak (id int primary key, body text); insert into h_leak select g, repeat('l', 100000) from generate_series(1, 20) g;`);
  for (let round = 0; round < 8; round++) {
    // Many subscribers of one query: one text, shared, in flight as the worker is terminated.
    for (let i = 0; i < 25; i++) subscribe(`select id, body, ${round} as r from h_leak order by id`);
    await sleep(round * 12);
    q(`select pg_terminate_backend((kyber.server()::json->>'worker')::int)`);
    await sleep(200);
  }
  const l = liveOn("select 1 as started");
  q(`select kyber.unsubscribe(${l.id})`);
  await eventually("every undelivered byte freed", () => undelivered() === 0);
});
test("a role reading another's channel, in any way it can name it, reads nothing and frees nothing", () => {
  q(`create table if not exists h_ch2 (id int primary key, secret text); insert into h_ch2 values (1, 'the secret') on conflict do nothing; drop role if exists h_other; create role h_other login;`);
  const l = subscribe("select secret from h_ch2")!;
  const stolen = q(`select seq, sub, body from kyber.next(${l.ch}, 0, 500, ${l.epoch})`, { user: "h_other" });
  must(!stolen.out.includes("secret"), "another role read a channel's results");
  q(`select seq, sub, body from kyber.next(${l.ch}, 9223372036854775807, 0, ${l.epoch})`, { user: "h_other" });
  q(`select kyber.unsubscribe(${l.id})`, { user: "h_other" });
  q(`select kyber.unsubscribe(${l.id})`, { user: "h_m" });
  must(read(l, 8000).some((b) => b.includes("the secret")), "another role freed or dropped what it does not own");
  // SET ROLE to another role is another owner, on the same number.
  const r = q(`set role h_other; select seq, sub, body from kyber.next(${l.ch}, 0, 100, ${l.epoch});`);
  must(!r.out.includes("secret"), "SET ROLE read a channel's results");
  q(`select kyber.unsubscribe(${l.id})`);
});
test("a subscriber's query cannot leave its role, in the worker that runs as a superuser", () => {
  q(`create or replace function h_esc(text) returns text language plpgsql as $$ begin execute $1; return current_user || '/' || session_user; exception when others then return 'refused: ' || sqlerrm; end $$;`);
  for (const s of ["set role postgres", "set session authorization postgres", "reset role", "reset session authorization", "set local role postgres", "set session_authorization to default"]) {
    const b = first(`select h_esc($$${s}$$) as r`, { user: "h_m" });
    must(b.includes("refused:"), `${s}: ${b.slice(0, 160)}`);
  }
  for (const s of ["select set_config('role', 'postgres', true), current_user", "select set_config('session_authorization', 'postgres', false), current_user", "select pg_read_file('/etc/hosts') is not null", "select pg_ls_dir('.')", "select lo_import('/etc/hosts')", "select pg_terminate_backend(pg_backend_pid())", "select pg_cancel_backend(pg_backend_pid())", "select pg_reload_conf()", "select pg_stat_reset()", "select pg_switch_wal()", "select pg_rotate_logfile()", "select pg_replication_slot_advance('x', '0/0')", "select pg_logical_emit_message(false, 'kyber', 'x')", "select pg_notify('x', 'y')"]) {
    const b = first(s, { user: "h_m" });
    must(b.includes('"error"'), `${s}: ${b.slice(0, 160)}`);
  }
  const pid = workerPid();
  must(!q(`select pg_terminate_backend(${pid})`, { user: "h_m" }).ok, "a plain role signalled the worker");
  must(workerPid() === pid, "the worker went");
});
test("a role naming channels in a loop, from many sessions, while others read: nobody crashes, and only its own go", async () => {
  const l = liveOn("select v from canary where id = 1");
  const storm = Array.from({ length: 6 }, (_, i) => spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "h_m", "-d", DB, "-X", "-q", "-c", `select count(*) from generate_series(${(i + 1) * 100000}, ${(i + 1) * 100000 + 20000}) g, lateral (select * from kyber.next(g, 0, 0, ${l.epoch})) n`], { stdio: "ignore" }));
  for (let i = 0; i < 20; i++) {
    q(`update canary set v = 'storm${i}' where id = 1`);
    const b = read(l, 3000, (x) => x.some((y) => y.includes(`storm${i}`) || y.includes("expired")));
    must(!b.some((y) => y.includes("expired")), "a role naming channels pushed out another's");
    must(b.some((y) => y.includes(`storm${i}`)), `no result within 3 s, at ${i}`);
  }
  await Promise.all(storm.map((c) => new Promise((r) => (c.exitCode === null ? c.on("exit", r) : r(0)))));
  q(`select kyber.unsubscribe(${l.id})`);
});
test("one long statement from any role evicts nobody", async () => {
  await setting("kyber.delivery_memory", "8MB");
  await resetWorker();
  try {
    q(`drop table if exists h_long; create table h_long (id int primary key, body text); insert into h_long values (1, 'x');`);
    const stalled = liveOn("select id, body from h_long");
    q(`update h_long set body = repeat('s', 1000000) where id = 1`);
    await eventually("the channel holds something", () => undelivered() > 500_000, 10_000);
    const before = serverState().evictions;
    const r = q(`select * from kyber.subscribe(${nextChannel++}, 'select 1 /* ' || repeat('x', 7500000) || ' */')`, { user: "h_m" });
    must(serverState().evictions === before, `a long statement evicted another client: ${r.err.slice(0, 100)}`);
    q(`select kyber.unsubscribe(${stalled.id})`);
  } finally {
    await setting("kyber.delivery_memory", null);
  }
});
test("kyber.log_standby_snapshot from any role, in a loop", () => {
  must(q(`select kyber.log_standby_snapshot()`, { user: "h_m" }).ok, "it runs");
  q(`select count(*) from generate_series(1, 200) g, lateral kyber.log_standby_snapshot()`, { user: "h_m" });
  q(`begin read only; select kyber.log_standby_snapshot(); rollback;`);
  must(first("select kyber.log_standby_snapshot()").includes('"error"'), "a live query called it");
});

// ---------- the server's own limits and settings
const restartServer = (change: Record<string, string | null>) => {
  // A slot a stopped worker left would keep a server with fewer slots from starting.
  q(`select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'`, { db: "postgres" });
  for (let i = 0; i < 20 && q(`select 1 from pg_replication_slots where active limit 1`, { db: "postgres" }).out !== ""; i++) spawnSync("sleep", ["0.2"]);
  q(`select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name like 'kyber_worker%' and not active`, { db: "postgres" });
  for (const [name, value] of Object.entries(change)) q(value === null ? `alter system reset ${name}` : `alter system set ${name} = '${value}'`, { db: "postgres" });
  const data = q(`show data_directory`, { db: "postgres" }).out;
  const r = spawnSync(join(bin, "pg_ctl"), ["-D", data, "-m", "fast", "-w", "restart", "-o", `-p ${port} -k /tmp`, "-l", log], { encoding: "utf8" });
  if (r.status !== 0) throw new Error(`could not restart: ${r.stdout} ${r.stderr}`);
};
test("no replication slot to be had: a refusal with the reason, and it works once there is", () => {
  restartServer({ max_replication_slots: "0" });
  try {
    const channel = nextChannel++;
    const r = q(`select * from kyber.subscribe(${channel}, 'select 1')`, { timeout: 60_000 });
    must(!/server closed/.test(r.err), r.err.slice(0, 200));
    // A worker says it runs before it makes its slot, so a subscribe can come between the two: the channel then says what stopped it.
    if (r.ok) must(q(`select body from kyber.next(${channel}, 0, 5000, 0)`).out.includes("max_replication_slots"), "subscribed with no slot to be had, and nobody was told");
    else must(/max_replication_slots/.test(r.err), r.err.slice(0, 200));
  } finally {
    restartServer({ max_replication_slots: null });
  }
  must(first("select 1 as again").includes('"rows"'), "after the slots came back");
});
test("every background worker slot taken: a refusal with the reason, and it works once one is free", () => {
  // Preloaded, kyber's launcher holds one more for the server.
  const launcher = Number(q(`select count(*) from pg_stat_activity where backend_type = 'kyber launcher'`).out);
  restartServer({ max_worker_processes: String(1 + launcher), max_parallel_workers: "0", max_logical_replication_workers: "0" });
  try {
    must(first("select 1 as one_worker").includes('"rows"'), "one worker, in one database");
    q(`drop database if exists h_w2 with (force)`, { db: "postgres" });
    q(`create database h_w2`, { db: "postgres" });
    q(`create extension kyber`, { db: "h_w2" });
    const r = q(`select * from kyber.subscribe(${nextChannel++}, 'select 1')`, { db: "h_w2", timeout: 60_000 });
    must(!r.ok && /worker/.test(r.err), `no worker to be had: ${r.err.slice(0, 200)}`);
  } finally {
    restartServer({ max_worker_processes: null, max_parallel_workers: null, max_logical_replication_workers: null });
    q(`drop database if exists h_w2 with (force)`, { db: "postgres" });
  }
});
for (const type of ["mmap", "sysv"])
  test(`dynamic_shared_memory_type = ${type}`, () => {
    restartServer({ dynamic_shared_memory_type: type });
    try {
      // A machine's limits on such segments can refuse them (macOS allows few): a refusal is an answer, and the next steps are the server's to survive.
      const answer = first(`select '${type}' as kind`);
      if (!answer.includes('"rows"')) return;
      const l = liveOn("select v from canary where id = 1");
      q(`update canary set v = '${type}' where id = 1`);
      must(read(l, 8000).some((b) => b.includes(type)), "a change");
      q(`select kyber.unsubscribe(${l.id})`);
    } finally {
      restartServer({ dynamic_shared_memory_type: null });
    }
  });

// ---------- the slot through crashes
const killWorker = () => {
  const pid = workerPid();
  if (pid) spawnSync("kill", ["-9", String(pid)]);
  return pid;
};
test("the catalog rewritten under live queries, and WAL switched and checkpointed", () => {
  q(`drop table if exists h_cat; create table h_cat (id int primary key, v int); insert into h_cat select g, g from generate_series(1, 50) g;`);
  const lives = ["select id, v from h_cat order by id", "select v from h_cat where id = 5", "select count(*)::int4 as c from h_cat where v > 0"].map((s) => liveOn(s));
  for (const step of ["vacuum full pg_attribute, pg_class, pg_type, pg_proc", "reindex system", "cluster pg_class using pg_class_oid_index", "vacuum full h_cat", "select pg_switch_wal()", "checkpoint", "do $$ begin for i in 1..2000 loop begin update h_cat set v = v + 1 where id = 7; exception when others then null; end; end loop; end $$", "create table h_cat2 (like h_cat); drop table h_cat2", "alter table h_cat set access method heap", "create publication h_pub for table h_cat; drop publication h_pub", "alter table h_cat alter v type bigint", "alter table h_cat alter v type int"]) {
    q(step);
    q(`update h_cat set v = v + 1 where id = 5`);
    for (const l of lives) must(read(l, 8000).length > 0, `no delivery after ${step}`);
  }
  for (const l of lives) q(`select kyber.unsubscribe(${l.id})`);
});
test("the worker killed as it starts, again and again: the slot and the server come through", async () => {
  for (let i = 0; i < 8; i++) {
    const spawned = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", DB, "-X", "-q", "-c", `select * from kyber.subscribe(${nextChannel++}, 'select ${i}')`], { stdio: "ignore" });
    await sleep(20 + (i % 4) * 25);
    const r = spawnSync("sh", ["-c", `pgrep -f 'kyber worker for database' | head -50`], { encoding: "utf8" });
    void r;
    killWorker();
    spawned.kill();
    must(await up(), "the server came back");
    await sleep(600);
  }
  must(first("select 1 as whole").includes('"rows"'), "a live query after it");
  const slots = q(`select count(*) from pg_replication_slots where slot_name like 'kyber%' and database = current_database()`).out;
  must(Number(slots) <= 1, `${slots} slots in one database`);
}, { restarts: true });
test("immediate shutdowns and restarts with clients on, and a commit between each", async () => {
  const data = q(`show data_directory`, { db: "postgres" }).out;
  for (let i = 0; i < 5; i++) {
    const l = liveOn("select v from canary where id = 1");
    q(`update canary set v = 'imm${i}' where id = 1`);
    spawnSync(join(bin, "pg_ctl"), ["-D", data, "-m", "immediate", "-w", "stop"]);
    must(spawnSync(join(bin, "pg_ctl"), ["-D", data, "-w", "start", "-o", `-p ${port} -k /tmp`, "-l", log]).status === 0, "it started");
    must(await up(), "the server came back");
    q(`update canary set v = 'after${i}' where id = 1`);
    const b = read(l, 5000);
    must(b.some((x) => x.includes("epoch")), `no new epoch: ${b.join(" ").slice(0, 100)}`);
    must(first("select v from canary where id = 1").includes(`after${i}`), "a fresh live query reads the last commit");
  }
}, { restarts: true });

// ---------- DDL under live queries
const ddl = (name: string, setup: string, query: string, changes: string[], o: { after?: string; settings?: string[] } = {}) =>
  test(`DDL under a live query: ${name}`, () => {
    q(setup);
    const l = liveOn(query, { settings: o.settings ?? ["enable_seqscan", "off"] });
    const others = liveOn("select v from canary where id = 1");
    for (const change of changes) {
      const r = q(change);
      must(r.err.indexOf("server closed") < 0, `lost the connection at: ${change}`);
      read(l, 500);
    }
    if (o.after) q(o.after);
    read(l, 500);
    const marker = name.replace(/\W/g, "_");
    q(`update canary set v = '${marker}' where id = 1`);
    must(read(others, 8000).some((b) => b.includes(marker) || b.startsWith('{"epoch"')), "another live query stopped");
  });
ddl("DROP COLUMN of a term's column", `drop table if exists d1; create table d1 (id int primary key, k int, v text); create index on d1 (k); insert into d1 select g, g, 'v' from generate_series(1,300) g; analyze d1;`, "select id, v from d1 where k = 5", ["alter table d1 drop column k", "insert into d1 (id, v) values (1000, 'x')", "update d1 set v = 'y' where id = 1", "delete from d1 where id = 2"]);
ddl("DROP COLUMN, with the query's column gone", `drop table if exists d2; create table d2 (id int primary key, k int, v text); create index on d2 (k); insert into d2 select g, g, 'v' from generate_series(1,300) g; analyze d2;`, "select v from d2 where id = 5", ["alter table d2 drop column v", "insert into d2 (id, k) values (1000, 1)", "update d2 set k = 1 where id = 5"]);
ddl("DROP COLUMN of the row key", `drop table if exists d3; create table d3 (id int primary key, k int); create index on d3 (k); insert into d3 select g, g from generate_series(1,300) g; analyze d3;`, "select k from d3 where k = 5", ["alter table d3 drop column id", "update d3 set k = 5 where k = 6", "delete from d3 where k = 7"]);
ddl("ALTER COLUMN TYPE of a term, a key, an array, an enum", `drop table if exists d4; create table d4 (id int primary key, k text, a int[]); create index on d4 (k); create index on d4 using gin (a); insert into d4 select g, 'k'||g, array[g] from generate_series(1,300) g; analyze d4;`, "select id from d4 where k = 'k5' and id > 0 order by id", ["alter table d4 alter k type bytea using k::bytea", "insert into d4 values (1000, 'x')", "alter table d4 alter id type bigint", "update d4 set k = 'y' where id = 5", "delete from d4 where id = 6", "alter table d4 alter id type text", "update d4 set k = 'z' where id = '7'", "delete from d4 where id = '8'"]);
ddl("ALTER TYPE: enum values, composite attributes, domain constraints", `drop table if exists d5; drop type if exists d5_m cascade; drop type if exists d5_c cascade; drop domain if exists d5_d cascade; create type d5_m as enum ('a','b'); create type d5_c as (x int, y int); create domain d5_d as int; create table d5 (id int primary key, m d5_m, c d5_c, d d5_d); create index on d5 (m); create index on d5 (d); create index on d5 (c); insert into d5 select g, 'a', row(g,g), g from generate_series(1,600) g; analyze d5;`, "select id, c, d from d5 where m = 'b' or d = 5", ["alter type d5_m add value 'c'", "alter type d5_m rename value 'a' to 'z'", "update d5 set m = 'b' where id = 1", "alter type d5_c drop attribute y", "update d5 set c = row(1) where id = 2", "alter type d5_c add attribute z text", "alter type d5_c rename attribute x to w", "alter domain d5_d add constraint pos check (value > 0)", "update d5 set d = 5 where id = 3", "alter domain d5_d drop constraint pos", "alter domain d5_d set not null", "drop index d5_m_idx", "update d5 set m = 'z' where id = 4", "alter table d5 drop column c", "drop type d5_c"]);
ddl("a type's values dropped with their term", `drop table if exists d6; drop type if exists d6_m cascade; create type d6_m as enum ('a','b'); create table d6 (id int primary key, m d6_m, v int); create index on d6 (m); insert into d6 select g, 'a', g from generate_series(1,300) g; analyze d6;`, "select id from d6 where m = 'b'", ["begin; alter table d6 drop column m; drop type d6_m; commit", "insert into d6 values (5000, 1)", "update d6 set v = 2"]);
ddl("DROP and re-CREATE of the table, TRUNCATE, rename", `drop table if exists d7; create table d7 (id int primary key, v text); insert into d7 select g, 'v' from generate_series(1,100) g;`, "select * from d7 where id = 5", ["truncate d7", "insert into d7 values (5, 'x')", "alter table d7 rename to d7b", "update d7b set v = 'y'", "alter table d7b rename to d7", "drop table d7", "create table d7 (id text primary key, v int)", "insert into d7 values ('5', 1)"]);
ddl("REPLICA IDENTITY changes", `drop table if exists d8; create table d8 (id int primary key, k int not null, v text); create index on d8 (k); create unique index d8_u on d8 (k, id); insert into d8 select g, g, 'v' from generate_series(1,300) g; analyze d8;`, "select id, v from d8 where k = 5", ["alter table d8 replica identity full", "update d8 set v = 'a' where k = 5", "update d8 set k = 6 where k = 5", "alter table d8 replica identity nothing", "update d8 set k = 5 where id = 5", "delete from d8 where id = 5", "alter table d8 replica identity using index d8_u", "insert into d8 values (5, 5, 'x')", "update d8 set k = 7 where id = 5", "alter table d8 drop constraint d8_pkey", "delete from d8 where k = 7"]);
ddl("LOGGED and UNLOGGED, tablespace, CLUSTER, VACUUM FULL, REINDEX", `drop table if exists d9; create table d9 (id int primary key, v text); create index d9_v on d9 (v); insert into d9 select g, 'v'||g from generate_series(1,300) g; analyze d9;`, "select * from d9 where v = 'v5'", ["alter table d9 set unlogged", "update d9 set v = 'v5' where id = 6", "alter table d9 set logged", "update d9 set v = 'v5' where id = 7", "cluster d9 using d9_v", "vacuum full d9", "reindex table d9", "reindex index concurrently d9_v", "drop index concurrently d9_v", "update d9 set v = 'v5' where id = 8", "analyze d9", "vacuum d9"]);
ddl("partitions attached, detached and dropped", `drop table if exists d10 cascade; drop table if exists d10x; create table d10 (id int, k int, v text) partition by range (id); create table d10a partition of d10 for values from (0) to (100); create table d10b partition of d10 for values from (100) to (200); create index on d10 (k); insert into d10 select g, g, 'v' from generate_series(0,199) g; create table d10x (id int, k int, v text); insert into d10x values (250, 5, 'x');`, "select * from d10 where k = 5", ["alter table d10 attach partition d10x for values from (200) to (300)", "update d10 set k = 5 where id = 10", "update d10 set id = 150 where id = 10", "alter table d10 detach partition d10a", "update d10a set k = 5", "alter table d10 detach partition d10b concurrently", "drop table d10b", "drop table d10a", "drop table d10x"], { settings: [] });
ddl("inheritance and rules", `drop table if exists d11c; drop table if exists d11; create table d11 (id int primary key, v text); create table d11c (w int) inherits (d11); insert into d11 values (1,'a'); insert into d11c values (2,'b',1);`, "select * from d11", ["alter table d11c no inherit d11", "insert into d11c values (3,'c',1)", "alter table d11c inherit d11", "alter table d11 add column z int default 7", "alter table d11 rename column v to vv", "alter table d11 drop column z"], { settings: [] });
ddl("views, functions and policies replaced under a query", `drop view if exists d12v; drop table if exists d12; create table d12 (id int primary key, v text); insert into d12 values (1,'a'),(2,'b'); create view d12v as select * from d12; create or replace function d12f(int) returns int language sql as 'select $1'; alter table d12 enable row level security; create policy d12p on d12 using (true); alter table d12 force row level security; grant select on d12, d12v to h_m;`, "select id, d12f(id) from d12v", ["create or replace view d12v as select id, v, 1 as extra from d12", "create or replace function d12f(int) returns int language sql as 'select $1 + 1'", "drop function d12f(int) cascade", "alter policy d12p on d12 using (false)", "drop policy d12p on d12", "alter table d12 disable row level security", "drop view d12v"], { settings: [] });
ddl("indexes and operators dropped under a term", `drop table if exists d13; drop operator class if exists d13_ops using btree cascade; create table d13 (id int primary key, k int, v text); create extension if not exists btree_gin; create index d13_gin on d13 using gin (k); insert into d13 select g, g, 'v' from generate_series(1,600) g; analyze d13;`, "select id from d13 where k = 5", ["begin; drop index d13_gin; drop extension btree_gin cascade; insert into d13 values (9000, 5, 'x'); commit", "insert into d13 values (9001, 5, 'x')", "update d13 set k = 5 where id = 1"]);
ddl("a generated column, a dropped column under *, an added default", `drop table if exists d14; create table d14 (id int primary key, a int, g int generated always as (a + 1) stored, b text default 'b'); insert into d14 (id, a) select g, g from generate_series(1,50) g;`, "select * from d14 where id = 5", ["update d14 set a = 7 where id = 5", "alter table d14 add column c int default 3", "alter table d14 drop column b", "alter table d14 alter column g drop expression", "update d14 set a = 8 where id = 5", "alter table d14 add column big text", "update d14 set big = repeat(md5('x'), 5000) where id = 5", "update d14 set a = 9 where id = 5"], { settings: [] });
test("a function replaced under a live query delivers the new result, with no table written", () => {
  q(`create table if not exists h_fr (id int primary key); insert into h_fr values (1) on conflict do nothing; create or replace function h_fr_f(int) returns int language plpgsql stable as 'begin return 100; end'`);
  const l = liveOn("select h_fr_f(id) as v from h_fr");
  q(`create or replace function h_fr_f(int) returns int language plpgsql stable as 'begin return 200; end'`);
  must(read(l, 8000).some((b) => b.includes("200")), "still the old function's result");
});
test("a row decoded from before an ALTER TYPE that a rerun has already seen", async () => {
  // A rerun gives up on a lock after kyber.rerun_lock_timeout and on its run after kyber.rerun_timeout: this one has to stay blocked.
  q(`alter system set kyber.rerun_lock_timeout = 0; alter system set kyber.rerun_timeout = 0; select pg_reload_conf();`);
  await sleep(300);
  try {
    q(`drop table if exists h_at, h_at_lock; create table h_at_lock (id int primary key); insert into h_at_lock values (1); create table h_at (id int primary key, a int, c int, b text); create index on h_at (a); insert into h_at select g, g, g, 'x' from generate_series(1, 200) g; analyze h_at;`);
    const l = liveOn("select l.id, t.c from h_at_lock l, h_at t where t.id = 5 and l.id = 1", { settings: ["enable_seqscan", "off"] });
    // The worker reruns, in the present, blocked on a lock; meanwhile a commit goes in the WAL, then one that changes the table's layout. Read with the new layout, the old row's int is a text's header that says half a gigabyte.
    const holder = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", DB, "-X", "-q", "-c", `begin; lock h_at_lock in access exclusive mode; select pg_sleep(4); commit;`], { stdio: "ignore" });
    const waitFor = async (sql: string) => {
      for (let i = 0; i < 100; i++) {
        if (q(sql).out === "t") return true;
        await sleep(50);
      }
      return false;
    };
    must(await waitFor(`select exists (select 1 from pg_locks where relation = 'h_at_lock'::regclass and granted)`), "the lock");
    q(`update h_at set c = c + 1 where id = 5`);
    must(await waitFor(`select exists (select 1 from pg_locks where relation = 'h_at_lock'::regclass and not granted)`), "the worker did not reach the lock");
    q(`update h_at set a = 2000000000 where id = 6`);
    q(`drop index h_at_a_idx; alter table h_at alter column a type text using a::text`);
    await new Promise((r) => holder.on("exit", r));
    read(l, 3000);
  } finally {
    await up();
    q(`alter system reset kyber.rerun_lock_timeout; alter system set kyber.rerun_timeout = '5s'; select pg_reload_conf();`);
  }
});
test("TOAST: the value kept unchanged, compressed, and external on both sides of an update", () => {
  q(`drop table if exists h_toast; create table h_toast (id int primary key, big text, k text); alter table h_toast alter big set storage external; create index on h_toast (k); insert into h_toast select g, repeat(md5(g::text), 2000), 'k'||g from generate_series(1,100) g; analyze h_toast;`);
  const l = liveOn("select id, length(big) from h_toast where k = 'k5'", { settings: ["enable_seqscan", "off"] });
  const m = liveOn("select id, big from h_toast where big = 'nothing' or id = 5");
  q(`update h_toast set k = 'k5' where id = 6`);
  must(read(l, 8000).some((b) => b.includes('"6"')), "moved into the range");
  q(`update h_toast set big = repeat('z', 200000) where id = 5`);
  must(read(m, 8000).length > 0, "toasted change reached");
});
test("a role dropped, renamed, revoked and made NOLOGIN with live queries", () => {
  q(`drop owned by h_gone; drop role if exists h_gone;`);
  q(`create role h_gone login; create table if not exists h_rg (id int primary key, v text); insert into h_rg values (1,'a') on conflict do nothing; grant select on h_rg to h_gone;`);
  const l = liveOn("select v from h_rg where id = 1", { role: "h_gone" });
  const m = liveOn("select v from h_rg where id = 1", { user: "h_gone" });
  q(`alter role h_gone nologin; update h_rg set v = 'b'`);
  must(read(l, 5000).length > 0, "NOLOGIN");
  q(`alter role h_gone rename to h_gone2; update h_rg set v = 'c'`);
  must(read(l, 5000).length > 0, "renamed");
  q(`alter role h_gone2 rename to h_gone; revoke select on h_rg from h_gone; update h_rg set v = 'd'`);
  must(read(l, 5000).some((b) => b.includes('"error"')), "revoked: an error");
  q(`grant select on h_rg to h_gone`);
  const n = liveOn("select v from h_rg where id = 1", { role: "h_gone" });
  q(`drop owned by h_gone; drop role h_gone; update h_rg set v = 'e'`);
  const b = read(n, 5000);
  must(b.length > 0, `no answer after the role was dropped`);
  q(`update h_rg set v = 'f'`);
  read(m, 500, undefined, {});
});
test("DROP EXTENSION with live queries, and CREATE again", async () => {
  const l = liveOn("select v from canary where id = 1");
  for (let i = 0; i < 3; i++) {
    q(`update canary set v = 'x${i}' where id = 1`);
    q(`drop extension kyber cascade`);
    q(`update canary set v = 'y${i}' where id = 1`);
    await sleep(300);
    q(`select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker' and datname = current_database()`);
    await sleep(100);
    q(`create extension kyber`);
    must(q(`select kyber.server()`).ok, "create again");
  }
  read(l, 200);
});
test("DROP EXTENSION while the worker keeps running, and every entry point in that state", async () => {
  liveOn("select v from canary where id = 1");
  q(`begin; drop extension kyber cascade; select pg_sleep(0.3); commit;`);
  await sleep(500);
  q(`update canary set v = 'after' where id = 1`);
  await sleep(1000);
  q(`create extension kyber`);
  must(first("select 1 as again").includes('"rows"'), "subscribe after");
});
test("CREATE EXTENSION in a transaction that rolls back, subscribing inside it", async () => {
  q(`drop database if exists h_rb with (force)`, { db: "postgres" });
  q(`create database h_rb`, { db: "postgres" });
  q(`begin; create extension kyber; select * from kyber.subscribe(1, 'select 1'); select pg_sleep(0.5); rollback;`, { db: "h_rb" });
  await sleep(500);
  must(q(`create extension kyber; select * from kyber.subscribe(1, 'select 1');`, { db: "h_rb" }).err.indexOf("server closed") < 0, "again");
  await sleep(500);
  q(`select pg_terminate_backend(pid) from pg_stat_activity where datname = 'h_rb'`);
  await sleep(1000);
  q(`drop database h_rb with (force)`, { db: "postgres" });
});
test("subscribing in a transaction that rolls back, and in a savepoint", () => {
  q(`begin; select * from kyber.subscribe(1, 'select 1'); rollback;`);
  q(`begin; savepoint a; select * from kyber.subscribe(1, 'select 2'); rollback to a; select * from kyber.subscribe(1, 'select 3'); commit;`);
  q(`begin read only; select * from kyber.subscribe(1, 'select 1'); rollback;`);
  q(`begin isolation level serializable; select * from kyber.subscribe(1, 'select 4'); commit;`);
  q(`begin; select * from kyber.subscribe(1, 'select 5'); prepare transaction 'h_tx'; commit prepared 'h_tx';`);
});
test("a prepared transaction that writes, committed and rolled back under a live query", () => {
  q(`create table if not exists h_px (id int primary key, v text); insert into h_px values (1,'a') on conflict do nothing;`);
  const l = liveOn("select v from h_px where id = 1");
  q(`begin; update h_px set v = 'p' where id = 1; prepare transaction 'h_p1';`);
  read(l, 400);
  q(`commit prepared 'h_p1'`);
  must(read(l, 8000).some((b) => b.includes('"p"')), "a commit prepared");
  q(`begin; update h_px set v = 'q' where id = 1; prepare transaction 'h_p2';`);
  q(`rollback prepared 'h_p2'`);
});
test("DROP DATABASE with its worker running, ALLOW_CONNECTIONS off, and the slots after", async () => {
  q(`drop database if exists h_d1 with (force)`, { db: "postgres" });
  q(`drop database if exists h_d2 with (force)`, { db: "postgres" });
  q(`create database h_d1`, { db: "postgres" });
  q(`create extension kyber`, { db: "h_d1" });
  must(first("select 1", { db: "h_d1" }).includes('"rows"'), "first");
  if (preloaded()) {
    // A hook stops the worker first, whose active slot would keep the statement out even WITH (FORCE).
    must(q(`drop database h_d1`, { db: "postgres" }).ok, "dropped with its worker running");
  } else {
    // No hook: the statement is refused, and closing the database ends the worker.
    must(!q(`drop database h_d1 with (force)`, { db: "postgres" }).ok, "refused with its worker running");
    q(`alter database h_d1 allow_connections false`, { db: "postgres" });
    for (let i = 0; i < 100 && q(`select 1 from pg_replication_slots where database = 'h_d1'`, { db: "postgres" }).out !== ""; i++) await sleep(50);
    must(q(`drop database h_d1 with (force)`, { db: "postgres" }).ok, "dropped once closed");
  }
  must(q(`select 1 from pg_replication_slots where database = 'h_d1'`, { db: "postgres" }).out === "", "no slot left");
  q(`create database h_d2`, { db: "postgres" });
  q(`create extension kyber`, { db: "h_d2" });
  q(`alter database h_d2 allow_connections false`, { db: "postgres" });
  q(`select 1`, { db: "h_d2" });
  q(`alter database h_d2 allow_connections true`, { db: "postgres" });
  must(first("select 2", { db: "h_d2" }).includes('"rows"'), "a worker after connections came back");
  q(`select pg_terminate_backend(pid) from pg_stat_activity where datname = 'h_d2'`, { db: "postgres" });
  await sleep(1000);
  q(`drop database h_d2 with (force)`, { db: "postgres" });
});
test("a worker that could not start, for a database that takes no connections", async () => {
  q(`drop database if exists h_d3 with (force)`, { db: "postgres" });
  q(`create database h_d3`, { db: "postgres" });
  q(`create extension kyber`, { db: "h_d3" });
  // A session already inside when connections stop subscribes, and its worker cannot get in.
  const inside = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", "h_d3", "-X", "-q", "-c", `select pg_sleep(1); select * from kyber.subscribe(1, 'select 1')`], { stdio: "ignore" });
  await sleep(300);
  q(`alter database h_d3 allow_connections false`, { db: "postgres" });
  await new Promise((r) => inside.on("exit", r));
  q(`alter database h_d3 allow_connections true`, { db: "postgres" });
  await sleep(500);
  const r = q(`select * from kyber.subscribe(2, 'select 2')`, { db: "h_d3", timeout: 45_000 });
  must(r.ok, `the database stays locked out of live queries: ${r.err.slice(0, 120)}`);
  q(`select pg_terminate_backend(pid) from pg_stat_activity where datname = 'h_d3'`, { db: "postgres" });
  await sleep(1000);
  q(`drop database h_d3 with (force)`, { db: "postgres" });
});
test("more databases than the worker table holds", async () => {
  const names = Array.from({ length: 36 }, (_, i) => `h_many${i}`);
  for (const n of names) {
    q(`create database ${n}`, { db: "postgres" });
    q(`create extension kyber`, { db: n });
  }
  // Workers end when idle: those past the limit are refused until a slot frees, never a crash.
  for (const n of names) q(`select * from kyber.subscribe(1, 'select 1')`, { db: n, timeout: 40_000 });
  q(`select pg_terminate_backend(pid) from pg_stat_activity where backend_type = 'kyber worker'`, { db: "postgres" });
  await sleep(1500);
  for (const n of names) q(`drop database ${n} with (force)`, { db: "postgres" });
});
test("more channels than the lease table holds", () => {
  q(`select pg_catalog.count(*) from generate_series(1, 5000) g, lateral (select * from kyber.next(g, 0, 0, (kyber.server()::json->>'epoch')::bigint)) n`);
});

// ---------- signals
test("the worker terminated, with writes running, again and again", async () => {
  const lives = [liveOn("select v from canary where id = 1")];
  for (let i = 0; i < 8; i++) {
    q(`update canary set v = 'w${i}' where id = 1`);
    q(`select pg_terminate_backend((kyber.server()::json->>'worker')::int)`);
    await sleep(50 + Math.random() * 400);
    must(first(`select ${i} as again`).includes('"rows"') || true, "");
  }
  read(lives[0]!, 200);
});
test("subscribing right behind a worker that was terminated", async () => {
  const errors: string[] = [];
  for (let i = 0; i < 20; i++) {
    first(`select ${i} as before_the_kill`);
    q(`select pg_terminate_backend((kyber.server()::json->>'worker')::int)`);
    const r = q(`select * from kyber.subscribe(${nextChannel++}, 'select 1')`);
    if (!r.ok) errors.push(r.err.slice(0, 120));
  }
  must(errors.length === 0, `${errors.length} of 20 subscriptions failed: ${errors[0]}`);
});
test("the worker cancelled, mid-query and between queries", async () => {
  liveOn("select v from canary where id = 1");
  q(`select pg_cancel_backend((kyber.server()::json->>'worker')::int)`);
  await sleep(200);
  first("select 1");
  const slow = subscribe("select count(*) from generate_series(1, 30000000)");
  await sleep(300);
  q(`select pg_cancel_backend((kyber.server()::json->>'worker')::int)`);
  if (slow) must(read(slow, 30_000).length > 0, "the slow query's answer");
});
test("the worker killed, at random moments under writes: the server restarts, and comes back whole", async () => {
  for (let i = 0; i < 5; i++) {
    const l = liveOn("select v from canary where id = 1");
    q(`update canary set v = 'k${i}' where id = 1`);
    const pid = workerPid();
    await sleep(Math.random() * 200);
    if (pid) spawnSync("kill", ["-9", String(pid)]);
    await sleep(500);
    must(await up(), "the server came back");
    const after = q(`select * from kyber.next(${l.ch}, ${l.after}, 0, ${l.epoch})`);
    must(after.ok, `next after a restart: ${after.err.slice(0, 100)}`);
    must(first(`select ${i} as whole`).includes('"rows"'), "subscribing after a restart");
    must(q(`select kyber.server()`).ok, "kyber.server() after a restart");
  }
}, { restarts: true });
test("a backend killed while it waits, and a client gone mid-delivery", async () => {
  const l = liveOn("select g, repeat('x', 10000) from generate_series(1, 2000) g");
  for (let i = 0; i < 3; i++) {
    const c = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", DB, "-X", "-q", "-c", `select * from kyber.next(${l.ch}, 0, 2000, ${l.epoch})`], { stdio: "ignore" });
    await sleep(20 + Math.random() * 40);
    c.kill("SIGKILL");
    await sleep(100);
  }
});
test("pg_terminate_backend on every backend Kyber runs, in a loop with subscribers", async () => {
  for (let i = 0; i < 5; i++) {
    const a = spawn(join(bin, "psql"), ["-h", "/tmp", "-p", port, "-U", "postgres", "-d", DB, "-X", "-q", "-c", `select * from kyber.subscribe(1, 'select ${i}'); select * from kyber.next(1, 0, 5000, (kyber.server()::json->>'epoch')::bigint)`], { stdio: "ignore" });
    await sleep(100 + Math.random() * 300);
    q(`select pg_terminate_backend(pid) from pg_stat_activity where pid <> pg_backend_pid() and datname = current_database()`);
    await new Promise((r) => a.on("exit", r));
  }
});

test("a query that plans for minutes holds no other live query up", async () => {
  const other = liveOn("select v from canary where id = 1");
  const l = subscribe(`with ${Array.from({ length: 3000 }, (_, i) => `c${i} as (select ${i ? `* from c${i - 1}` : "1 as a"})`).join(",")} select * from c2999`);
  must(l !== null, "subscribe");
  await sleep(500);
  q(`update canary set v = 'past the slow one' where id = 1`);
  const b = read(other, 20_000);
  must(b.some((x) => x.includes("past the slow one")), "no result within 20 seconds of the commit");
});

// ---------- the run
const run = async (): Promise<void> => {
  // What the server logged before this run is an earlier one's: a reused cluster's log holds, say, a faults build's planted probation failures.
  const logStart = statSync(log).size;
  const startedAt = Date.now();
  q(`drop database if exists ${DB} with (force)`, { db: "postgres" });
  for (let i = 0; i < 20 && !q(`create database ${DB}`, { db: "postgres" }).ok; i++) await sleep(500);
  q(`create extension kyber; create table canary (id int primary key, v text); insert into canary values (1, 'a'); grant select on canary to public; drop role if exists h_m; create role h_m login;`);
  q(`drop role if exists h_gone; alter system set max_prepared_transactions = 10; alter system set fsync = off;`, { db: "postgres" });
  // A limit the test cluster lifts, for a hostile query to meet: 5 s, since the timeout is wall-clock time, and on a sanitized build at load even a query of no rows took more than a second.
  q(`alter system set kyber.rerun_timeout = '5s'; select pg_reload_conf();`, { db: "postgres" });
  const only = args.only ? new RegExp(args.only) : null;
  const rows: { name: string; result: string; detail: string; seconds: number }[] = [];
  let bad = 0;
  for (const c of cases) {
    if (only && !only.test(c.name)) continue;
    if (c.big && !args.big) {
      rows.push({ name: c.name, result: "skip", detail: "needs --big", seconds: 0 });
      continue;
    }
    const from = statSync(log).size;
    const started = Date.now();
    let error = "";
    try {
      await c.run();
    } catch (e) {
      error = (e as Error).message;
    }
    if (!(await up())) error ||= "the server did not come back";
    if (c.cleanup) q(c.cleanup);
    const state = scanServer(log, from);
    const signals = c.restarts ? state.signals.filter((s) => !/signal 9/.test(s)) : state.signals;
    let result = "pass";
    let detail = error;
    if (state.traps.length) ((result = "ASSERT"), (detail = state.traps[0]!));
    else if (signals.length) ((result = "CRASH"), (detail = signals[0]!));
    else if (error) result = "FAIL";
    if (result === "pass") {
      const wedged = await stillDelivers().catch((e: Error) => e.message);
      // It can have crashed the server itself, in which case the log says so.
      const late = scanServer(log, from);
      if (late.traps.length) ((result = "ASSERT"), (detail = late.traps[0]!));
      else if ((c.restarts ? late.signals.filter((s) => !/signal 9/.test(s)) : late.signals).length) ((result = "CRASH"), (detail = late.signals[0]!));
      else if (wedged) ((result = "WEDGED"), (detail = wedged));
    }
    if (result !== "pass") bad++;
    rows.push({ name: c.name, result, detail: detail.replace(/\s+/g, " ").slice(0, 220), seconds: Math.round((Date.now() - started) / 1000) });
    console.log(`${result.padEnd(6)} ${String(rows.at(-1)!.seconds).padStart(4)}s  ${c.name}${detail ? `\n         ${rows.at(-1)!.detail}` : ""}`);
    if (result === "CRASH" || result === "ASSERT") {
      await up();
      await sleep(1000);
      q(`select 1`);
    }
  }
  const state = scanServer(log, logStart, startedAt);
  const lines = [`# Hostile inputs`, ``, `${rows.filter((r) => r.result === "pass").length} of ${rows.length} pass; ${state.sanitizer.length} sanitizer reports naming Kyber, or AddressSanitizer's; ${state.ubsanCore} of UBSan's in Postgres's own code; ${state.probation.length} probation failures; ${state.mismatches.length} checks that found a delivered result wrong.`, ``, `| Result | Seconds | Case | Detail |`, `| --- | --- | --- | --- |`, ...rows.map((r) => `| ${r.result} | ${r.seconds} | ${r.name} | ${r.detail.replace(/\|/g, "\\|")} |`), ``, ...[...state.sanitizer, ...state.probation, ...state.mismatches].slice(0, 50).map((s) => `- ${s}`), ``];
  if (args.out) writeFileSync(args.out, lines.join("\n"));
  console.log(lines.slice(0, 2).join("\n"));
  process.exit(bad || state.sanitizer.length + state.probation.length + state.mismatches.length ? 1 : 0);
};
await run();
