// Writes the conformance vectors in this directory: what any client of docs/protocol.md must agree with.
//
//   KYBER_TEST_PG=<url> node conformance/generate.ts
//
// digest.json, throttle.json and session.json come from a real worker, in a database this script makes and drops on
// that server (kyber_conformance). diff.json and settings.json come from kybersql's own functions,
// which define those parts of a client. Run it again whenever a body's shape or the digest changes.
import assert from "node:assert/strict";
import { writeFileSync } from "node:fs";
import { postgres } from "../kybersql/src/compat.ts";
import { diff } from "../kybersql/src/diff.ts";
import { Digest } from "../kybersql/src/digest.ts";
import { sessionSettings } from "../kybersql/src/options.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("KYBER_TEST_PG names the server whose worker writes digest.json and session.json");
const dir = new URL(".", import.meta.url);
/** One vector a line, so that a change to one reads as a change to its line. */
const lines = (items: unknown[]) => (items.length ? `[\n${items.map((i) => JSON.stringify(i)).join(",\n")}\n]` : "[]");
const write = (name: string, value: unknown[] | Record<string, unknown>) =>
  writeFileSync(
    new URL(name, dir),
    `${Array.isArray(value) ? lines(value) : `{\n${Object.entries(value).map(([k, v]) => `${JSON.stringify(k)}: ${Array.isArray(v) ? lines(v) : JSON.stringify(v)}`).join(",\n")}\n}`}\n`,
  );

type Row = [seq: string, sub: string, body: string];
const DB = "kyber_conformance";

const admin = postgres(url, { max: 1, onnotice: () => {} });
/** Drops the database, once its worker, which holds its slot for a while after its last subscription, has let go. */
async function drop(): Promise<void> {
  for (let tries = 0; ; tries++) {
    try {
      await admin.unsafe(`drop database if exists ${DB} with (force)`);
      return;
    } catch (e) {
      if ((e as { code?: string }).code !== "55006" || tries >= 180) throw e;
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}
await drop();
await admin.unsafe(`create database ${DB}`);
const u = new URL(url);
u.pathname = `/${DB}`;
const sql = postgres(u.toString(), { max: 4, onnotice: () => {} });

try {
  await sql.unsafe("create extension kyber");
  const settings = ["TimeZone", "UTC", "DateStyle", "ISO, MDY"];

  /** Every body the channel has after `after`, read until the worker has passed every commit so far. */
  async function drain(channel: number, after: string, epoch: string): Promise<Row[]> {
    const rows = await sql.unsafe<{ seq: string; sub: string; body: string }[]>(
      "select seq::text, sub::text, body from kyber.next($1, $2, 5000, $3, kyber.position())",
      [String(channel), after, epoch],
    );
    return rows.map((r) => [r.seq, r.sub, r.body]);
  }

  async function subscribe(channel: number, query: string, params: string[] | null): Promise<{ id: string; epoch: string }> {
    const [r] = await sql.unsafe<{ id: string; epoch: string }[]>(
      "select id::text, epoch::text from kyber.subscribe($1, $2, $3::text[], $4::text[])",
      [String(channel), query, params, settings],
    );
    return r!;
  }

  // digest.json: each case's rows and the digest the worker wrote for them.
  await sql.unsafe('create table cases ("case" int, ord int, a text, b text, n int)');
  const cases: [string, (string | null)[][]][] = [
    ["empty result", []],
    ["one row", [["x", "y", "1"]]],
    ["nulls", [[null, null, null], ["a", null, "2"]]],
    ["empty strings", [["", "", "0"]]],
    ["non-ASCII", [["é", "漢字", "3"], ["é", "ß", "4"]]],
    ["astral characters", [["😀", "𝔸", "5"]]],
    ["a long value", [["x".repeat(10000), "y", "6"]]],
    ["repeated rows", [["same", "row", "7"], ["same", "row", "7"], ["other", "row", "8"]]],
    ["many rows", Array.from({ length: 40 }, (_, i) => [`row ${i}`, i % 3 ? `${i * 7}` : null, `${i}`])],
  ];
  for (const [i, [, rows]] of cases.entries())
    for (const [ord, [a, b, n]] of rows.entries()) await sql.unsafe('insert into cases values ($1, $2, $3, $4, $5)', [i, ord, a, b, n]);
  const digests: { case: string; rows: (string | null)[][]; digest: string }[] = [];
  for (const [i, [name, rows]] of cases.entries()) {
    const channel = 100 + i;
    const { epoch } = await subscribe(channel, 'select a, b, n from cases where "case" = $1 order by ord', [String(i)]);
    let body: Record<string, unknown> | undefined;
    for (let tries = 0; !body && tries < 20; tries++) {
      const read = await drain(channel, "0", epoch);
      const whole = read.find(([, sub]) => sub !== "0" && sub !== "-1");
      if (whole) body = JSON.parse(whole[2]);
    }
    assert.ok(body, `the worker wrote no result for ${name}`);
    assert.deepEqual(body.rows, rows, `the worker returned the rows of ${name}`);
    assert.equal(Digest.of(rows).of(rows), body.digest, `kybersql's digest of ${name} is the worker's`);
    digests.push({ case: name, rows, digest: body.digest as string });
  }
  write("digest.json", digests);

  // throttle.json: a throttled subscription's whole result, then the one body that answers three commits made within a tick.
  await sql.unsafe("create table cells (id int primary key, value int)");
  await sql.unsafe("insert into cells values (1, 0), (2, 0), (3, 0)");
  {
    const query = "select id, value from cells order by id";
    const throttled = [...settings, "kyber.throttle", "2000"];
    const [sub] = await sql.unsafe<{ id: string; epoch: string }[]>("select id::text, epoch::text from kyber.subscribe(50, $1, null, $2::text[])", [query, throttled]);
    const own = (read: Row[]) => read.filter(([, id]) => id === sub!.id);
    const [whole] = own(await drain(50, "0", sub!.epoch));
    assert.ok(whole, "the throttled subscription has its first result");
    // Ticks are multiples of the throttle on the server's clock: written as one begins, the first commit spends it and the next three wait for the one after.
    await sql.unsafe("select pg_sleep(2 - mod(extract(epoch from clock_timestamp())::numeric, 2) + 0.05)");
    await sql.unsafe("update cells set value = 1 where id = 3");
    const [first] = own(await drain(50, whole[0], sub!.epoch));
    const xids: string[] = [];
    for (const w of ["update cells set value = 5 where id = 1", "update cells set value = 6 where id = 1", "delete from cells where id = 2"])
      xids.push((await sql.unsafe<{ x: string }[]>(`${w} returning pg_current_xact_id()::text as x`))[0]!.x);
    const held = own(await drain(50, first![0], sub!.epoch));
    assert.equal(held.length, 1, "one body answers the three commits");
    assert.deepEqual((JSON.parse(held[0]![2]) as { txids: string[] }).txids, xids);
    write("throttle.json", { query, settings: throttled, bodies: [whole, first!, held[0]!].map(([, , body]) => body), xids, final: [["1", "6"], ["3", "1"]] });
  }

  // session.json: one channel's every read through a run of commits, and each subscription's result at the end.
  await sql.unsafe("create table todos (id int primary key, owner text, title text, rank int)");
  await sql.unsafe("insert into todos values (1, 'ada', 'One', 3), (2, 'ada', 'Two', 2), (3, 'bob', 'Three', 1)");
  const queries: Record<string, [string, string[] | null]> = {
    list: ["select id, title from todos where owner = $1 order by id", ["ada"]],
    "same list": ["select id, title from todos where owner = $1 order by id", ["ada"]],
    ranked: ["select id, title from todos where owner = $1 order by rank, id", ["ada"]],
    count: ["select count(*) from todos", null],
    refused: ["select id, now() from todos", null],
  };
  const channel = 7;
  const subscriptions: { name: string; id: string; query: string; params: string[] | null }[] = [];
  let epoch = "0";
  for (const [name, [query, params]] of Object.entries(queries)) {
    const r = await subscribe(channel, query, params);
    epoch = r.epoch;
    subscriptions.push({ name, id: r.id, query, params });
  }
  const writes = [
    "insert into todos values (4, 'ada', 'Four', 1)",
    "update todos set title = 'One, again' where id = 1",
    "update todos set rank = 9 where id = 2",
    "insert into todos values (5, 'bob', 'Five', 5)",
    "begin; delete from todos where id = 4; insert into todos values (6, 'ada', 'Six', 0); update todos set owner = 'ada' where id = 3; commit",
    "begin; update todos set title = 'rolled back' where id = 1; rollback",
    "update todos set rank = rank + 1 where owner = 'ada'",
    "delete from todos where owner = 'ada'",
    "insert into todos select g, 'ada', 'Many ' || g, g % 4 from generate_series(10, 30) g",
  ];
  const reads: Row[][] = [];
  let after = "0";
  const take = async () => {
    const read = await drain(channel, after, epoch);
    reads.push(read);
    for (const [seq, sub] of read) if (sub !== "0" && sub !== "-1" && BigInt(seq) > BigInt(after)) after = seq;
  };
  await take();
  for (const w of writes) {
    await sql.unsafe(w).simple();
    await take();
  }
  await take();
  // Each subscription's result as a new subscription's whole result gives it, on another channel.
  const final: Record<string, unknown> = {};
  for (const [i, s] of subscriptions.entries()) {
    const fresh = await subscribe(900 + i, s.query, s.params);
    let body: Record<string, unknown> | undefined;
    for (let tries = 0; !body && tries < 20; tries++) {
      const read = await drain(900 + i, "0", fresh.epoch);
      const first = read.find(([, sub]) => sub === fresh.id);
      if (first) body = JSON.parse(first[2]);
    }
    assert.ok(body, `no fresh result for ${s.name}`);
    final[s.name] = typeof body.error === "string" ? { error: body.code } : { cols: body.cols, rows: body.rows };
  }
  const bodies = reads.flat();
  assert.ok(bodies.some(([, sub]) => sub === "-2"), "the session has an alias");
  assert.ok(bodies.some(([, , body]) => body.includes('"continues":true')), "the session has a publication of more than one body");
  assert.ok(bodies.some(([, , body]) => body.includes('["m",')), "the session has a move");
  write("session.json", { settings, subscriptions, reads, final });
} finally {
  await sql.end({ timeout: 1 });
  await drop();
  await admin.end({ timeout: 1 });
}

// diff.json: the events kybersql's diff gives between two lists of identities and contents. Only equality of the strings matters.
let seed = 0x6b796265;
const random = (n: number) => {
  seed = (Math.imul(seed, 1103515245) + 12345) >>> 0;
  return (seed >>> 8) % n;
};
const pairs: { case: string; old_ids: string[]; old_sigs: string[]; new_ids: string[]; new_sigs: string[] }[] = [
  { case: "nothing", old_ids: [], old_sigs: [], new_ids: [], new_sigs: [] },
  { case: "one added", old_ids: ["1"], old_sigs: ["a"], new_ids: ["1", "2"], new_sigs: ["a", "b"] },
  { case: "one removed", old_ids: ["1", "2"], old_sigs: ["a", "b"], new_ids: ["2"], new_sigs: ["b"] },
  { case: "one changed in place", old_ids: ["1", "2"], old_sigs: ["a", "b"], new_ids: ["1", "2"], new_sigs: ["a", "B"] },
  { case: "one moved to the front past many", old_ids: ["1", "2", "3", "4", "5", "6"], old_sigs: ["a", "b", "c", "d", "e", "f"], new_ids: ["6", "1", "2", "3", "4", "5"], new_sigs: ["f", "a", "b", "c", "d", "e"] },
  { case: "reversed", old_ids: ["1", "2", "3", "4"], old_sigs: ["a", "b", "c", "d"], new_ids: ["4", "3", "2", "1"], new_sigs: ["d", "c", "b", "a"] },
  { case: "repeated identities", old_ids: ["x", "x", "y"], old_sigs: ["1", "1", "2"], new_ids: ["y", "x", "x", "x"], new_sigs: ["2", "1", "1", "1"] },
  { case: "a key that reads like another key's repeat", old_ids: ["x", "x\u00001", "x"], old_sigs: ["1", "2", "3"], new_ids: ["x\u00001", "x", "x"], new_sigs: ["2", "1", "3"] },
  { case: "unkeyed: an update is a removal and an addition", old_ids: ["a", "b"], old_sigs: ["a", "b"], new_ids: ["a", "B"], new_sigs: ["a", "B"] },
];
for (let c = 0; c < 100; c++) {
  const ids = Array.from({ length: random(12) }, (_, i) => String(i));
  const old_ids = ids.filter(() => random(4) > 0);
  const new_ids = [...ids.filter(() => random(4) > 0), ...Array.from({ length: random(3) }, (_, i) => `n${i}`)];
  for (let i = new_ids.length - 1; i > 0; i--) if (random(3) === 0) {
    const j = random(i + 1);
    [new_ids[i], new_ids[j]] = [new_ids[j]!, new_ids[i]!];
  }
  pairs.push({ case: `random ${c}`, old_ids, old_sigs: old_ids.map((id) => `${id}:0`), new_ids, new_sigs: new_ids.map((id) => `${id}:${random(3) === 0 ? 1 : 0}`) });
}
write("diff.json", pairs.map((p) => ({ ...p, events: diff(p.old_ids, p.old_sigs, p.new_ids, p.new_sigs) })));

// settings.json: what a connection's startup `options` gives a live query, with nothing pinned.
const options = [
  "",
  "-c search_path=app",
  "--search-path=app",
  "-csearch_path=app,public",
  "-c statement_timeout=5s -c work_mem=64MB",
  "-c search_path=my\\ schema",
  "endpoint=ep-cool-name -c TimeZone=Europe/Berlin",
  "-c kyber.rerun_timeout=1s -c role=admin -c application_name=x",
  "-x",
];
write("settings.json", options.map((o) => {
  try {
    return { options: o, settings: sessionSettings({ options: o }, {}) };
  } catch {
    return { options: o, error: true };
  }
}));
