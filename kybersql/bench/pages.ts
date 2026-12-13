// KYBER_TEST_PG=… node bench/pages.ts [writes]. Use a private cluster: makes its own database.
// One writer, one key per transaction. A models a keyed feed with transactional NOTIFY, not
// Neon transport or decoding. B uses a control row so the same watch can grow in place.
// C keeps independent watches; the oracle compares each page, never their concatenation.
import assert from "node:assert/strict";
import { createServer, connect } from "node:net";
import postgres, { watchPages, type LivePages, type LiveQuery } from "../src/index.ts";

const base = new URL(process.env.KYBER_TEST_PG!);
const db = "kyber_pages_" + process.pid;
const admin = postgres(base.href);
const url = new URL("/" + db, base);
const writer = postgres(url.href);
const count = Number(process.argv[2] ?? 200);
const size = 100;
let bytes = 0;
let version = 0;
const relay = createServer((client) => {
  const upstream = connect(Number(url.port), url.hostname);
  upstream.on("data", (chunk) => { bytes += chunk.length; });
  client.pipe(upstream).pipe(client);
  client.on("close", () => upstream.destroy());
  upstream.on("close", () => client.destroy());
});
const port = Number(process.env.PAGES_PORT ?? 56201);
await new Promise<void>((resolve) => relay.listen(port, "127.0.0.1", resolve));
const read = postgres(Object.assign(new URL(url), { port: String(port) }).href);
type Row = { id: number; v: number };
const stats = async () => JSON.parse((await writer`select kyber.server() s`)[0]!.s);
const pct = (x: number[]) => {
  x.sort((a,b) => a-b);
  return [0.5, 0.99].map(p => Number(x[Math.ceil(x.length*p)-1]!.toFixed(3)));
};
async function run(mode: "feed" | "grow" | "pages" | "slide", hot: boolean) {
  await writer`update demand set n = 100`;
  const before = (await stats()).memory;
  const start = bytes;
  const loads: number[] = [], writes: number[] = [];
  const cache = new Map<number, number>();
  const snapshots = new Map<number, string>();
  let wake: (() => void) | undefined;
  let buffer: string[] | undefined;
  function apply(s: string) {
    const [xid, id, v] = JSON.parse(s);
    const [min, max, active] = (snapshots.get(id) ?? "0:0:").split(":");
    if (BigInt(xid) >= BigInt(max!) || (BigInt(xid) >= BigInt(min!) && active!.split(",").includes(xid))) {
      if (v === null) cache.delete(id);
      else cache.set(id, v);
    }
    wake?.();
  }
  const feed = mode === "feed" ? await read.listen("page_changes", s => {
    if (buffer) buffer.push(s);
    else apply(s);
  }) : undefined;
  const handles: LiveQuery<Row[]>[] = [];
  let pager: LivePages<Row> | undefined;
  let lo = 0;
  for (let page = 0; page < 10; page++) {
    const t = performance.now();
    const end = (page + 1) * size;
    if (feed) {
      buffer = [];
      const subset = () => read.begin("isolation level repeatable read read only", async tx => {
        const cut = (await tx`select pg_current_snapshot()::text s`)[0]!.s;
        const rows = await tx<Row[]>`select * from items where id > ${page*size} order by id limit 100`;
        return { cut, rows };
      });
      // A writer with an xid below xmax, still running at the cut, must be replayed.
      const staged = page === 0 ? await writer.begin(async tx => {
        await tx`with u as (update items set v = -1 where id = 1 returning *)
          select pg_notify('page_changes',json_build_array(pg_current_xact_id()::text,id,v)::text) from u`;
        return subset();
      }) : await subset();
      for (const r of staged.rows) {
        snapshots.set(r.id, staged.cut);
        cache.set(r.id,r.v);
      }
      for (const message of buffer) apply(message);
      buffer = undefined;
      if (!page && cache.get(1) !== -1) await new Promise<void>(resolve => { wake = resolve; });
      if (!page) assert.equal(cache.get(1), -1);
    } else if (mode === "grow") {
      if (!page) handles.push(await read<Row[]>`select * from items order by id limit (select n from demand)`.watch({onValue: () => wake?.()}));
      else {
        await writer`update demand set n = ${end}`;
        await handles[0]!.sync();
      }
    } else if (mode === "slide") {
      if (!pager) pager = await watchPages<Row>(size, ({after,limit,watch}) =>
        read<Row[]>`select * from items where id > ${after?.id ?? 0} order by id limit ${limit}`.watch(watch),
        { onValue: () => wake?.() });
      else assert.equal(await pager.nextPage(), true);
      lo = page * size;
    } else {
      handles.push(await read<Row[]>`select * from items where id > ${page*size} order by id limit 100`.watch({onValue: () => wake?.()}));
    }
    loads.push(performance.now()-t);
  }
  const loaded = bytes;
  const reflected: number[] = [];
  const memory = (await stats()).memory - before;
  for (let i=0; i<count; i++) {
    const id = hot || i%2 === 0 ? lo + 1 + (i*71)%(1000-lo) : 1001 + (i*7919)%999000;
    const v = ++version;
    const ready = new Promise<number>(resolve => { wake = () => resolve(performance.now()); });
    const t = performance.now();
    if (feed) await writer`with u as (update items set v = ${v} where id = ${id} returning *)
      select pg_notify('page_changes',json_build_array(pg_current_xact_id()::text,id,v)::text) from u`;
    else await writer`update items set v = ${v} where id = ${id}`;
    const acknowledged = performance.now();
    if (feed || id <= 1000) {
      let timer: NodeJS.Timeout | undefined;
      let delivered: number;
      try {
        delivered = await Promise.race([ready, new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(Error("missing delivery " + id)), 10000);
        })]);
      } finally {
        clearTimeout(timer);
      }
      if (id <= 1000) {
        writes.push(delivered-t);
        reflected.push(Math.max(0, delivered-acknowledged));
        assert.equal(feed ? cache.get(id) : (pager?.data ?? handles.flatMap(h => h.data)).find(r => r.id === id)?.v,v);
      }
    }
  }
  const total = bytes;
  for (const h of handles) await h.sync();
  const rows = await writer<Row[]>`select * from items where id > ${lo} and id <= 1000 order by id`;
  assert.deepEqual(feed ? rows.map(r => ({id:r.id,v:cache.get(r.id)})) : pager?.data ?? handles.flatMap(h => h.data), [...rows]);
  console.log(JSON.stringify({mode, hot, memory, loadBytes:loaded-start, changeBytes:total-loaded, pageMs:pct(loads), writeMs:pct(writes), afterAckMs:pct(reflected)}));
  await feed?.unlisten();
  await pager?.close();
  for (const h of handles) await h.close();
}
try {
  await admin.unsafe("create database " + db);
  await writer`create extension kyber`;
  await writer`create table demand as select 100 n`;
  await writer`create table items(id int primary key, v int not null)`;
  await writer`insert into items select i,0 from generate_series(1,1000000) i`;
  await writer`analyze items`;
  await (await read`select id from items where id=0`.watch()).close();
  for (const mode of ["feed","grow","pages","slide"] as const) {
    for (const hot of [false,true]) await run(mode,hot);
  }
} finally {
  await Promise.all([writer.end(),read.end()]);
  relay.close();
  await admin.unsafe("drop database if exists " + db + " with (force)");
  await admin.end();
}
