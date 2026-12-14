// KYBER_TEST_PG=… node bench/pages.ts [writes]. Use a private cluster: makes its own database.
// One writer, one key per transaction, over 1,000,000 rows, ten pages of 100 loaded. feed is the
// live feed (sql`…`.feed()) in its key's order; ordered is one in a statement's own order, by an
// indexed column; grow is one live query whose LIMIT a control row raises, the worker holding its
// window; pages keeps a live query per page; slide is watchPages. Each mode's writes are spread over
// the table (half past what is loaded) or all within what is loaded. Then one commit changes every
// row loaded and as many past it: bulkMs is from its start until every loaded row shows it. Last, what
// the worker holds per feed, over 100 feeds of one statement in each order.
import assert from "node:assert/strict";
import { createServer, connect } from "node:net";
import postgres, { watchPages, type LiveFeed, type LivePages, type LiveQuery } from "../src/index.ts";

const base = new URL(process.env.KYBER_TEST_PG!);
const db = "kyber_pages_" + process.pid;
const admin = postgres(base.href);
const url = new URL("/" + db, base);
const writer = postgres(url.href);
const count = Number(process.argv[2] ?? 200);
const rows = 1_000_000;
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
type Row = { id: number; v: number; rank: number };
type Mode = "feed" | "ordered" | "grow" | "pages" | "slide";
const stats = async () => JSON.parse((await writer`select kyber.server() s`)[0]!.s);
// The worker counts what it holds beyond its queries by a walk of its memory, once a second: read after two.
const held = async () => {
  await new Promise((resolve) => setTimeout(resolve, 2200));
  return (await stats()).memory as number;
};
const pct = (x: number[]) => {
  x.sort((a, b) => a - b);
  return [0.5, 0.99].map((p) => Number(x[Math.ceil(x.length * p) - 1]!.toFixed(3)));
};

async function run(mode: Mode, hot: boolean) {
  await writer`update demand set n = 100`;
  const before = await held();
  const start = bytes;
  const loads: number[] = [], writes: number[] = [], reflected: number[] = [];
  let wake: (() => void) | undefined;
  const onValue = () => wake?.();
  const handles: LiveQuery<Row[]>[] = [];
  let pager: LivePages<Row> | undefined;
  let feed: LiveFeed<Row> | undefined;
  for (let page = 0; page < 10; page++) {
    const t = performance.now();
    if (mode === "feed" || mode === "ordered") {
      if (!feed)
        feed = mode === "feed"
          ? await read<Row[]>`select * from items`.feed({ pageSize: size, onValue })
          : await read<Row[]>`select * from items order by rank desc`.feed({ pageSize: size, onValue });
      else assert.equal(await feed.loadMore(), true);
    } else if (mode === "grow") {
      if (!page) handles.push(await read<Row[]>`select * from items order by id limit (select n from demand)`.watch({ onValue }));
      else {
        await writer`update demand set n = ${(page + 1) * size}`;
        await handles[0]!.sync();
      }
    } else if (mode === "slide") {
      if (!pager)
        pager = await watchPages<Row>(size, ({ after, limit, watch }) =>
          read<Row[]>`select * from items where id > ${after?.id ?? 0} order by id limit ${limit}`.watch(watch), { onValue });
      else assert.equal(await pager.nextPage(), true);
    } else {
      handles.push(await read<Row[]>`select * from items where id > ${page * size} order by id limit 100`.watch({ onValue }));
    }
    loads.push(performance.now() - t);
  }
  const loaded = bytes;
  const memory = (await held()) - before;
  const shown = () => feed?.data ?? pager?.data ?? handles.flatMap((h) => h.data);
  // The rows loaded: the first thousand by id, or in ordered, by rank descending, which is id descending.
  const inside = (i: number) => (mode === "ordered" ? rows - (i % 1000) : 1 + (i % 1000));
  // A slide keeps one page: its last.
  const near = (i: number) => (mode === "slide" ? 901 + (i % 100) : inside(i));
  for (let i = 0; i < count; i++) {
    const within = hot || i % 2 === 0;
    const id = within ? near(i * 71) : (mode === "ordered" ? 1 : 1001) + ((i * 7919) % (rows - 2000));
    const v = ++version;
    const t = performance.now();
    let delivered: Promise<number> | undefined;
    if (within) {
      delivered = new Promise<number>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error("missing delivery " + id)), 10000);
        wake = () => {
          if (shown().find((r) => r.id === id)?.v === v) {
            clearTimeout(timer);
            wake = undefined;
            resolve(performance.now());
          }
        };
      });
    }
    await writer`update items set v = ${v} where id = ${id}`;
    const acknowledged = performance.now();
    if (delivered) {
      const at = await delivered;
      writes.push(at - t);
      reflected.push(Math.max(0, at - acknowledged));
    }
  }
  const total = bytes;
  // One commit over every row loaded, and a thousand past them.
  const bulk = ++version;
  const bulkStart = bytes;
  const tb = performance.now();
  const shownAll = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(Error("missing bulk delivery")), 60000);
    wake = () => {
      if (shown().length > 0 && shown().every((r) => r.v === bulk)) {
        clearTimeout(timer);
        wake = undefined;
        resolve();
      }
    };
  });
  if (mode === "ordered") await writer`update items set v = ${bulk} where id > ${rows - 1000} or (id > 500000 and id <= 501000)`;
  else await writer`update items set v = ${bulk} where id <= 1000 or (id > 500000 and id <= 501000)`;
  wake?.();
  await shownAll;
  const bulkMs = Number((performance.now() - tb).toFixed(1));
  const bulkBytes = bytes - bulkStart;
  for (const h of handles) await h.sync();
  await feed?.sync();
  const truth = mode === "ordered"
    ? await writer<Row[]>`select * from items order by rank desc limit 1000`
    : mode === "slide" ? await writer<Row[]>`select * from items where id > 900 and id <= 1000 order by id`
    : await writer<Row[]>`select * from items where id <= 1000 order by id`;
  assert.deepEqual(shown(), [...truth]);
  console.log(JSON.stringify({ mode, hot, memory, loadBytes: loaded - start, changeBytes: total - loaded, pageMs: pct(loads), writeMs: pct(writes), afterAckMs: pct(reflected), bulkMs, bulkBytes }));
  await feed?.close();
  await pager?.close();
  for (const h of handles) await h.close();
}

// What the worker holds per feed, 100 feeds of one statement: each opened with a page of 100, then each loaded to 1,000.
async function many(ordered: boolean) {
  const text = ordered ? "select * from items order by rank desc" : "select * from items";
  const before = await held();
  const feeds: LiveFeed<Row>[] = [];
  for (let i = 0; i < 100; i++) feeds.push(await read.feed<Row>(text, { pageSize: size }));
  const opened = await held();
  for (const f of feeds) for (let page = 1; page < 10; page++) assert.equal(await f.loadMore(), true);
  const loaded = await held();
  console.log(JSON.stringify({ mode: "many", ordered, feeds: feeds.length, perFeed: Math.round((opened - before) / feeds.length), perLoadedRow: Number(((loaded - opened) / feeds.length / (9 * size)).toFixed(1)) }));
  for (const f of feeds) await f.close();
}

try {
  await admin.unsafe("create database " + db);
  await writer`create extension kyber`;
  await writer`create table demand as select 100 n`;
  await writer`create table items(id int primary key, v int not null, rank int not null)`;
  await writer`insert into items select i, 0, i from generate_series(1, ${rows}::int) i`;
  await writer`create index on items (rank, id)`;
  await writer`analyze items`;
  await (await read`select id from items where id = 0`.watch()).close();
  const modes = (process.env.PAGES_MODES ?? "feed,ordered,grow,pages,slide").split(",") as Mode[];
  for (const mode of modes) for (const hot of [false, true]) await run(mode, hot);
  if (process.env.PAGES_MANY !== "0") for (const ordered of [false, true]) await many(ordered);
} finally {
  await Promise.all([writer.end(), read.end()]);
  relay.close();
  await admin.unsafe("drop database if exists " + db + " with (force)");
  await admin.end();
}
