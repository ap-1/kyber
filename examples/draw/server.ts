/**
 * The server behind the shared canvas at https://draw.kybersql.com and on Kyber's homepage.
 *
 * Everything a page draws comes out of Postgres, through two live queries:
 *
 * - `cursors`, an unlogged table `kyber.track` makes readable live, holds each visitor's pointer, the positions it
 *   went through lately with when their page sampled each, and the stroke they are drawing, written for every
 *   visitor at once in one statement every 50 ms. Unlogged, it writes no WAL. On a host that runs live queries on a
 *   standby, which has none of an unlogged table's rows, kybersql runs this one on main.
 * - `strokes` holds one row per finished stroke, written in that same statement.
 *
 * That statement also logs what visitors did to `events` (`drag_started`, each point a stroke gains as `drag_moved`,
 * `drag_ended`, `clicked`, `color_changed` and `width_changed`), the newest 5,000 kept,
 * under the 10,000 rows a live query's result may hold. Pages don't read it: `tail-prod.ts` watches it.
 *
 * A third live query reads `blocks`, the visitors `block.ts` names. What they send is dropped here, and so is whatever
 * comes from the address they drew from. Their own page still shows it to them.
 *
 * Each commit's changes become the events every page already draws from (`drag_started`, `drag_moved`, `drag_ended`,
 * `clicked`, `canvas_cleared`) and the cursors frame, and go to every page as server-sent events, so
 * `curl -N https://draw.kybersql.com/api/demo/stream` tails it too. A stroke lasts 60 s: a new page fetches the last
 * 60 s from `/replay`, then streams from the last event it got, and older strokes are deleted. It also serves the page
 * itself, from `dist/` (or `STATIC`).
 *
 * Any failure it can't carry on from (the database gone, a live query ended) exits, for systemd to restart it: a
 * restart rebuilds everything from the tables, and every page's EventSource reconnects and gets the replay.
 *
 *   DATABASE_URL=postgres://… nub run server
 */
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import http from 'node:http';
import { BlockList, isIP } from 'node:net';
import { gzipSync } from 'node:zlib';
import path from 'node:path';
import type { Duplex } from 'node:stream';
import { postgres } from 'kybersql';
import { WebSocketServer } from 'ws';
import { COLOR_NAMES, EXTENT, LIFETIME_MS, isWidth, type DrawEventType, type EventData } from './src/world.ts';

/** A point of a stroke or a cursor's path: where, and when the visitor's page sampled it, on that page's clock. */
type Point = [x: number, y: number, t?: number];

/** One event a page draws from, made from a change to `cursors` or `strokes`: `t` is when its page sampled it. */
interface EventRow {
  id: number;
  type: DrawEventType;
  data: EventData;
  client: string | null;
  at: number;
  t?: number;
}

/** A visitor's pen as this server last heard it, written to their `cursors` row at the next flush. */
interface Pen {
  x: number;
  y: number;
  /** When the visitor's page sampled that position, on the page's own clock, for smooth playback. */
  t: number | null;
  color: string;
  width: number;
  /** Every position sampled in the last TRAIL_MS, which the next flush writes, so pages play each one. */
  trail: Array<[number, number, number]>;
  /** The stroke being drawn, and its number: unique across restarts, so a stroke is never mistaken for another. */
  stroke: Point[] | null;
  no: number;
  /** The stroke a flush last wrote to the visitor's row, and whether the stroke ends after the next flush writes it. */
  written: number;
  ending: boolean;
  dirty: boolean;
  heard: number;
}

/** A finished stroke waiting for the next flush. */
interface Finished {
  client: string;
  no: number;
  color: string;
  width: number;
  points: Point[];
}

interface CursorRow {
  client: string;
  x: number;
  y: number;
  t: number | null;
  color: string;
  width: number;
  no: number;
  stroke: Point[] | null;
  trail: Array<[number, number, number]> | null;
  at: number;
}

interface StrokeRow {
  id: number;
  client: string;
  no: number;
  color: string;
  width: number;
  points: Point[];
  at: number;
}

/** A blocked visitor, and the address they drew from, null until this server has heard from them. */
interface BlockRow {
  client: string;
  address: string | null;
}

const DATABASE_URL = process.env.DATABASE_URL;
if (!DATABASE_URL) {
  console.error('Missing DATABASE_URL, a Postgres database with `create extension kyber`.');
  process.exit(1);
}
const PORT = Number(process.env.PORT ?? 3415);
const HOST = process.env.HOST ?? '127.0.0.1';
// dist/ beside server.ts, or beside dist-server/ for the bundled server.js.
const STATIC = path.resolve(
  process.env.STATIC ?? [path.join(import.meta.dirname, 'dist'), path.join(import.meta.dirname, '../dist')].find((d) => existsSync(d)) ?? 'dist',
);


/**
 * Each commit's cursors go to every page as it lands, so this is also how often a viewer gets a frame. Every 30 ms
 * would be 33 frames a second to each viewer, and 40% more bytes, for about 16 ms less lag.
 */
const FLUSH_EVERY_MS = 50;
/**
 * How far back a visitor's row keeps their pointer's positions: a live query delivers the newest row of a burst of
 * commits, so each row carries the positions the ones before it wrote too.
 */
const TRAIL_MS = 300;
/** Positions a visitor's row holds at most, about two seconds of them, for a page that sends late. */
const MAX_TRAIL = 120;
/** Cursors in one frame at most, the most recently moved. */
const MAX_CURSORS = 64;
const STATUS_EVERY_MS = 1000;
/** How stale the replay a new page fetches may be: the stream catches it up from its last event. */
const REPLAY_EVERY_MS = 500;
const PRUNE_EVERY_MS = 5000;
/** A cursor nobody has moved for this long leaves every page, and its row goes. */
const CURSOR_TTL_MS = 10_000;
/** A stroke this long is finished and carried on as a new one, so a visitor's row stays small. */
const MAX_POINTS = 600;
/** Points stored per second across everyone; past it, a batch's points are dropped rather than queued. */
const MAX_EVENTS_PER_SECOND = 1500;
const MAX_STREAMS = 5000;
/** Streams one address may hold; `STREAMS_PER_IP` raises it for a load test from one machine. */
const MAX_STREAMS_PER_IP = Number(process.env.STREAMS_PER_IP ?? 20);
const MAX_SOCKET_BACKLOG = 64 * 1024;
const MAX_REPLAY = 20_000;
/** The visitors whose address is remembered, for a block, the latest heard from. */
const MAX_HEARD_FROM = 20_000;
const COLORS = new Set<string>(COLOR_NAMES);

const sql = postgres(DATABASE_URL, { max: 8, onnotice: () => {} });
const streams = new Map<http.ServerResponse, string>();
/** The last 60 s of events, oldest first, for a page that connects now. */
const recent: EventRow[] = [];
let replay = { text: '', gz: Buffer.alloc(0), at: 0 };
let statusDue = false;
/** When each visitor sent the batch a transaction wrote, for their round trip. */
const sentAt = new Map<string, Map<string, number>>();
const buckets = new Map<string, { tokens: number; at: number }>();
const pens = new Map<string, Pen>();
/** The address each visitor last sent from. In memory alone: only a blocked visitor's is written down. */
const heardFrom = new Map<string, string>();
/** Each blocked visitor's address, as `blocks` has it, and those addresses as ranges. */
let blocks = new Map<string, string | null>();
let blockedAddresses = new BlockList();
let finished: Finished[] = [];
/** What visitors did, for `events`: written in the same statement as the strokes. */
let logged: { client: string; type: string; data: object }[] = [];
let pendingSent = new Map<string, number>();
let flushing = false;
let budget = { second: 0, used: 0 };
let info = { pg: '', kyber: '' };
/** Numbers that only grow, across restarts too: stroke numbers and event ids. */
let lastNo = Date.now() * 1000;
let lastId = Date.now() * 100;
const nextNo = () => (lastNo = Math.max(lastNo + 1, Date.now() * 1000));

function fail(what: string, err: unknown): never {
  console.error(`${what}:`, err instanceof Error ? err.message : err);
  process.exit(1);
}

/** 120 events at once and 45 a second after, per address. */
function allowIp(ip: string): boolean {
  const now = Date.now();
  const b = buckets.get(ip) ?? { tokens: 120, at: now };
  b.tokens = Math.min(120, b.tokens + ((now - b.at) / 1000) * 45);
  b.at = now;
  buckets.set(ip, b);
  if (buckets.size > 20_000) buckets.delete(buckets.keys().next().value!);
  if (b.tokens < 1) return false;
  b.tokens -= 1;
  return true;
}

function allowGlobal(): boolean {
  const second = Math.floor(Date.now() / 1000);
  if (budget.second !== second) budget = { second, used: 0 };
  return ++budget.used <= MAX_EVENTS_PER_SECOND;
}

/** Writes one frame to every page, dropping any that has stopped reading. */
function broadcast(frame: object) {
  const text = `data: ${JSON.stringify(frame)}\n\n`;
  for (const res of streams.keys()) {
    if (res.writableEnded || res.destroyed || res.writableLength > MAX_SOCKET_BACKLOG) {
      streams.delete(res);
      res.destroy();
      continue;
    }
    res.write(text);
  }
}

function statusFrame() {
  return { kind: 'status', ...info, subscribers: streams.size };
}

/** Viewers come and go in bursts: the count goes out once a second at most. */
function broadcastStatus() {
  statusDue = true;
}

/**
 * Whether a visitor is blocked: by name, or by an address, since their page takes a new name each time it loads. An
 * IPv6 address stands for its /64, the part a visitor's device can't pick.
 */
function isBlocked(client: string, address: string): boolean {
  if (blocks.has(client)) return true;
  const family = isIP(address);
  return family !== 0 && blockedAddresses.check(address, family === 6 ? 'ipv6' : 'ipv4');
}

/** Writes down the address of a visitor blocked by name, which the live query on `blocks` then blocks too. */
function locate(client: string, address: string) {
  blocks.set(client, address);
  sql`update blocks set address = ${address} where client = ${client} and address is null`.catch((err) => fail('block', err));
}

/** Takes `blocks` as it is now, and lifts the pen of anyone it blocks. */
function setBlocks(rows: readonly BlockRow[]) {
  blocks = new Map(rows.map((r) => [r.client, r.address]));
  blockedAddresses = new BlockList();
  for (const { client, address } of rows) {
    const from = address ?? heardFrom.get(client);
    if (from === undefined || isIP(from) === 0) continue;
    if (isIP(from) === 6) blockedAddresses.addSubnet(from, 64, 'ipv6');
    else blockedAddresses.addAddress(from);
    if (address === null) locate(client, from);
  }
  for (const [client, pen] of pens) {
    if (pen.stroke && isBlocked(client, heardFrom.get(client) ?? '')) Object.assign(pen, { stroke: null, ending: false, dirty: true });
  }
}

/** A point within EXTENT of the centre, rounded, or undefined. */
function point(data: Record<string, unknown>): { x: number; y: number } | undefined {
  const { x, y } = data;
  if (typeof x !== 'number' || typeof y !== 'number' || !Number.isFinite(x) || !Number.isFinite(y)) return undefined;
  const clamp = (n: number) => Math.round(Math.min(EXTENT, Math.max(-EXTENT, n)));
  return { x: clamp(x), y: clamp(y) };
}

/** An event in the shape its type takes, every value checked, or undefined. */
function clean(type: string, data: Record<string, unknown>): EventData | undefined {
  if (type === 'color_changed') return COLORS.has(data.color as string) ? { color: data.color as string } : undefined;
  if (type === 'width_changed') return isWidth(data.width) ? { width: data.width } : undefined;
  const p = point(data);
  if (!p) return undefined;
  // When the page sampled it, to a tenth of a millisecond, so other pages play it back as the hand moved.
  const at = typeof data.t === 'number' && Number.isFinite(data.t) ? { ...p, t: Math.round(data.t * 10) / 10 } : p;
  if (type === 'cursor_moved' || type === 'drag_moved' || type === 'drag_ended') return at;
  if (type !== 'clicked' && type !== 'drag_started') return undefined;
  if (!COLORS.has(data.color as string) || !isWidth(data.width)) return undefined;
  return { ...at, color: data.color as string, width: data.width };
}

/** Logs what a visitor did to `events`, without the time their page sampled it. */
function log(client: string, type: string, { t: _, ...data }: EventData) {
  logged.push({ client, type, data });
}

function penOf(clientId: string): Pen {
  let pen = pens.get(clientId);
  if (!pen) pens.set(clientId, (pen = { x: 0, y: 0, t: null, color: 'purple', width: 8, trail: [], stroke: null, no: 0, written: 0, ending: false, dirty: true, heard: 0 }));
  pen.heard = Date.now();
  pen.dirty = true;
  return pen;
}

/** Ends a visitor's stroke: it goes to `strokes` at the next flush, and their row drops it in the same statement. */
function finish(clientId: string, pen: Pen) {
  pen.ending = false;
  if (!pen.stroke) return;
  finished.push({ client: clientId, no: pen.no, color: pen.color, width: pen.width, points: pen.stroke });
  pen.stroke = null;
}

/** Applies one checked event to its visitor's pen. False when the rate limits dropped it. */
function take(clientId: string, ip: string, type: string, data: EventData): boolean {
  const pen = penOf(clientId);
  if (type === 'color_changed' || type === 'width_changed') {
    const same = type === 'color_changed' ? data.color === pen.color : data.width === pen.width;
    if (same) return true;
    if (!allowIp(ip) || !allowGlobal()) return false;
    log(clientId, type, data);
  }
  if (typeof data.color === 'string') pen.color = data.color;
  if (typeof data.width === 'number') pen.width = data.width;
  if (typeof data.x !== 'number' || typeof data.y !== 'number') return true;
  const t = typeof data.t === 'number' ? data.t : undefined;
  const at: Point = t === undefined ? [data.x, data.y] : [data.x, data.y, t];
  // A page that times its cursor moves only by them, since its other events carry no time.
  if (type === 'cursor_moved' || pen.t === null) {
    pen.x = at[0];
    pen.y = at[1];
    if (t !== undefined) pen.t = t;
  }
  if (type === 'cursor_moved') {
    if (t !== undefined && t > (pen.trail.at(-1)?.[2] ?? -Infinity)) {
      pen.trail.push([at[0], at[1], t]);
      if (pen.trail.length > MAX_TRAIL) pen.trail.shift();
    }
    return true;
  }
  if (!allowIp(ip) || !allowGlobal()) return false;
  if (type === 'clicked' || type === 'drag_started' || (type === 'drag_ended' && pen.stroke)) log(clientId, type, data);
  if (type === 'clicked') {
    finish(clientId, pen);
    finished.push({ client: clientId, no: nextNo(), color: pen.color, width: pen.width, points: [at] });
  } else if (type === 'drag_started') {
    finish(clientId, pen);
    pen.stroke = [at];
    pen.no = nextNo();
  } else if (pen.stroke && (type === 'drag_moved' || type === 'drag_ended')) {
    const last = pen.stroke[pen.stroke.length - 1]!;
    if (at[0] !== last[0] || at[1] !== last[1]) {
      pen.stroke.push(at);
      if (type === 'drag_moved') log(clientId, type, data);
    }
    // A stroke no flush has written yet, a quick click's, stays in the row for one, so live queries see the pen go down.
    if (type === 'drag_ended') {
      if (pen.written === pen.no) finish(clientId, pen);
      else pen.ending = true;
    } else if (pen.stroke.length >= MAX_POINTS) {
      finish(clientId, pen);
      pen.stroke = [at];
      pen.no = nextNo();
    }
  }
  return true;
}

/** Every moved visitor's row, and every finished stroke, as one statement: one transaction, one commit. */
async function flush() {
  if (flushing) return;
  const moved = [...pens].filter(([, p]) => p.dirty);
  if (moved.length === 0 && finished.length === 0 && logged.length === 0) return;
  flushing = true;
  const cursors = moved.map(([client, p]) => {
    p.dirty = false;
    if (p.stroke) p.written = p.no;
    const trail = p.trail;
    // Written now, so what's older than TRAIL_MS can go.
    const newest = trail.at(-1)?.[2] ?? 0;
    p.trail = trail.filter(([, , t]) => t >= newest - TRAIL_MS);
    return { client, x: p.x, y: p.y, t: p.t, color: p.color, width: p.width, no: p.no, stroke: p.stroke, trail };
  });
  const strokes = finished;
  const did = logged;
  const times = pendingSent;
  finished = [];
  logged = [];
  pendingSent = new Map();
  // Strokes that ended before a flush wrote them end now: the next flush writes them to `strokes` and empties the row.
  for (const [client, p] of moved) if (p.ending) {
    finish(client, p);
    p.dirty = true;
  }
  try {
    const [row] = await sql<{ txid: string }[]>`
      with moved as (
        insert into cursors (client, x, y, t, color, width, no, stroke, trail)
        select client, x, y, t, color, width, no, stroke, trail
        from jsonb_to_recordset(${sql.json(cursors)})
          as c(client text, x int, y int, t float8, color text, width int, no bigint, stroke jsonb, trail jsonb)
        on conflict (client) do update set
          x = excluded.x, y = excluded.y, t = excluded.t, color = excluded.color, width = excluded.width,
          no = excluded.no, stroke = excluded.stroke, trail = excluded.trail, at = clock_timestamp()
      ), done as (
        insert into strokes (client, no, color, width, points)
        select client, no, color, width, points
        from jsonb_to_recordset(${sql.json(strokes)})
          as s(client text, no bigint, color text, width int, points jsonb)
      ), logged as (
        insert into events (client, type, data)
        select client, type, data
        from jsonb_to_recordset(${sql.json(did)}) as e(client text, type text, data jsonb)
      )
      select pg_current_xact_id()::text as txid
    `;
    if (row) {
      sentAt.set(row.txid, times);
      if (sentAt.size > 400) sentAt.delete(sentAt.keys().next().value!);
    }
  } catch (err) {
    fail('write', err);
  } finally {
    flushing = false;
  }
}

/** Keeps an event for the replay. A `canvas_cleared` starts the replay afresh. */
function remember(row: EventRow) {
  if (row.type === 'canvas_cleared') recent.length = 0;
  recent.push(row);
  const old = Date.now() - LIFETIME_MS;
  let drop = 0;
  while (drop < recent.length && (recent[drop]!.at < old || recent.length - drop > MAX_REPLAY)) drop++;
  if (drop) recent.splice(0, drop);
}

/** The rows after `id`, from the replay buffer, which is in id order. */
function since(id: number): EventRow[] {
  let lo = 0;
  let hi = recent.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (recent[mid]!.id <= id) lo = mid + 1;
    else hi = mid;
  }
  return recent.slice(lo);
}

/** The last 60 s as one JSON document, built at most every REPLAY_EVERY_MS however many pages open at once. */
function replayDocument() {
  // Pages date the strokes relative to this snapshot's clock, which ages even when nobody draws.
  if (Date.now() - replay.at >= REPLAY_EVERY_MS) {
    const old = Date.now() - LIFETIME_MS;
    const events = recent.filter((r) => r.at >= old);
    const text = JSON.stringify({ now: Date.now(), lastId: recent.at(-1)?.id ?? 0, events });
    replay = { text, gz: gzipSync(text), at: Date.now() };
  }
  return replay;
}


/** How far each visitor's stroke has gone out to pages, by its number. */
const shown = new Map<string, { no: number; points: number }>();
/** The last stroke of each visitor that has gone out whole. */
const ended = new Map<string, number>();
/** The newest position of each cursor that moved since the last cursors frame. */
const moved = new Map<string, CursorRow>();

function event(out: EventRow[], type: DrawEventType, data: EventData, client: string, at: number, t?: number) {
  const row: EventRow = { id: (lastId = Math.max(lastId + 1, Date.now() * 100)), type, data, client, at };
  if (t !== undefined) row.t = t;
  remember(row);
  out.push(row);
}

/** The part of a stroke pages haven't had yet, as `drag_started` and `drag_moved` events. */
function grow(out: EventRow[], client: string, no: number, color: string, width: number, points: Point[], at: number) {
  let s = shown.get(client);
  if (!s || s.no !== no) {
    const [x, y, t] = points[0]!;
    event(out, 'drag_started', { x, y, color, width }, client, at, t);
    shown.set(client, (s = { no, points: 1 }));
  }
  for (; s.points < points.length; s.points++) {
    const [x, y, t] = points[s.points]!;
    event(out, 'drag_moved', { x, y }, client, at, t);
  }
}

/** A visitor's row: their cursor, and the stroke they're drawing so far. */
function cursorChanged(out: EventRow[], row: CursorRow) {
  moved.set(row.client, row);
  const no = Number(row.no);
  if (row.stroke && row.stroke.length > 0 && no > (ended.get(row.client) ?? 0)) grow(out, row.client, no, row.color, row.width, row.stroke, row.at);
}

/** A finished stroke: whatever of it pages haven't had, then its end. A click is a stroke of one point. */
function strokeAdded(out: EventRow[], row: StrokeRow) {
  const no = Number(row.no);
  if (no <= (ended.get(row.client) ?? 0)) return;
  const [x, y, t] = row.points[row.points.length - 1]!;
  if (row.points.length === 1 && shown.get(row.client)?.no !== no) {
    event(out, 'clicked', { x, y, color: row.color, width: row.width }, row.client, row.at, t);
  } else {
    grow(out, row.client, no, row.color, row.width, row.points, row.at);
    event(out, 'drag_ended', { x, y }, row.client, row.at, t);
  }
  ended.set(row.client, no);
  if (shown.get(row.client)?.no === no) shown.delete(row.client);
}

/** The time of the newest position of each cursor pages have had. */
const relayed = new Map<string, number>();

/**
 * Each moved cursor as `[id, x, y, color, width, drawing, at, t, trail]`, the most recently moved first: `at` when
 * Postgres committed that position, `t` when the visitor's page sampled it, on that page's clock, and `trail` each
 * position pages haven't had yet, as `[x, y, dt]`, `dt` milliseconds after `t`. Sent as each commit arrives, so pages
 * get every position the pointer went through, at the times it went through them.
 */
function broadcastCursors() {
  if (moved.size === 0) return;
  const cursors = [...moved.values()]
    .sort((a, b) => b.at - a.at)
    .slice(0, MAX_CURSORS)
    .map((c) => {
      const after = relayed.get(c.client) ?? -Infinity;
      const fresh = (c.trail ?? []).filter(([, , t]) => t > after);
      if (fresh.length > 0) relayed.set(c.client, fresh[fresh.length - 1]![2]);
      const t = c.t === null ? null : Number(c.t);
      const trail = t === null ? [] : fresh.map(([x, y, at]) => [x, y, Math.round((at - t) * 10) / 10]);
      return [c.client, c.x, c.y, c.color, c.width, c.stroke ? 1 : 0, c.at, t, trail];
    });
  moved.clear();
  broadcast({ kind: 'cursors', now: Date.now(), cursors });
}

function send(out: EventRow[], txid: string | undefined) {
  if (out.length === 0) return;
  // When each visitor in this commit sent it, for their own round trip.
  const times = txid ? sentAt.get(txid) : undefined;
  const sent: Record<string, number> = {};
  for (const row of out) {
    const at = row.client ? times?.get(row.client) : undefined;
    if (at !== undefined) sent[row.client!] = at;
  }
  broadcast({ kind: 'batch', now: Date.now(), txid, sent, events: out });
}

async function follow() {
  const strokes = await sql<StrokeRow[]>`select id, client, no, color, width, points, (extract(epoch from at) * 1000)::float8 as at from strokes order by id`.watch({ key: (r) => r.id });
  const cursors = await sql<CursorRow[]>`select client, x, y, t, color, width, no, stroke, trail, (extract(epoch from at) * 1000)::float8 as at from cursors order by client`.watch({ key: (r) => r.client });
  const blocked = await sql<BlockRow[]>`select client, address from blocks order by client`.watch({ key: (r) => r.client });
  setBlocks(blocked.data);
  const start: EventRow[] = [];
  for (const row of strokes.data) strokeAdded(start, row);
  for (const row of cursors.data) cursorChanged(start, row);

  void (async () => {
    for await (const batch of strokes.batches()) {
      const out: EventRow[] = [];
      let cleared = false;
      for (const e of batch.events) {
        if (e.kind === 'added') strokeAdded(out, e.row);
        // A stroke deleted before it faded was cleared: the old ones go a few seconds after fading.
        else if (e.kind === 'removed' && e.row.at > Date.now() - LIFETIME_MS) cleared = true;
      }
      if (cleared) {
        shown.clear();
        event(out, 'canvas_cleared', {}, 'admin', Date.now());
      }
      send(out, batch.txids[0]);
    }
    fail('strokes live query', 'ended');
  })().catch((err) => fail('strokes live query', err));

  void (async () => {
    for await (const batch of cursors.batches()) {
      const out: EventRow[] = [];
      for (const e of batch.events) {
        if (e.kind !== 'removed') cursorChanged(out, e.row);
        else {
          shown.delete(e.row.client);
          relayed.delete(e.row.client);
        }
      }
      send(out, batch.txids[0]);
      broadcastCursors();
    }
    fail('cursors live query', 'ended');
  })().catch((err) => fail('cursors live query', err));

  void (async () => {
    for await (const _ of blocked.batches()) setBlocks(blocked.data);
    fail('blocks live query', 'ended');
  })().catch((err) => fail('blocks live query', err));
}

function readBody(req: http.IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
      if (body.length > 64 * 1024) {
        reject(new Error('too large'));
        req.destroy();
      }
    });
    req.on('end', () => resolve(body));
    req.on('error', reject);
  });
}

const TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript',
  '.css': 'text/css',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

// Share /x in a post for an interactive Twitter player card. Opening / directly carries a summary_large_image + OG card.
const SUMMARY_CARD_TAG = '<meta name="twitter:card" content="summary_large_image" />';
const PLAYER_CARD_TAGS = `<meta name="twitter:card" content="player" />
    <meta name="twitter:player" content="https://draw.kybersql.com/" />
    <meta name="twitter:player:width" content="640" />
    <meta name="twitter:player:height" content="480" />`;

async function serveFile(pathname: string, res: http.ServerResponse) {
  const share = pathname === '/x' || pathname === '/x/';
  const file = path.join(STATIC, path.normalize(share || pathname === '/' ? '/index.html' : pathname));
  if (!file.startsWith(STATIC + path.sep)) return res.writeHead(404).end();
  try {
    const body = await readFile(file);
    res.writeHead(200, {
      'content-type': TYPES[path.extname(file)] ?? 'application/octet-stream',
      'cache-control': pathname.startsWith('/assets/') ? 'public, max-age=31536000, immutable' : 'no-cache',
    });
    res.end(share ? body.toString().replace(SUMMARY_CARD_TAG, PLAYER_CARD_TAGS) : body);
  } catch {
    res.writeHead(404).end();
  }
}

/** A page streams from the last event its replay held (`?since=`); `curl` with no `since` gets the replay first. */
function openStream(req: http.IncomingMessage, res: http.ServerResponse, ip: string, from: string | null) {
  let fromIp = 0;
  for (const owner of streams.values()) if (owner === ip) fromIp++;
  if (streams.size >= MAX_STREAMS || fromIp >= MAX_STREAMS_PER_IP) return res.writeHead(503).end();
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', 'x-accel-buffering': 'no' });
  streams.set(res, ip);
  res.on('error', () => streams.delete(res));
  const after = Number(from);
  if (from !== null && Number.isSafeInteger(after)) {
    const missed = since(after);
    if (missed.length > 0) res.write(`data: ${JSON.stringify({ kind: 'batch', now: Date.now(), sent: {}, events: missed })}\n\n`);
  } else {
    res.write(`data: {"kind":"replay",${replayDocument().text.slice(1)}\n\n`);
  }
  res.write(`data: ${JSON.stringify(statusFrame())}\n\n`);
  broadcastStatus();
  req.on('close', () => {
    streams.delete(res);
    broadcastStatus();
  });
}

/**
 * Applies a page's batch of events, `{ events, sentAt, clientId }`, and says whether the rate limits dropped any. A
 * blocked visitor's is dropped without saying so: their page draws its own strokes, so it looks to them as it did.
 */
function takeBatch(body: { events?: unknown; sentAt?: unknown; clientId?: unknown }, ip: string): boolean {
  const clientId = typeof body.clientId === 'string' && /^[\w-]{1,24}$/.test(body.clientId) ? body.clientId : 'anon';
  heardFrom.delete(clientId);
  heardFrom.set(clientId, ip);
  if (heardFrom.size > MAX_HEARD_FROM) heardFrom.delete(heardFrom.keys().next().value!);
  if (isBlocked(clientId, ip)) {
    if (blocks.get(clientId) === null) locate(clientId, ip);
    return false;
  }
  let limited = false;
  for (const e of (Array.isArray(body.events) ? body.events.slice(0, 60) : []) as Array<{ type?: unknown; data?: unknown }>) {
    if (!e || typeof e.type !== 'string' || !e.data || typeof e.data !== 'object') continue;
    const data = clean(e.type, e.data as Record<string, unknown>);
    if (data && !take(clientId, ip, e.type, data)) limited = true;
  }
  if (typeof body.sentAt === 'number') pendingSent.set(clientId, body.sentAt);
  return limited;
}

async function takeEvents(req: http.IncomingMessage, res: http.ServerResponse, ip: string) {
  let body: { events?: unknown; sentAt?: unknown; clientId?: unknown };
  try {
    body = JSON.parse((await readBody(req)) || '{}');
  } catch {
    return res.writeHead(400).end();
  }
  res.writeHead(takeBatch(body, ip) ? 429 : 204).end();
}

/**
 * A page sends its batches over a WebSocket, one message each, in order on one connection: a request per batch goes
 * through Cloudflare's tunnel tens of milliseconds slower some times than others, and a cursor's playback on every
 * other page has to wait out the slowest. A page without one posts its batches to the same path.
 */
const sockets = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
const socketsFrom = new Map<string, number>();

function openSocket(req: http.IncomingMessage, socket: Duplex, head: Buffer, ip: string) {
  if (sockets.clients.size >= MAX_STREAMS || (socketsFrom.get(ip) ?? 0) >= MAX_STREAMS_PER_IP) return socket.destroy();
  sockets.handleUpgrade(req, socket, head, (ws) => {
    socketsFrom.set(ip, (socketsFrom.get(ip) ?? 0) + 1);
    ws.on('message', (data) => {
      try {
        takeBatch(JSON.parse(String(data)), ip);
      } catch {
        ws.close(1003);
      }
    });
    ws.on('error', () => ws.terminate());
    ws.on('close', () => {
      const left = (socketsFrom.get(ip) ?? 1) - 1;
      if (left > 0) socketsFrom.set(ip, left);
      else socketsFrom.delete(ip);
    });
  });
}

async function main() {
  await sql`create extension if not exists kyber`;
  await sql`
    create table if not exists strokes (
      id bigint generated always as identity primary key,
      client text not null,
      no bigint not null,
      color text not null,
      width int not null,
      points jsonb not null,
      at timestamptz not null default clock_timestamp()
    )
  `;
  await sql`
    create table if not exists events (
      id bigint generated always as identity primary key,
      type text not null,
      data jsonb not null,
      client text,
      at timestamptz not null default clock_timestamp()
    )
  `;
  await sql`
    create table if not exists blocks (
      client text primary key,
      address text,
      at timestamptz not null default clock_timestamp()
    )
  `;
  // A logged `cursors` from before goes: its rows are only where visitors' pointers are now.
  const [old] = await sql<{ unlogged: boolean }[]>`select relpersistence = 'u' as unlogged from pg_class where oid = to_regclass('cursors')`;
  if (old && !old.unlogged) await sql`drop table cursors`;
  await sql`
    create unlogged table if not exists cursors (
      client text primary key,
      x int not null,
      y int not null,
      t bigint,
      color text not null,
      width int not null,
      no bigint not null,
      stroke jsonb,
      trail jsonb,
      at timestamptz not null default clock_timestamp()
    )
  `;
  await sql`alter table cursors add column if not exists trail jsonb`;
  await sql`select kyber.track('cursors')`;
  const [row] = await sql<{ pg: string; kyber: string }[]>`
    select split_part(current_setting('server_version'), ' ', 1) as pg,
      (select extversion from pg_extension where extname = 'kyber') as kyber
  `;
  info = { pg: row!.pg, kyber: row!.kyber };
  await follow();

  setInterval(() => void flush(), FLUSH_EVERY_MS);
  setInterval(() => {
    if (!statusDue) return;
    statusDue = false;
    broadcast(statusFrame());
  }, STATUS_EVERY_MS);
  // Strokes go a few seconds after they have faded from every page, events beyond the newest 5,000, and cursors once nobody has
  // moved them for a while.
  setInterval(() => {
    const quiet = Date.now() - CURSOR_TTL_MS;
    for (const [id, pen] of pens) if (pen.heard < quiet && !pen.stroke) pens.delete(id);
    sql`
      with old as (delete from strokes where at < clock_timestamp() - ${`${LIFETIME_MS / 1000 + 5} seconds`}::interval),
        logged as (delete from events where id <= (select max(id) from events) - 5000)
      delete from cursors where at < clock_timestamp() - ${`${CURSOR_TTL_MS / 1000} seconds`}::interval and stroke is null
    `.catch((err) => fail('delete', err));
  }, PRUNE_EVERY_MS);

  // Cloudflare passes the visitor's address; without it, this is a direct connection.
  const ipOf = (req: http.IncomingMessage) => String(req.headers['cf-connecting-ip'] ?? req.socket.remoteAddress ?? '');
  http
    .createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://x');
      const ip = ipOf(req);
      res.setHeader('access-control-allow-origin', '*');
      res.setHeader('access-control-allow-headers', 'content-type, authorization');
      if (req.method === 'OPTIONS') return res.writeHead(204).end();
      if (req.method === 'GET' && url.pathname === '/api/demo/health') {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ ok: true, ...info, subscribers: streams.size }));
      }
      if (req.method === 'GET' && url.pathname === '/api/demo/stream') return openStream(req, res, ip, url.searchParams.get('since'));
      if (req.method === 'GET' && url.pathname === '/api/demo/replay') {
        const doc = replayDocument();
        const gzip = /\bgzip\b/.test(String(req.headers['accept-encoding'] ?? ''));
        res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store', ...(gzip ? { 'content-encoding': 'gzip' } : {}) });
        return res.end(gzip ? doc.gz : doc.text);
      }
      if (req.method === 'POST' && url.pathname === '/api/demo/events') return void takeEvents(req, res, ip);
      if (req.method === 'GET') return void serveFile(url.pathname, res);
      res.writeHead(404).end();
    })
    .on('upgrade', (req, socket, head) => {
      if (new URL(req.url ?? '/', 'http://x').pathname !== '/api/demo/events') return socket.destroy();
      openSocket(req, socket, head, ipOf(req));
    })
    .listen(PORT, HOST, () => console.log(`http://${HOST}:${PORT} (Postgres ${info.pg}, kyber ${info.kyber})`));
}

main().catch((err) => fail('start', err));
