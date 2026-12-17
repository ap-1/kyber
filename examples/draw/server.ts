/**
 * The server behind the shared canvas at https://draw.kybersql.com and on Kyber's homepage.
 *
 * Everything a page draws comes out of Postgres, through two live queries:
 *
 * - `cursors`, an unlogged table `kyber.track` makes readable live, holds each visitor's pointer, the positions it
 *   went through lately with when their page sampled each, and the newest points of the stroke they are drawing,
 *   written for every visitor at once in one statement every 50 ms. Unlogged, it writes no WAL. On a host that runs
 *   live queries on a standby, which has none of an unlogged table's rows, kybersql runs this one on main.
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
 * `clicked`, `canvas_cleared`) and the cursors frame. Pages read them from files of 10 s each, `/live/<n>.bin`, sent as
 * they are written, so a CDN in front sends each file to every page near it from one request to this server: how many
 * people watch costs this server next to nothing. `curl -N https://draw.kybersql.com/api/demo/stream` tails the same
 * frames as server-sent events. A stroke lasts 60 s: a new page starts from `/start/<n>.bin`, the 60 s before a file,
 * and older strokes are deleted. It also serves the page itself, from `dist/` (or `STATIC`).
 *
 * Any failure it can't carry on from (the database gone, a live query ended) exits, for systemd to restart it: a
 * restart rebuilds everything from the tables, and every page starts again from the strokes it finds there.
 *
 *   DATABASE_URL=postgres://… nub run server
 */
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import http from 'node:http';
import { BlockList, isIP } from 'node:net';
import { constants, createGzip, gzip, type Gzip } from 'node:zlib';
import path from 'node:path';
import type { Duplex } from 'node:stream';
import { promisify } from 'node:util';
import { postgres } from 'kybersql';
import { WebSocketServer } from 'ws';
import { COLOR_NAMES, EXTENT, LIFETIME_MS, isWidth, type DrawEventType, type EventData } from './src/world.ts';

/** A point of a stroke or a cursor's path: where, and when the visitor's page sampled it, on that page's clock. */
type Point = [x: number, y: number, t?: number];

/**
 * One event a page draws from, made from a change to `cursors` or `strokes`: `t` is when its page sampled it. `json` is
 * the event as pages get it, made once for the live files, the streams and every replay it is in.
 */
interface EventRow {
  id: number;
  type: DrawEventType;
  client: string | null;
  at: number;
  json: string;
}

/** Ten seconds of the live feed, a gzipped file of JSON lines that its readers get as it is written. */
interface LiveFile {
  n: number;
  gz: Gzip;
  chunks: Buffer[];
  readers: Set<http.ServerResponse>;
  ended: boolean;
  /** What a page that starts at this file needs first, once it has begun, and that gzipped, once one has asked. */
  begun: Promise<() => string>;
  begin: (start: () => string) => void;
  start?: Promise<Buffer>;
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
  /** The stroke their row holds, 0 for none, and how many points it had at each of the last BEHIND flushes. */
  written: number;
  lengths: number[];
  /** Whether the stroke ends after the next flush writes it. */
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
  /** The points of the stroke being drawn after its first `skip`. */
  stroke: Point[] | null;
  skip: number;
  /** Positions as `[x, y, dt]`, `dt` milliseconds after `t`. */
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

/** A stroke pages have had, whole or so far, for a page that starts now. */
interface Drawn {
  client: string;
  color: string;
  width: number;
  at: number;
  points: number[];
  ended: boolean;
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
/** Flushes a stroke's newest points stay in its visitor's row for, as long as the trail. */
const BEHIND = Math.ceil(TRAIL_MS / FLUSH_EVERY_MS);
/** Positions a visitor's row holds at most, about two seconds of them, for a page that sends late. */
const MAX_TRAIL = 120;
/** Visitors who aren't drawing whose cursors pages see at once. Each keeps the place until they stop moving. */
const MAX_HOVERING = 64;
/** How often a page hears the server's clock and how many are here, which is also how it knows its feed is alive. */
const STATUS_EVERY_MS = 1000;
/** How long each file of the live feed is. A page that joins one gets what it already holds. */
const FILE_MS = 10_000;
/** The files kept after they end, for a page still reading one. */
const FILES_KEPT = 3;
/** Frames this close together go out as one write: a commit's strokes and cursors come from two live queries. */
const TOGETHER_MS = 4;
/** How stale the replay a new page fetches may be: the stream catches it up from its last event. */
const REPLAY_EVERY_MS = 500;
const PRUNE_EVERY_MS = 5000;
/** A cursor nobody has moved for this long leaves every page, and its row goes. */
const CURSOR_TTL_MS = 10_000;
/** A stroke this long is finished and carried on as a new one, so a visitor's row stays small. */
const MAX_POINTS = 600;
/**
 * Points a second across everyone drawing, who share it evenly: past 100 of them, each stroke keeps fewer. Every point
 * is also taken from a bucket of this many a second, whatever time a page says it drew it at, and a stroke's row costs
 * STROKE_POINTS of them. The 70 s of strokes the table holds at most, the 60 s they live and the 10 s the prune may take,
 * then stay under the 100,000 rows and 8 MiB a live query's result may hold by default, at about 32 bytes a point.
 */
const MAX_POINTS_PER_SECOND = 3000;
const STROKE_POINTS = 5;
/** Events logged a second across everyone; past it they aren't, which no page shows. */
const MAX_LOGGED_PER_SECOND = 1500;
/** Events an address may send at once, and a second after: an office or a phone network is many visitors. */
const IP_BURST = 600;
const IP_PER_SECOND = 300;
const MAX_STREAMS = 10_000;
/**
 * Pages that share one copy of a live file from Cloudflare, which refused readers of one past 1,536 in a data center
 * while it was being written. Past this many, pages ask for it under several names, `?0`, `?1` and so on.
 */
const PAGES_PER_COPY = 700;
/** Streams one address may hold, an office's or a phone network's among them; `STREAMS_PER_IP` raises it for a load test. */
const MAX_STREAMS_PER_IP = Number(process.env.STREAMS_PER_IP ?? 100);
const MAX_SOCKET_BACKLOG = 64 * 1024;
/** A live file's reader may be a CDN reading for everyone near it, and starts with all the file already holds. */
const MAX_FILE_BACKLOG = 4 * 1024 * 1024;
const MAX_REPLAY = 20_000;
/** The visitors whose address is remembered, for a block, the latest heard from. */
const MAX_HEARD_FROM = 20_000;
const COLORS = new Set<string>(COLOR_NAMES);

const sql = postgres(DATABASE_URL, { max: 8, onnotice: () => {} });
const streams = new Map<http.ServerResponse, string>();
/** The last 60 s of events, oldest first, for the stream. */
const recent: EventRow[] = [];
/** The last 60 s of strokes, oldest first, for a page that starts from a live file, and each visitor's latest. */
let drawn: Drawn[] = [];
const drawing = new Map<string, Drawn>();
let replay: { at: number; text: string; gz: Promise<Buffer> } | undefined;
const files = new Map<number, LiveFile>();
let current: LiveFile | undefined;
/** Frames waiting to go out together. */
let outgoing: string[] = [];
const zip = promisify(gzip);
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
/** Events logged this second. */
let budget = { second: 0, used: 0 };
/** Visitors who aren't drawing whose cursors pages see. */
const hovering = new Set<string>();
/** The least time between two points of a stroke, for everyone's to fit in MAX_POINTS_PER_SECOND. */
let pointEvery = 0;
let info = { pg: '', kyber: '' };
/** Numbers that only grow, across restarts too: stroke numbers and event ids. */
let lastNo = Date.now() * 1000;
let lastId = Date.now() * 100;
const nextNo = () => (lastNo = Math.max(lastNo + 1, Date.now() * 1000));

function fail(what: string, err: unknown): never {
  console.error(`${what}:`, err instanceof Error ? err.message : err);
  process.exit(1);
}

/** Takes `n` tokens from a bucket that holds `most` and refills at `perSecond`, if it has them. */
function drain(b: { tokens: number; at: number }, most: number, perSecond: number, n = 1): boolean {
  const now = Date.now();
  b.tokens = Math.min(most, b.tokens + ((now - b.at) / 1000) * perSecond);
  b.at = now;
  if (b.tokens < n) return false;
  b.tokens -= n;
  return true;
}

/**
 * Who an address's limits count as: an IPv6 address's /64, any address in which its device can pick, as `isBlocked`
 * blocks it.
 */
function sender(ip: string): string {
  if (isIP(ip) !== 6 || ip.includes('.')) return ip;
  const [head = '', tail] = ip.split('%')[0]!.split('::');
  const groups = head ? head.split(':') : [];
  if (tail !== undefined) {
    const rest = tail ? tail.split(':') : [];
    groups.push(...Array<string>(8 - groups.length - rest.length).fill('0'), ...rest);
  }
  return `${groups.slice(0, 4).map((g) => parseInt(g, 16).toString(16)).join(':')}::/64`;
}

/** IP_BURST events at once and IP_PER_SECOND after, per sender. */
function allowIp(ip: string): boolean {
  const key = sender(ip);
  let b = buckets.get(key);
  if (!b) {
    buckets.set(key, (b = { tokens: IP_BURST, at: Date.now() }));
    if (buckets.size > 20_000) buckets.delete(buckets.keys().next().value!);
  }
  return drain(b, IP_BURST, IP_PER_SECOND);
}

/** The points everyone's strokes may still add, MAX_POINTS_PER_SECOND of them a second. */
const ink = { tokens: MAX_POINTS_PER_SECOND, at: Date.now() };

/** Sends one frame, as JSON, to every page, with any others of the next few milliseconds. */
function broadcast(json: string) {
  if (outgoing.push(json) === 1) setTimeout(sendOutgoing, TOGETHER_MS);
}

/** Adds the waiting frames to the live file, and writes them to every stream, dropping any that has stopped reading. */
function sendOutgoing() {
  if (outgoing.length === 0) return;
  const frames = outgoing;
  outgoing = [];
  if (current) {
    current.gz.write(`${frames.join('\n')}\n`);
    current.gz.flush(constants.Z_SYNC_FLUSH);
  }
  if (streams.size === 0) return;
  const text = Buffer.from(frames.map((f) => `data: ${f}\n\n`).join(''));
  for (const res of streams.keys()) if (!relay(res, text, MAX_SOCKET_BACKLOG)) streams.delete(res);
}

/** Writes to one response, or ends it if its reader has stopped reading. */
function relay(res: http.ServerResponse, bytes: Buffer, most: number): boolean {
  if (res.writableEnded || res.destroyed || res.writableLength > most) {
    res.destroy();
    return false;
  }
  res.write(bytes);
  return true;
}

/** A file of the live feed, made when it begins or when the first page asks for it, a little before. */
function liveFile(n: number): LiveFile {
  let file = files.get(n);
  if (file) return file;
  let begin!: (start: () => string) => void;
  const begun = new Promise<() => string>((resolve) => (begin = resolve));
  const gz = createGzip();
  file = { n, gz, chunks: [], readers: new Set(), ended: false, begun, begin };
  files.set(n, file);
  const { chunks, readers } = file;
  gz.on('data', (bytes: Buffer) => {
    chunks.push(bytes);
    for (const res of readers) if (!relay(res, bytes, MAX_FILE_BACKLOG)) readers.delete(res);
  });
  gz.on('end', () => {
    file.ended = true;
    for (const res of readers) res.end();
    readers.clear();
  });
  // An empty line at once: Cloudflare holds every page that asks for a file until its first byte comes, and turns some
  // away when many are held.
  gz.write('\n');
  gz.flush(constants.Z_SYNC_FLUSH);
  return file;
}

/** Ends the live file that is over and begins the next, on the clock every page works out which to read from. */
function nextFile() {
  sendOutgoing();
  const now = Date.now();
  const n = Math.floor(now / FILE_MS);
  if (current?.n !== n) {
    current?.gz.end(`${JSON.stringify({ kind: 'end' })}\n`);
    current = liveFile(n);
    current.begin(startOf());
    broadcast(statusFrame());
    sendOutgoing();
    for (const old of files.keys()) if (old < n - FILES_KEPT) files.delete(old);
  }
  setTimeout(nextFile, (n + 1) * FILE_MS - now);
}

/** Everyone watching: each page holds a socket, and one that can't follow the live files a stream as well. */
function watching(): number {
  return Math.max(sockets.clients.size, streams.size);
}

/** How many are here, and how often a page should send, in milliseconds: every frame, until many are moving at once. */
function statusFrame(): string {
  const now = Date.now();
  let moving = 0;
  for (const p of pens.values()) if (p.heard > now - 2 * STATUS_EVERY_MS) moving++;
  const every = moving <= 50 ? 16 : moving <= 150 ? 33 : moving <= 500 ? 50 : 100;
  return JSON.stringify({ kind: 'status', now, ...info, subscribers: watching(), every, copies: copies() });
}

/** How many names pages ask for each live file under. */
function copies(): number {
  return Math.max(1, Math.ceil(watching() / PAGES_PER_COPY));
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
  // When the page sampled it, to a tenth of a millisecond, so other pages play it back as the hand moved. A page's clock
  // counts milliseconds from 1970, and past 2^53 it is no clock: `cursors.t`, a bigint, would refuse the whole flush.
  const at = typeof data.t === 'number' && Math.abs(data.t) <= Number.MAX_SAFE_INTEGER ? { ...p, t: Math.round(data.t * 10) / 10 } : p;
  if (type === 'cursor_moved' || type === 'drag_moved' || type === 'drag_ended') return at;
  if (type !== 'clicked' && type !== 'drag_started') return undefined;
  if (!COLORS.has(data.color as string) || !isWidth(data.width)) return undefined;
  return { ...at, color: data.color as string, width: data.width };
}

/** Logs what a visitor did to `events`, without the time their page sampled it. */
function log(client: string, type: string, { t: _, ...data }: EventData) {
  const second = Math.floor(Date.now() / 1000);
  if (budget.second !== second) budget = { second, used: 0 };
  if (++budget.used <= MAX_LOGGED_PER_SECOND) logged.push({ client, type, data });
}

function penOf(clientId: string): Pen {
  let pen = pens.get(clientId);
  if (!pen) pens.set(clientId, (pen = { x: 0, y: 0, t: null, color: 'purple', width: 8, trail: [], stroke: null, no: 0, written: 0, lengths: [], ending: false, dirty: true, heard: 0 }));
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
    if (!allowIp(ip)) return false;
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
  if (!allowIp(ip)) return false;
  if ((type === 'clicked' || type === 'drag_started') && !drain(ink, MAX_POINTS_PER_SECOND, MAX_POINTS_PER_SECOND, STROKE_POINTS)) return false;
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
    if (type === 'drag_moved' && t !== undefined && last[2] !== undefined && t - last[2] < pointEvery) return true;
    if (at[0] !== last[0] || at[1] !== last[1]) {
      // A stroke's last point past the budget is dropped and the stroke still ends, where it got to.
      if (drain(ink, MAX_POINTS_PER_SECOND, MAX_POINTS_PER_SECOND)) {
        pen.stroke.push(at);
        if (type === 'drag_moved') log(clientId, type, data);
      } else if (type === 'drag_moved') return false;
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

/** Whether pages see the cursor of a visitor who isn't drawing: the first MAX_HOVERING do, until they stop moving. */
function seen(client: string): boolean {
  if (!hovering.has(client) && hovering.size < MAX_HOVERING) hovering.add(client);
  return hovering.has(client);
}

/** Every moved visitor's row, and every finished stroke, as one statement: one transaction, one commit. */
async function flush() {
  if (flushing) return;
  let strokesNow = 0;
  for (const p of pens.values()) if (p.stroke) strokesNow++;
  pointEvery = (strokesNow * 1000) / MAX_POINTS_PER_SECOND;
  const moved = [...pens].filter(([client, p]) => {
    if (!p.dirty) return false;
    if (p.stroke || p.written !== 0 || seen(client)) return true;
    // Nobody sees where this one is until they draw, and then not where they were before.
    p.dirty = false;
    p.trail = [];
    return false;
  });
  if (moved.length === 0 && finished.length === 0 && logged.length === 0) return;
  flushing = true;
  const cursors = moved.map(([client, p]) => {
    p.dirty = false;
    let skip = 0;
    if (p.stroke) {
      if (p.written !== p.no) p.lengths = [];
      p.written = p.no;
      if (p.lengths.length === BEHIND) skip = p.lengths.shift()!;
      p.lengths.push(p.stroke.length);
    } else p.written = 0;
    const t = p.t ?? 0;
    const trail = p.trail.map(([x, y, at]) => [x, y, Math.round((at - t) * 10) / 10]);
    // Written now, so what's older than TRAIL_MS can go.
    const newest = p.trail.at(-1)?.[2] ?? 0;
    p.trail = p.trail.filter(([, , at]) => at >= newest - TRAIL_MS);
    return { client, x: p.x, y: p.y, t: p.t, color: p.color, width: p.width, no: p.no, stroke: p.stroke?.slice(skip) ?? null, skip, trail };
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
        insert into cursors (client, x, y, t, color, width, no, stroke, skip, trail)
        select client, x, y, t, color, width, no, stroke, skip, trail
        from jsonb_to_recordset(${sql.json(cursors)})
          as c(client text, x int, y int, t float8, color text, width int, no bigint, stroke jsonb, skip int, trail jsonb)
        on conflict (client) do update set
          x = excluded.x, y = excluded.y, t = excluded.t, color = excluded.color, width = excluded.width,
          no = excluded.no, stroke = excluded.stroke, skip = excluded.skip, trail = excluded.trail, at = clock_timestamp()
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

/** The last 60 s of events as a JSON document, built at most every REPLAY_EVERY_MS however many pages open at once. */
function latestReplay() {
  const now = Date.now();
  if (!replay || now - replay.at >= REPLAY_EVERY_MS) {
    const events = recent.filter((r) => r.at >= now - LIFETIME_MS).map((r) => r.json);
    const text = `{"now":${now},"lastId":${recent.at(-1)?.id ?? 0},"events":[${events.join()}]}`;
    replay = { at: now, text, gz: zip(text) };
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
  const id = (lastId = Math.max(lastId + 1, Date.now() * 100));
  const row: EventRow = { id, type, client, at, json: JSON.stringify({ id, type, data, client, at, t }) };
  remember(row);
  draw(type, data, client, at);
  out.push(row);
}

/** Adds an event to the strokes a new page starts from. */
function draw(type: DrawEventType, data: EventData, client: string, at: number) {
  if (type === 'canvas_cleared') {
    drawn = [];
    drawing.clear();
    return;
  }
  const [x, y] = [Number(data.x), Number(data.y)];
  if (type === 'clicked' || type === 'drag_started') {
    const stroke: Drawn = { client, color: String(data.color), width: Number(data.width), at, points: [x, y], ended: type === 'clicked' };
    drawn.push(stroke);
    if (!stroke.ended) drawing.set(client, stroke);
    return;
  }
  const stroke = drawing.get(client);
  if (!stroke) return;
  if (stroke.points.at(-2) !== x || stroke.points.at(-1) !== y) stroke.points.push(x, y);
  if (type === 'drag_ended') {
    stroke.ended = true;
    drawing.delete(client);
  }
}

/**
 * What a page that starts at a live file needs first: the 60 s of strokes before it, as they were when it began, made
 * into JSON when a page first asks. A stroke only gains points after that, so how many it had is enough to go back.
 */
function startOf(): () => string {
  const now = Date.now();
  drawn = drawn.filter((d) => d.at > now - LIFETIME_MS || !d.ended);
  const last = lastId;
  const then = drawn.map((d) => ({ d, length: d.points.length, ended: d.ended }));
  return () => JSON.stringify({ now, lastId: last, strokes: then.map(({ d, length, ended }) => ({ ...d, points: d.points.slice(0, length), ended })) });
}

/** The part of a stroke pages haven't had yet, as `drag_started` and `drag_moved` events, from its points after `skip`. */
function grow(out: EventRow[], client: string, no: number, color: string, width: number, points: Point[], skip: number, at: number) {
  let s = shown.get(client);
  if (!s || s.no !== no) {
    const [x, y, t] = points[0]!;
    event(out, 'drag_started', { x, y, color, width }, client, at, t);
    shown.set(client, (s = { no, points: skip + 1 }));
  }
  // Later than TRAIL_MS, the points between are gone from the row, and the stroke goes straight on to the next.
  s.points = Math.max(s.points, skip);
  for (; s.points < skip + points.length; s.points++) {
    const [x, y, t] = points[s.points - skip]!;
    event(out, 'drag_moved', { x, y }, client, at, t);
  }
}

/** A visitor's row: their cursor, and the stroke they're drawing so far. */
function cursorChanged(out: EventRow[], row: CursorRow) {
  moved.set(row.client, row);
  const no = Number(row.no);
  if (row.stroke && row.stroke.length > 0 && no > (ended.get(row.client) ?? 0)) grow(out, row.client, no, row.color, row.width, row.stroke, row.skip, row.at);
}

/** A finished stroke: whatever of it pages haven't had, then its end. A click is a stroke of one point. */
function strokeAdded(out: EventRow[], row: StrokeRow) {
  const no = Number(row.no);
  if (no <= (ended.get(row.client) ?? 0)) return;
  const [x, y, t] = row.points[row.points.length - 1]!;
  if (row.points.length === 1 && shown.get(row.client)?.no !== no) {
    event(out, 'clicked', { x, y, color: row.color, width: row.width }, row.client, row.at, t);
  } else {
    grow(out, row.client, no, row.color, row.width, row.points, 0, row.at);
    event(out, 'drag_ended', { x, y }, row.client, row.at, t);
  }
  ended.set(row.client, no);
  if (shown.get(row.client)?.no === no) shown.delete(row.client);
}

/** The time of the newest position of each cursor pages have had. */
const relayed = new Map<string, number>();

/**
 * Each moved cursor as `[id, x, y, color, width, drawing, at, t, trail]`: `at` when
 * Postgres committed that position, `t` when the visitor's page sampled it, on that page's clock, and `trail` each
 * position pages haven't had yet, as `[x, y, dt]`, `dt` milliseconds after `t`. Sent as each commit arrives, so pages
 * get every position the pointer went through, at the times it went through them.
 */
function broadcastCursors() {
  if (moved.size === 0) return;
  const cursors = [...moved.values()]
    .map((c) => {
      const t = c.t === null ? null : Number(c.t);
      const after = relayed.get(c.client) ?? -Infinity;
      const trail = t === null ? [] : (c.trail ?? []).filter(([, , dt]) => t + dt > after + 0.05);
      if (trail.length > 0) relayed.set(c.client, t! + trail[trail.length - 1]![2]);
      return [c.client, c.x, c.y, c.color, c.width, c.stroke ? 1 : 0, c.at, t, trail];
    });
  moved.clear();
  broadcast(JSON.stringify({ kind: 'cursors', now: Date.now(), cursors }));
}

function batchFrame(events: EventRow[], txid?: string, sent: Record<string, number> = {}): string {
  return `${JSON.stringify({ kind: 'batch', now: Date.now(), txid, sent }).slice(0, -1)},"events":[${events.map((r) => r.json).join()}]}`;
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
  broadcast(batchFrame(out, txid, sent));
}

async function follow() {
  const strokes = await sql<StrokeRow[]>`select id, client, no, color, width, points, (extract(epoch from at) * 1000)::float8 as at from strokes order by id`.watch({ key: (r) => r.id });
  const cursors = await sql<CursorRow[]>`select client, x, y, t, color, width, no, stroke, skip, trail, (extract(epoch from at) * 1000)::float8 as at from cursors order by client`.watch({ key: (r) => r.client });
  const blocked = await sql<BlockRow[]>`select client, address from blocks order by client`.watch({ key: (r) => r.client });
  setBlocks(blocked.data);
  const start: EventRow[] = [];
  for (const row of strokes.data) strokeAdded(start, row);
  for (const row of cursors.data) cursorChanged(start, row);
  // Where pointers were before this server started is nothing to show now.
  moved.clear();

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
  const who = sender(ip);
  let fromIp = 0;
  for (const owner of streams.values()) if (owner === who) fromIp++;
  if (streams.size >= MAX_STREAMS || fromIp >= MAX_STREAMS_PER_IP) return res.writeHead(503).end();
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', 'x-accel-buffering': 'no' });
  streams.set(res, who);
  res.on('error', () => streams.delete(res));
  const after = Number(from);
  if (from !== null && Number.isSafeInteger(after)) {
    const missed = since(after);
    if (missed.length > 0) res.write(`data: ${batchFrame(missed)}\n\n`);
  } else {
    res.write(`data: {"kind":"replay",${latestReplay().text.slice(1)}\n\n`);
  }
  res.write(`data: ${statusFrame()}\n\n`);
  req.on('close', () => streams.delete(res));
}

/**
 * Sends a file of the live feed, `/live/<n>.bin`, as it is written, or what a page starting at it needs first,
 * `/start/<n>.bin`. Both are the same bytes for everyone. A CDN caches them by their extension and, while one is still
 * being written, sends it on to every page that asks from its one request here; a browser keeps neither.
 */
async function sendFile(res: http.ServerResponse, what: string, n: number) {
  const now = Math.floor(Date.now() / FILE_MS);
  // The file before it begins, for pages that ask ahead, and none this server has let go or never had.
  if (n > now + 1 || (n <= now && !files.has(n))) return res.writeHead(404, { 'cache-control': 'no-store' }).end();
  const file = liveFile(n);
  const headers = { 'content-encoding': 'gzip', 'cache-control': `public, max-age=${(FILE_MS * FILES_KEPT) / 1000}, no-transform` };
  if (what === 'start') {
    file.start ??= file.begun.then((start) => zip(start()));
    const body = await file.start;
    return res.writeHead(200, { ...headers, 'content-type': 'application/json', 'content-length': body.length }).end(body);
  }
  if (file.readers.size >= MAX_STREAMS) return res.writeHead(503, { 'cache-control': 'no-store' }).end();
  res.writeHead(200, { ...headers, 'content-type': 'application/x-ndjson' });
  for (const bytes of file.chunks) res.write(bytes);
  if (file.ended) return res.end();
  file.readers.add(res);
  res.on('error', () => file.readers.delete(res));
  res.on('close', () => file.readers.delete(res));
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
  let body: { events?: unknown; sentAt?: unknown; clientId?: unknown } | null;
  try {
    body = JSON.parse((await readBody(req)) || '{}');
  } catch {
    return res.writeHead(400).end();
  }
  // `null`, a number and a string are JSON too.
  if (typeof body !== 'object' || body === null) return res.writeHead(400).end();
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
  const from = sender(ip);
  if (sockets.clients.size >= MAX_STREAMS || (socketsFrom.get(from) ?? 0) >= MAX_STREAMS_PER_IP) return socket.destroy();
  sockets.handleUpgrade(req, socket, head, (ws) => {
    socketsFrom.set(from, (socketsFrom.get(from) ?? 0) + 1);
    ws.on('message', (data) => {
      try {
        takeBatch(JSON.parse(String(data)), ip);
      } catch {
        ws.close(1003);
      }
    });
    ws.on('error', () => ws.terminate());
    ws.on('close', () => {
      const left = (socketsFrom.get(from) ?? 1) - 1;
      if (left > 0) socketsFrom.set(from, left);
      else socketsFrom.delete(from);
    });
  });
}

/**
 * Deletes strokes a few seconds after they have faded from every page, events beyond the newest 5,000, and cursors once
 * nobody has moved them for a while.
 */
function prune() {
  return sql`
    with old as (delete from strokes where at < clock_timestamp() - ${`${LIFETIME_MS / 1000 + 5} seconds`}::interval),
      logged as (delete from events where id <= (select max(id) from events) - 5000)
    delete from cursors where at < clock_timestamp() - ${`${CURSOR_TTL_MS / 1000} seconds`}::interval
  `;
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
      skip int not null default 0,
      trail jsonb,
      at timestamptz not null default clock_timestamp()
    )
  `;
  await sql`alter table cursors add column if not exists trail jsonb`;
  await sql`alter table cursors add column if not exists skip int not null default 0`;
  await sql`select kyber.track('cursors')`;
  const [row] = await sql<{ pg: string; kyber: string }[]>`
    select split_part(current_setting('server_version'), ' ', 1) as pg,
      (select extversion from pg_extension where extname = 'kyber') as kyber
  `;
  info = { pg: row!.pg, kyber: row!.kyber };
  // Before the live queries: a `strokes` past what a live query's result may hold would stop every start here.
  await prune();
  await follow();

  setInterval(() => void flush(), FLUSH_EVERY_MS);
  setInterval(() => broadcast(statusFrame()), STATUS_EVERY_MS);
  nextFile();
  setInterval(() => {
    const quiet = Date.now() - CURSOR_TTL_MS;
    for (const [id, pen] of pens) {
      if (pen.heard >= quiet) continue;
      // A page that closed mid-stroke: what it drew is finished, and the pen goes next time.
      if (pen.stroke) {
        finish(id, pen);
        pen.dirty = true;
        continue;
      }
      pens.delete(id);
      hovering.delete(id);
    }
    prune().catch((err) => fail('delete', err));
  }, PRUNE_EVERY_MS);

  // Cloudflare passes the visitor's address; without it, this is a direct connection.
  const ipOf = (req: http.IncomingMessage) => String(req.headers['cf-connecting-ip'] ?? req.socket.remoteAddress ?? '');
  // Node ends the process on a throw in a listener and on a rejection nothing handles: a request that fails here costs
  // that request alone.
  const answer = async (req: http.IncomingMessage, res: http.ServerResponse) => {
    const url = URL.parse(req.url ?? '/', 'http://x');
    if (!url) return res.writeHead(400).end();
    const ip = ipOf(req);
    res.setHeader('access-control-allow-origin', '*');
    res.setHeader('access-control-allow-headers', 'content-type, authorization');
    if (req.method === 'OPTIONS') return res.writeHead(204).end();
    if (req.method === 'GET' && url.pathname === '/api/demo/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      return res.end(JSON.stringify({ ok: true, ...info, subscribers: watching() }));
    }
    if (req.method === 'GET' && url.pathname === '/api/demo/stream') return openStream(req, res, ip, url.searchParams.get('since'));
    // The clock the live files go by, which a page's own may be minutes off.
    if (req.method === 'GET' && url.pathname === '/api/demo/live') {
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
      return res.end(JSON.stringify({ now: Date.now(), every: FILE_MS, copies: copies() }));
    }
    const file = /^\/api\/demo\/(live|start)\/(\d{1,12})\.bin$/.exec(url.pathname);
    if (req.method === 'GET' && file) return void sendFile(res, file[1]!, Number(file[2])).catch((err) => fail('live file', err));
    if (req.method === 'GET' && url.pathname === '/api/demo/replay') {
      const gzipped = /\bgzip\b/.test(String(req.headers['accept-encoding'] ?? ''));
      res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store', ...(gzipped ? { 'content-encoding': 'gzip' } : {}) });
      const doc = latestReplay();
      if (!gzipped) return res.end(doc.text);
      return void doc.gz.then((body) => res.end(body), (err) => fail('replay', err));
    }
    if (req.method === 'POST' && url.pathname === '/api/demo/events') return takeEvents(req, res, ip);
    if (req.method === 'GET') return serveFile(url.pathname, res);
    res.writeHead(404).end();
  };
  http
    .createServer((req, res) => {
      answer(req, res).catch((err) => {
        console.error('request:', err instanceof Error ? err.message : err);
        if (!res.headersSent) res.writeHead(400);
        res.end();
      });
    })
    .on('upgrade', (req, socket, head) => {
      if (URL.parse(req.url ?? '/', 'http://x')?.pathname !== '/api/demo/events') return socket.destroy();
      openSocket(req, socket, head, ipOf(req));
    })
    .listen(PORT, HOST, () => console.log(`http://${HOST}:${PORT} (Postgres ${info.pg}, kyber ${info.kyber})`));
}

main().catch((err) => fail('start', err));
