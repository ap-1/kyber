/**
 * The server behind the shared canvas at https://draw.kybersql.com and on Kyber's homepage.
 *
 * Every visitor's stroke events go into one table, `events`, batched across visitors into one INSERT every 30 ms.
 * One live query follows the table, and each commit it delivers goes to every page as one server-sent event, so
 * `curl -N https://draw.kybersql.com/api/demo/stream` tails it too. A stroke lasts 60 s: a new page fetches the last
 * 60 s of events from `/replay`, then streams from the last one it got, and older rows are deleted. Cursors are
 * presence, relayed to every page ten times a second and never written. It also serves the page itself, from
 * `dist/` (or `STATIC`).
 *
 * Any failure it can't carry on from (the database gone, the live query ended) exits, for systemd to restart it:
 * a restart rebuilds everything from the table, and every page's EventSource reconnects and gets the replay.
 *
 *   DATABASE_URL=postgres://… node server.ts
 */
import { createHash, timingSafeEqual } from 'node:crypto';
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import http from 'node:http';
import { gzipSync } from 'node:zlib';
import path from 'node:path';
import postgres from 'kybersql';
import { COLOR_NAMES, EXTENT, LIFETIME_MS, WIDTHS, type DrawEventType, type EventData } from './src/world.ts';

interface IncomingEvent {
  type: DrawEventType;
  data: EventData;
  clientId: string;
}

interface EventRow {
  id: number;
  type: DrawEventType;
  data: EventData;
  client: string | null;
  at: number;
}

interface Presence {
  id: string;
  x: number;
  y: number;
  color: string;
  width: number;
  drawing: boolean;
  /** When the server got its position. */
  at: number;
  /** When the visitor's page sampled that position, on the page's own clock, for smooth playback. */
  t?: number;
}

const DATABASE_URL = process.env.DATABASE_URL;
if (!DATABASE_URL) {
  console.error('Missing DATABASE_URL, a Postgres database with `create extension kyber`.');
  process.exit(1);
}
const PORT = Number(process.env.PORT ?? 3415);
/** When `REQUIRE_CLEAR_KEY=1`, only requests presenting `CLEAR_KEY` may clear the canvas; otherwise any visitor may. */
const CLEAR_KEY = process.env.CLEAR_KEY;
const REQUIRE_CLEAR_KEY = process.env.REQUIRE_CLEAR_KEY === '1';
const HOST = process.env.HOST ?? '127.0.0.1';
// dist/ beside server.ts, or beside dist-server/ for the bundled server.js.
const STATIC = path.resolve(
  process.env.STATIC ?? [path.join(import.meta.dirname, 'dist'), path.join(import.meta.dirname, '../dist')].find((d) => existsSync(d)) ?? 'dist',
);

const FLUSH_EVERY_MS = 30;
const CURSORS_EVERY_MS = 100;
/** Cursors in one frame at most, the most recently moved. */
const MAX_CURSORS = 64;
const STATUS_EVERY_MS = 1000;
/** How stale the replay a new page fetches may be: the stream catches it up from its last event. */
const REPLAY_EVERY_MS = 500;
const PRUNE_EVERY_MS = 5000;
/**
 * Rows the live query holds: the newest, more than one commit can add at MAX_EVENTS_PER_SECOND, and small, because
 * each commit reruns it. The replay's older rows come from a plain query at start.
 */
const WINDOW_ROWS = 1000;
/** Events stored per second across everyone; past it, a batch's points are dropped rather than queued. */
const MAX_EVENTS_PER_SECOND = 1500;
const MAX_STREAMS = 5000;
/** Streams one address may hold; `STREAMS_PER_IP` raises it for a load test from one machine. */
const MAX_STREAMS_PER_IP = Number(process.env.STREAMS_PER_IP ?? 20);
const MAX_SOCKET_BACKLOG = 64 * 1024;
const MAX_REPLAY = 20_000;
const STORED = new Set<string>(['clicked', 'drag_started', 'drag_moved', 'drag_ended', 'color_changed', 'width_changed']);
const COLORS = new Set<string>(COLOR_NAMES);
const PEN_WIDTHS = new Set<number>(WIDTHS);

const sql = postgres(DATABASE_URL, { max: 8, onnotice: () => {} });
const streams = new Map<http.ServerResponse, string>();
/** The last 60 s of events, oldest first, for a page that connects now. */
const recent: EventRow[] = [];
let replay = { text: '', gz: Buffer.alloc(0), at: 0, dirty: true };
let statusDue = false;
/** When each visitor sent the batch a transaction wrote, for their round trip. */
const sentAt = new Map<string, Map<string, number>>();
const buckets = new Map<string, { tokens: number; at: number }>();
const presence = new Map<string, Presence>();
const moved = new Set<string>();
let pending: IncomingEvent[] = [];
let pendingSent = new Map<string, number>();
let flushing = false;
let budget = { second: 0, used: 0 };
let info = { pg: '', kyber: '' };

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
  if (type === 'width_changed') return PEN_WIDTHS.has(data.width as number) ? { width: data.width as number } : undefined;
  const p = point(data);
  if (!p) return undefined;
  if (type === 'cursor_moved') return typeof data.t === 'number' && Number.isFinite(data.t) ? { ...p, t: Math.round(data.t) } : p;
  if (type === 'drag_moved' || type === 'drag_ended') return p;
  if (type !== 'clicked' && type !== 'drag_started') return undefined;
  if (!COLORS.has(data.color as string) || !PEN_WIDTHS.has(data.width as number)) return undefined;
  return { ...p, color: data.color as string, width: data.width as number };
}

/** Moves a visitor's cursor, at the pen their events name. */
function track(clientId: string, type: string, data: EventData) {
  const p: Presence = presence.get(clientId) ?? { id: clientId, x: 0, y: 0, color: 'purple', width: 8, drawing: false, at: 0 };
  // A page that times its cursor moves only by them, since its other events carry no time.
  if (typeof data.x === 'number' && typeof data.y === 'number' && (type === 'cursor_moved' || p.t === undefined)) {
    p.x = data.x;
    p.y = data.y;
    if (typeof data.t === 'number') p.t = data.t;
  }
  if (typeof data.color === 'string') p.color = data.color;
  if (typeof data.width === 'number') p.width = data.width;
  if (type === 'drag_started') p.drawing = true;
  if (type === 'drag_ended' || type === 'clicked') p.drawing = false;
  p.at = Date.now();
  presence.set(clientId, p);
  moved.add(clientId);
}

/**
 * Each moved cursor as `[id, x, y, color, width, drawing, at, t]`, the most recently moved first: `at` when the
 * server got that position, `t` when the visitor's page sampled it, on that page's clock.
 */
function broadcastCursors() {
  if (moved.size === 0) return;
  const cursors = [...moved]
    .map((id) => presence.get(id))
    .filter((p) => p !== undefined)
    .sort((a, b) => b.at - a.at)
    .slice(0, MAX_CURSORS)
    .map((p) => [p.id, p.x, p.y, p.color, p.width, p.drawing ? 1 : 0, p.at, p.t ?? null]);
  moved.clear();
  broadcast({ kind: 'cursors', now: Date.now(), cursors });
  const stale = Date.now() - 10_000;
  for (const [id, p] of presence) if (p.at < stale) presence.delete(id);
}

/** Every visitor's queued events, as one INSERT. */
async function flush() {
  if (flushing || pending.length === 0) return;
  flushing = true;
  const events = pending.map((e) => ({ type: e.type, data: e.data, client: e.clientId }));
  const times = pendingSent;
  pending = [];
  pendingSent = new Map();
  try {
    const [row] = await sql<{ txid: string }[]>`
      insert into events (type, data, client)
      select type, data, client from jsonb_to_recordset(${sql.json(events)}) as e(type text, data jsonb, client text)
      returning pg_current_xact_id()::text as txid
    `;
    if (row) {
      sentAt.set(row.txid, times);
      if (sentAt.size > 400) sentAt.delete(sentAt.keys().next().value!);
    }
  } catch (err) {
    fail('insert', err);
  } finally {
    flushing = false;
  }
}

/** Keeps a row for the replay. A `canvas_cleared` row, which only `clear.ts` writes, starts the replay afresh. */
function remember(row: EventRow) {
  if (row.type === 'canvas_cleared') recent.length = 0;
  recent.push(row);
  replay.dirty = true;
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
  if (replay.dirty && Date.now() - replay.at >= REPLAY_EVERY_MS) {
    const old = Date.now() - LIFETIME_MS;
    const events = recent.filter((r) => r.at >= old);
    const text = JSON.stringify({ now: Date.now(), lastId: recent.at(-1)?.id ?? 0, events });
    replay = { text, gz: gzipSync(text), at: Date.now(), dirty: false };
  }
  return replay;
}

async function follow() {
  // The newest WINDOW_ROWS rows: a commit's new rows arrive as "added", and those the window leaves as "removed".
  const live = await sql<EventRow[]>`
    select id, type, data, client, (extract(epoch from at) * 1000)::float8 as at
    from events
    where id > (select coalesce(max(id), 0) - ${WINDOW_ROWS} from events)
    order by id
  `.watch();
  const first = live.data.length > 0 ? Number(live.data[0]!.id) : Number.MAX_SAFE_INTEGER;
  const older = await sql<EventRow[]>`
    select id, type, data, client, (extract(epoch from at) * 1000)::float8 as at
    from events
    where id < ${first} and at > clock_timestamp() - ${`${LIFETIME_MS / 1000} seconds`}::interval
    order by id
  `;
  let lastId = 0;
  for (const row of [...older, ...live.data]) {
    remember({ ...row, id: Number(row.id) });
    lastId = Math.max(lastId, Number(row.id));
  }
  void (async () => {
    for await (const batch of live.batches()) {
      const txid = batch.txids[0];
      const times = txid ? sentAt.get(txid) : undefined;
      const added: EventRow[] = [];
      // When each visitor in this commit sent it, for their own round trip.
      const sent: Record<string, number> = {};
      for (const event of batch.events) {
        if (event.kind !== 'added' || Number(event.row.id) <= lastId) continue;
        const row = { ...event.row, id: Number(event.row.id) };
        lastId = row.id;
        remember(row);
        if (row.type === 'canvas_cleared') sql`delete from events where id < ${row.id}`.catch((err) => fail('clear', err));
        const at = row.client ? times?.get(row.client) : undefined;
        if (at !== undefined) sent[row.client!] = at;
        added.push(row);
      }
      if (added.length > 0) broadcast({ kind: 'batch', now: Date.now(), txid, sent, events: added });
    }
    fail('live query', 'ended');
  })().catch((err) => fail('live query', err));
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

async function serveFile(pathname: string, res: http.ServerResponse) {
  const file = path.join(STATIC, path.normalize(pathname === '/' ? '/index.html' : pathname));
  if (!file.startsWith(STATIC + path.sep)) return res.writeHead(404).end();
  try {
    const body = await readFile(file);
    res.writeHead(200, {
      'content-type': TYPES[path.extname(file)] ?? 'application/octet-stream',
      'cache-control': pathname.startsWith('/assets/') ? 'public, max-age=31536000, immutable' : 'no-cache',
    });
    res.end(body);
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

const digest = (s: string) => createHash('sha256').update(s).digest();

/** Clears the canvas on every page, rate-limited per IP (and gated by `CLEAR_KEY` when `REQUIRE_CLEAR_KEY=1`). */
async function clearCanvas(req: http.IncomingMessage, res: http.ServerResponse, ip: string) {
  if (REQUIRE_CLEAR_KEY) {
    const sent = /^Bearer (.+)$/.exec(String(req.headers.authorization ?? ''))?.[1];
    if (!CLEAR_KEY || !sent || !timingSafeEqual(digest(sent), digest(CLEAR_KEY))) return res.writeHead(403).end();
  } else if (!allowIp(ip) || !allowGlobal()) {
    return res.writeHead(429).end();
  }
  let body: { sentAt?: unknown; clientId?: unknown } = {};
  try {
    const raw = await readBody(req);
    if (raw) body = JSON.parse(raw);
  } catch {
    // empty or non-JSON body is fine
  }
  const clientId = typeof body.clientId === 'string' && /^[\w-]{1,24}$/.test(body.clientId) ? body.clientId : 'visitor';
  const [row] = await sql<{ txid: string }[]>`
    insert into events (type, data, client) values ('canvas_cleared', '{}', ${clientId})
    returning pg_current_xact_id()::text as txid
  `.catch((err) => fail('clear', err));
  if (row && typeof body.sentAt === 'number') {
    sentAt.set(row.txid, new Map([[clientId, body.sentAt]]));
    if (sentAt.size > 400) sentAt.delete(sentAt.keys().next().value!);
  }
  res.writeHead(204).end();
}

async function takeEvents(req: http.IncomingMessage, res: http.ServerResponse, ip: string) {
  let body: { events?: unknown; sentAt?: unknown; clientId?: unknown };
  try {
    body = JSON.parse((await readBody(req)) || '{}');
  } catch {
    return res.writeHead(400).end();
  }
  const clientId = typeof body.clientId === 'string' && /^[\w-]{1,24}$/.test(body.clientId) ? body.clientId : 'anon';
  let limited = false;
  for (const e of (Array.isArray(body.events) ? body.events.slice(0, 60) : []) as Array<{ type?: unknown; data?: unknown }>) {
    if (!e || typeof e.type !== 'string' || !e.data || typeof e.data !== 'object') continue;
    const data = clean(e.type, e.data as Record<string, unknown>);
    if (!data) continue;
    track(clientId, e.type, data);
    if (!STORED.has(e.type)) continue;
    if (!allowIp(ip) || !allowGlobal()) {
      limited = true;
      continue;
    }
    pending.push({ type: e.type as DrawEventType, data, clientId });
    if (typeof body.sentAt === 'number') pendingSent.set(clientId, body.sentAt);
  }
  res.writeHead(limited ? 429 : 204).end();
}

async function main() {
  await sql`create extension if not exists kyber`;
  await sql`
    create table if not exists events (
      id bigint generated always as identity primary key,
      type text not null,
      data jsonb not null,
      client text,
      at timestamptz not null default clock_timestamp()
    )
  `;
  const [row] = await sql<{ pg: string; kyber: string }[]>`
    select split_part(current_setting('server_version'), ' ', 1) as pg,
      (select extversion from pg_extension where extname = 'kyber') as kyber
  `;
  info = { pg: row!.pg, kyber: row!.kyber };
  await follow();

  setInterval(() => void flush(), FLUSH_EVERY_MS);
  setInterval(broadcastCursors, CURSORS_EVERY_MS);
  setInterval(() => {
    if (!statusDue) return;
    statusDue = false;
    broadcast(statusFrame());
  }, STATUS_EVERY_MS);
  // Rows go a few seconds after their strokes have faded from every page.
  setInterval(() => {
    sql`delete from events where at < clock_timestamp() - ${`${LIFETIME_MS / 1000 + 5} seconds`}::interval`.catch((err) =>
      fail('delete', err),
    );
  }, PRUNE_EVERY_MS);

  http
    .createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://x');
      // Cloudflare passes the visitor's address; without it, this is a direct connection.
      const ip = String(req.headers['cf-connecting-ip'] ?? req.socket.remoteAddress ?? '');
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
      if (req.method === 'POST' && url.pathname === '/api/demo/clear') return void clearCanvas(req, res, ip);
      if (req.method === 'GET') return void serveFile(url.pathname, res);
      res.writeHead(404).end();
    })
    .listen(PORT, HOST, () => console.log(`http://${HOST}:${PORT} (Postgres ${info.pg}, kyber ${info.kyber})`));
}

main().catch((err) => fail('start', err));
