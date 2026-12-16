import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { SharedCanvas } from './src/canvas.ts';

test('only the current visible session can open or retry connections', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval'] });
  const document = Object.assign(new EventTarget(), { hidden: true });
  function hide(hidden: boolean) {
    document.hidden = hidden;
    document.dispatchEvent(new Event('visibilitychange'));
  }
  const streams: Stream[] = [];
  const sockets: Socket[] = [];
  class Stream {
    closed = false;
    onerror?: () => void;
    url: string;
    constructor(url: string) {
      this.url = url;
      streams.push(this);
    }
    close() { this.closed = true; }
  }
  class Socket {
    closed = false;
    onclose?: () => void;
    constructor() { sockets.push(this); }
    close() { this.closed = true; }
  }
  const requests: Array<{ signal: AbortSignal; reply: (id: number) => void }> = [];
  Object.assign(globalThis, {
    document, window: globalThis, location: new URL('https://example.com'),
    WebSocket: Socket, EventSource: Stream,
    ResizeObserver: class { observe() {} disconnect() {} },
    requestAnimationFrame: () => 1, cancelAnimationFrame: () => {},
    // A server without the live files: the page starts from the replay and follows the stream.
    fetch: async (url: string, { signal }: RequestInit) => url.endsWith('/live') ? new Response(null, { status: 404 }) : new Promise<Response>((resolve) => {
      requests.push({ signal: signal!, reply: (lastId) => resolve(Response.json({ lastId, now: Date.now(), events: [] })) });
    }),
  });
  const canvas = Object.assign(new EventTarget(), { getContext: () => null });
  const board = new SharedCanvas(canvas as unknown as HTMLCanvasElement, { api: '/api/demo' });
  assert.equal(requests.length, 0);
  assert.equal(sockets.length, 0);
  hide(false);
  await setImmediate();
  requests[0]!.reply(1);
  await setImmediate();
  hide(true);
  t.mock.timers.tick(29_999);
  hide(false);
  t.mock.timers.tick(30_000);
  assert.equal(streams.length, 1);
  assert.equal(streams[0]!.closed, false);
  assert.equal(sockets[0]!.closed, false);

  hide(true);
  t.mock.timers.tick(30_000);
  assert.ok(streams[0]!.closed && sockets[0]!.closed);
  assert.equal(board.loaded, false);
  hide(false);
  await setImmediate();
  hide(true);
  t.mock.timers.tick(30_000);
  assert.ok(requests[1]!.signal.aborted);
  hide(false);
  await setImmediate();
  requests[2]!.reply(42);
  await setImmediate();
  // The earlier replay and close notifications arrive after the new session is live.
  requests[1]!.reply(2);
  streams[0]!.onerror!();
  sockets[0]!.onclose!();
  await setImmediate();
  t.mock.timers.tick(5000);
  assert.deepEqual(streams.map((s) => s.url), ['/api/demo/stream?since=1', '/api/demo/stream?since=42']);
  assert.equal(sockets.length, 3);

  hide(true);
  t.mock.timers.tick(29_999);
  streams[1]!.onerror!();
  sockets[2]!.onclose!();
  t.mock.timers.tick(5000);
  board.destroy();
  hide(false);
  t.mock.timers.tick(5000);
  assert.equal(requests.length, 3);
  assert.equal(streams.length, 2);
  assert.equal(sockets.length, 3);
});

test('a page reads each live file to its end before the next, and follows the stream once the files keep stopping', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout', 'setInterval', 'Date'], now: 1_000_000 });
  const asked: string[] = [];
  const files = new Map<string, ReadableStreamDefaultController<Uint8Array>>();
  const streams: string[] = [];
  const text = new TextEncoder();
  const write = (file: number, ...frames: object[]) => files.get(`/live/${file}.bin`)!.enqueue(text.encode(frames.map((f) => `${JSON.stringify(f)}\n`).join('')));
  const dot = (id: number) => ({ kind: 'batch', now: Date.now(), events: [{ id, type: 'clicked', data: { x: id, y: 0, color: 'red', width: 8 }, at: Date.now(), client: 'other' }] });
  Object.assign(globalThis, {
    document: Object.assign(new EventTarget(), { hidden: false }), window: globalThis, location: new URL('https://example.com'),
    WebSocket: class { close() {} }, EventSource: class { constructor(url: string) { streams.push(url); } close() {} },
    ResizeObserver: class { observe() {} disconnect() {} },
    requestAnimationFrame: () => 1, cancelAnimationFrame: () => {},
    fetch: async (url: string, { signal }: RequestInit) => {
      const path = url.slice('/api/demo'.length);
      asked.push(path);
      if (path === '/live') return Response.json({ now: Date.now(), every: 10_000 });
      if (path === '/replay') return Response.json({ now: Date.now(), lastId: 0, events: [] });
      if (path.startsWith('/start/')) return Response.json({ now: Date.now(), lastId: 5, strokes: [{ client: 'other', color: 'blue', width: 3, at: Date.now(), points: [1, 2, 3, 4], ended: true }] });
      return new Response(new ReadableStream<Uint8Array>({
        start(c) {
          files.set(path, c);
          signal!.addEventListener('abort', () => c.error(new Error('aborted')));
        },
      }));
    },
  });
  const settle = async () => { for (let i = 0; i < 5; i++) await setImmediate(); };
  const canvas = Object.assign(new EventTarget(), { getContext: () => null });
  const board = new SharedCanvas(canvas as unknown as HTMLCanvasElement, { api: '/api/demo' });
  t.after(() => board.destroy());
  await settle();
  assert.deepEqual(asked, ['/live', '/live/100.bin', '/start/100.bin']);
  assert.ok(board.loaded);
  // An event the start already held isn't drawn twice.
  write(100, dot(5), dot(6));
  await settle();
  assert.deepEqual(board.log.map((r) => r.id), [6]);
  for (let i = 0; i < 9; i++) {
    t.mock.timers.tick(1000);
    write(100, { kind: 'status', now: Date.now(), subscribers: 2 });
    await settle();
  }
  assert.equal(asked.at(-1), '/live/101.bin', 'the next file is asked for before it begins');
  t.mock.timers.tick(1000);
  // What the next file holds waits for the end of the one before, whichever arrives first.
  write(101, dot(8));
  await settle();
  assert.deepEqual(board.log.map((r) => r.id), [6]);
  write(100, dot(7), { kind: 'end' });
  await settle();
  assert.deepEqual(board.log.map((r) => r.id), [6, 7, 8]);

  // A feed with nothing in it, not even the status each second, has stopped: the page starts again, then uses the stream.
  t.mock.timers.tick(5000);
  await settle();
  assert.equal(board.status.state, 'offline');
  t.mock.timers.tick(1500);
  await settle();
  assert.equal(asked.filter((p) => p === '/live').length, 2);
  t.mock.timers.tick(5000);
  await settle();
  t.mock.timers.tick(1500);
  await settle();
  assert.equal(asked.at(-1), '/replay');
  assert.deepEqual(streams, ['/api/demo/stream?since=0']);
});
