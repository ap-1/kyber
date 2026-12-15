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
    fetch: (_: string, { signal }: RequestInit) => new Promise<Response>((resolve) => {
      requests.push({ signal: signal!, reply: (lastId) => resolve(Response.json({ lastId, now: Date.now(), events: [] })) });
    }),
  });
  const canvas = Object.assign(new EventTarget(), { getContext: () => null });
  const board = new SharedCanvas(canvas as unknown as HTMLCanvasElement, { api: '/api/demo' });
  assert.equal(requests.length, 0);
  assert.equal(sockets.length, 0);
  hide(false);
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
  hide(true);
  t.mock.timers.tick(30_000);
  assert.ok(requests[1]!.signal.aborted);
  hide(false);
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
