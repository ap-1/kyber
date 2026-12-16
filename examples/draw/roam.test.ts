import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { SharedCanvas } from './src/canvas.ts';

/** A canvas on an 800 by 600 page, and what its page sent. */
async function page(roam: boolean, framed = false) {
  const sent: string[] = [];
  const frames: FrameRequestCallback[] = [];
  Object.assign(globalThis, {
    document: Object.assign(new EventTarget(), { hidden: false }), window: globalThis, parent: framed ? {} : globalThis, location: new URL('https://example.com'),
    matchMedia: () => ({ matches: true }),
    EventSource: class { close() {} },
    WebSocket: class {
      static OPEN = 1;
      readyState = 1;
      bufferedAmount = 0;
      send(text: string) { sent.push(...(JSON.parse(text) as { events: Array<{ type: string }> }).events.map((e) => e.type)); }
      close() {}
    },
    ResizeObserver: class { observe() {} disconnect() {} },
    requestAnimationFrame: (fn: FrameRequestCallback) => frames.push(fn), cancelAnimationFrame: () => {},
    fetch: async (url: string) => url.endsWith('/live') ? new Response(null, { status: 404 }) : Response.json({ lastId: 0, now: Date.now(), events: [] }),
  });
  const ctx = new Proxy({}, { get: (_, key) => key === 'canvas' ? canvas : () => ctx, set: () => true });
  const canvas: EventTarget = Object.assign(new EventTarget(), {
    getContext: () => ctx, getBoundingClientRect: () => ({ left: 0, top: 0, width: 800, height: 600 }), setPointerCapture: () => {}, style: {}, width: 800, height: 600,
  });
  const board = new SharedCanvas(canvas as unknown as HTMLCanvasElement, { api: '/api/demo', roam });
  await setImmediate();
  for (const fn of frames.splice(0)) fn(performance.now());
  const fire = (type: string, data: object) => canvas.dispatchEvent(Object.assign(new Event(type, { cancelable: true }), data));
  const finger = (type: string, pointerId: number, clientX: number, clientY: number) => fire(type, { pointerType: 'touch', button: 0, pointerId, clientX, clientY });
  const wheel = (data: object) => fire('wheel', { deltaX: 0, deltaY: 0, deltaMode: 0, clientX: 400, clientY: 300, ctrlKey: false, metaKey: false, ...data });
  return { board, sent, finger, wheel };
}
const near = (a: number, b: number) => assert.ok(Math.abs(a - b) < 1e-6, `${a} is not ${b}`);

test('two fingers pan and zoom, with the canvas staying under them and nothing drawn', async () => {
  const { board, sent, finger } = await page(true);
  const { zoom } = board.view;
  finger('pointerdown', 1, 300, 300);
  finger('pointerdown', 2, 500, 300);
  // Together 100 right and 50 down, then twice as far apart about the same middle.
  for (const [id, x, y] of [[1, 400, 350], [2, 600, 350]] as const) finger('pointermove', id, x, y);
  near(board.view.x, -100 / zoom);
  near(board.view.y, -50 / zoom);
  near(board.view.zoom, zoom);
  for (const [id, x, y] of [[1, 300, 350], [2, 700, 350]] as const) finger('pointermove', id, x, y);
  near(board.view.zoom, zoom * 2);
  // What was at the middle of the fingers, 100 right of the page's and 50 below, still is.
  near(board.view.x + 100 / board.view.zoom, 0);
  near(board.view.y + 50 / board.view.zoom, 0);
  finger('pointerup', 1, 300, 350);
  finger('pointerup', 2, 700, 350);
  await new Promise((r) => setTimeout(r, 150));
  assert.deepEqual(sent.filter((type) => type !== 'cursor_moved' && type !== 'color_changed' && type !== 'width_changed'), []);
  board.goTo();
  assert.deepEqual([board.view.x, board.view.y, board.view.zoom, board.view.home], [0, 0, zoom, true]);
  board.destroy();
});

test('one finger draws, and the wheel pans, or zooms with a pinch on a trackpad', async () => {
  const { board, sent, finger, wheel } = await page(true);
  assert.equal(board.wheelPans, true);
  const { zoom } = board.view;
  wheel({ deltaX: 30, deltaY: 60 });
  near(board.view.x, 30 / zoom);
  near(board.view.y, 60 / zoom);
  wheel({ deltaY: -10, ctrlKey: true });
  assert.ok(board.view.zoom > zoom);
  const { x, y } = board.view;
  finger('pointerdown', 1, 300, 300);
  finger('pointermove', 1, 360, 300);
  finger('pointerup', 1, 360, 300);
  await new Promise((r) => setTimeout(r, 150));
  assert.ok(sent.includes('drag_started') && sent.includes('drag_ended'), sent.join());
  assert.deepEqual([board.view.x, board.view.y], [x, y]);
  board.destroy();
});

test('an embedded canvas leaves scrolling to the page and still takes a pinch', async () => {
  const { board, wheel } = await page(true, true);
  const before = board.view;
  assert.equal(board.wheelPans, false);
  assert.equal(wheel({ deltaY: 60 }), true);
  assert.deepEqual(board.view, before);
  assert.equal(wheel({ deltaY: -10, ctrlKey: true }), false);
  assert.ok(board.view.zoom > before.zoom);
  board.destroy();
});

test('a canvas that does not roam, as on the homepage, stays where it is', async () => {
  const { board, finger, wheel } = await page(false);
  assert.equal(board.wheelPans, false);
  const before = board.view;
  wheel({ deltaX: 30, deltaY: 60 });
  wheel({ deltaY: -10, ctrlKey: true });
  finger('pointerdown', 1, 300, 300);
  finger('pointerdown', 2, 500, 300);
  finger('pointermove', 2, 700, 400);
  finger('pointerup', 1, 300, 300);
  finger('pointerup', 2, 700, 400);
  assert.deepEqual(board.view, before);
  board.destroy();
});
