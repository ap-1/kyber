import { COLORS, SharedCanvas, WIDTHS, swatchStops } from './canvas.ts';

const app = document.querySelector<HTMLElement>('.app')!;
const colors = document.querySelector<HTMLElement>('#colors')!;
const widths = document.querySelector<HTMLElement>('#widths')!;
const viewers = document.querySelector<HTMLElement>('#viewers')!;
const viewerCount = document.querySelector<HTMLElement>('#viewer-count')!;
const tools = document.querySelector<HTMLElement>('#tools')!;
const api = import.meta.env.VITE_API ?? '/api/demo';
const board = new SharedCanvas(document.querySelector<HTMLCanvasElement>('#canvas')!, {
  api,
  onChange: render,
});

// A click leaves focus on the page, not on the button: a button that kept it would wear the browser's focus ring the
// moment D is pressed. Tab still focuses the buttons.
const keepFocus = (e: Event) => e.preventDefault();
const button = (className: string, title: string, onClick: () => void) => {
  const b = document.createElement('button');
  Object.assign(b, { type: 'button', className, title });
  b.addEventListener('pointerdown', keepFocus);
  b.addEventListener('click', onClick);
  return b;
};
const swatches = COLORS.map((c) => {
  const b = button('swatch', c.label, () => board.pickColor(c.name));
  b.style.setProperty('--c', c.light[0]);
  return colors.appendChild(b);
});
const sizes = WIDTHS.map((w) => {
  const b = button('size', `${w}px`, () => board.pickWidth(w));
  b.appendChild(document.createElement('i')).style.cssText = `width:${Math.max(4, w)}px;height:${Math.max(4, w)}px`;
  return widths.appendChild(b);
});

// A page opened once with the server's clear key after `#key=` keeps it and shows a button that clears the canvas for
// everyone. The key leaves the address bar at once.
const CLEAR_KEY = 'kyber-draw-clear-key';
const given = new URLSearchParams(location.hash.slice(1)).get('key');
if (given) {
  localStorage.setItem(CLEAR_KEY, given);
  history.replaceState(null, '', location.pathname + location.search);
}
const clearKey = localStorage.getItem(CLEAR_KEY);
if (clearKey) {
  const clear = button('clear', 'Clear', async () => {
    const res = await fetch(`${api}/clear`, { method: 'POST', headers: { authorization: `Bearer ${clearKey}` } });
    if (res.status === 403) (localStorage.removeItem(CLEAR_KEY), (tools.hidden = true));
  });
  clear.innerHTML =
    '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 12a9 9 0 1 0 9-9 9.75 9.75 0 0 0-6.74 2.74L3 8" /><path d="M3 3v5h5" /></svg>';
  tools.appendChild(clear);
  tools.hidden = false;
}

const peers = new Map<string, HTMLSpanElement>();
function render() {
  app.toggleAttribute('data-loaded', board.loaded);
  app.toggleAttribute('data-offline', board.status.state === 'offline');
  const count = board.status.subscribers;
  viewers.hidden = count === undefined;
  viewerCount.textContent = count === undefined ? '' : count.toLocaleString();
  viewers.title = count === 1 ? '1 viewer' : `${count ?? 0} viewers`;
  swatches.forEach((b, i) => b.setAttribute('aria-pressed', String(COLORS[i]!.name === board.color)));
  sizes.forEach((b, i) => b.setAttribute('aria-pressed', String(WIDTHS[i] === board.width)));
  widths.style.setProperty('--pen', swatchStops(board.color, false)[0]);
  renderPeers();
}

/** Other visitors' cursors, on every frame they move. */
function renderPeers() {
  const seen = new Set<string>();
  for (const p of board.peers) {
    seen.add(p.id);
    const el = peers.get(p.id) ?? app.appendChild(Object.assign(document.createElement('span'), { className: 'peer' }));
    peers.set(p.id, el);
    const size = Math.max(8, p.size + 2);
    Object.assign(el.style, {
      width: `${size}px`,
      height: `${size}px`,
      background: swatchStops(p.color, false)[0],
      transform: `translate(${p.x - size / 2}px, ${p.y - size / 2}px)`,
    });
  }
  for (const [id, el] of peers) if (!seen.has(id)) (el.remove(), peers.delete(id));
}
render();
board.onPeers(renderPeers);

// Holding D draws from the pointer, as the main button does; letting go, or leaving the window, ends the stroke.
addEventListener('keydown', (e) => {
  if (e.code !== 'KeyD' || e.metaKey || e.ctrlKey || e.altKey) return;
  e.preventDefault();
  if (!e.repeat) board.press();
});
addEventListener('keyup', (e) => e.code === 'KeyD' && board.release());
addEventListener('blur', () => board.release());
