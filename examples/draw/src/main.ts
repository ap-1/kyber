import { COLORS, MAX_WIDTH, MIN_WIDTH, SharedCanvas, WIDTHS, swatchStops } from './canvas.ts';

const app = document.querySelector<HTMLElement>('.app')!;
const colors = document.querySelector<HTMLElement>('#colors')!;
const widths = document.querySelector<HTMLElement>('#widths')!;
const viewers = document.querySelector<HTMLElement>('#viewers')!;
const viewerCount = document.querySelector<HTMLElement>('#viewer-count')!;
const api = import.meta.env.VITE_API ?? '/api/demo';
const board = new SharedCanvas(document.querySelector<HTMLCanvasElement>('#canvas')!, {
  api,
  roam: true,
  onChange: render,
});
const recenter = document.querySelector<HTMLButtonElement>('#recenter')!;
document.querySelector<HTMLElement>('.hint .scroll')!.hidden = !board.wheelPans;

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
// The preset dots, and Custom, which shows a slider for any width. Only this page's own clicks change them.
let custom = false;
const sizes = WIDTHS.map((w) => {
  const b = button('size', `${w}px`, () => {
    custom = false;
    board.pickWidth(w);
    render();
  });
  b.appendChild(document.createElement('i')).style.cssText = `width:${Math.max(4, w)}px;height:${Math.max(4, w)}px`;
  return widths.appendChild(b);
});
const range = Object.assign(document.createElement('input'), {
  type: 'range',
  id: 'width-range',
  min: String(MIN_WIDTH),
  max: String(MAX_WIDTH),
  step: '1',
  value: String(board.width),
  hidden: true,
});
range.setAttribute('aria-label', 'Width');
const readout = Object.assign(document.createElement('output'), { value: range.value, hidden: true });
readout.setAttribute('for', range.id);
const customSize = button('size custom', 'Custom', () => {
  custom = true;
  board.pickWidth(Number(range.value));
  render();
});
customSize.setAttribute('aria-controls', range.id);
customSize.innerHTML = '<svg viewBox="0 0 16 16" aria-hidden="true"><path d="M1.5 7 11.5 4.5a3.5 3.5 0 0 1 0 7L1.5 9a1 1 0 0 1 0-2Z" /></svg>';
// The readout follows the thumb; the pen takes the width once it is let go, so a drag sends one `width_changed`.
range.addEventListener('input', () => (readout.value = range.value));
range.addEventListener('change', () => board.pickWidth(Number(range.value)));
widths.append(customSize, range, readout);

// The dots under the drawing move with it, so a page with nobody on it still shows it is moving.
board.onView(({ x, y, zoom, width, height, home }) => {
  const step = zoom < 0.5 ? 96 : 48;
  app.style.setProperty('--grid', `${step * zoom}px`);
  app.style.setProperty('--grid-at', `${width / 2 - x * zoom}px ${height / 2 - y * zoom}px`);
  recenter.hidden = home;
});
recenter.addEventListener('pointerdown', keepFocus);
recenter.addEventListener('click', () => board.goTo());

/** How far inside the page's edges a marker for somebody off it sits, clear of the toolbar at the top. */
const EDGE = { x: 26, top: 64, bottom: 26 };
const bar = document.querySelector<HTMLElement>('.bar')!;
const peers = new Map<string, HTMLSpanElement>();
const away = new Map<string, HTMLButtonElement>();
/** A visitor off the page: an arrow at its edge, pointing to them, which goes to them. */
function marker(id: string) {
  const el = button('away', id, () => board.goTo(id));
  el.setAttribute('aria-label', `Go to ${id}`);
  el.innerHTML = '<svg viewBox="0 0 20 20" aria-hidden="true"><path d="M5 3.5 16 10 5 16.5 8 10Z" /></svg>';
  return app.appendChild(el);
}
/** Another visitor's cursor, as the homepage draws it: an arrow in their pen's color, its tip where they point, over their name. */
function cursor(id: string) {
  const el = Object.assign(document.createElement('span'), { className: 'peer', ariaHidden: 'true' });
  el.innerHTML = '<svg viewBox="0 0 20 20"><path d="M2.2 1.8 16.8 9.2 10.3 11.1 7.8 17.5Z" /></svg>';
  el.append(Object.assign(document.createElement('span'), { textContent: id }));
  return app.appendChild(el);
}
function render() {
  app.toggleAttribute('data-loaded', board.loaded);
  app.toggleAttribute('data-offline', board.status.state === 'offline');
  const count = board.status.subscribers;
  viewers.hidden = count === undefined;
  viewerCount.textContent = count === undefined ? '' : count.toLocaleString();
  viewers.title = count === 1 ? '1 viewer' : `${count ?? 0} viewers`;
  swatches.forEach((b, i) => b.setAttribute('aria-pressed', String(COLORS[i]!.name === board.color)));
  sizes.forEach((b, i) => b.setAttribute('aria-pressed', String(!custom && WIDTHS[i] === board.width)));
  customSize.setAttribute('aria-pressed', String(custom));
  customSize.setAttribute('aria-expanded', String(custom));
  range.hidden = readout.hidden = !custom;
  widths.style.setProperty('--pen', swatchStops(board.color, false)[0]);
  renderPeers();
}

/** Other visitors' cursors, on every frame they move. */
function renderPeers() {
  const seen = new Set<string>();
  const off = new Set<string>();
  const { width, height } = board.view;
  const top = Math.max(EDGE.top, bar.offsetTop + bar.offsetHeight + 24);
  for (const p of board.peers) {
    if (width > 0 && (p.x < 0 || p.y < 0 || p.x > width || p.y > height)) {
      off.add(p.id);
      const el = away.get(p.id) ?? marker(p.id);
      away.set(p.id, el);
      const x = Math.min(width - EDGE.x, Math.max(EDGE.x, p.x));
      const y = Math.min(height - EDGE.bottom, Math.max(top, p.y));
      el.style.setProperty('--c', swatchStops(p.color, false)[0]);
      el.style.setProperty('--turn', `${Math.atan2(p.y - y, p.x - x)}rad`);
      el.style.transform = `translate(${x}px, ${y}px)`;
      continue;
    }
    seen.add(p.id);
    const el = peers.get(p.id) ?? cursor(p.id);
    peers.set(p.id, el);
    el.toggleAttribute('data-drawing', p.drawing);
    el.style.setProperty('--c', swatchStops(p.color, false)[0]);
    el.style.transform = `translate(${p.x}px, ${p.y}px)`;
  }
  for (const [id, el] of peers) if (!seen.has(id)) (el.remove(), peers.delete(id));
  for (const [id, el] of away) if (!off.has(id)) (el.remove(), away.delete(id));
}
render();
board.onPeers(renderPeers);

// Holding Space turns the main button into a hand that moves the canvas.
function grab(on: boolean) {
  app.toggleAttribute('data-grab', on);
  board.grab(on);
}
addEventListener('keydown', (e) => {
  if (e.code !== 'Space' || e.target instanceof HTMLButtonElement) return;
  e.preventDefault();
  grab(true);
});
addEventListener('keyup', (e) => e.code === 'Space' && grab(false));
addEventListener('blur', () => grab(false));

// Holding D draws from the pointer, as the main button does; letting go, or leaving the window, ends the stroke.
addEventListener('keydown', (e) => {
  if (e.code !== 'KeyD' || e.metaKey || e.ctrlKey || e.altKey) return;
  e.preventDefault();
  if (!e.repeat) {
    app.toggleAttribute('data-key-draw', true);
    board.press();
  }
});
addEventListener('keyup', (e) => {
  if (e.code !== 'KeyD') return;
  app.removeAttribute('data-key-draw');
  board.release();
});
addEventListener('blur', () => {
  app.removeAttribute('data-key-draw');
  board.release();
});
