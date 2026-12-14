import { COLORS, SharedCanvas, WIDTHS, swatchStops } from './canvas.ts';

const app = document.querySelector<HTMLElement>('.app')!;
const colors = document.querySelector<HTMLElement>('#colors')!;
const widths = document.querySelector<HTMLElement>('#widths')!;
const viewers = document.querySelector<HTMLElement>('#viewers')!;
const viewerCount = document.querySelector<HTMLElement>('#viewer-count')!;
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
