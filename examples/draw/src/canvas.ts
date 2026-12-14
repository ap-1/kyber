/**
 * One canvas every visitor draws on. `server.ts` writes each stroke's events to Postgres, follows them with one
 * live query, and streams each commit to every page; this module turns those events into strokes and paints them,
 * and sends this page's own. Points are in CSS pixels from the canvas's centre, which every page puts at its own
 * centre, so a wide window shows more of the drawing than a phone. A stroke fades out over the last 15 s of its 60. Cursors are presence: the server relays them without writing them.
 */
import { COLOR_NAMES, EXTENT, LIFETIME_MS, MOVE_EVERY_MS, type ColorName, type DrawEventType, type EventData } from './world.ts';

export * from './world.ts';

const FADE_MS = 15_000;
/** A press sends no `drag_moved` until the pointer moves this many screen pixels, so a click stays a dot. */
const DRAG_AFTER_PX = 4;
const CURSOR_EVERY_MS = 50;
const CURSOR_TTL_MS = 4500;
/**
 * Other visitors are played back behind the server's clock, interpolated, so the bursts the network delivers them
 * in come out as smooth motion: their cursors and the strokes they are drawing. Each starts this far behind, and
 * falls further behind whenever something of theirs arrives after playback needed it, then eases back.
 */
const PLAYBACK_MS = 200;
const PLAYBACK_MAX_MS = 600;
/** How much sooner than playback needs it something has to arrive to count as on time. */
const PLAYBACK_MARGIN_MS = 30;
/** A gap between two positions longer than this is a pause, which playback holds through rather than waits for. */
const PAUSE_MS = 400;

/**
 * The delay to play at once something arrived `waited` ms after the position before it was due: playback needs
 * it before it gets past that position, or it stops there until it comes.
 */
function replay(delay: number, waited: number): number {
  const need = Math.min(PLAYBACK_MAX_MS, waited + PLAYBACK_MARGIN_MS);
  return need > delay ? need : Math.max(PLAYBACK_MS, delay - 1);
}

/** The time as `Date.now()` gives it, to a fraction of a millisecond, so motion played from it moves evenly. */
function clock(): number {
  return performance.timeOrigin + performance.now();
}
const MAX_LOG = 120;

/** Two stops per pen color, for each theme: a stroke runs from the first to the second. */
export const COLORS: Array<{ name: ColorName; label: string; dark: [string, string]; light: [string, string] }> = [
  { name: 'ink', label: 'Ink', dark: ['#d4d4d8', '#ffffff'], light: ['#18181b', '#52525b'] },
  { name: 'brown', label: 'Brown', dark: ['#a47148', '#d6a679'], light: ['#6b4226', '#8b5a3c'] },
  { name: 'red', label: 'Red', dark: ['#ef4444', '#fca5a5'], light: ['#dc2626', '#f87171'] },
  { name: 'orange', label: 'Orange', dark: ['#f97316', '#fdba74'], light: ['#ea580c', '#fb923c'] },
  { name: 'green', label: 'Green', dark: ['#22c55e', '#86efac'], light: ['#16a34a', '#4ade80'] },
  { name: 'blue', label: 'Blue', dark: ['#0ea5e9', '#7dd3fc'], light: ['#0284c7', '#38bdf8'] },
  { name: 'purple', label: 'Purple', dark: ['#9933ff', '#d8b4fe'], light: ['#6d28d9', '#a855f7'] },
];

export function swatchStops(name: ColorName, dark: boolean): [string, string] {
  const entry = COLORS.find((c) => c.name === name) ?? COLORS[0]!;
  return dark ? entry.dark : entry.light;
}

export interface LogRow {
  id: number;
  batchId: number;
  client?: string;
  type: DrawEventType;
  data: EventData;
  txid?: string;
  rttMs?: number;
}

export interface Status {
  state: 'connecting' | 'live' | 'offline';
  pg?: string;
  kyber?: string;
  subscribers?: number;
}

/** Another visitor's cursor, in the canvas's CSS pixels, `size` across at their pen's width. */
export interface Peer {
  id: string;
  x: number;
  y: number;
  size: number;
  color: ColorName;
  drawing: boolean;
}

interface Point {
  x: number;
  y: number;
  /** Milliseconds since the stroke's first point: a peer's points are MOVE_EVERY_MS apart, this page's as drawn. */
  t: number;
}

interface Stroke {
  color: ColorName;
  width: number;
  points: Point[];
  born: number;
  /** For another visitor's stroke arriving live: when its first point was written, on the server's clock. */
  plays?: number;
  /** How far behind that it plays. */
  delay?: number;
  /** How far into it playback has got, which never goes back when the delay grows. */
  elapsed?: number;
  /** Whether its last point has arrived. */
  ended?: boolean;
}

interface Pen {
  color: ColorName;
  width: number;
  stroke?: Stroke;
}

/** A stored event as the server sends it: `at` is when it was written, on the server's clock. */
interface Row {
  id: number;
  type: DrawEventType;
  data: EventData;
  at: number;
  client: string | null;
}

interface Frame {
  kind: 'status' | 'batch' | 'cursors';
  now?: number;
  pg?: string;
  kyber?: string;
  subscribers?: number;
  txid?: string;
  /** When each visitor in a batch sent it, for their own round trip. */
  sent?: Record<string, number>;
  events?: Row[];
  /** `[id, x, y, color, width, drawing, at, t]`: `at` when the server got that position, `t` when its page sampled it */
  cursors?: Array<[string, number, number, ColorName, number, 0 | 1, number?, (number | null)?]>;
}

const RECONNECT_MS = 1500;
/** A page sends what it has at most this often, so a busy hand is one request per frame or so, not one per point. */
const SEND_EVERY_MS = 50;

function alphaAt(stroke: Stroke, now: number): number {
  const left = LIFETIME_MS - (now - stroke.born);
  return left >= FADE_MS ? 1 : Math.max(0, left / FADE_MS) ** 1.4;
}

/** The pen is a broad nib held at 45°, as a calligrapher holds one: a stroke is thick across it and thinner along it. */
const NIB_ANGLE = -Math.PI / 4;
/** The nib is this many times the pen's width across, so 8 sweeps up to 12.8px. */
const NIB_SCALE = 1.6;
/** Along the nib, a stroke is still this share of its full width. */
const THIN_SIDE = 0.42;
/** Points closer than this to the last one kept are dropped, so a pointer's every sample draws as smoothly as a peer's. */
const MIN_STEP = 5;
/** A stroke's edge is this many ribbons, each moved by its own noise, laid together as one shape. */
const EDGES = 2;
/** How much colour a stroke's wash lays down, the same all along it: only another stroke over it glazes it darker. */
const WASH = 0.34;
/** How much more collects at its rim, as pigment does where a wash dries. */
const RIM = 0.75;

/** Rounds off a stroke's corners, keeping its ends: two passes of Chaikin's cutting over points at least `MIN_STEP` apart. */
function smooth(points: Point[]): Point[] {
  let out: Point[] = [];
  for (const p of points) {
    const last = out[out.length - 1];
    if (!last || Math.hypot(p.x - last.x, p.y - last.y) >= MIN_STEP) out.push(p);
  }
  const end = points[points.length - 1];
  if (end && out[out.length - 1] !== end) {
    if (out.length > 1) out[out.length - 1] = end;
    else out.push(end);
  }
  for (let pass = 0; pass < 2 && out.length > 2; pass++) {
    const next: Point[] = [out[0]!];
    for (let i = 0; i < out.length - 1; i++) {
      const a = out[i]!;
      const b = out[i + 1]!;
      const at = (k: number): Point => ({ x: a.x + (b.x - a.x) * k, y: a.y + (b.y - a.y) * k, t: a.t + (b.t - a.t) * k });
      next.push(at(0.25), at(0.75));
    }
    next.push(out[out.length - 1]!);
    out = next;
  }
  return out;
}

/** A smooth value in [0, 1) along `t`, the same on every page for the same `seed`. */
function noise(seed: number) {
  const r = (i: number) => {
    const x = Math.sin((i + 1) * 12.9898 + seed * 78.233) * 43758.5453;
    return x - Math.floor(x);
  };
  return (t: number) => {
    const i = Math.floor(t);
    const u = (1 - Math.cos((t - i) * Math.PI)) / 2;
    return r(i) * (1 - u) + r(i + 1) * u;
  };
}

type Layers = [CanvasRenderingContext2D, CanvasRenderingContext2D];

/** Where a stroke is shaped when it has no layers of its own: its wash, and its rim. */
let spare: Layers | undefined;

/** How many of the page's own size in pixels the layers strokes keep may take, together. */
const KEPT_PAGES = 6;

/**
 * Strokes already shaped, with the layers each was shaped on, so a frame only lays them on the page again: a stroke's
 * shape never changes as it ages, only its alpha. A stroke not painted in a frame is forgotten after it.
 */
interface Shaped {
  strokes: Map<Stroke, { key: string; layers: Layers; x: number; y: number; frame: number }>;
  pixels: number;
  frame: number;
}

function forgetUnpainted(shaped: Shaped) {
  for (const [stroke, kept] of shaped.strokes) {
    if (kept.frame === shaped.frame) continue;
    shaped.pixels -= kept.layers[0].canvas.width * kept.layers[0].canvas.height * 2;
    shaped.strokes.delete(stroke);
  }
  shaped.frame++;
}

function layersOf(ctx: CanvasRenderingContext2D): Layers {
  return [0, 1].map(() => ctx.canvas.ownerDocument.createElement('canvas').getContext('2d')!) as Layers;
}

/**
 * A stroke as watercolour from a broad nib: the ribbon the nib sweeps, its edges moved by smooth noise so they come out
 * uneven, laid together as one shape. It goes on the page as a pale, even wash, with pigment pooled in a darker rim
 * along its edge: the shape minus a blur of itself, so the rim follows every curve and a stroke that crosses itself
 * keeps one tone inside. Both are multiplied onto the page, so only strokes that cross each other glaze darker. As it
 * ages it dries paler; `alphaAt` then fades it. `points` is as much of it as has played.
 */
function paintStroke(ctx: CanvasRenderingContext2D, shaped: Shaped, stroke: Stroke, points: Point[], dark: boolean, age: number, alpha: number) {
  const dry = Math.min(1, Math.max(0, (age - 2000) / 38_000));
  const tone = (1 - 0.4 * dry) * alpha;
  const t = ctx.getTransform();
  const { width, height } = ctx.canvas;
  const last = points[points.length - 1]!;
  const key = `${points.length} ${last.x} ${last.y} ${dark} ${t.a} ${t.e} ${t.f} ${width} ${height}`;
  let kept = shaped.strokes.get(stroke);
  if (kept?.key === key) {
    kept.frame = shaped.frame;
    lay(ctx, kept.layers, kept.x, kept.y, dark, tone);
    return;
  }

  const [color] = swatchStops(stroke.color, dark);
  const half = (stroke.width * NIB_SCALE) / 2;
  const nx = Math.cos(NIB_ANGLE) * half;
  const ny = Math.sin(NIB_ANGLE) * half;
  const hair = half * THIN_SIDE;
  const amp = half * 0.2;
  const pts = smooth(points);
  const first = points[0]!;
  const seed = (first.x * 31 + first.y * 17 + stroke.width) % 997;
  const shapes: Path2D[] = [];

  // A click, or a stroke too short to have a direction, is a round dot: never thinner than a few pixels, so it reads.
  if (pts.length === 1 || (pts.length === 2 && Math.hypot(pts[1]!.x - pts[0]!.x, pts[1]!.y - pts[0]!.y) < MIN_STEP)) {
    const p = pts[0]!;
    const r = Math.max(half * 0.86, 3);
    for (let k = 0; k < EDGES; k++) {
      const dot = new Path2D();
      dot.arc(p.x, p.y, r * (0.92 + 0.16 * noise(seed + k * 13)(k)), 0, Math.PI * 2);
      shapes.push(dot);
    }
  } else {
    // Each point's half-width across travel is the nib's reach across it, never under `hair`.
    const side = pts.map((p, i) => {
      const a = pts[Math.max(0, i - 1)]!;
      const b = pts[Math.min(pts.length - 1, i + 1)]!;
      const len = Math.hypot(b.x - a.x, b.y - a.y) || 1;
      const sx = -(b.y - a.y) / len;
      const sy = (b.x - a.x) / len;
      const reach = nx * sx + ny * sy;
      return { sx, sy, w: Math.sqrt(hair * hair + reach * reach) };
    });
    const along: number[] = [0];
    for (let i = 1; i < pts.length; i++) along.push(along[i - 1]! + Math.hypot(pts[i]!.x - pts[i - 1]!.x, pts[i]!.y - pts[i - 1]!.y));
    for (let k = 0; k < EDGES; k++) {
      const n = noise(seed + k * 13);
      const left: Point[] = [];
      const right: Point[] = [];
      for (let m = 0; m < pts.length; m++) {
        const p = pts[m]!;
        const s = side[m]!;
        const l = s.w + (n(along[m]! / 32) - 0.5) * 2 * amp;
        const r = s.w + (n(along[m]! / 32 + 50) - 0.5) * 2 * amp;
        left.push({ x: p.x + s.sx * l, y: p.y + s.sy * l, t: 0 });
        right.push({ x: p.x - s.sx * r, y: p.y - s.sy * r, t: 0 });
      }
      const ribbon = new Path2D();
      ribbon.moveTo(left[0]!.x, left[0]!.y);
      for (const q of left) ribbon.lineTo(q.x, q.y);
      for (let m = right.length - 1; m >= 0; m--) ribbon.lineTo(right[m]!.x, right[m]!.y);
      ribbon.closePath();
      shapes.push(ribbon);
      // Each end rounded across the ribbon's width there, so a short stroke is a rounded dash rather than a box.
      for (const m of [0, pts.length - 1]) {
        const a = left[m]!;
        const b = right[m]!;
        const cap = new Path2D();
        cap.arc((a.x + b.x) / 2, (a.y + b.y) / 2, Math.hypot(a.x - b.x, a.y - b.y) / 2, 0, Math.PI * 2);
        shapes.push(cap);
      }
    }
  }

  // The stroke's box on the page, in device pixels, with room for the rim's blur: the transform only scales and moves.
  const soften = Math.max(1.5, half * 0.5);
  const reach = half + amp + 2 + soften * 2;
  let x0 = Infinity, y0 = Infinity, x1 = -Infinity, y1 = -Infinity;
  for (const p of pts) {
    x0 = Math.min(x0, p.x - reach);
    y0 = Math.min(y0, p.y - reach);
    x1 = Math.max(x1, p.x + reach);
    y1 = Math.max(y1, p.y + reach);
  }
  const bx = Math.max(0, Math.floor(t.a * x0 + t.e));
  const by = Math.max(0, Math.floor(t.d * y0 + t.f));
  const bw = Math.min(width, Math.ceil(t.a * x1 + t.e)) - bx;
  const bh = Math.min(height, Math.ceil(t.d * y1 + t.f)) - by;
  if (bw <= 0 || bh <= 0) return;

  // The stroke's own layers, while the canvas keeps fewer than `KEPT_PAGES` of itself; else the spare pair, shaped every frame.
  let layers: Layers;
  if (kept) {
    shaped.pixels += (bw * bh - kept.layers[0].canvas.width * kept.layers[0].canvas.height) * 2;
    layers = kept.layers;
  } else if (shaped.pixels + bw * bh * 2 <= KEPT_PAGES * width * height) {
    shaped.pixels += bw * bh * 2;
    layers = layersOf(ctx);
    kept = { key, layers, x: bx, y: by, frame: shaped.frame };
    shaped.strokes.set(stroke, kept);
  } else layers = spare ??= layersOf(ctx);
  if (kept) Object.assign(kept, { key, x: bx, y: by, frame: shaped.frame });

  // Sized to the stroke's box, not the page: a filter works over the whole canvas it reads.
  const [wash, rim] = layers;
  for (const l of layers) {
    if (l.canvas.width !== bw || l.canvas.height !== bh) {
      l.canvas.width = bw;
      l.canvas.height = bh;
    } else {
      l.setTransform(1, 0, 0, 1, 0, 0);
      l.clearRect(0, 0, bw, bh);
    }
  }
  wash.setTransform(t.a, 0, 0, t.d, t.e - bx, t.f - by);
  wash.fillStyle = color;
  for (const shape of shapes) wash.fill(shape, 'nonzero');
  // The rim: the wash, less a blur of itself, which takes away all but a band along the edge.
  rim.drawImage(wash.canvas, 0, 0);
  rim.globalCompositeOperation = 'destination-out';
  rim.filter = `blur(${soften * t.a}px)`;
  rim.drawImage(wash.canvas, 0, 0);
  rim.globalCompositeOperation = 'source-over';
  rim.filter = 'none';
  lay(ctx, layers, bx, by, dark, tone);
}

/** A stroke's wash and rim, multiplied onto the page at `tone`. */
function lay(ctx: CanvasRenderingContext2D, [wash, rim]: Layers, x: number, y: number, dark: boolean, tone: number) {
  ctx.save();
  ctx.setTransform(1, 0, 0, 1, 0, 0);
  ctx.globalCompositeOperation = dark ? 'screen' : 'multiply';
  ctx.globalAlpha = WASH * tone;
  ctx.drawImage(wash.canvas, x, y);
  ctx.globalAlpha = RIM * tone;
  ctx.drawImage(rim.canvas, x, y);
  ctx.restore();
}

/**
 * The part of a stroke drawn by `then`, on the server's clock: all of it unless another visitor is drawing it live,
 * else the points due by then and a point partway to the next. Undefined before its first point is due.
 */
function played(stroke: Stroke, now: number): Point[] | undefined {
  if (stroke.plays === undefined) return stroke.points;
  const elapsed = Math.max(stroke.elapsed ?? -Infinity, now - (stroke.delay ?? PLAYBACK_MS) - stroke.plays);
  stroke.elapsed = elapsed;
  if (elapsed < 0) return undefined;
  const pts = stroke.points;
  let n = 0;
  while (n < pts.length && pts[n]!.t <= elapsed) n++;
  if (n === pts.length) return pts;
  const a = pts[n - 1]!;
  const b = pts[n]!;
  const k = (elapsed - a.t) / (b.t - a.t);
  return [...pts.slice(0, n), { x: a.x + (b.x - a.x) * k, y: a.y + (b.y - a.y) * k, t: elapsed }];
}

/** Every visitor's strokes, built from their events in order. */
class Scene {
  strokes: Stroke[] = [];
  pens = new Map<string, Pen>();

  /** Applies one event, and returns the stroke it started, if it started one. */
  apply(client: string, type: string, d: EventData, born: number): Stroke | undefined {
    if (type === 'canvas_cleared') {
      this.strokes = [];
      for (const pen of this.pens.values()) pen.stroke = undefined;
      return;
    }
    const pen = this.pens.get(client) ?? { color: 'purple', width: 8 };
    this.pens.set(client, pen);
    const x = Number(d.x);
    const y = Number(d.y);
    if ((COLOR_NAMES as readonly string[]).includes(d.color as string)) pen.color = d.color as ColorName;
    if (typeof d.width === 'number') pen.width = d.width;
    if (type === 'clicked' || type === 'drag_started') {
      const stroke: Stroke = { color: pen.color, width: pen.width, points: [{ x, y, t: 0 }], born, ended: type === 'clicked' };
      this.strokes.push(stroke);
      pen.stroke = type === 'drag_started' ? stroke : undefined;
      return stroke;
    } else if ((type === 'drag_moved' || type === 'drag_ended') && pen.stroke) {
      const last = pen.stroke.points[pen.stroke.points.length - 1]!;
      if (x !== last.x || y !== last.y) pen.stroke.points.push({ x, y, t: last.t + MOVE_EVERY_MS });
      if (type === 'drag_ended') {
        pen.stroke.ended = true;
        pen.stroke = undefined;
      }
    }
  }

  /** Drops faded strokes, and says whether any is fading, so the page keeps repainting. */
  prune(now: number): boolean {
    this.strokes = this.strokes.filter((s) => now - s.born < LIFETIME_MS);
    return this.strokes.some((s) => now - s.born > LIFETIME_MS - FADE_MS);
  }
}

export interface SharedCanvasOptions {
  /** The server's API, such as `https://draw.kybersql.com/api/demo`. */
  api: string;
  dark?: boolean;
  /** Called after anything `state` reports has changed. */
  onChange?: () => void;
}

/** The shared canvas on one `<canvas>`: its strokes, its connection to the server, and this visitor's pen. */
export class SharedCanvas {
  status: Status = { state: 'connecting' };
  /** Whether the strokes already on the canvas have arrived and been painted. */
  loaded = false;
  log: LogRow[] = [];
  color: ColorName = 'purple';
  width = 8;
  empty = true;

  #canvas: HTMLCanvasElement;
  #opts: SharedCanvasOptions;
  #dark: boolean;
  #scene = new Scene();
  #shaped: Shaped = { strokes: new Map(), pixels: 0, frame: 0 };
  #clientId = `c_${Math.random().toString(36).slice(2, 10)}`;
  #view = { ox: 0, oy: 0 };
  #pen = {
    over: false,
    screen: { x: 0, y: 0 },
    world: { x: 0, y: 0 },
    drawing: null as 'pointer' | 'key' | null,
    dragging: false,
    down: { x: 0, y: 0 },
    downScreen: { x: 0, y: 0 },
    lastPoint: 0,
    /** When this page's stroke started and was last moved, on the pointer's clock, for each point's `t`. */
    started: 0,
    stamp: 0,
    lastCursor: 0,
  };
  /** Each visitor's cursor positions, on the server's clock, for playback. */
  #peers = new Map<
    string,
    {
      path: Array<{ at: number; x: number; y: number }>;
      /** How far behind the server's clock its cursor plays. */
      delay: number;
      /** Where its playback has got, which never goes back when the delay grows. */
      then: number;
      /** How far the server's clock runs ahead of that page's, from its quickest positions lately. */
      skews: number[];
      color: ColorName;
      width: number;
      drawing: boolean;
      seen: number;
    }
  >();
  #peerListeners = new Set<() => void>();
  #peerFrame = 0;
  /** How far ahead this page's clock runs of the server's, from the quickest frames lately: their delay is least. */
  #skews: number[] = [];
  #skew = 0;
  #out = { queue: [] as Array<{ type: string; data: EventData }>, sending: false, last: 0, timer: 0 };
  #frame = 0;
  #events?: EventSource;
  #lastId = 0;
  #batchSeq = 0;
  #closed = false;
  #retry = 0;
  #cleanup: Array<() => void> = [];

  constructor(canvas: HTMLCanvasElement, opts: SharedCanvasOptions) {
    this.#canvas = canvas;
    this.#opts = opts;
    this.#dark = opts.dark ?? false;

    const on = <K extends keyof HTMLElementEventMap>(type: K, fn: (e: HTMLElementEventMap[K]) => void) => {
      canvas.addEventListener(type, fn);
      this.#cleanup.push(() => canvas.removeEventListener(type, fn));
    };
    on('pointerdown', (e) => {
      // the main button alone draws, once the strokes already there have arrived
      if (e.button !== 0 || this.#pen.drawing || !this.loaded) return;
      try {
        canvas.setPointerCapture(e.pointerId);
      } catch {
        // synthetic or non-captured pointer events still draw normally
      }
      this.#moveTo(this.#at(e), e.timeStamp);
      this.#begin('pointer');
    });
    // Every sample the pointer reported since the last frame, so this page's own stroke follows the hand exactly.
    on('pointermove', (e) => {
      this.#pen.over = true;
      for (const s of e.getCoalescedEvents?.() ?? [e]) this.#moveTo(this.#at(s), s.timeStamp);
    });
    on('pointerup', (e) => {
      if (this.#pen.drawing !== 'pointer') return;
      this.#moveTo(this.#at(e), e.timeStamp);
      this.#end();
    });
    on('pointercancel', () => {
      if (this.#pen.drawing === 'pointer') this.#end();
    });
    on('pointerenter', () => {
      this.#pen.over = true;
    });
    // The canvas sees no move outside it, so leaving it ends a stroke a key started.
    on('pointerleave', () => {
      this.#pen.over = false;
      if (this.#pen.drawing === 'key') this.#end();
    });

    const resize = new ResizeObserver(() => this.#repaint());
    resize.observe(canvas);
    // A stroke starts fading 45 s in with nothing new to paint, and a cursor goes quiet: check once a second.
    const tick = setInterval(() => {
      this.#repaint();
      const stale = Date.now() - CURSOR_TTL_MS;
      let gone = false;
      for (const [id, p] of this.#peers) if (p.seen < stale) gone = this.#peers.delete(id);
      if (gone) this.#changed();
    }, 1000);
    this.#cleanup.push(
      () => resize.disconnect(),
      () => clearInterval(tick),
      () => cancelAnimationFrame(this.#frame),
      () => cancelAnimationFrame(this.#peerFrame),
    );

    void this.#connect();
  }

  /** Fetches the last 60 s, paints it, then streams every commit after the last event it held. */
  async #connect() {
    try {
      const res = await fetch(`${this.#opts.api}/replay`);
      if (!res.ok) throw new Error(String(res.status));
      const doc = (await res.json()) as { now: number; lastId: number; events: Row[] };
      if (this.#closed) return;
      const offset = Date.now() - doc.now;
      this.#scene = new Scene();
      for (const r of doc.events) this.#scene.apply(r.client ?? 'peer', r.type, r.data, r.at + offset);
      this.#lastId = doc.lastId;
    } catch {
      return this.#reconnect();
    }
    this.#paint();
    this.loaded = true;
    this.#changed();
    this.#stream();
  }

  #stream() {
    if (this.#closed) return;
    const es = new EventSource(`${this.#opts.api}/stream?since=${this.#lastId}`);
    this.#events = es;
    es.onmessage = (msg) => this.#receive(msg.data);
    // The server's own buffer catches a stream up from the last event this page saw, so it reopens from there.
    es.onerror = () => {
      es.close();
      this.status = { state: 'offline' };
      this.#changed();
      this.#reconnect();
    };
  }

  #reconnect() {
    if (this.#closed) return;
    clearTimeout(this.#retry);
    this.#retry = window.setTimeout(() => (this.loaded ? this.#stream() : void this.#connect()), RECONNECT_MS);
  }

  /** Other visitors' cursors, where each was its playback delay ago, between the positions on either side of then. */
  get peers(): Peer[] {
    const v = this.#view;
    const now = this.#serverNow();
    return [...this.#peers].map(([id, p]) => {
      const then = (p.then = Math.max(p.then, now - p.delay));
      const path = p.path;
      let i = 0;
      while (i + 1 < path.length && path[i + 1]!.at <= then) i++;
      const a = path[i]!;
      const b = path[i + 1];
      const k = b ? Math.min(1, Math.max(0, (then - a.at) / (b.at - a.at))) : 0;
      const x = b ? a.x + (b.x - a.x) * k : a.x;
      const y = b ? a.y + (b.y - a.y) * k : a.y;
      return { id, x: v.ox + x, y: v.oy + y, size: p.width, color: p.color, drawing: p.drawing };
    });
  }

  /** Calls `fn` on every frame other visitors' cursors move, which is more often than `onChange`. */
  onPeers(fn: () => void): () => void {
    this.#peerListeners.add(fn);
    return () => this.#peerListeners.delete(fn);
  }

  /** The server's clock, now. */
  #serverNow() {
    return clock() - this.#skew;
  }

  #animatePeers() {
    this.#peerFrame = 0;
    const now = this.#serverNow();
    let moving = false;
    for (const p of this.#peers.values()) {
      const then = (p.then = Math.max(p.then, now - p.delay));
      while (p.path.length > 2 && p.path[1]!.at <= then) p.path.shift();
      if (p.path[p.path.length - 1]!.at > then) moving = true;
    }
    for (const fn of this.#peerListeners) fn();
    if (moving) this.#peerFrame = requestAnimationFrame(() => this.#animatePeers());
  }

  setDark(dark: boolean) {
    this.#dark = dark;
    this.#repaint();
  }

  pickColor(next: ColorName) {
    if (this.color === next) return;
    this.color = next;
    this.#emit('color_changed', { color: next });
  }

  pickWidth(next: number) {
    if (this.width === next) return;
    this.width = next;
    this.#emit('width_changed', { width: next });
  }

  /** Starts a stroke at the pointer, for a key held down, if the pointer is over the canvas and nothing is drawing. */
  press() {
    if (this.#pen.over && !this.#pen.drawing && this.loaded) this.#begin('key');
  }

  release() {
    if (this.#pen.drawing === 'key') this.#end();
  }

  /** Clears the shared canvas for every connected visitor. */
  async clear(authHeader?: string) {
    this.#scene.apply(this.#clientId, 'canvas_cleared', {}, Date.now());
    this.#repaint();
    this.#changed();
    const headers: Record<string, string> = { 'content-type': 'application/json' };
    if (authHeader) headers.authorization = authHeader;
    try {
      return await fetch(`${this.#opts.api}/clear`, {
        method: 'POST',
        headers,
        body: JSON.stringify({ sentAt: Date.now(), clientId: this.#clientId }),
      });
    } catch {
      return undefined;
    }
  }

  destroy() {
    this.#closed = true;
    clearTimeout(this.#retry);
    clearTimeout(this.#out.timer);
    this.#events?.close();
    for (const fn of this.#cleanup) fn();
  }

  #changed() {
    this.#opts.onChange?.();
  }

  #receive(text: string) {
    let f: Frame;
    try {
      f = JSON.parse(text) as Frame;
    } catch {
      return;
    }
    // The server's clock, for how old each row already is.
    const offset = typeof f.now === 'number' ? clock() - f.now : 0;
    if (typeof f.now === 'number') {
      this.#skews.push(offset);
      if (this.#skews.length > 40) this.#skews.shift();
      this.#skew = Math.min(...this.#skews);
    }
    if (f.kind === 'status') {
      this.status = { state: 'live', pg: f.pg, kyber: f.kyber, subscribers: f.subscribers };
    } else if (f.kind === 'batch' && f.events) {
      const sentAt = f.sent?.[this.#clientId];
      const batchId = ++this.#batchSeq;
      for (const r of f.events) {
        if (r.id <= this.#lastId) continue;
        this.#lastId = r.id;
        const mine = r.client === this.#clientId;
        const rttMs =
          mine && sentAt !== undefined
            ? Math.max(1, Math.round(Date.now() - sentAt))
            : Math.max(1, Math.round(this.#serverNow() - r.at));
        this.log.push({
          id: r.id,
          batchId,
          client: r.client ?? undefined,
          type: r.type,
          data: r.data,
          txid: f.txid,
          rttMs,
        });
        // This page drew its own strokes as it sent them; another visitor's plays from when it was written.
        if (mine && r.type !== 'canvas_cleared') continue;
        const pen = this.#scene.pens.get(r.client ?? 'peer');
        const going = pen?.stroke;
        const before = going?.points[going.points.length - 1]?.t;
        const started = this.#scene.apply(r.client ?? 'peer', r.type, r.data, r.at + offset);
        if (started) started.plays = r.at;
        // Points that arrived after playback reached the stroke's last one slow its playback, so it never stops short.
        if (!started && going?.plays !== undefined && before !== undefined) {
          going.delay = replay(going.delay ?? PLAYBACK_MS, this.#serverNow() - (going.plays + before));
        }
      }
      if (this.log.length > MAX_LOG) this.log = this.log.slice(-MAX_LOG);
      this.#repaint();
    } else if (f.kind === 'cursors' && f.cursors) {
      const seen = Date.now();
      for (const [id, x, y, color, width, drawing, got, sampled] of f.cursors) {
        if (id === this.#clientId) continue;
        const peer = this.#peers.get(id) ?? { path: [], delay: PLAYBACK_MS, then: -Infinity, skews: [], color, width, drawing: false, seen };
        Object.assign(peer, { color, width, drawing: drawing === 1, seen });
        // Each position at the time its page sampled it, moved onto the server's clock.
        let at = got ?? f.now ?? this.#serverNow();
        if (typeof sampled === 'number' && got !== undefined) {
          peer.skews.push(got - sampled);
          if (peer.skews.length > 40) peer.skews.shift();
          at = sampled + Math.min(...peer.skews);
        }
        const prev = peer.path[peer.path.length - 1];
        if (prev && at <= prev.at) continue;
        // After a pause the cursor sets off from where it rested when playback reaches the move, not seconds back.
        if (prev && at - prev.at >= PAUSE_MS) prev.at = Math.min(at - 1, Math.max(prev.at, peer.then));
        else if (prev) peer.delay = replay(peer.delay, this.#serverNow() - prev.at);
        peer.path.push({ at, x, y });
        this.#peers.set(id, peer);
      }
      if (!this.#peerFrame) this.#peerFrame = requestAnimationFrame(() => this.#animatePeers());
    }
    this.#changed();
  }

  #repaint() {
    if (!this.#frame) this.#frame = requestAnimationFrame(() => this.#paint());
  }

  #paint() {
    this.#frame = 0;
    const canvas = this.#canvas;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;
    const rect = canvas.getBoundingClientRect();
    const dpr = window.devicePixelRatio || 1;
    const w = Math.max(1, Math.round(rect.width * dpr));
    const h = Math.max(1, Math.round(rect.height * dpr));
    if (canvas.width !== w || canvas.height !== h) {
      canvas.width = w;
      canvas.height = h;
    }
    this.#view = { ox: rect.width / 2, oy: rect.height / 2 };
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.clearRect(0, 0, w, h);
    ctx.setTransform(dpr, 0, 0, dpr, dpr * this.#view.ox, dpr * this.#view.oy);
    const now = Date.now();
    const fading = this.#scene.prune(now);
    const serverNow = this.#serverNow();
    let playing = false;
    for (const s of this.#scene.strokes) {
      const shown = played(s, serverNow);
      if (shown === undefined) {
        playing = true;
        continue;
      }
      if (shown !== s.points) playing = true;
      else if (s.plays !== undefined && s.ended) s.plays = undefined;
      paintStroke(ctx, this.#shaped, s, shown, this.#dark, now - s.born, alphaAt(s, now));
    }
    forgetUnpainted(this.#shaped);
    ctx.globalAlpha = 1;
    const empty = this.#scene.strokes.length === 0;
    if (empty !== this.empty) {
      this.empty = empty;
      this.#changed();
    }
    if (fading || playing) this.#frame = requestAnimationFrame(() => this.#paint());
  }

  async #flush() {
    const o = this.#out;
    if (o.sending || o.queue.length === 0 || o.timer) return;
    const wait = o.last + SEND_EVERY_MS - Date.now();
    if (wait > 0) {
      o.timer = window.setTimeout(() => {
        o.timer = 0;
        void this.#flush();
      }, wait);
      return;
    }
    o.sending = true;
    o.last = Date.now();
    const events = o.queue;
    o.queue = [];
    try {
      await fetch(`${this.#opts.api}/events`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ events, sentAt: Date.now(), clientId: this.#clientId }),
      });
    } catch {
      // the stream's status says the server is gone
    }
    o.sending = false;
    void this.#flush();
  }

  #send(type: string, data: EventData) {
    this.#out.queue.push({ type, data });
    void this.#flush();
  }

  /** Draws an event of this page's own at once, and sends it. */
  #emit(type: DrawEventType, data: EventData) {
    this.#scene.apply(this.#clientId, type, data, Date.now());
    this.#repaint();
    this.#send(type, data);
    this.#changed();
  }

  #at(e: PointerEvent) {
    const r = this.#canvas.getBoundingClientRect();
    return { x: e.clientX - r.left, y: e.clientY - r.top };
  }

  #moveTo(screen: { x: number; y: number }, stamp: number) {
    const p = this.#pen;
    const v = this.#view;
    const clamp = (n: number) => Math.round(Math.min(EXTENT, Math.max(-EXTENT, n)));
    p.screen = screen;
    p.world = { x: clamp(screen.x - v.ox), y: clamp(screen.y - v.oy) };
    p.stamp = stamp;
    if (p.drawing && !p.dragging && Math.hypot(screen.x - p.downScreen.x, screen.y - p.downScreen.y) >= DRAG_AFTER_PX) {
      p.dragging = true;
      p.lastPoint = stamp;
    } else if (p.dragging && stamp - p.lastPoint >= MOVE_EVERY_MS) {
      // On a fixed grid, so points are MOVE_EVERY_MS apart on average, as other pages time them.
      p.lastPoint = Math.max(p.lastPoint + MOVE_EVERY_MS, stamp - MOVE_EVERY_MS);
      this.#emit('drag_moved', { ...p.world });
      this.#retime();
    } else if (p.dragging) {
      // Drawn here at once and sent at the next MOVE_EVERY_MS, so other pages get 30 points a second.
      const own = this.#scene.pens.get(this.#clientId)?.stroke;
      const last = own?.points[own.points.length - 1];
      if (own && (last?.x !== p.world.x || last?.y !== p.world.y)) own.points.push({ ...p.world, t: stamp - p.started });
      this.#repaint();
    }
    if (stamp - p.lastCursor >= CURSOR_EVERY_MS) {
      p.lastCursor = stamp;
      this.#send('cursor_moved', { ...p.world, t: Math.round(stamp) });
    }
  }

  /** This page's points are timed as drawn, not MOVE_EVERY_MS apart, since it keeps every sample between sends. */
  #retime(stroke = this.#scene.pens.get(this.#clientId)?.stroke) {
    const last = stroke?.points[stroke.points.length - 1];
    if (last && stroke.points.length > 1) last.t = this.#pen.stamp - this.#pen.started;
  }

  /** A press starts a stroke at once, so every page and live query sees the pen go down. */
  #begin(by: 'pointer' | 'key') {
    const p = this.#pen;
    Object.assign(p, { drawing: by, dragging: false, down: { ...p.world }, downScreen: { ...p.screen }, started: p.stamp });
    this.#emit('drag_started', { ...p.down, color: this.color, width: this.width });
  }

  /** A press that moved DRAG_AFTER_PX ends where the pointer is; one that didn't, where it went down, as a dot. */
  #end() {
    const p = this.#pen;
    if (!p.drawing) return;
    const own = this.#scene.pens.get(this.#clientId)?.stroke;
    this.#emit('drag_ended', p.dragging ? { ...p.world } : { ...p.down });
    if (p.dragging) this.#retime(own);
    Object.assign(p, { drawing: null, dragging: false });
  }
}
