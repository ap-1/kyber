/**
 * Loops through short handwritten invitations on the shared Kyber canvas (`wss://draw.kybersql.com/api/demo/events`),
 * so visitors always see a live peer cursor writing and live rows streaming out of Postgres.
 *
 *   node examples/draw/demo-bot.ts
 *   DEMO_WS=wss://draw.kybersql.com/api/demo/events CLIENT_ID=kyber-bot node examples/draw/demo-bot.ts
 */

type Pt = [number, number];
type Cmd =
  | ['M', number, number]
  | ['L', number, number]
  | ['Q', number, number, number, number]
  | ['C', number, number, number, number, number, number];

interface Glyph {
  /** Advance width in glyph units (x-height ~0.55, cap height ~0.85). */
  w: number;
  /** Strokes in normalized glyph coordinates: y=0 top, y=0.35 x-height, y=0.85 baseline, y=1.15 descender. */
  strokes: Cmd[][];
}

// Hand-tuned single-line rounded handwritten lowercase glyphs (baseline y=0.85, x-height y=0.35, ascender y=0.05).
const GLYPHS: Record<string, Glyph> = {
  ' ': { w: 0.42, strokes: [] },
  a: {
    w: 0.64,
    strokes: [
      [
        ['M', 0.50, 0.44],
        ['C', 0.44, 0.33, 0.14, 0.34, 0.10, 0.60],
        ['C', 0.08, 0.84, 0.36, 0.90, 0.50, 0.72],
        ['L', 0.52, 0.38],
        ['C', 0.51, 0.58, 0.51, 0.76, 0.57, 0.85],
      ],
    ],
  },
  d: {
    w: 0.66,
    strokes: [
      [
        ['M', 0.50, 0.44],
        ['C', 0.42, 0.33, 0.12, 0.35, 0.10, 0.61],
        ['C', 0.08, 0.85, 0.37, 0.89, 0.51, 0.72],
      ],
      [
        ['M', 0.54, 0.06],
        ['C', 0.53, 0.34, 0.52, 0.68, 0.56, 0.85],
      ],
    ],
  },
  e: {
    w: 0.60,
    strokes: [
      [
        ['M', 0.12, 0.60],
        ['C', 0.28, 0.60, 0.52, 0.56, 0.52, 0.46],
        ['C', 0.52, 0.34, 0.22, 0.32, 0.12, 0.54],
        ['C', 0.06, 0.76, 0.28, 0.90, 0.54, 0.80],
      ],
    ],
  },
  g: {
    w: 0.64,
    strokes: [
      [
        ['M', 0.50, 0.44],
        ['C', 0.42, 0.33, 0.12, 0.35, 0.10, 0.60],
        ['C', 0.08, 0.84, 0.38, 0.88, 0.51, 0.70],
        ['L', 0.52, 0.38],
        ['C', 0.52, 0.66, 0.52, 0.96, 0.46, 1.09],
        ['C', 0.40, 1.20, 0.18, 1.20, 0.12, 1.09],
      ],
    ],
  },
  h: {
    w: 0.64,
    strokes: [
      [
        ['M', 0.14, 0.06],
        ['C', 0.13, 0.34, 0.13, 0.62, 0.14, 0.85],
      ],
      [
        ['M', 0.14, 0.56],
        ['C', 0.22, 0.35, 0.48, 0.34, 0.51, 0.54],
        ['C', 0.53, 0.66, 0.52, 0.78, 0.55, 0.85],
      ],
    ],
  },
  i: {
    w: 0.30,
    strokes: [
      [
        ['M', 0.15, 0.40],
        ['C', 0.15, 0.56, 0.14, 0.74, 0.16, 0.85],
      ],
      [
        ['M', 0.15, 0.21],
        ['L', 0.16, 0.23],
      ],
    ],
  },
  k: {
    w: 0.60,
    strokes: [
      [
        ['M', 0.14, 0.06],
        ['L', 0.14, 0.85],
      ],
      [
        ['M', 0.48, 0.39],
        ['L', 0.16, 0.62],
        ['L', 0.52, 0.85],
      ],
    ],
  },
  l: {
    w: 0.30,
    strokes: [
      [
        ['M', 0.15, 0.06],
        ['C', 0.15, 0.36, 0.14, 0.72, 0.18, 0.85],
      ],
    ],
  },
  n: {
    w: 0.64,
    strokes: [
      [
        ['M', 0.14, 0.39],
        ['L', 0.14, 0.85],
      ],
      [
        ['M', 0.14, 0.54],
        ['C', 0.22, 0.34, 0.48, 0.34, 0.51, 0.54],
        ['C', 0.53, 0.66, 0.52, 0.78, 0.55, 0.85],
      ],
    ],
  },
  o: {
    w: 0.64,
    strokes: [
      [
        ['M', 0.32, 0.37],
        ['C', 0.10, 0.37, 0.07, 0.85, 0.32, 0.85],
        ['C', 0.57, 0.85, 0.56, 0.37, 0.32, 0.37],
      ],
    ],
  },
  p: {
    w: 0.66,
    strokes: [
      [
        ['M', 0.14, 0.38],
        ['C', 0.14, 0.66, 0.14, 0.94, 0.14, 1.16],
      ],
      [
        ['M', 0.15, 0.48],
        ['C', 0.24, 0.33, 0.54, 0.35, 0.55, 0.60],
        ['C', 0.56, 0.84, 0.28, 0.90, 0.15, 0.76],
      ],
    ],
  },
  r: {
    w: 0.48,
    strokes: [
      [
        ['M', 0.14, 0.39],
        ['L', 0.14, 0.85],
      ],
      [
        ['M', 0.14, 0.55],
        ['C', 0.20, 0.38, 0.36, 0.36, 0.44, 0.42],
      ],
    ],
  },
  s: {
    w: 0.56,
    strokes: [
      [
        ['M', 0.46, 0.43],
        ['C', 0.36, 0.33, 0.12, 0.35, 0.12, 0.49],
        ['C', 0.12, 0.63, 0.48, 0.61, 0.47, 0.75],
        ['C', 0.46, 0.88, 0.20, 0.89, 0.10, 0.79],
      ],
    ],
  },
  t: {
    w: 0.46,
    strokes: [
      [
        ['M', 0.22, 0.14],
        ['C', 0.22, 0.42, 0.21, 0.72, 0.26, 0.82],
        ['Q', 0.30, 0.87, 0.39, 0.83],
      ],
      [
        ['M', 0.08, 0.39],
        ['L', 0.38, 0.38],
      ],
    ],
  },
  v: {
    w: 0.60,
    strokes: [
      [
        ['M', 0.10, 0.39],
        ['L', 0.30, 0.85],
        ['L', 0.52, 0.39],
      ],
    ],
  },
  w: {
    w: 0.84,
    strokes: [
      [
        ['M', 0.08, 0.39],
        ['L', 0.23, 0.85],
        ['L', 0.42, 0.50],
        ['L', 0.60, 0.85],
        ['L', 0.76, 0.39],
      ],
    ],
  },
  y: {
    w: 0.62,
    strokes: [
      [
        ['M', 0.10, 0.39],
        ['C', 0.14, 0.58, 0.24, 0.78, 0.32, 0.82],
      ],
      [
        ['M', 0.52, 0.39],
        ['C', 0.44, 0.66, 0.30, 0.98, 0.18, 1.15],
      ],
    ],
  },
  '!': {
    w: 0.30,
    strokes: [
      [
        ['M', 0.16, 0.09],
        ['L', 0.15, 0.64],
      ],
      [
        ['M', 0.15, 0.81],
        ['L', 0.15, 0.84],
      ],
    ],
  },
};

function evalStroke(cmds: Cmd[], stepPx: number, scale: number, ox: number, oy: number): Pt[] {
  const raw: Pt[] = [];
  let cx = 0;
  let cy = 0;
  const tx = (x: number, y: number): Pt => {
    // Gentle -5° natural handwriting slant
    const slant = (0.85 - y) * 0.09;
    return [ox + (x + slant) * scale, oy + y * scale];
  };

  for (const cmd of cmds) {
    if (cmd[0] === 'M') {
      cx = cmd[1];
      cy = cmd[2];
      raw.push(tx(cx, cy));
    } else if (cmd[0] === 'L') {
      const [x1, y1] = [cmd[1], cmd[2]];
      const n = 16;
      for (let i = 1; i <= n; i++) {
        const t = i / n;
        raw.push(tx(cx + (x1 - cx) * t, cy + (y1 - cy) * t));
      }
      cx = x1;
      cy = y1;
    } else if (cmd[0] === 'Q') {
      const [, x1, y1, x2, y2] = cmd;
      const n = 24;
      for (let i = 1; i <= n; i++) {
        const t = i / n;
        const m = 1 - t;
        const x = m * m * cx + 2 * m * t * x1 + t * t * x2;
        const y = m * m * cy + 2 * m * t * y1 + t * t * y2;
        raw.push(tx(x, y));
      }
      cx = x2;
      cy = y2;
    } else if (cmd[0] === 'C') {
      const [, x1, y1, x2, y2, x3, y3] = cmd;
      const n = 32;
      for (let i = 1; i <= n; i++) {
        const t = i / n;
        const m = 1 - t;
        const x = m * m * m * cx + 3 * m * m * t * x1 + 3 * m * t * t * x2 + t * t * t * x3;
        const y = m * m * m * cy + 3 * m * m * t * y1 + 3 * m * t * t * y2 + t * t * t * y3;
        raw.push(tx(x, y));
      }
      cx = x3;
      cy = y3;
    }
  }

  if (raw.length <= 2) return raw;

  // Resample by arc length so pen speed stays even and smooth
  const out: Pt[] = [raw[0]!];
  let acc = 0;
  for (let i = 1; i < raw.length; i++) {
    const [x0, y0] = raw[i - 1]!;
    const [x1, y1] = raw[i]!;
    const d = Math.hypot(x1 - x0, y1 - y0);
    acc += d;
    if (acc >= stepPx || i === raw.length - 1) {
      out.push([Math.round(x1), Math.round(y1)]);
      acc = 0;
    }
  }
  return out;
}

export function layoutPhrase(text: string, scale = 46, centerY = 0, stepPx = 6): Pt[][] {
  const chars = [...text.toLowerCase()];
  let totalW = 0;
  for (const ch of chars) totalW += (GLYPHS[ch]?.w ?? 0.42) * scale;

  let cursorX = -totalW / 2;
  const topY = centerY - 0.55 * scale;
  const strokes: Pt[][] = [];

  for (const ch of chars) {
    const g = GLYPHS[ch];
    if (!g) {
      cursorX += 0.42 * scale;
      continue;
    }
    for (const s of g.strokes) {
      const pts = evalStroke(s, stepPx, scale, cursorX, topY);
      if (pts.length > 0) strokes.push(pts);
    }
    cursorX += g.w * scale;
  }
  return strokes;
}

const PHRASES: Array<{ text: string; color: string; width: number; scale: number; y: number }> = [
  { text: 'draw here!', color: 'purple', width: 4, scale: 42, y: -108 },
  { text: 'live in postgres', color: 'blue', width: 4, scale: 36, y: -36 },
  { text: 'say hi!', color: 'orange', width: 4, scale: 44, y: 36 },
  { text: 'try drawing!', color: 'green', width: 4, scale: 38, y: 108 },
];

const WS_URL = process.env.DEMO_WS ?? 'wss://draw.kybersql.com/api/demo/events';
const CLIENT_ID = process.env.CLIENT_ID ?? 'kyber-bot';
// 4 non-overlapping bands × (~4.5s write + 11.5s pause) ≈ 64s cycle > 60s stroke lifetime, so phrases never collide.
const PAUSE_MS = Number(process.env.PAUSE_MS ?? 11_500);
const FRAME_MS = 32;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const clock = () => Math.round((performance.timeOrigin + performance.now()) * 10) / 10;

async function openSocket(): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(WS_URL);
    const onOpen = () => {
      ws.removeEventListener('error', onErr);
      resolve(ws);
    };
    const onErr = (err: Event) => {
      ws.removeEventListener('open', onOpen);
      reject(err);
    };
    ws.addEventListener('open', onOpen, { once: true });
    ws.addEventListener('error', onErr, { once: true });
  });
}

function send(ws: WebSocket, events: Array<{ type: string; data: Record<string, unknown> }>) {
  if (ws.readyState !== WebSocket.OPEN) throw new Error('socket closed');
  ws.send(JSON.stringify({ clientId: CLIENT_ID, sentAt: Date.now(), events }));
}

async function glideTo(ws: WebSocket, from: Pt, to: Pt, steps = 8) {
  for (let i = 1; i <= steps; i++) {
    const u = i / steps;
    const ease = u * u * (3 - 2 * u);
    const x = Math.round(from[0] + (to[0] - from[0]) * ease);
    const y = Math.round(from[1] + (to[1] - from[1]) * ease);
    send(ws, [{ type: 'cursor_moved', data: { x, y, t: clock() } }]);
    await sleep(FRAME_MS);
  }
}

async function writePhrase(ws: WebSocket, spec: (typeof PHRASES)[number], lastPos: Pt): Promise<Pt> {
  const strokes = layoutPhrase(spec.text, spec.scale, spec.y, 6);
  if (strokes.length === 0) return lastPos;

  send(ws, [
    { type: 'color_changed', data: { color: spec.color } },
    { type: 'width_changed', data: { width: spec.width } },
  ]);
  await sleep(120);

  let pos = lastPos;
  for (const pts of strokes) {
    const first = pts[0]!;
    const dist = Math.hypot(first[0] - pos[0], first[1] - pos[1]);
    await glideTo(ws, pos, first, Math.max(4, Math.min(12, Math.round(dist / 18))));

    const t0 = clock();
    send(ws, [
      { type: 'cursor_moved', data: { x: first[0], y: first[1], t: t0 } },
      {
        type: 'drag_started',
        data: { x: first[0], y: first[1], color: spec.color, width: spec.width, t: t0 },
      },
    ]);
    await sleep(FRAME_MS);

    for (let i = 1; i < pts.length; i++) {
      const [x, y] = pts[i]!;
      const ti = clock();
      send(ws, [
        { type: 'cursor_moved', data: { x, y, t: ti } },
        { type: 'drag_moved', data: { x, y, t: ti } },
      ]);
      await sleep(FRAME_MS);
    }

    const last = pts[pts.length - 1]!;
    const te = clock();
    send(ws, [
      { type: 'cursor_moved', data: { x: last[0], y: last[1], t: te } },
      { type: 'drag_ended', data: { x: last[0], y: last[1], t: te } },
    ]);
    pos = last;
    // Wait past at least two 50ms server flushes so the ended stroke commits cleanly before starting the next.
    await sleep(140);
  }

  return pos;
}

async function run() {
  let idx = 0;
  let pos: Pt = [-120, 0];
  let backoff = 1000;

  // eslint-disable-next-line no-constant-condition
  while (true) {
    let ws: WebSocket | null = null;
    try {
      ws = await openSocket();
      backoff = 1000;
      console.log(`[${CLIENT_ID}] connected to ${WS_URL}`);

      while (ws.readyState === WebSocket.OPEN) {
        const spec = PHRASES[idx % PHRASES.length]!;
        idx++;
        console.log(`[${CLIENT_ID}] writing "${spec.text}" (${spec.color})`);
        pos = await writePhrase(ws, spec, pos);

        // Rest briefly near the end of the phrase so the cursor stays visible for a moment, then pause cleanly
        await sleep(PAUSE_MS);
      }
    } catch (err) {
      console.error(`[${CLIENT_ID}] socket error:`, err instanceof Error ? err.message : err);
    } finally {
      try {
        ws?.close();
      } catch {
        // ignore
      }
    }
    await sleep(backoff);
    backoff = Math.min(15_000, backoff * 2);
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  void run();
}
