/**
 * Loops through playful multi-color doodles on the shared Kyber canvas (`wss://draw.kybersql.com/api/demo/events`),
 * so visitors always see a live peer cursor sketching and live rows streaming out of Postgres.
 *
 *   node examples/draw/demo-bot.ts
 *   DEMO_WS=wss://draw.kybersql.com/api/demo/events CLIENT_ID=kyber-bot node examples/draw/demo-bot.ts
 */

type Pt = [number, number];
type ColorName = 'ink' | 'brown' | 'red' | 'orange' | 'green' | 'blue' | 'purple';
type Cmd =
  | ['M', number, number]
  | ['L', number, number]
  | ['Q', number, number, number, number]
  | ['C', number, number, number, number, number, number]
  | ['ARC', number, number, number, number, number, number];

interface DoodleStroke {
  color: ColorName;
  width: number;
  cmds: Cmd[];
}

interface Doodle {
  name: string;
  ox: number;
  oy: number;
  scale: number;
  strokes: DoodleStroke[];
}

function sampleCmds(cmds: Cmd[], stepPx: number, ox: number, oy: number, scale: number): Pt[] {
  const raw: Pt[] = [];
  let cx = 0;
  let cy = 0;
  const tx = (x: number, y: number): Pt => [ox + x * scale, oy + y * scale];

  for (const c of cmds) {
    if (c[0] === 'M') {
      cx = c[1];
      cy = c[2];
      raw.push(tx(cx, cy));
    } else if (c[0] === 'L') {
      const n = 16;
      for (let i = 1; i <= n; i++) {
        const t = i / n;
        raw.push(tx(cx + (c[1] - cx) * t, cy + (c[2] - cy) * t));
      }
      cx = c[1];
      cy = c[2];
    } else if (c[0] === 'Q') {
      const [, x1, y1, x2, y2] = c;
      const n = 24;
      for (let i = 1; i <= n; i++) {
        const t = i / n;
        const m = 1 - t;
        raw.push(tx(m * m * cx + 2 * m * t * x1 + t * t * x2, m * m * cy + 2 * m * t * y1 + t * t * y2));
      }
      cx = x2;
      cy = y2;
    } else if (c[0] === 'C') {
      const [, x1, y1, x2, y2, x3, y3] = c;
      const n = 32;
      for (let i = 1; i <= n; i++) {
        const t = i / n;
        const m = 1 - t;
        raw.push(
          tx(
            m * m * m * cx + 3 * m * m * t * x1 + 3 * m * t * t * x2 + t * t * t * x3,
            m * m * m * cy + 3 * m * m * t * y1 + 3 * m * t * t * y2 + t * t * t * y3,
          ),
        );
      }
      cx = x3;
      cy = y3;
    } else if (c[0] === 'ARC') {
      const [, ax, ay, rx, ry, a0, a1] = c;
      const n = 32;
      for (let i = 0; i <= n; i++) {
        const a = a0 + (a1 - a0) * (i / n);
        const x = ax + Math.cos(a) * rx;
        const y = ay + Math.sin(a) * ry;
        raw.push(tx(x, y));
        cx = x;
        cy = y;
      }
    }
  }

  if (raw.length <= 2) return raw.map(([x, y]) => [Math.round(x), Math.round(y)]);

  const out: Pt[] = [[Math.round(raw[0]![0]), Math.round(raw[0]![1])]];
  let acc = 0;
  for (let i = 1; i < raw.length; i++) {
    acc += Math.hypot(raw[i]![0] - raw[i - 1]![0], raw[i]![1] - raw[i - 1]![1]);
    if (acc >= stepPx || i === raw.length - 1) {
      out.push([Math.round(raw[i]![0]), Math.round(raw[i]![1])]);
      acc = 0;
    }
  }
  return out;
}

const DOODLES: Doodle[] = [
  {
    name: 'postgres elephant',
    ox: -295,
    oy: -102,
    scale: 0.88,
    strokes: [
      {
        color: 'blue',
        width: 5,
        cmds: [
          ['M', -32, 10],
          ['C', -36, -24, -10, -38, 14, -32],
          ['C', 34, -26, 36, -6, 34, 8],
          ['C', 32, 22, 42, 26, 48, 16],
          ['C', 52, 8, 44, 2, 40, 10],
        ],
      },
      {
        color: 'blue',
        width: 5,
        cmds: [
          ['M', -30, 14],
          ['C', -24, 34, 8, 36, 22, 22],
        ],
      },
      {
        color: 'blue',
        width: 5,
        cmds: [
          ['M', -24, -16],
          ['C', -56, -26, -62, 16, -34, 22],
          ['C', -24, 24, -18, 12, -20, 0],
        ],
      },
      { color: 'ink', width: 6, cmds: [['M', 12, -10], ['L', 13, -9]] },
      { color: 'ink', width: 3, cmds: [['M', 16, 4], ['Q', 22, 10, 28, 4]] },
      {
        color: 'purple',
        width: 4,
        cmds: [
          ['M', 58, -8],
          ['C', 58, -18, 44, -18, 44, -8],
          ['C', 44, 0, 58, 10, 58, 12],
          ['C', 58, 10, 72, 0, 72, -8],
          ['C', 72, -18, 58, -18, 58, -8],
        ],
      },
    ],
  },
  {
    name: 'paper airplane',
    ox: 15,
    oy: -115,
    scale: 0.9,
    strokes: [
      {
        color: 'purple',
        width: 3,
        cmds: [
          ['M', -72, 24],
          ['C', -46, 28, -22, 14, -22, -4],
          ['C', -22, -18, -42, -18, -40, 0],
          ['C', -38, 18, -10, 16, 12, 4],
        ],
      },
      {
        color: 'blue',
        width: 4,
        cmds: [
          ['M', 18, -2],
          ['L', 76, -22],
          ['L', 44, 18],
          ['L', 36, 2],
          ['L', 18, -2],
        ],
      },
      {
        color: 'blue',
        width: 3,
        cmds: [
          ['M', 76, -22],
          ['L', 36, 2],
        ],
      },
    ],
  },
  {
    name: 'doodle cat',
    ox: 295,
    oy: -100,
    scale: 0.88,
    strokes: [
      {
        color: 'orange',
        width: 5,
        cmds: [
          ['M', -32, -8],
          ['L', -34, -36],
          ['L', -12, -22],
          ['Q', 0, -26, 12, -22],
          ['L', 34, -36],
          ['L', 32, -8],
          ['C', 40, 16, 22, 32, 0, 32],
          ['C', -22, 32, -40, 16, -32, -8],
        ],
      },
      { color: 'ink', width: 5, cmds: [['M', -13, -4], ['L', -12, -3]] },
      { color: 'ink', width: 5, cmds: [['M', 13, -4], ['L', 14, -3]] },
      {
        color: 'red',
        width: 3,
        cmds: [
          ['M', -10, 8],
          ['Q', -5, 16, 0, 8],
          ['Q', 5, 16, 10, 8],
        ],
      },
      { color: 'orange', width: 3, cmds: [['M', -24, 4], ['L', -46, 0]] },
      { color: 'orange', width: 3, cmds: [['M', -24, 12], ['L', -45, 16]] },
      { color: 'orange', width: 3, cmds: [['M', 24, 4], ['L', 46, 0]] },
      { color: 'orange', width: 3, cmds: [['M', 24, 12], ['L', 45, 16]] },
    ],
  },
  {
    name: 'steaming mug',
    ox: -295,
    oy: 102,
    scale: 0.88,
    strokes: [
      {
        color: 'brown',
        width: 5,
        cmds: [
          ['M', -26, -12],
          ['L', -22, 26],
          ['Q', 0, 34, 22, 26],
          ['L', 26, -12],
          ['Q', 0, -18, -26, -12],
        ],
      },
      {
        color: 'brown',
        width: 4,
        cmds: [
          ['M', -26, -12],
          ['Q', 0, -6, 26, -12],
        ],
      },
      {
        color: 'brown',
        width: 5,
        cmds: [
          ['M', 25, -4],
          ['C', 46, -6, 46, 20, 23, 18],
        ],
      },
      {
        color: 'purple',
        width: 3,
        cmds: [
          ['M', -8, -22],
          ['C', -14, -32, -2, -38, -8, -48],
        ],
      },
      {
        color: 'orange',
        width: 3,
        cmds: [
          ['M', 8, -22],
          ['C', 2, -32, 14, -38, 8, -48],
        ],
      },
    ],
  },
  {
    name: 'sprouting flower',
    ox: 10,
    oy: 112,
    scale: 0.88,
    strokes: [
      {
        color: 'green',
        width: 4,
        cmds: [
          ['M', 0, 36],
          ['Q', -4, 14, 0, -4],
        ],
      },
      {
        color: 'green',
        width: 4,
        cmds: [
          ['M', -2, 22],
          ['C', -24, 22, -26, 4, -4, 12],
        ],
      },
      {
        color: 'green',
        width: 4,
        cmds: [
          ['M', -1, 16],
          ['C', 22, 16, 24, -2, 2, 8],
        ],
      },
      ...[0, 1, 2, 3, 4].map(
        (k): DoodleStroke => {
          const a = (k * Math.PI * 2) / 5 - Math.PI / 2;
          return {
            color: k % 2 === 0 ? 'purple' : 'red',
            width: 5,
            cmds: [['ARC', Math.cos(a) * 18, -16 + Math.sin(a) * 18, 9, 9, 0, Math.PI * 2]],
          };
        },
      ),
      { color: 'orange', width: 8, cmds: [['ARC', 0, -16, 5, 5, 0, Math.PI * 2]] },
    ],
  },
  {
    name: 'sun & cloud',
    ox: 295,
    oy: 102,
    scale: 0.88,
    strokes: [
      { color: 'orange', width: 5, cmds: [['ARC', -14, -14, 15, 15, 0, Math.PI * 2]] },
      ...[0, 1, 2, 3, 4, 5].map(
        (k): DoodleStroke => {
          const a = -Math.PI * 0.95 + k * 0.42;
          return {
            color: 'orange',
            width: 3,
            cmds: [
              ['M', -14 + Math.cos(a) * 21, -14 + Math.sin(a) * 21],
              ['L', -14 + Math.cos(a) * 29, -14 + Math.sin(a) * 29],
            ],
          };
        },
      ),
      {
        color: 'blue',
        width: 5,
        cmds: [
          ['M', -22, 24],
          ['L', 34, 24],
          ['C', 48, 24, 50, 4, 34, 2],
          ['C', 32, -16, 6, -18, 0, -2],
          ['C', -14, -10, -28, 2, -22, 24],
        ],
      },
    ],
  },
];

const WS_URL = process.env.DEMO_WS ?? 'wss://draw.kybersql.com/api/demo/events';
const CLIENT_ID = process.env.CLIENT_ID ?? 'kyber-bot';
// Leisurely pace (~7s sketch + 24s pause) leaves only ~2 small doodles visible at a time and keeps the center free.
const PAUSE_MS = Number(process.env.PAUSE_MS ?? 24_000);
const FRAME_MS = 42;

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

async function sketchDoodle(ws: WebSocket, doodle: Doodle, lastPos: Pt): Promise<Pt> {
  // Slight organic offset each round so repeated sketches feel hand-placed
  const jx = Math.round((Math.random() - 0.5) * 28);
  const jy = Math.round((Math.random() - 0.5) * 18);

  let pos = lastPos;
  let curColor: ColorName | null = null;
  let curWidth: number | null = null;

  for (const s of doodle.strokes) {
    const pts = sampleCmds(s.cmds, 6, doodle.ox + jx, doodle.oy + jy, doodle.scale);
    if (pts.length === 0) continue;

    if (s.color !== curColor || s.width !== curWidth) {
      const updates: Array<{ type: string; data: Record<string, unknown> }> = [];
      if (s.color !== curColor) updates.push({ type: 'color_changed', data: { color: s.color } });
      if (s.width !== curWidth) updates.push({ type: 'width_changed', data: { width: s.width } });
      send(ws, updates);
      curColor = s.color;
      curWidth = s.width;
      await sleep(70);
    }

    const first = pts[0]!;
    const dist = Math.hypot(first[0] - pos[0], first[1] - pos[1]);
    await glideTo(ws, pos, first, Math.max(4, Math.min(12, Math.round(dist / 22))));

    const t0 = clock();
    send(ws, [
      { type: 'cursor_moved', data: { x: first[0], y: first[1], t: t0 } },
      {
        type: 'drag_started',
        data: { x: first[0], y: first[1], color: s.color, width: s.width, t: t0 },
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
    // Wait past two 50ms server flushes so each stroke commits cleanly before starting the next.
    await sleep(140);
  }

  return pos;
}

async function run() {
  let idx = 0;
  let pos: Pt = [-200, -80];
  let backoff = 1000;

  // eslint-disable-next-line no-constant-condition
  while (true) {
    let ws: WebSocket | null = null;
    try {
      ws = await openSocket();
      backoff = 1000;
      console.log(`[${CLIENT_ID}] connected to ${WS_URL}`);

      while (ws.readyState === WebSocket.OPEN) {
        const doodle = DOODLES[idx % DOODLES.length]!;
        idx++;
        console.log(`[${CLIENT_ID}] sketching "${doodle.name}"`);
        pos = await sketchDoodle(ws, doodle, pos);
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
