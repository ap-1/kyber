/**
 * Whether a Draw server is ready to take visitors. A started process is not enough: the server answers only once both
 * live queries are running, so this waits for its health, opens the stream and the live feed a page follows and holds
 * them for `--settle` seconds, and checks that `/` and every asset it names are the bytes of the release meant to be
 * live. A server that answers the feed's clock with 404 has no feed, as releases before it did not.
 *
 *   node probe.ts --url http://127.0.0.1:3415 [--release <dir with dist/>] [--deadline 30] [--settle 15]
 *
 * Prints what it found as JSON and exits 0 when ready, 1 when not.
 */
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { parseArgs } from 'node:util';

export interface ProbeOptions {
  url: string;
  /** A release directory: `/` and its assets must be the bytes of its `dist/`. */
  release?: string;
  /** How long the server has to answer its health check, in ms. */
  deadline?: number;
  /** How long the stream must stay open once ready, in ms. */
  settle?: number;
}

export interface ProbeResult {
  ready: boolean;
  /** Why it is not ready. */
  reason?: string;
  pg?: string;
  kyber?: string;
  /** Milliseconds from the first request to a healthy answer. */
  healthyAfter?: number;
  /** Whether the server has the live feed, which was checked. */
  feed?: boolean;
}

interface Frame {
  kind: string;
  events?: unknown[];
}

const sha256 = (data: Uint8Array | string) => createHash('sha256').update(data).digest('hex');
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

class NotReady extends Error {}
function check(ok: unknown, reason: string): asserts ok {
  if (!ok) throw new NotReady(reason);
}

async function get(url: string, ms = 5000): Promise<Response> {
  return fetch(url, { signal: AbortSignal.timeout(ms), redirect: 'manual' });
}

/** The first healthy answer from `/api/demo/health`, polled until `deadline`. */
async function healthy(base: string, deadline: number): Promise<{ pg: string; kyber: string }> {
  let last = 'no answer';
  for (;;) {
    try {
      const res = await get(`${base}/api/demo/health`, 2000);
      const body = (await res.json().catch(() => ({}))) as { ok?: boolean; pg?: string; kyber?: string };
      if (res.status === 200 && body.ok === true && body.pg && body.kyber) return { pg: body.pg, kyber: body.kyber };
      last = `health answered ${res.status} ${JSON.stringify(body).slice(0, 120)}`;
    } catch (err) {
      last = `health: ${(err as Error).cause ? String(((err as Error).cause as Error).message) : (err as Error).message}`;
    }
    check(Date.now() < deadline, last);
    await sleep(250);
  }
}

/** `/`, `/x` and each asset `/` names, compared byte for byte with the release's `dist/`. */
async function staticFiles(base: string, release: string) {
  const index = await readFile(path.join(release, 'dist', 'index.html'));
  const page = await get(`${base}/`);
  check(page.status === 200, `/ answered ${page.status}`);
  check(sha256(new Uint8Array(await page.arrayBuffer())) === sha256(index), `/ is not ${path.join(release, 'dist', 'index.html')}`);
  const share = await get(`${base}/x`);
  check(share.status === 200, `/x answered ${share.status}`);
  await share.arrayBuffer();
  const assets = [...index.toString().matchAll(/(?:src|href)="(\/assets\/[^"]+)"/g)].map((m) => m[1]!);
  check(assets.length > 0, 'index.html names no assets');
  for (const asset of assets) {
    const res = await get(`${base}${asset}`);
    check(res.status === 200, `${asset} answered ${res.status}`);
    const want = await readFile(path.join(release, 'dist', asset));
    check(sha256(new Uint8Array(await res.arrayBuffer())) === sha256(want), `${asset} is not the release's`);
  }
}

/** The stream a page opens: a replay, then a status frame, then every frame after, until it closes. */
async function openStream(base: string, signal: AbortSignal) {
  const res = await fetch(`${base}/api/demo/stream`, { signal });
  check(res.status === 200, `stream answered ${res.status}`);
  check(res.headers.get('content-type')?.startsWith('text/event-stream'), `stream is ${res.headers.get('content-type')}`);
  const frames: Frame[] = [];
  const waiters = new Set<() => void>();
  let closed: string | undefined;
  const reader = res.body!.pipeThrough(new TextDecoderStream()).getReader();
  void (async () => {
    let buffer = '';
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += value;
        let end: number;
        while ((end = buffer.indexOf('\n\n')) >= 0) {
          const line = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          if (line.startsWith('data: ')) frames.push(JSON.parse(line.slice(6)) as Frame);
        }
        for (const wake of waiters) wake();
      }
      closed = 'the server closed the stream';
    } catch (err) {
      closed = signal.aborted ? 'aborted' : `the stream failed: ${(err as Error).message}`;
    }
    for (const wake of waiters) wake();
  })();
  /** Waits until `found` holds of the frames so far, or `ms` pass. */
  const until = async (found: (frames: Frame[]) => boolean, ms: number, what: string) => {
    const deadline = Date.now() + ms;
    while (!found(frames)) {
      check(closed === undefined, `${closed} before ${what}`);
      const left = deadline - Date.now();
      check(left > 0, `no ${what} within ${ms} ms`);
      await new Promise<void>((resolve) => {
        const wake = () => {
          waiters.delete(wake);
          clearTimeout(timer);
          resolve();
        };
        const timer = setTimeout(wake, left);
        waiters.add(wake);
      });
    }
  };
  return { frames, until, closed: () => closed };
}

/**
 * The live feed a page follows: the server's clock, what a page starting on the current file reads first, and that file
 * as it is written. Undefined when the server has no feed. A file the settle outlasts must end on time with its end line.
 */
async function openFeed(base: string, signal: AbortSignal) {
  let clock: { now?: number; every?: number } = {};
  let n = 0;
  // A file is asked for by the clock, so one asked for as it turns can be a moment early.
  for (let tries = 0; ; tries++) {
    const res = await get(`${base}/api/demo/live`);
    if (res.status === 404 && tries === 0) {
      await res.arrayBuffer();
      return undefined;
    }
    check(res.status === 200, `the feed's clock answered ${res.status}`);
    clock = (await res.json().catch(() => ({}))) as typeof clock;
    check(Number.isFinite(clock.now) && Number.isFinite(clock.every) && clock.every! > 0, `the feed's clock said ${JSON.stringify(clock)}`);
    n = Math.floor(clock.now! / clock.every!);
    const start = await get(`${base}/api/demo/start/${n}.bin`);
    if (start.status === 404 && tries < 4) {
      await start.arrayBuffer();
      await sleep(250);
      continue;
    }
    check(start.status === 200, `start/${n}.bin answered ${start.status}`);
    const doc = (await start.json().catch(() => undefined)) as { lastId?: unknown } | undefined;
    check(typeof doc?.lastId === 'number', `start/${n}.bin is not where a page starts`);
    break;
  }
  const res = await fetch(`${base}/api/demo/live/${n}.bin`, { signal });
  check(res.status === 200, `live/${n}.bin answered ${res.status}`);
  const endsAt = Date.now() + (n + 1) * clock.every! - clock.now!;
  let text = '';
  let state = 'open';
  void (async () => {
    try {
      const reader = res.body!.pipeThrough(new TextDecoderStream()).getReader();
      for (let r = await reader.read(); !r.done; r = await reader.read()) text += r.value;
      state = text.includes('{"kind":"end"}') ? 'ended' : `live/${n}.bin ended without its end line`;
    } catch (err) {
      state = signal.aborted ? 'open' : `live/${n}.bin failed: ${(err as Error).message}`;
    }
  })();
  return {
    failed: () => (state === 'open' || state === 'ended' ? undefined : state),
    finish: () => {
      if (Date.now() > endsAt + 3000) check(state === 'ended', state === 'open' ? `live/${n}.bin did not end on time` : state);
    },
  };
}

export async function probe(options: ProbeOptions): Promise<ProbeResult> {
  const base = options.url.replace(/\/$/, '');
  const started = Date.now();
  const abort = new AbortController();
  const result: ProbeResult = { ready: false };
  try {
    Object.assign(result, await healthy(base, started + (options.deadline ?? 30_000)));
    result.healthyAfter = Date.now() - started;
    const stream = await openStream(base, abort.signal);
    await stream.until((frames) => frames.some((f) => f.kind === 'replay' && Array.isArray(f.events)), 5000, 'replay');
    await stream.until((frames) => frames.some((f) => f.kind === 'status'), 5000, 'status frame');
    if (options.release) await staticFiles(base, options.release);
    const feed = await openFeed(base, abort.signal);
    result.feed = feed !== undefined;
    const settleUntil = Date.now() + (options.settle ?? 0);
    for (;;) {
      check(stream.closed() === undefined, `${stream.closed()} while settling`);
      const failed = feed?.failed();
      check(failed === undefined, `${failed} while settling`);
      if (Date.now() >= settleUntil) break;
      await sleep(Math.min(250, settleUntil - Date.now()));
    }
    feed?.finish();
    await healthy(base, Date.now() + 2000);
    result.ready = true;
  } catch (err) {
    if (!(err instanceof NotReady)) throw err;
    result.reason = err.message;
  } finally {
    abort.abort();
  }
  return result;
}

if (import.meta.main) {
  const { values } = parseArgs({
    options: {
      url: { type: 'string' },
      release: { type: 'string' },
      deadline: { type: 'string', default: '30' },
      settle: { type: 'string', default: '0' },
    },
  });
  if (!values.url) {
    console.error('usage: node probe.ts --url <http://host:port> [--release <dir>] [--deadline <s>] [--settle <s>]');
    process.exit(2);
  }
  const result = await probe({
    url: values.url,
    release: values.release,
    deadline: Number(values.deadline) * 1000,
    settle: Number(values.settle) * 1000,
  });
  console.log(JSON.stringify(result));
  process.exit(result.ready ? 0 : 1);
}
