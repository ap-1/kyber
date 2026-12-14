# Presence, live cursors, and multiplayer drawing

Reference architecture for smooth 60 Hz cursors and shared drawing through Postgres, adapted from [draw.kybersql.com](https://draw.kybersql.com).

## Contents

- [Architecture](#architecture)
- [Schema and tracked unlogged table](#schema-and-tracked-unlogged-table)
- [Upstream WebSocket](#upstream-websocket)
- [Client timestamps and rolling trail](#client-timestamps-and-rolling-trail)
- [Batched server flush](#batched-server-flush)
- [Watching and fan-out](#watching-and-fan-out)
- [Adaptive smooth playback](#adaptive-smooth-playback)
- [Production measurements](#production-measurements)
- [Scale ceiling and cleanup](#scale-ceiling-and-cleanup)

## Architecture

The reference implementation is [`examples/draw`](https://github.com/reylosql/kyber/tree/main/examples/draw), running live at [draw.kybersql.com](https://draw.kybersql.com). Each browser sends its pointer events upstream over a single WebSocket. On a 30–50 ms timer (50 ms in `draw`), the server upserts all active visitors into Postgres in one statement, and two shared live queries (`cursors` and `strokes`) fan each commit out over SSE or WebSockets.

Smooth 60 Hz cursor playback through Postgres relies on:

1. **One upstream WebSocket:** Pointer batches go out about once per frame (16 ms) with HTTP POST fallback while disconnected.
2. **Client-sampled timestamps:** Every sample carries `performance.timeOrigin + e.timeStamp` end to end.
3. **A rolling ~300 ms `trail` column:** Each row carries recent positions so coalesced commits never drop intermediate points.
4. **One batched upsert every 30–50 ms:** Dirty visitors write together into a tracked unlogged table (`kyber.track`).
5. **Adaptive delayed playback:** Viewers follow each peer on a cubic Hermite curve at ±12% max pace adjustment, with active ink tied to the same cursor clock.

## Schema and tracked unlogged table

Keep disposable cursors in a tracked `UNLOGGED` table and finished strokes in a logged table. The schema below is adapted from [draw's server](https://github.com/reylosql/kyber/blob/main/examples/draw/server.ts), with `t` widened to `double precision` to preserve sub-millisecond timestamps:

```sql
CREATE UNLOGGED TABLE IF NOT EXISTS cursors (
  client text PRIMARY KEY,
  x int NOT NULL,
  y int NOT NULL,
  t double precision,
  color text NOT NULL,
  width int NOT NULL,
  no bigint NOT NULL,
  stroke jsonb,
  trail jsonb,
  at timestamptz NOT NULL DEFAULT clock_timestamp()
);

SELECT kyber.track('cursors');

CREATE TABLE IF NOT EXISTS strokes (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  client text NOT NULL,
  no bigint NOT NULL,
  color text NOT NULL,
  width int NOT NULL,
  points jsonb NOT NULL,
  at timestamptz NOT NULL DEFAULT clock_timestamp()
);
```

Preload `kyber` (`shared_preload_libraries = 'kyber'`) so commits touching only tracked unlogged tables return without waiting for disk and match row by row in shared memory.

Postgres cannot read unlogged tables on a standby. If your app uses `watchUrl`, keep `kyber.worker = on` on the primary and open a primary client for `cursors`. Behind a proxy advertising `kyber.live = routed`, `kybersql` routes unlogged watches to the primary automatically.

## Upstream WebSocket

Send pointer batches as ordered messages on one persistent WebSocket (about once a frame, `16 ms`) with `fetch` POST (`50 ms`) only while disconnected. Hold the live socket on a mutable container (`out.ws`) so reconnects swap sockets without leaving trailing timers on a closed one:

```ts
// browser: send queued pointer events ~once a frame over one WebSocket
const SOCKET_EVERY_MS = 16;
const POST_FALLBACK_MS = 50;

interface Outbox {
  ws?: WebSocket;
  queue: PointerMsg[];
  last: number;
  sending: boolean;
  timer: number;
}

function flushOutbound(out: Outbox) {
  if (out.sending || out.queue.length === 0 || out.timer) return;
  const open = out.ws?.readyState === WebSocket.OPEN ? out.ws : undefined;
  const wait = out.last + (open ? SOCKET_EVERY_MS : POST_FALLBACK_MS) - Date.now();
  if (wait > 0) {
    out.timer = window.setTimeout(() => {
      out.timer = 0;
      flushOutbound(out);
    }, wait);
    return;
  }

  out.last = Date.now();
  const payload = JSON.stringify({ clientId, sentAt: Date.now(), events: out.queue.splice(0) });
  if (open) {
    open.send(payload);
    return;
  }
  out.sending = true;
  fetch("/api/events", { method: "POST", headers: { "content-type": "application/json" }, body: payload })
    .catch(() => {})
    .finally(() => {
      out.sending = false;
      flushOutbound(out);
    });
}
```

- Reconnect the socket ~1.5 s after `close`, call `flushOutbound(out)` on `open`, and schedule a 15 ms trailing `pointermove` timer so the final resting point always goes out.
- Enforce per-IP connection caps, payload size limits (such as `64 KB`), and token-bucket rate limits on the server before queuing into memory.

Avoid sending one HTTP POST per batch. Measured through Cloudflare's tunnel on production, separate POST requests took 60–230 ms unevenly, capping a page posting one at a time at one batch every ~140 ms and forcing viewers to buffer past the worst spike.

## Client timestamps and rolling trail

Read every coalesced browser sample and stamp it on a monotonic sub-millisecond clock (`performance.timeOrigin + e.timeStamp`, rounded to 0.1 ms):

```ts
function sampled(timeStamp: number): number {
  return Math.round((performance.timeOrigin + timeStamp) * 10) / 10;
}

canvas.addEventListener("pointermove", (e) => {
  for (const s of e.getCoalescedEvents?.() ?? [e]) {
    recordPoint(s.clientX, s.clientY, sampled(s.timeStamp));
  }
});
```

On the server, keep the last ~300 ms of `[x, y, t]` samples (capped at 120) per visitor and write that array into `cursors.trail` on each flush. Because a live query delivers the newest row of a burst of commits, carrying the last 300 ms ensures viewers never lose intermediate positions when commits coalesce. When broadcasting from the live query, track the newest relayed `t` per visitor, slice only unseen samples (`t > lastRelayed`), and encode each point's time as a relative offset `dt` from the frame's `t` (`Math.round((at - t) * 10) / 10`) to trim wire bytes.

## Batched server flush

Flush every dirty visitor and every newly finished stroke in one SQL statement on a 30–50 ms timer (`setInterval` guarded by a `flushing` flag), and relay each commit as it lands rather than adding a second relay timer. Keep dirty visitors in a `Map` keyed by `client` so each visitor appears at most once per statement (duplicate keys fail `ON CONFLICT (client) DO UPDATE` with Postgres `ERROR 21000`), catch errors so a transient failure does not crash the timer, and return early when nothing changed:

```ts
const FLUSH_EVERY_MS = 50; // draw's choice: 20 Hz; use 30 ms for ~16 ms lower lag at ~40% more commits/bytes
const TRAIL_MS = 300;
const dirtyCursors = new Map<string, CursorWrite>();

async function flush() {
  if (flushing || (dirtyCursors.size === 0 && finishedStrokes.length === 0)) return;
  const cursorsToWrite = [...dirtyCursors.values()];
  dirtyCursors.clear();
  const strokesToWrite = finishedStrokes.splice(0);
  flushing = true;
  try {
    await sql`
      with moved as (
        insert into cursors (client, x, y, t, color, width, no, stroke, trail)
        select client, x, y, t, color, width, no, stroke, trail
        from jsonb_to_recordset(${sql.json(cursorsToWrite)})
          as c(client text, x int, y int, t float8, color text, width int, no bigint, stroke jsonb, trail jsonb)
        on conflict (client) do update set
          x = excluded.x, y = excluded.y, t = excluded.t, color = excluded.color, width = excluded.width,
          no = excluded.no, stroke = excluded.stroke, trail = excluded.trail, at = clock_timestamp()
      )
      insert into strokes (client, no, color, width, points)
      select client, no, color, width, points
      from jsonb_to_recordset(${sql.json(strokesToWrite)})
        as s(client text, no bigint, color text, width int, points jsonb)
    `;
  } catch (err) {
    console.error("flush failed:", err);
  } finally {
    flushing = false;
  }
}
```

Batching every dirty visitor into one statement every 30–50 ms caps commit rate at 20–33 commits/s regardless of room size. On production, tightening the flush timer from 30 ms to 16 ms measured no visible improvement because network jitter dominates below 30 ms, while relaxing from 30 ms to 50 ms cut commits and viewer bandwidth by 40% for ~16 ms more lag. Stacking a separate 50 ms relay timer on top of a 30 ms flush added ~26 ms of lag with two waits instead of one.

## Watching and fan-out

Open one watch per table (`cursors` and `strokes`) at startup, seed your in-memory replay buffer from `strokes.data` and `cursors.data`, and broadcast each commit's batch to connected clients inside `try/catch`:

```ts
const cursors = await sql<CursorRow[]>`
  select client, x, y, t, color, width, no, stroke, trail,
         (extract(epoch from at) * 1000)::float8 as at
  from cursors
  order by client
`.watch({ key: (r) => r.client });

const strokes = await sql<StrokeRow[]>`
  select id, client, no, color, width, points,
         (extract(epoch from at) * 1000)::float8 as at
  from strokes
  order by id
`.watch({ key: (r) => r.id });

// run cursors.batches() and strokes.batches() in separate try/catch loops
try {
  for await (const batch of cursors.batches()) {
    const movedRows: CursorRow[] = [];
    const gone: string[] = [];
    for (const e of batch.events) {
      if (e.kind === "removed") {
        relayed.delete(e.row.client);
        gone.push(e.row.client);
        continue;
      }
      movedRows.push(e.row);
    }
    const moved: CursorTuple[] = movedRows
      .sort((a, b) => b.at - a.at)
      .slice(0, 64)
      .map((c) => {
        const after = relayed.get(c.client) ?? -Infinity;
        const fresh = (c.trail ?? []).filter(([, , t]) => t > after);
        if (fresh.length > 0) relayed.set(c.client, fresh.at(-1)![2]);
        const t = c.t;
        const trail = t === null ? [] : fresh.map(([x, y, at]) => [x, y, Math.round((at - t) * 10) / 10]);
        return [c.client, c.x, c.y, c.color, c.width, c.stroke ? 1 : 0, t, trail];
      });
    if (moved.length > 0 || gone.length > 0) {
      broadcast({ kind: "cursors", now: Date.now(), cursors: moved, removed: gone });
    }
  }
} catch (err) {
  console.error("cursors watch ended:", err);
  process.exit(1); // let supervisor restart and rebuild state from Postgres
}
```

Server and browser wiring details from the draw app:

- **Stroke handoff:** Give each stroke a monotonic `no` (`Math.max(lastNo + 1, Date.now() * 1000)`). Track how many points of each `no` have gone out so `cursors` emits live increments, `strokes` emits remaining tail points plus `drag_ended`, and duplicates (`no <= ended.get(client)`) are ignored. Hold quick strokes that end before a flush in `cursors` for one flush before moving them to `strokes`, so live queries observe both start and finish.
- **Initial replay and reconnect:** Serve a cached JSON replay (`/replay`, carrying `{ now, lastId, events }`) on load, then stream from `/stream?since=<lastId>` so reconnecting tabs catch up without gaps.
- **Echo suppression and stale sweep:** Render the local user's own strokes immediately on input and skip incoming frames where `client === myClientId`. Drop cursors on `removed` and sweep peers unseen for ~4.5 s (`CURSOR_TTL_MS`), so a restart or unlogged crash leaves no frozen cursors behind.
- **Backpressure:** Sort and cap per-frame cursors (such as the 64 most recently moved) and disconnect sockets whose write buffer exceeds a fixed limit (such as `64 KB`).

## Adaptive smooth playback

Playing received positions immediately causes stop-start jumps whenever network batches bunch together. Play each peer slightly behind their sampled clock instead:

1. **Clock offset:** Reconstruct each sample's timestamp (`t + dt`) and record `arrived - sampleT` over a 5 s rolling window (`DELAY_MEMORY_MS = 5000`), where `arrived = performance.timeOrigin + performance.now()`. The minimum value estimates clock skew plus the fastest one-way trip (`offset`).
2. **Adaptive delay:** Record `arrived - before.t`, using `path[n - 2]` when `path[n - 2]?.rest` is set and `path[n - 3]` otherwise so a multi-second pause never inflates `delay`. Set `delay = (max(recentNeeds) - offset) * 2 + 10 ms` (`DELAY_SCALE = 2`, starting at `120 ms` before samples arrive). Covering twice the lateness seen lately cut stopped frames by 18% and acceleration jitter by 12% under 300 ms–1 s uplink stalls on production, adding ~90 ms of lag on clean links where zero frames stop either way.
3. **Bounded pace adjustment:** Inside `requestAnimationFrame((frame) => ...)`, compute `now = performance.timeOrigin + frame` and `target = now - peer.offset - peer.delay`. Snap `peer.s = target` on the first frame or after a hidden tab (`now - peer.at > 250`). Otherwise steer `peer.s` toward `target` by speeding up or slowing down at most 12% (`PACE = 0.12`, ramping within `50 ms`), easing within `40 ms` of the newest sample instead of stopping.
4. **Cubic Hermite curve:** Evaluate the cursor position at `peer.s` using neighbor velocities `(b - p) / (b.t - p.t)` and `(n - a) / (n.t - a.t)`. Insert a synthetic rest sample `16 ms` before movement resumes after a pause `>= 100 ms` so idle cursors stay still.
5. **Synced ink:** Render each peer's active stroke only up to points with `pt.t <= peer.s`, appending `{ x: peer.x, y: peer.y }` as the tip so drawn ink terminates under the cursor.

Core per-frame pace update:

```ts
const PACE = 0.12;
const PACE_OFF_MS = 50;
const EASE_MS = 40;

const now = performance.timeOrigin + frame; // same clock as performance.timeOrigin + e.timeStamp
const target = now - peer.offset - peer.delay;
if (peer.s === undefined || now - peer.at > 250) {
  peer.s = target;
} else {
  const rate = 1 + PACE * Math.max(-1, Math.min(1, (target - peer.s) / PACE_OFF_MS));
  const ease = Math.min(1, Math.max(0, newest - peer.s) / EASE_MS);
  peer.s += (now - peer.at) * rate * ease;
}
peer.at = now;
let i = 0;
while (i + 1 < peer.path.length && peer.path[i + 1]!.t <= peer.s) i++;
const next = peer.path[i + 1];
if (next?.rest) peer.s = Math.max(peer.s, Math.min(target, next.t)); // skip idle rest gap
peer.s = Math.min(peer.s, newest); // never advance past the newest sample
```

## Production measurements

Measured on production (`draw.kybersql.com` behind Cloudflare's tunnel), comparing per-batch HTTP POSTs with naive interpolation against the WebSocket, rolling trail, and adaptive cubic playback design:

| Metric | Before | After |
| --- | --- | --- |
| End-to-end cursor lag | 333–364 ms | 179–289 ms |
| Average distance off true path | 6.3 px | 0.2 px |
| Frozen frames per 6 s | 7–15 | 0 |

## Scale ceiling and cleanup

Batched per-tick writes into Postgres hold up to ~10,000 updated rows at 20 Hz ([`ticks.ts`](https://github.com/reylosql/kyber/blob/main/kybersql/bench/ticks.ts), one transaction per tick, 500 zone watches):

| Rows / zones | Achieved ticks/s (target 20) | Commit time | Commit to event (median) | Worker CPU |
| --- | --- | --- | --- | --- |
| 1,000 / 50 | 20.1 | 3.2 ms | 5.0 ms | 6% of 1 core |
| 10,000 / 500 | 20.0 | 46 ms | 34 ms | 54% of 1 core |
| 50,000 / 500 | 3.1 | 328 ms | 162 ms | 54% of 1 core |

Past ~10,000 active rows at 20 Hz, Postgres write throughput saturates before Kyber's worker. Keep per-frame coordinates in the room server's memory past that threshold and flush periodic checkpoints to Postgres for lobbies, replays, and scoreboards.

For idle cursor cleanup, either prune stale rows on a timer (as draw does every 5 s with a 10 s cursor TTL), register `kyber.expiry('cursors', 'expires_at')`, or bind presence rows to `kyber.connections` via `sql.openConnection()` (covered in `references/ephemeral-state.md`).
