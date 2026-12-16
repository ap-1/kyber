# Draw

A shared canvas everyone draws on at once, live at [draw.kybersql.com](https://draw.kybersql.com). Tail the live query powering every browser:

```sh
curl -N https://draw.kybersql.com/api/demo/stream
```

## Running it

Point the app at a Postgres database with Kyber installed, then start the server and Vite dev server:

```sh
nub install -C ../../kybersql
nub install
echo "DATABASE_URL='postgres://…'" > .env.local
nub run server
nub run dev
```

On startup, the server creates four tables:

- `strokes` — one row per finished stroke.
- `cursors` — one unlogged row per visitor, holding their cursor and active stroke.
- `events` — a rolling log of visitor actions (newest 5,000 rows kept).
- `blocks` — visitors whose drawing is dropped.

The `tail-prod.ts` script prints each new event as Postgres commits it and ignores pruned rows:

```ts title="tail-prod.ts"
import { postgres } from "kybersql"; // augmented postgres.js

interface Event {
  type: string;
  data: any;
}

const sql = postgres(process.env.DATABASE_URL); // driver


const events = sql<Event[]>`select type, data from events order by id`

console.log("Streaming events from draw.kybersql.com...");
for await (const e of await events.watch()) { // live change stream!
  if (e.kind === "added") console.log(e.row.type, e.row.data);
}
```

Run it alongside the page:

```sh
nub run tail
```

To clear the canvas for every visitor, delete all strokes using the database URL (which visitors do not have):

```sh
nub run clear
```

To block a visitor, pass the name on their cursor:

```sh
nub run block c_1a2b3c4d
```

Nobody else sees anything they draw, even after a reload, since the block covers their IP address too. They still see their own strokes. Delete their row from `blocks` to let them back in.

## How it works

| File | What it does |
| --- | --- |
| `server.ts` | Flushes visitor cursors to `cursors` and finished strokes to `strokes` in one statement every 50 ms. Watches both tables with live queries and streams every commit to connected pages. |
| `src/canvas.ts` | Renders incoming events onto a `<canvas>` and streams this visitor's own pointer samples. |
| `src/main.ts` | Page UI: color palette, stroke widths, peer cursors, and <kbd>D</kbd> to draw. |
| `src/world.ts` | Shared validation rules for bounds, colors, and stroke widths. |

Key implementation details:

- **Centered coordinates.** Points are stored as pixel offsets from the canvas center, so wider screens simply reveal more of the canvas.
- **Replay then stream.** New visitors fetch the last 60 seconds from `/api/demo/replay`, then stream live updates from the last event onward. Strokes fade out after 60 seconds and are deleted a few seconds later.
- **Smooth cursor playback.** Each `cursors` commit carries every sampled pointer point and its client timestamp. Other browsers play strokes back on that clock, slightly behind real time, so lines animate smoothly.
- **Unlogged cursor state.** The `cursors` table is unlogged to skip WAL writes; `kyber.track` lets live queries watch it anyway.

To deploy, build the frontend and bundled server, then run the server under a restarting supervisor:

```sh
nub run build
node dist-server/server.js
```

The server exits on unrecoverable errors. Connected browsers reconnect automatically and replay the last 60 seconds.
