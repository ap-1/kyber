# Draw

A canvas everyone draws on at once, live at [draw.kybersql.com](https://draw.kybersql.com). Tail the live query every page reads:

```sh
curl -N https://draw.kybersql.com/api/demo/stream
```

## Running it

Point it at a Postgres database with Kyber, then start the server and the page:

```sh
nub install
echo "DATABASE_URL='postgres://…'" > .env.local
nub run server
nub run dev
```

The server makes three tables on start: `strokes`, one row per finished stroke; `cursors`, one unlogged row per visitor, with the stroke they're drawing; and `events`, a log of what visitors did, the newest 5,000 kept. `tail-prod.ts` prints each event as Postgres commits it, and skips the old ones leaving:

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

Run it beside the page:

```sh
node --env-file=.env.local tail-prod.ts
```

To clear the canvas on every page, delete its strokes with the database's own URL, which visitors don't have:

```sh
nub run clear
```

Or start the server with `CLEAR_KEY` set, and open the page once at `/#key=<CLEAR_KEY>`. That browser keeps the key and shows a button that clears the canvas.

## How it works

| File | What it does |
| --- | --- |
| `server.ts` | Writes every visitor's cursor and the stroke they're drawing to `cursors`, and finished strokes to `strokes`, in one statement every 50 ms. Follows both tables with live queries, and streams each commit to every page |
| `src/canvas.ts` | Turns events into strokes on a `<canvas>`, and sends this page's own |
| `src/main.ts` | The page: colors, widths, other visitors' cursors, and <kbd>D</kbd> to draw |
| `src/world.ts` | The rules both sides check: how far out a point can be, the colors and widths |

Points are pixels from the centre of the canvas, so a wide window sees more of the drawing than a phone. A new page fetches the last 60 seconds from `/api/demo/replay`, then streams from its last event. Strokes fade after 60 seconds, and the server deletes their rows a few seconds later. Each commit to `cursors` goes to every page as it lands, with every position the pointer went through and when its page sampled it. Pages play other visitors' cursors back on that clock, a little behind, so they move as the hand did. `cursors` is an unlogged table, so it writes no WAL, and `kyber.track` lets live queries read it.

To deploy, build the page and a server with kybersql bundled into it, and run it under a supervisor that restarts it:

```sh
nub run build
node dist-server/server.js
```

The server exits on any error it can't recover from. Pages reconnect by themselves and get the last 60 seconds again.
