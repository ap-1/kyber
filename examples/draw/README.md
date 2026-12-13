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

The server makes the `events` table on start. `tail-prod.ts` prints each event as Postgres commits it:

```ts title="tail-prod.ts"
import postgres from "kybersql";

type Event =
  | { type: "clicked"; data: { x: number; y: number; color: string; width: number } }
  | { type: "drag_started"; data: { x: number; y: number; color: string; width: number } }
  | { type: "drag_moved"; data: { x: number; y: number } }
  | { type: "drag_ended"; data: { x: number; y: number } }
  | { type: "color_changed"; data: { color: string } }
  | { type: "width_changed"; data: { width: number } };

const sql = postgres(process.env.DATABASE_URL);
const events = await sql<Event[]>`select type, data from events order by id`.watch();
console.log("Waiting for events…");

for await (const e of events) {
  if (e.kind === "added") console.log(e.row.type, e.row.data);
}
```

Run it beside the page:

```sh
node --env-file=.env.local tail-prod.ts
```

To clear the canvas on every page, write a `canvas_cleared` row with the database's own URL, which visitors don't have:

```sh
nub run clear
```

Or start the server with `CLEAR_KEY` set, and open the page once at `/#key=<CLEAR_KEY>`. That browser keeps the key and shows a button that clears the canvas.

## How it works

| File | What it does |
| --- | --- |
| `server.ts` | Writes every page's events in one `INSERT` every 30 ms, follows the newest 1,000 rows with one live query, and streams each commit to every page |
| `src/canvas.ts` | Turns events into strokes on a `<canvas>`, and sends this page's own |
| `src/main.ts` | The page: colors, widths, other visitors' cursors, and <kbd>D</kbd> to draw |
| `src/world.ts` | The rules both sides check: how far out a point can be, the colors and widths |

Points are pixels from the centre of the canvas, so a wide window sees more of the drawing than a phone. A new page fetches the last 60 seconds from `/api/demo/replay`, then streams from its last event. Strokes fade after 60 seconds, and the server deletes their rows a few seconds later. Cursors go to every page ten times a second without being written.

To deploy, build the page and a server with kybersql bundled into it, and run it under a supervisor that restarts it:

```sh
nub run build
node dist-server/server.js
```

The server exits on any error it can't recover from. Pages reconnect by themselves and get the last 60 seconds again.
