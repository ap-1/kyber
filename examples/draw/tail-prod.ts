import postgres, { type PendingQuery, type RowEvent } from "kybersql"; // augmented postgres.js

interface Pen {
  client: string;
  color: string;
  width: number;
}

const sql = postgres(process.env.DATABASE_URL); // driver

const drawing = sql<(Pen & { x: number; y: number })[]>`select client, color, width, x, y from cursors where stroke is not null order by client`
const pens = sql<Pen[]>`select client, color, width from cursors order by client`

async function log<R extends Pen>(query: PendingQuery<R[]>, name: (e: RowEvent<R>) => string) {
  for await (const e of await query.watch({ key: (r) => r.client })) console.log(name(e), e.row);
}

await Promise.all([ // two live queries, one stream
  log(drawing, (e) => ({ added: "drag_started", changed: "drag_moved", removed: "drag_ended" })[e.kind]),
  log(pens, (e) =>
    e.kind === "added" ? "visitor_joined"
    : e.kind === "removed" ? "visitor_left"
    : e.row.color !== e.previous.color ? "color_changed"
    : "width_changed"),
]);
