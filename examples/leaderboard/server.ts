import { readFileSync } from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { postgres } from "kybersql";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("Set DATABASE_URL to a Postgres database with kyber installed");

const port = Number(process.env.PORT ?? 3000);
const html = readFileSync(new URL("./index.html", import.meta.url));
const sql = postgres(url);

type Leader = { player: string; total: number };

const live = await sql.watch(
  sql<Leader[]>`
    select player, sum(points)::int as total
    from scores
    group by player
    order by total desc, player
    limit 10
  `,
  { key: (row) => row.player },
);

const clients = new Set<ServerResponse>();

void (async () => {
  for await (const batch of live.batches()) {
    for (const e of batch.events) {
      if (e.kind === "added") console.log("added:", e.row.player, e.row.total);
      if (e.kind === "removed") console.log("removed:", e.row.player, e.row.total);
      if (e.kind === "changed") console.log("changed:", e.row.player, e.previous.total, "→", e.row.total);
    }
    const frame = `data: ${JSON.stringify(batch.value)}\n\n`;
    for (const res of clients) res.write(frame);
  }
})().catch((err) => console.error("live watch ended:", err));

const server = createServer((req, res) => {
  void handle(req, res).catch((err) => {
    console.error(err);
    if (!res.headersSent) res.writeHead(500).end("Internal error");
  });
});

async function handle(req: IncomingMessage, res: ServerResponse) {
  if (req.method === "GET" && req.url === "/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(html);
    return;
  }

  if (req.method === "GET" && req.url === "/events") {
    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });
    res.write(`data: ${JSON.stringify(live.data)}\n\n`);
    clients.add(res);
    req.on("close", () => clients.delete(res));
    return;
  }

  if (req.method === "POST" && req.url === "/score") {
    let body = "";
    for await (const chunk of req) body += chunk;
    let parsed: { player?: unknown; points?: unknown };
    try {
      parsed = JSON.parse(body) as { player?: unknown; points?: unknown };
    } catch {
      res.writeHead(400).end("Invalid JSON");
      return;
    }
    const { player, points } = parsed;
    if (typeof player !== "string" || !player.trim() || typeof points !== "number" || !Number.isInteger(points)) {
      res.writeHead(400).end("Expected { player: string, points: integer }");
      return;
    }
    await sql`insert into scores (player, points) values (${player.trim()}, ${points})`;
    res.writeHead(204).end();
    return;
  }

  res.writeHead(404).end();
}

server.listen(port, "127.0.0.1", () => {
  console.log(`Leaderboard listening on http://127.0.0.1:${port}`);
});

async function shutdown() {
  for (const res of clients) res.end();
  clients.clear();
  server.close();
  await live.close();
  await sql.end();
}

process.once("SIGINT", () => void shutdown());
process.once("SIGTERM", () => void shutdown());
