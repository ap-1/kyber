import postgres from "kybersql";

interface Stroke {
  id: number;
  color: string;
  width: number;
  points: [number, number][];
  at: Date;
}

const sql = postgres(process.env.DATABASE_URL!);

const t0 = Date.now();
const [{ version, now }] = await sql<{ version: string; now: Date }[]>`
  select split_part(current_setting('server_version'), ' ', 1) as version,
         clock_timestamp() as now
`;
const skew = (t0 + Date.now()) / 2 - now.getTime();
const host = new URL(process.env.DATABASE_URL!).hostname;

const strokes = await sql<Stroke[]>`
  select id, color, width, points, at from strokes order by id
`.watch({ key: (s) => s.id });

console.log(`Connected to Postgres ${version} (${host} · GCE us-west2)`);
console.log("Waiting for strokes…");

for await (const batch of strokes.batches()) {
  const added = batch.events.filter((e) => e.kind === "added");
  // Strokes deleted before they fade were cleared; the server deletes faded ones a minute on.
  const cleared = batch.events.filter((e) => e.kind === "removed" && Date.now() - skew - e.row.at.getTime() < 60_000);
  if (added.length === 0 && cleared.length === 0) continue;
  const xid = batch.txids[0] ?? "-";
  if (cleared.length > 0) console.log(`\nxid ${xid} · cleared ${cleared.length === 1 ? "1 stroke" : `${cleared.length} strokes`}`);
  if (added.length === 0) continue;
  const ms = Math.max(1, Math.round(Date.now() - skew - added[0]!.row.at.getTime()));
  console.log(`\nxid ${xid} · ${ms}ms (${added.length === 1 ? "1 row" : `${added.length} rows`})`);
  for (const { row } of added) {
    const what = row.points.length === 1 ? "dot" : `${row.points.length} points`;
    console.log(`  stroke ${String(row.id).padEnd(6)} ${row.color} ${row.width}px · ${what}`);
  }
}
