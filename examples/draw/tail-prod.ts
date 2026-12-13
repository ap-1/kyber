import postgres from "kybersql";

interface Event {
  type: string;
  data: Record<string, unknown>;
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

const events = await sql<Event[]>`
  select type, data, at from events order by id
`.watch();

console.log(`Connected to Postgres ${version} (${host} · GCE us-west2)`);
console.log("Waiting for events…");

for await (const batch of events.batches()) {
  const added = batch.events.filter((e) => e.kind === "added");
  if (added.length === 0) continue;
  const ms = Math.max(1, Math.round(Date.now() - skew - added[0]!.row.at.getTime()));
  const xid = batch.txids[0] ?? "-";
  const rows = added.length === 1 ? "1 row" : `${added.length} rows`;
  console.log(`\nxid ${xid} · ${ms}ms (${rows})`);
  for (const e of added) {
    console.log(`  ${e.row.type.padEnd(14)} ${JSON.stringify(e.row.data)}`);
  }
}
