// Blocks a visitor by the name on their cursor: `nub run block c_1a2b3c4d`. The server drops what they send from then
// on, and whatever comes from the address they drew from, so a reload doesn't get them back. With no name, it lists who
// is blocked. This takes the database's own URL.
import postgres from "kybersql";

const sql = postgres(process.env.DATABASE_URL);
const client = process.argv[2];
if (client) await sql`insert into blocks (client) values (${client}) on conflict do nothing`;
// The server fills in the address once its live query has the row, if it has heard from them since it started.
for (let i = 0; client && i < 20; i++) {
  const [{ found }] = await sql<{ found: boolean }[]>`select address is not null as found from blocks where client = ${client}`;
  if (found) break;
  await new Promise((r) => setTimeout(r, 100));
}
console.table(await sql`select client, coalesce(address, 'when they next move') as address, at from blocks order by at`);
await sql.end();
