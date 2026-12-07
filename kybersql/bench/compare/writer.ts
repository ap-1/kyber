// The writes, in a process of their own so that their CPU is no tool's: single-row updates at a
// fixed rate, open loop (each sent on its schedule, whether or not the last has returned), each
// setting the row's title to `w<seq>` and timed when its COMMIT returns.
//
//   node writer.ts <url> <rows> <rate per second> <seconds> <seed>
//
// Prints one JSON line: [[seq, id, committedAt], ...].
import postgres from "postgres";

const [url, rowsArg, rateArg, secondsArg, seedArg] = process.argv.slice(2);
const rows = Number(rowsArg);
const rate = Number(rateArg);
const seconds = Number(secondsArg);
let seed = Number(seedArg) >>> 0 || 1;
/** A seeded generator (mulberry32), so every tool gets the same writes in the same order. */
const random = () => {
  seed = (seed + 0x6d2b79f5) >>> 0;
  let t = seed;
  t = Math.imul(t ^ (t >>> 15), t | 1);
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const now = () => performance.timeOrigin + performance.now();

const sql = postgres(url, { max: 8, onnotice: () => {} });
await sql`select 1`;
const total = Math.round(rate * seconds);
const done: [number, number, number][] = [];
const pending: Promise<void>[] = [];
const start = now() + 50;
for (let seq = 1; seq <= total; seq++) {
  const id = 1 + Math.floor(random() * rows);
  const at = start + ((seq - 1) * 1000) / rate;
  const wait = at - now();
  if (wait > 0) await new Promise((r) => setTimeout(r, wait));
  pending.push(
    sql`update items set title = ${"w" + seq} where id = ${id}`.then(() => {
      done.push([seq, id, now()]);
    }),
  );
}
await Promise.all(pending);
await sql.end();
process.stdout.write(JSON.stringify(done) + "\n");
