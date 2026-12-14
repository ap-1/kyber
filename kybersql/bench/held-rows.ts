// One live query of many rows on the delta path, and single-row commits by key, each waited on until the query
// reflects it: commit to event, the worker's CPU per write, and the bytes the worker holds per row, as the run
// left them (bytesPerRow) and after the kind's writes, once the first change has indexed them (bytesAfter).
//
//   KYBER_BENCH_PG=<url> node kybersql/bench/held-rows.ts
//
// KYBER_BENCH_PG names a throwaway database, kyber created, on a server that preloads it; the bench sets
// kyber.max_result_rows and kyber.max_result_bytes to fit, and probation, checks and the scrub off, so that
// what it times is the path alone, and resets them at the end. HELD_ROWS (10000,100000) the rows of the
// query, HELD_WRITES (500) the writes of each kind, HELD_KINDS (inplace,move,insert,delete):
//   inplace  a column outside the order, so the row keeps its place
//   move     the sort column, to a random place
//   insert   a new row, at a random place
//   delete   a row, from a random place
// HELD_KEY=url keys each row by a URL of about 410 bytes, past what a read set holds whole, in place of an int.
// Prints one JSON line per rows and kind. CPU comes from /proc/<pid>/schedstat on Linux, from ps elsewhere.
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { Postgres } from "../test/reference/index.ts";

const url = process.env.KYBER_BENCH_PG;
if (!url) throw Error("Set KYBER_BENCH_PG to a throwaway database");
const sql = new Postgres(url, { max: 4 });
const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s);
const writes = Number(process.env.HELD_WRITES ?? 500);
const kinds = (process.env.HELD_KINDS ?? "inplace,move,insert,delete").split(",");
const byUrl = process.env.HELD_KEY === "url";
// Each write names its row by i; with HELD_KEY=url the key is the row's URL, made from i.
const keyOf = (i: string) => (byUrl ? `'https://example.com/' || repeat(md5(${i}::text), 12) || '/' || ${i}` : i);
function cpuNs(pid: number) {
  const stat = `/proc/${pid}/schedstat`;
  if (existsSync(stat)) return Number(readFileSync(stat, "utf8").split(" ")[0]);
  const [s, m, h] = execFileSync("ps", ["-o", "time=", "-p", String(pid)]).toString().trim().split(":").reverse().map(Number);
  return (s! + m! * 60 + (h ?? 0) * 3600) * 1e9;
}
const settings = { "kyber.max_result_rows": "0", "kyber.max_result_bytes": "1GB", "kyber.delta_probation": "0", "kyber.delta_check_seconds": "0", "kyber.delta_scrub_share": "0" };
for (const [name, value] of Object.entries(settings)) await sql.query(`alter system set ${name} = '${value}'`);
await sql.query("select pg_reload_conf()");
try {
  for (const rows of (process.env.HELD_ROWS ?? "10000,100000").split(",").map(Number)) {
    await sql.query("drop table if exists held");
    // k spreads the rows; an insert or a move takes a k between two that are there.
    await sql.query(`create table held (id ${byUrl ? "text" : "int"} primary key, i int not null unique, g int not null, k bigint not null, n int not null default 0, pad text not null)`);
    await sql.query(`insert into held select ${keyOf("i")}, i, 1, i * 1000, 0, repeat('x', 40) || i from generate_series(1, ${rows}) i`);
    await sql.query("create index on held (g, k)");
    await sql.query("vacuum analyze held");
    const before = await server();
    const live = await sql.watch<{ id: number | string; k: string; n: number }>("select id, k, n, pad from held where g = 1 order by k, id", [], {});
    await live.sync({ timeout: 600_000 });
    const held = await server();
    const pid = held.worker as number;
    let next = rows + 1;
    const present = Array.from({ length: rows }, (_, i) => i + 1);
    const pick = () => present[Math.floor(Math.random() * present.length)]!;
    for (const kind of kinds) {
      const start = await server();
      const used = cpuNs(pid);
      const ms: number[] = [];
      for (let i = 0; i < writes; i++) {
        let text: string;
        let params: unknown[];
        if (kind === "inplace") [text, params] = ["update held set n = n + 1 where i = $1 returning pg_current_xact_id()::text xid", [pick()]];
        else if (kind === "move") [text, params] = ["update held set k = $2 where i = $1 returning pg_current_xact_id()::text xid", [pick(), Math.floor(Math.random() * rows) * 1000 + 500]];
        else if (kind === "insert") {
          const id = next++;
          present.push(id);
          [text, params] = [`insert into held values (${keyOf("$1::int")}, $1::int, 1, $2, 0, repeat('x', 40) || $1::int) returning pg_current_xact_id()::text xid`, [id, Math.floor(Math.random() * rows) * 1000 + 250]];
        } else {
          const at = Math.floor(Math.random() * present.length);
          const id = present[at]!;
          present[at] = present[present.length - 1]!;
          present.pop();
          [text, params] = ["delete from held where i = $1 returning pg_current_xact_id()::text xid", [id]];
        }
        const [row] = (await sql.query<{ xid: string }>(text, params as never)) as [{ xid: string }];
        const t = performance.now();
        await live.awaitTxId(row.xid);
        ms.push(performance.now() - t);
      }
      const end = await server();
      ms.sort((x, y) => x - y);
      console.log(JSON.stringify({
        rows, kind, writes, key: byUrl ? "url" : "int",
        cpuUs: (cpuNs(pid) - used) / 1e3 / writes,
        p50: ms[Math.floor(writes / 2)], p99: ms[Math.floor(writes * 0.99)],
        deltas: end.deltas - start.deltas, reruns: end.reruns - start.reruns,
        bytesPerRow: (held.memory - before.memory) / rows,
        bytesAfter: (end.memory - before.memory) / present.length,
        mismatches: end.delta_mismatches - start.delta_mismatches,
      }));
    }
    const fresh = await sql.query<{ id: number | string }>("select id from held where g = 1 order by k, id");
    if (fresh.length !== live.data.length || fresh.some((r, i) => r.id !== live.data[i]!.id)) throw Error("the live result is not a fresh run's");
    await live.close();
  }
} finally {
  for (const name of Object.keys(settings)) await sql.query(`alter system reset ${name}`);
  await sql.query("select pg_reload_conf()");
  await sql.query("drop table if exists held");
  await sql.end();
}
