// What sending a client's list of live calls again costs, as the browser client does when a call
// is added: bytes each way, the time until the new call has its result, and the worker's runs.
//
//   env -u NODE_COMPAT node kybersql/bench/live-reopen.ts --url <url> [--calls 1,8,32] [--rows 1000]
//
// Each call holds its own query of `rows` rows. It makes and drops `kyber_bench_reopen`.
import { parseArgs } from "node:util";
import { connect, type Live } from "../src/browser.ts";
import postgres from "../src/index.ts";
import { serve } from "../src/serve.ts";
import { drop, ms, pct, SECRET, sign } from "./live-helpers.ts";

const { values: opts } = parseArgs({ options: { url: { type: "string" }, calls: { type: "string", default: "1,8,32" }, rows: { type: "string", default: "1000" }, rounds: { type: "string", default: "10" } } });
const DB = "kyber_bench_reopen";
const admin = postgres(opts.url!, { max: 1, onnotice: () => {} });
await drop(admin, DB);
await admin.unsafe(`create database ${DB}`);
const dbUrl = Object.assign(new URL(opts.url!), { pathname: `/${DB}` }).href;
const db = postgres(dbUrl, { max: 2, onnotice: () => {} });
await db.unsafe(`
  create extension kyber;
  do $$ begin if not exists (select from pg_roles where rolname = 'kyber_bench_user') then create role kyber_bench_user; end if; end $$;
  create schema api; grant usage on schema api to kyber_bench_user;
  create table items (id bigint primary key, title text not null);
  insert into items select g, 'An item with a title of some length, number ' || g from generate_series(1, ${Number(opts.rows) * 64}) g;
  create index on items ((id % 64), id);
  grant select on items to kyber_bench_user;
  create function api.items(l int, n int) returns setof items language sql stable begin atomic select * from items where id % 64 = l order by id limit n; end;
  grant execute on all functions in schema api to kyber_bench_user;
`);
const server = await serve({ url: dbUrl, schema: "api", auth: { app: { jwt: { secret: SECRET, role: "kyber_bench_user" } } }, anon: null });
const base = await server.listen(0);
type Api = { items: { args: { l: number; n: number }; result: unknown[]; live: true } };
const stats = async () => JSON.parse((await db.unsafe("select kyber.server() as s"))[0]!.s as string) as { reruns: number; queries: number };

for (const n of opts.calls!.split(",").map(Number)) {
  const up = { bytes: 0 };
  const down = { bytes: 0 };
  const counted: typeof fetch = async (input, init) => {
    up.bytes += typeof init?.body === "string" ? init.body.length : 0;
    const res = await fetch(input, init);
    if (!res.body) return res;
    const body = res.body.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({ transform(c, out) { down.bytes += c.byteLength; out.enqueue(c); } }));
    return new Response(body, { status: res.status, headers: res.headers });
  };
  const api = connect<Api>(base, { token: () => sign("ada"), fetch: counted });
  const held: Live<unknown[]>[] = await Promise.all(Array.from({ length: n }, (_, i) => api.items.watch({ l: i, n: Number(opts.rows) })));
  const times: number[] = [];
  const ups: number[] = [];
  const downs: number[] = [];
  const reruns: number[] = [];
  for (let r = 0; r < Number(opts.rounds); r++) {
    await new Promise((res) => setTimeout(res, 1500));
    const before = await stats();
    up.bytes = 0;
    down.bytes = 0;
    const t = performance.now();
    // A call of a query already held: a page that mounts a second view of the same list.
    const added = await api.items.watch({ l: r % n, n: Number(opts.rows) });
    times.push(performance.now() - t);
    await new Promise((res) => setTimeout(res, 300));
    ups.push(up.bytes);
    downs.push(down.bytes);
    reruns.push((await stats()).reruns - before.reruns);
    added.close();
  }
  console.log(
    `${String(n).padStart(3)} calls holding ${opts.rows} rows each, one more added: sent ${(pct(ups, 50) / 1024).toFixed(1)} KB, received ${(pct(downs, 50) / 1024).toFixed(1)} KB (the new call's result is ${(downs.length ? JSON.stringify(held[0]!.data).length / 1024 : 0).toFixed(1)} KB); its result in p50 ${ms(pct(times, 50))}, max ${ms(Math.max(...times))}; worker reruns ${pct(reruns, 50)} (max ${Math.max(...reruns)})`,
  );
  for (const l of held) l.close();
  await new Promise((res) => setTimeout(res, 500));
}

await server.close();
await db.end();
await drop(admin, DB);
await admin.end();
