// Eight live calls from one page in a real browser over HTTP/1.1, with this checkout's browser
// client and with one from another commit (`--before`, e.g. a commit before live calls shared one
// response). Then an ordinary call, and a write every live call shows.
//
//   env -u NODE_COMPAT node kybersql/bench/live-browser.ts --url <url> [--calls 8] [--before <commit>]
//
// It runs headless Chrome (chrome-headless-shell, through frizz's launcher) on a temp profile.
import http from "node:http";
import { readFileSync } from "node:fs";
import { parseArgs } from "node:util";
import { execFileSync } from "node:child_process";
import { stripTypeScriptTypes } from "node:module";
import postgres from "../src/index.ts";
import { serve } from "../src/serve.ts";
import { drop, SECRET, sign } from "./live-helpers.ts";
// @ts-expect-error: a JavaScript module of another checkout, with no types
import { launchHeadless } from "/Users/colin/Documents/frizz/scripts/lib/headless-browser.mjs";

const { values: opts } = parseArgs({ options: { url: { type: "string" }, calls: { type: "string", default: "8" }, before: { type: "string" } } });
const DB = "kyber_bench_browser";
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
  insert into items select g, 'item ' || g from generate_series(1, 100) g;
  grant select, update on items to kyber_bench_user;
  create function api.items(n int) returns setof items language sql stable begin atomic select * from items where id <= n order by id; end;
  create function api.rename(i bigint, t text) returns void language sql begin atomic update items set title = t where id = i; end;
  grant execute on all functions in schema api to kyber_bench_user;
`);
const server = await serve({ url: dbUrl, schema: "api", auth: { app: { jwt: { secret: SECRET, role: "kyber_bench_user" } } }, anon: null, cors: "*" });
const api = await server.listen(0);

const clients: Record<string, string> = { now: stripTypeScriptTypes(readFileSync(new URL("../src/browser.ts", import.meta.url), "utf8"), { mode: "strip" }) };
if (opts.before) clients[opts.before] = stripTypeScriptTypes(execFileSync("git", ["show", `${opts.before}:kybersql/src/browser.ts`], { encoding: "utf8" }), { mode: "strip" });
const token = sign("ada");
const page = (mode: string) => `<!doctype html><meta charset=utf-8><script type=module>
import { connect } from "/browser.js?client=${encodeURIComponent(mode)}";
const api = connect(${JSON.stringify(api)}, { token: () => ${JSON.stringify(token)} });
window.results = [];
window.lives = [];
const t0 = performance.now();
for (let i = 0; i < ${Number(opts.calls)}; i++)
  api.items.watch({ n: 10 + i }, { onValue: (v) => { if (v[0]?.title === "renamed") window.seen[i] ??= performance.now() - window.renamedAt; } })
    .then((l) => { window.lives[i] = l; window.results.push({ i, ms: Math.round(performance.now() - t0) }); }, (e) => window.results.push({ i, err: String(e) }));
window.seen = {};
setTimeout(async () => {
  const t = performance.now();
  try { await api.items({ n: 1 }); window.plain = Math.round(performance.now() - t) + " ms"; } catch (e) { window.plain = String(e); }
}, 1000);
window.rename = async () => { window.renamedAt = performance.now(); await api.rename({ i: 1, t: "renamed" }); };
</script>`;
const site = http.createServer((req, res) => {
  const url = new URL(req.url ?? "/", "http://x");
  if (url.pathname === "/browser.js") return void res.writeHead(200, { "content-type": "text/javascript" }).end(clients[url.searchParams.get("client") ?? "now"]);
  res.writeHead(200, { "content-type": "text/html" }).end(page(url.searchParams.get("client") ?? "now"));
});
await new Promise<void>((r) => site.listen(0, "127.0.0.1", r));
const siteUrl = `http://127.0.0.1:${(site.address() as { port: number }).port}`;

const browser = await launchHeadless({ protocolTimeout: 120_000 });
try {
  for (const mode of Object.keys(clients).reverse()) {
    await db`update items set title = 'item 1' where id = 1`;
    const tab = await browser.newPage();
    await tab.goto(`${siteUrl}/?client=${encodeURIComponent(mode)}`);
    await new Promise((r) => setTimeout(r, 5000));
    const before = await tab.evaluate(() => ({ results: (window as any).results, plain: (window as any).plain ?? "still waiting after 4 s" }));
    await tab.evaluate(() => {
      (window as any).renamed = "still waiting after 2 s";
      (window as any).rename().then(() => ((window as any).renamed = "answered"), (e: unknown) => ((window as any).renamed = String(e)));
    });
    await new Promise((r) => setTimeout(r, 2000));
    const after = await tab.evaluate(() => ({ seen: (window as any).seen, renamed: (window as any).renamed }));
    const live = before.results.filter((r: { ms?: number }) => r.ms !== undefined);
    console.log(`\n== the browser client ${mode === "now" ? "in this checkout" : `at ${mode}`}`);
    console.log(`live calls that got their first result within 5 s: ${live.length}/${opts.calls}; first results at ${live.map((r: { ms: number }) => `${r.ms} ms`).join(", ")}`);
    const errs = before.results.filter((r: { err?: string }) => r.err);
    if (errs.length) console.log(`errors: ${errs.map((r: { err: string }) => r.err).join("; ")}`);
    console.log(`an ordinary call made 1 s in: ${before.plain}`);
    const seen = Object.values(after.seen as Record<string, number>);
    console.log(`a write then: the call ${after.renamed}; shown by ${seen.length}/${opts.calls} live calls${seen.length ? `, the last ${Math.round(Math.max(...seen))} ms after it was sent` : ""}`);
    await tab.close();
  }
} finally {
  await browser.close();
  site.close();
  await server.close();
  await db.end();
  await drop(admin, DB);
  await admin.end();
}
