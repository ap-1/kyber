// A results file's runs as Markdown tables, one per size and rate.
//
//   node summarize.ts results/pg17-final.jsonl
//
// Server CPU is in cores (CPU seconds per second): Postgres above what the writes alone cost it
// (the `none` run at the same size and rate), plus the tool's container, plus, for the tools whose
// subscribers live in the app server (Kyber, polling, LISTEN/NOTIFY), the benchmark's process. For
// the others that process holds each subscriber's client library, which runs in a browser, so it is
// shown apart and not counted.
import { readFileSync } from "node:fs";

type Cpu = { postgres: number; tool: number; app: number };
type Run = {
  tool: string;
  subscribers: number;
  rate: number;
  failed?: boolean;
  subscribeSeconds: number;
  cpuPerSecond: { idle: Cpu; load: Cpu };
  latencyMs?: { p50: number; p90: number; p99: number; max: number } | null;
  undelivered?: number;
  wrong?: number;
};
const runs = readFileSync(process.argv[2]!, "utf8").trim().split("\n").map((l) => JSON.parse(l) as Run);
const inServer = new Set(["kyber", "listen-notify"]);
const serverSide = (r: Run) => inServer.has(r.tool) || r.tool.startsWith("poll");
const order = ["kyber", "listen-notify", "poll-1000ms", "electric", "zero", "supabase-realtime", "hasura"];
const f = (x: number, d = 2) => x.toFixed(d);
const ms = (x: number) => (x >= 100 ? x.toFixed(0) : x.toFixed(1));

for (const subs of [...new Set(runs.map((r) => r.subscribers))].sort((a, b) => a - b)) {
  for (const rate of [...new Set(runs.map((r) => r.rate))].sort((a, b) => a - b)) {
    const here = runs.filter((r) => r.subscribers === subs && r.rate === rate);
    const base = here.find((r) => r.tool === "none");
    if (!base) continue;
    console.log(`\n### ${subs} subscribers, ${rate} writes a second\n`);
    console.log("| Tool | Latency p50 | p99 | max | Server CPU, writing | Server CPU, idle | Client CPU | Subscribe all | Missed | Wrong |");
    console.log("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |");
    const rows = here.filter((r) => r.tool !== "none").sort((a, b) => order.indexOf(a.tool) - order.indexOf(b.tool));
    for (const r of rows) {
      if (r.failed || !r.latencyMs) {
        console.log(`| ${r.tool} | not measured | | | | | | | | |`);
        continue;
      }
      const server = (c: Cpu, b: Cpu) => Math.max(0, c.postgres - b.postgres) + c.tool + (serverSide(r) ? c.app : 0);
      const l = r.latencyMs;
      console.log(
        `| ${r.tool} | ${ms(l.p50)} ms | ${ms(l.p99)} ms | ${ms(l.max)} ms | ${f(server(r.cpuPerSecond.load, base.cpuPerSecond.load))} | ${f(server(r.cpuPerSecond.idle, base.cpuPerSecond.idle), 3)} | ${serverSide(r) ? "–" : f(r.cpuPerSecond.load.app)} | ${f(r.subscribeSeconds, 1)} s | ${r.undelivered} | ${r.wrong} |`,
      );
    }
  }
}
