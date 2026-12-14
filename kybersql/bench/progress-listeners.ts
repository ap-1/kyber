// KYBER_TEST_PG names a throwaway database on this machine. N clients each hold one live query on a table no
// one writes, while one writer commits to another table, which one more client watches, so that each commit has a
// query to run and a proof to publish: what the listeners' backends, the worker and this process spend.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../src/index.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
const clients = Number(process.env.CLIENTS ?? 50);
const commits = Number(process.env.COMMITS ?? 5000);
const admin = postgres(url, { max: 2, onnotice: () => {} });

/** CPU seconds the processes have used: from /proc on Linux, whose ps counts whole seconds, and from ps elsewhere. */
function cpu(pids: number[]): number {
  if (pids.length === 0) return 0;
  if (process.platform === "linux") {
    const tick = Number(execFileSync("getconf", ["CLK_TCK"]).toString().trim());
    return pids.reduce((sum, pid) => {
      try {
        const fields = readFileSync(`/proc/${pid}/stat`, "utf8").replace(/^.*\) /, "").split(" ");
        return sum + (Number(fields[11]) + Number(fields[12])) / tick;
      } catch {
        return sum;
      }
    }, 0);
  }
  const out = execFileSync("ps", ["-o", "time=", "-p", pids.join(",")]).toString().trim().split("\n");
  return out.reduce((sum, t) => {
    const parts = t.trim().split(":").map(Number);
    return sum + (parts.length === 3 ? parts[0]! * 3600 + parts[1]! * 60 + parts[2]! : parts[0]! * 60 + parts[1]!);
  }, 0);
}

const sqls: ReturnType<typeof postgres>[] = [];
try {
  await admin`drop table if exists listen_quiet, listen_busy`;
  await admin`create table listen_quiet(id int primary key)`;
  await admin`create table listen_busy(id int)`;
  for (let i = 0; i < clients; i++) {
    const sql = postgres(url, { max: 1, onnotice: () => {} });
    sqls.push(sql);
    await sql`select id from listen_quiet where id = ${i}`.watch();
  }
  const watcher = postgres(url, { max: 1, onnotice: () => {}, connection: { application_name: "listen_watcher" } });
  sqls.push(watcher);
  await watcher`select count(*)::int as n from listen_busy`.watch();
  await sleep(500);
  const listeners = (await admin<{ pid: number }[]>`select pid from pg_stat_activity where query like '%kyber.next%' and application_name <> 'listen_watcher' and pid <> pg_backend_pid()`).map((r) => r.pid);
  const [worker] = await admin<{ pid: number }[]>`select pid from pg_stat_activity where backend_type like 'kyber%' and datname = current_database()`;
  const pids = [...listeners, ...(worker ? [worker.pid] : [])];
  const before = { listeners: cpu(listeners), worker: worker ? cpu([worker.pid]) : 0, client: process.cpuUsage() };
  const writer = postgres(url, { max: 1, onnotice: () => {} });
  const started = performance.now();
  for (let i = 0; i < commits; i++) await writer`insert into listen_busy values (1)`;
  const wall = (performance.now() - started) / 1000;
  await writer.end();
  await sleep(300);
  const client = process.cpuUsage(before.client);
  console.log(JSON.stringify({
    clients,
    listeners: listeners.length,
    commits,
    cps: Math.round(commits / wall),
    listenerCpuMsPerCommit: +(((cpu(listeners) - before.listeners) * 1000) / commits).toFixed(4),
    workerCpuMsPerCommit: worker ? +(((cpu([worker.pid]) - before.worker) * 1000) / commits).toFixed(4) : null,
    clientCpuMsPerCommit: +((client.user + client.system) / 1000 / commits).toFixed(4),
    pids: pids.length,
  }));
} finally {
  await Promise.all(sqls.map((s) => s.end()));
  await admin.end();
}
