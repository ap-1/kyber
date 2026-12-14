// KYBER_TEST_PG names a throwaway database on this machine. N clients each hold one live query on a table no
// one writes, while one writer commits to another table: what the listeners' backends and this process spend.
import { execFileSync } from "node:child_process";
import { setTimeout as sleep } from "node:timers/promises";
import postgres from "../src/index.ts";

const url = process.env.KYBER_TEST_PG;
if (!url) throw new Error("Set KYBER_TEST_PG to a throwaway database");
const clients = Number(process.env.CLIENTS ?? 50);
const commits = Number(process.env.COMMITS ?? 5000);
const admin = postgres(url, { max: 2, onnotice: () => {} });

/** CPU seconds a process has used, from ps. */
function cpu(pids: number[]): number {
  if (pids.length === 0) return 0;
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
  await sleep(500);
  const listeners = (await admin<{ pid: number }[]>`select pid from pg_stat_activity where query like '%kyber.next%' and pid <> pg_backend_pid()`).map((r) => r.pid);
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
