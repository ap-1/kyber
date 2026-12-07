// What every run shares: a fresh cluster per tool, CPU accounting for Postgres and for a tool's
// container, the clock, and the summary of a series.
import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const clusterScript = join(here, "../../../scripts/cluster.sh");

/** Milliseconds on a clock every process on the machine shares. */
export const now = () => performance.timeOrigin + performance.now();
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Runs cluster.sh, as the postgres user when this process is root, since initdb refuses root. */
function cluster(args: string[], env: Record<string, string> = {}) {
  const asRoot = process.getuid?.() === 0;
  const cmd = asRoot ? "runuser" : "bash";
  const argv = asRoot ? ["-u", "postgres", "--", "env", ...Object.entries(env).map(([k, v]) => `${k}=${v}`), "bash", clusterScript, ...args] : [clusterScript, ...args];
  return execFileSync(cmd, argv, { env: { ...process.env, ...env }, cwd: "/tmp" }).toString().trim();
}

export interface Cluster {
  url: string;
  port: number;
  /** CPU seconds every Postgres process has used: the postmaster, its live children, and the children it has reaped. */
  cpu(): number;
  stop(): void;
}

/** A fresh cluster, so no tool meets another's slots, publications or WAL. */
export function startCluster(bin: string, port: number, preload: boolean): Cluster {
  cluster(["stop", String(port)]);
  const url = cluster(["start", bin, String(port)], preload ? { KYBER_PRELOAD: "1" } : {});
  const pid = Number(readFileSync(`/tmp/kyber-cluster-${port}/postmaster.pid`, "utf8").split("\n")[0]);
  return {
    url,
    port,
    cpu: () => postgresCpu(pid),
    stop: () => cluster(["stop", String(port)]),
  };
}

const tick = Number(execFileSync("getconf", ["CLK_TCK"]).toString().trim());
function stat(pid: number | string): string[] | undefined {
  try {
    const s = readFileSync(`/proc/${pid}/stat`, "utf8");
    // The command name is in parentheses and may hold spaces: split after it.
    return s.slice(s.lastIndexOf(")") + 2).split(" ");
  } catch {
    return undefined;
  }
}
function postgresCpu(postmaster: number): number {
  // Fields after the name, counted from 0: 1 ppid, 11 utime, 12 stime, 13 cutime, 14 cstime.
  const own = stat(postmaster)!;
  let ticks = Number(own[11]) + Number(own[12]) + Number(own[13]) + Number(own[14]);
  for (const entry of readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    const s = stat(entry);
    if (s && Number(s[1]) === postmaster) ticks += Number(s[11]) + Number(s[12]);
  }
  return ticks / tick;
}

/** CPU seconds a container has used, from its cgroup (v1 or v2). */
export function containerCpu(id: string): number {
  const pid = execFileSync("docker", ["inspect", "-f", "{{.State.Pid}}", id]).toString().trim();
  const lines = readFileSync(`/proc/${pid}/cgroup`, "utf8").trim().split("\n");
  const v2 = lines.find((l) => l.startsWith("0::"));
  const v1 = lines.find((l) => /:(cpu,cpuacct|cpuacct,cpu|cpuacct):/.test(l));
  if (v1) return Number(readFileSync(`/sys/fs/cgroup/cpuacct${v1.split(":")[2]}/cpuacct.usage`, "utf8")) / 1e9;
  if (v2) {
    const usage = readFileSync(`/sys/fs/cgroup${v2.slice(3)}/cpu.stat`, "utf8").match(/usage_usec (\d+)/)!;
    return Number(usage[1]) / 1e6;
  }
  throw new Error(`no CPU accounting for container ${id}`);
}

export function docker(args: string[]): string {
  return execFileSync("docker", args, { stdio: ["ignore", "pipe", "pipe"] }).toString().trim();
}

/** Percentiles of a series, in its unit, to a tenth. */
export function summarize(xs: number[]) {
  if (xs.length === 0) return null;
  const s = [...xs].sort((a, b) => a - b);
  const at = (p: number) => Math.round(s[Math.min(s.length - 1, Math.floor(s.length * p))]! * 10) / 10;
  return { p50: at(0.5), p90: at(0.9), p99: at(0.99), max: at(1) };
}

export async function waitFor(what: string, check: () => Promise<boolean>, timeoutMs = 60_000) {
  const until = now() + timeoutMs;
  for (;;) {
    try {
      if (await check()) return;
    } catch {}
    if (now() > until) throw new Error(`timed out waiting for ${what}`);
    await sleep(250);
  }
}
