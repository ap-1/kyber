/**
 * The gate a Draw release passes on this machine before it goes near the host: its own bundled server, run as the
 * host's service runs it, against a stand-in for the host's database. The stand-in is a primary, a streaming standby
 * and a proxy in front that routes live queries to the standby as Kyberbase does (`proxy` in kybersql's test helpers).
 * That is where a bundle with a stale driver fails: `cursors` is unlogged, a standby has none of its rows, and only
 * a driver that moves that live query to main starts at all.
 *
 * With `--previous`, the release live now, it rehearses the rollout the host will make, each start checked by
 * `probe.ts --write` (a stroke drawn and seen coming back through both live queries):
 *
 * 1. The previous release starts on a fresh database and draws, as the live site has.
 * 2. The candidate starts on what it left, and keeps it: the tables, and the stroke drawn a moment ago.
 * 3. The candidate is killed and starts again, twice, as after a crash.
 * 4. The previous release starts again on whatever the candidate left: the rollback the host would make.
 * 5. The candidate starts beside it, as the host's dark start does, while the previous release keeps drawing.
 *
 * It writes `standin.json` into the candidate, bound to its server's hash and the previous release's, which
 * `cutover.sh` checks before it starts anything on the host. It exits 1, with `"passed": false`, when any step fails.
 *
 *   node standin.ts --bin <Postgres bin dir with kyber installed> --port <first of two free ports> \
 *     --candidate <release> [--previous <release>] [--node <node binary>] [--settle <s>]
 *
 * `--hold` makes the database alone and prints its URL, until stdin closes: to run a server against it by hand.
 */
import { execFileSync, spawn } from 'node:child_process';
import { appendFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import net from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { proxy, type Proxy } from '../../../kybersql/test/helpers.ts';
import { probe, type ProbeResult } from './probe.ts';
import { foreignImports, serverHash, staticHash } from './release.ts';

export interface StandIn {
  /** The database `draw`, through the routing proxy. */
  url: string;
  proxy: Proxy;
  postgres: string;
  /** Runs SQL on the primary's `draw`, and returns psql's unaligned output. */
  psql(sql: string): string;
  close(): Promise<void>;
}

/** A primary on `port`, its streaming standby on `port + 1`, kyber created in `draw`, and a routing proxy in front. */
export async function standIn(bin: string, port: number): Promise<StandIn> {
  const run = (tool: string, ...args: string[]) =>
    execFileSync(path.join(bin, tool), args, { env: { ...process.env, LANG: 'en_US.UTF-8' }, stdio: ['ignore', 'pipe', 'pipe'] }).toString();
  const root = mkdtempSync(path.join(tmpdir(), 'draw-standin-'));
  const primary = path.join(root, 'primary');
  const standby = path.join(root, 'standby');
  const conf = (dir: string, ...lines: string[]) => appendFileSync(path.join(dir, 'postgresql.conf'), lines.join('\n') + '\n');
  const start = (dir: string, at: number) => {
    try {
      run('pg_ctl', '-D', dir, '-o', `-p ${at} -k /tmp`, '-l', `${dir}.log`, '-w', 'start');
    } catch (err) {
      throw new Error(`${dir} did not start: ${readFileSync(`${dir}.log`, 'utf8').split('\n').slice(-6).join('\n')}`, { cause: err });
    }
  };
  const psqlAt = (at: number, sql: string) => run('psql', '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1', '-p', String(at), '-U', 'postgres', '-d', 'draw', '-c', sql).trim();
  const stop = () => {
    for (const dir of [standby, primary]) {
      try {
        run('pg_ctl', '-D', dir, '-m', 'immediate', '-w', 'stop');
      } catch {}
    }
    rmSync(root, { recursive: true, force: true });
  };
  try {
    run('initdb', '-D', primary, '-U', 'postgres', '--auth=trust', '-E', 'UTF8', '--locale=C');
    conf(primary, 'wal_level = logical', 'max_wal_senders = 10', 'max_replication_slots = 20', "listen_addresses = '127.0.0.1'");
    start(primary, port);
    run('createdb', '-h', '127.0.0.1', '-p', String(port), '-U', 'postgres', 'draw');
    psqlAt(port, 'create extension kyber');
    run('pg_basebackup', '-h', '127.0.0.1', '-p', String(port), '-U', 'postgres', '-D', standby, '-R', '-X', 'stream', '-c', 'fast');
    conf(standby, 'hot_standby = on', 'hot_standby_feedback = on');
    start(standby, port + 1);
    const lsn = psqlAt(port, 'select pg_current_wal_lsn()');
    for (let i = 0; psqlAt(port + 1, `select pg_last_wal_replay_lsn() >= '${lsn}'`) !== 't'; i++) {
      if (i > 300) throw new Error('the standby did not replay kyber');
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    const host = await proxy(`postgres://postgres@127.0.0.1:${port}/draw`, true, false, `postgres://postgres@127.0.0.1:${port + 1}/draw`);
    return {
      url: host.url,
      proxy: host,
      postgres: psqlAt(port, "select split_part(current_setting('server_version'), ' ', 1)"),
      psql: (sql) => psqlAt(port, sql),
      close: async () => {
        await host.close();
        stop();
      },
    };
  } catch (err) {
    stop();
    throw err;
  }
}

async function freePort(): Promise<number> {
  const server = net.createServer();
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as net.AddressInfo;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

export interface Server {
  url: string;
  /** Everything it printed. */
  output(): string;
  /** Resolves with its exit code once it exits. */
  exited: Promise<number | null>;
  stop(signal?: NodeJS.Signals): Promise<void>;
}

/** A release's bundled server, with only the environment the host's unit gives it. */
export async function startServer(release: string, databaseUrl: string, node = process.execPath): Promise<Server> {
  const port = await freePort();
  const child = spawn(node, [path.join(release, 'dist-server', 'server.js')], {
    env: { DATABASE_URL: databaseUrl, HOST: '127.0.0.1', PORT: String(port), STATIC: path.join(release, 'dist'), PATH: process.env.PATH ?? '/usr/bin:/bin' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (d) => (output += d));
  child.stderr.on('data', (d) => (output += d));
  const exited = new Promise<number | null>((resolve) => child.on('exit', (code) => resolve(code)));
  return {
    url: `http://127.0.0.1:${port}`,
    output: () => output,
    exited,
    stop: async (signal = 'SIGTERM') => {
      if (child.exitCode === null && child.signalCode === null) child.kill(signal);
      await exited;
    },
  };
}

class GateFailed extends Error {}

/** Ready by `probe`, or the reason it is not: its own exit, with what it printed, before anything else. */
async function ready(server: Server, opts: { release: string; write: boolean; settle: number }): Promise<ProbeResult> {
  const exit = server.exited.then((code) => ({ ready: false, reason: `exited ${code}: ${server.output().trim().split('\n').slice(-3).join(' | ')}` }) as ProbeResult);
  const result = await Promise.race([probe({ url: server.url, release: opts.release, write: opts.write, deadline: 30_000, settle: opts.settle }), exit]);
  if (!result.ready) throw new GateFailed(result.reason);
  return result;
}

/** The tables, their columns and persistence, indexes and triggers (`kyber.track`'s among them), one per line. */
const CATALOG = `
  select format('%s %s(%s)', c.relname, c.relpersistence,
      string_agg(format('%s %s%s', a.attname, format_type(a.atttypid, a.atttypmod), case when a.attnotnull then ' not null' end), ', ' order by a.attnum))
    from pg_class c join pg_namespace n on n.oid = c.relnamespace
    join pg_attribute a on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped
    where n.nspname = 'public' and c.relkind in ('r', 'p', 'v', 'm') group by c.relname, c.relpersistence
  union all select format('index %s', pg_get_indexdef(i.indexrelid)) from pg_index i join pg_class c on c.oid = i.indrelid
    join pg_namespace n on n.oid = c.relnamespace where n.nspname = 'public'
  union all select format('trigger %s on %s enabled %s', tgname, tgrelid::regclass, tgenabled) from pg_trigger t
    join pg_class c on c.oid = t.tgrelid join pg_namespace n on n.oid = c.relnamespace where n.nspname = 'public' and not tgisinternal
  order by 1`;

export interface GateRecord {
  passed: boolean;
  /** Which step failed, and why. */
  failed?: { step: string; reason: string };
  server: string;
  static: string;
  previous: { server: string; static: string } | null;
  postgres: string;
  node: string;
  /** Lines of the catalog the candidate's start added or removed, on the previous release's tables. */
  schemaChanges: string[];
  /** Connections the proxy sent to the standby (`kyber.live = on`), and those asked to run on main (`kyber.live = main`). */
  connections: { standby: number; main: number };
  steps: Array<{ step: string; ms: number; roundTrip?: number }>;
  at: string;
}

export async function gate(opts: { bin: string; port: number; candidate: string; previous?: string; node?: string; settle?: number; log?: (line: string) => void }): Promise<GateRecord> {
  const log = opts.log ?? ((line: string) => console.error(line));
  const settle = (opts.settle ?? 5) * 1000;
  const node = opts.node ?? process.execPath;
  const record: GateRecord = {
    passed: false,
    server: serverHash(opts.candidate),
    static: staticHash(opts.candidate),
    previous: opts.previous ? { server: serverHash(opts.previous), static: staticHash(opts.previous) } : null,
    postgres: '',
    node: execFileSync(node, ['--version']).toString().trim(),
    schemaChanges: [],
    connections: { standby: 0, main: 0 },
    steps: [],
    at: new Date().toISOString(),
  };
  const db = await standIn(opts.bin, opts.port);
  record.postgres = db.postgres;
  const running = new Set<Server>();
  const start = async (release: string) => {
    const server = await startServer(release, db.url, node);
    running.add(server);
    return server;
  };
  const stop = async (server: Server, signal?: NodeJS.Signals) => {
    await server.stop(signal);
    running.delete(server);
  };
  const step = async (name: string, fn: () => Promise<ProbeResult | void>) => {
    const t = Date.now();
    log(`- ${name}`);
    try {
      const result = await fn();
      record.steps.push({ step: name, ms: Date.now() - t, ...(result?.roundTrip !== undefined ? { roundTrip: result.roundTrip } : {}) });
    } catch (err) {
      throw Object.assign(new GateFailed((err as Error).message), { step: name });
    }
  };
  const candidate = (write: boolean) => ({ release: opts.candidate, write, settle });
  try {
    await step('the candidate imports nothing but Node builtins', async () => {
      const foreign = foreignImports(opts.candidate);
      if (foreign.length) throw new GateFailed(`server.js imports ${foreign.join(', ')}, which the host does not have: a partial build?`);
    });
    let live: Server | undefined;
    let drawnBefore = '';
    if (opts.previous) {
      const previous = { release: opts.previous, write: true, settle };
      await step('the previous release starts on a fresh database and draws', async () => {
        live = await start(opts.previous!);
        return ready(live, previous);
      });
      drawnBefore = db.psql("select string_agg(client || ':' || no, ',' order by id) from strokes where client like 'probe-%'");
      const before = db.psql(CATALOG).split('\n');
      await step('the candidate starts on what it left, and keeps its tables and strokes', async () => {
        await stop(live!);
        live = await start(opts.candidate);
        const result = await ready(live, candidate(true));
        const after = db.psql(CATALOG).split('\n');
        record.schemaChanges = [...before.filter((l) => !after.includes(l)).map((l) => `- ${l}`), ...after.filter((l) => !before.includes(l)).map((l) => `+ ${l}`)];
        const drawn = drawnBefore.split(',');
        const kept = Number(db.psql(`select count(*) from strokes where client || ':' || no = any(string_to_array('${drawnBefore}', ','))`));
        if (kept !== drawn.length) throw new GateFailed(`of ${drawn.length} strokes drawn before it started, ${kept} are left`);
        return result;
      });
    } else {
      await step('the candidate starts on a fresh database and draws', async () => {
        live = await start(opts.candidate);
        return ready(live, candidate(true));
      });
    }
    for (const n of [1, 2]) {
      await step(`the candidate is killed and starts again (${n} of 2)`, async () => {
        await stop(live!, 'SIGKILL');
        live = await start(opts.candidate);
        return ready(live, candidate(true));
      });
    }
    if (opts.previous) {
      const previous = { release: opts.previous, write: true, settle };
      await step('rolled back, the previous release starts on what the candidate left and draws', async () => {
        await stop(live!);
        live = await start(opts.previous!);
        return ready(live, previous);
      });
      await step('the candidate starts beside it, as the dark start does, while it keeps drawing', async () => {
        const dark = await start(opts.candidate);
        await ready(dark, candidate(false));
        const result = await ready(live!, previous);
        await stop(dark);
        await ready(live!, { ...previous, write: false, settle: 0 });
        return result;
      });
    }
    record.passed = true;
  } catch (err) {
    if (!(err instanceof GateFailed)) throw err;
    record.failed = { step: (err as GateFailed & { step?: string }).step ?? 'setup', reason: err.message };
  } finally {
    for (const server of running) await server.stop('SIGKILL');
    for (const seen of db.proxy.seen) {
      if (seen['kyber.live'] === 'on') record.connections.standby++;
      if (seen['kyber.live'] === 'main') record.connections.main++;
    }
    await db.close();
  }
  return record;
}

if (import.meta.main) {
  const { values } = parseArgs({
    options: {
      bin: { type: 'string' },
      port: { type: 'string' },
      candidate: { type: 'string' },
      previous: { type: 'string' },
      node: { type: 'string' },
      settle: { type: 'string', default: '5' },
      hold: { type: 'boolean', default: false },
    },
  });
  if (!values.bin || !values.port || (!values.candidate && !values.hold)) {
    console.error('usage: node standin.ts --bin <bin dir> --port <first of two free ports> (--candidate <release> [--previous <release>] [--node <node>] [--settle <s>] | --hold)');
    process.exit(2);
  }
  if (values.hold) {
    // Just the database, its URL printed, until stdin closes or a signal comes.
    const db = await standIn(values.bin, Number(values.port));
    console.log(db.url);
    const close = async () => {
      await db.close();
      process.exit(0);
    };
    process.on('SIGTERM', close);
    process.on('SIGINT', close);
    process.stdin.on('end', close).resume();
  } else if (values.candidate) {
    const record = await gate({ bin: values.bin, port: Number(values.port), candidate: values.candidate, previous: values.previous, node: values.node, settle: Number(values.settle) });
    writeFileSync(path.join(values.candidate, 'standin.json'), JSON.stringify(record, null, 2) + '\n');
    console.log(JSON.stringify(record, null, 2));
    process.exit(record.passed ? 0 : 1);
  }
}
