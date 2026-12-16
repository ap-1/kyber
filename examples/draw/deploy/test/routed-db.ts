/**
 * A database for host.test.ts's service, routed as Draw's host routes it: a primary, its streaming standby, kyber
 * created in `draw`, and the proxy kybersql's tests use, which sends live queries to the standby. It runs as a process
 * of its own, so that its proxy answers while the test waits on docker: it prints the proxy's URL, and closes
 * everything when stdin closes or a signal comes.
 *
 *   node routed-db.ts <Postgres bin dir with kyber installed> <first of two free ports>
 */
import { execFileSync } from 'node:child_process';
import { appendFileSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { proxy } from '../../../../kybersql/test/helpers.ts';

const [bin, at] = process.argv.slice(2);
if (!bin || !at) {
  console.error('usage: node routed-db.ts <bin dir> <first of two free ports>');
  process.exit(2);
}
const port = Number(at);
const run = (tool: string, ...args: string[]) =>
  execFileSync(path.join(bin, tool), args, { env: { ...process.env, LANG: 'en_US.UTF-8' }, stdio: ['ignore', 'pipe', 'pipe'] }).toString();
const root = mkdtempSync(path.join(tmpdir(), 'draw-routed-'));
const primary = path.join(root, 'primary');
const standby = path.join(root, 'standby');
const conf = (dir: string, ...lines: string[]) => appendFileSync(path.join(dir, 'postgresql.conf'), lines.join('\n') + '\n');
const start = (dir: string, on: number) => {
  try {
    run('pg_ctl', '-D', dir, '-o', `-p ${on} -k /tmp`, '-l', `${dir}.log`, '-w', 'start');
  } catch (err) {
    throw new Error(`${dir} did not start: ${readFileSync(`${dir}.log`, 'utf8').split('\n').slice(-6).join('\n')}`, { cause: err });
  }
};
const psql = (on: number, sql: string) => run('psql', '-X', '-At', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1', '-p', String(on), '-U', 'postgres', '-d', 'draw', '-c', sql).trim();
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
  psql(port, 'create extension kyber');
  run('pg_basebackup', '-h', '127.0.0.1', '-p', String(port), '-U', 'postgres', '-D', standby, '-R', '-X', 'stream', '-c', 'fast');
  conf(standby, 'hot_standby = on', 'hot_standby_feedback = on');
  start(standby, port + 1);
  const lsn = psql(port, 'select pg_current_wal_lsn()');
  for (let i = 0; psql(port + 1, `select pg_last_wal_replay_lsn() >= '${lsn}'`) !== 't'; i++) {
    if (i > 300) throw new Error('the standby did not replay kyber');
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
} catch (err) {
  stop();
  throw err;
}
const host = await proxy(`postgres://postgres@127.0.0.1:${port}/draw`, true, false, `postgres://postgres@127.0.0.1:${port + 1}/draw`);
console.log(host.url);
const close = async () => {
  await host.close();
  stop();
  process.exit(0);
};
process.on('SIGTERM', close);
process.on('SIGINT', close);
process.stdin.on('end', close).resume();
