// The server bundle as `nub run build` makes it for a deploy, built in a copy of this checkout's layout whose
// kybersql/dist is a decoy, as a dist built by hand at an older commit is: it holds kybersql's source alone.
//
// With KYBER_TEST_BIN, a Postgres install's bin directory with kyber installed, and KYBER_TEST_PORT, the first of three
// free ports, it also starts that bundle on a primary, a streaming standby and a proxy in front that routes live queries
// to the standby, as Draw's host does (`proxy` in kybersql's test helpers), where `cursors`, an unlogged table, has to
// run on main.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { appendFileSync, copyFileSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, sep } from 'node:path';
import { after, before, test } from 'node:test';
import { build, type Rolldown } from 'vite';

const draw = import.meta.dirname;
const kybersql = realpathSync(join(draw, '../../kybersql'));
const bin = process.env.KYBER_TEST_BIN;
const base = Number(process.env.KYBER_TEST_PORT ?? 0);
const run = (tool: string, ...args: string[]) => execFileSync(`${bin}/${tool}`, args, { env: { ...process.env, LANG: 'en_US.UTF-8' }, stdio: ['ignore', 'pipe', 'pipe'] }).toString();
// A made standby before Postgres 16 refuses every live query.
const version = bin ? Number(run('pg_config', '--version').match(/PostgreSQL (\d+)/)![1]) : 0;
const routed = !bin || !base ? 'KYBER_TEST_BIN and KYBER_TEST_PORT name no Postgres to make clusters with' : version < 16 && 'live queries on a standby need Postgres 16';
const DECOY = 'kybersql/dist from an older commit';

const root = realpathSync(mkdtempSync(join(tmpdir(), 'kyber-draw-bundle-')));
// kybersql with a decoy dist, which this example's copy links to as the checkout's links to kybersql.
const decoy = join(root, 'kybersql');
let chunk: Rolldown.OutputChunk;

before(async () => {
  const kyber = decoy;
  mkdirSync(join(kyber, 'dist'), { recursive: true });
  copyFileSync(join(kybersql, 'package.json'), join(kyber, 'package.json'));
  symlinkSync(join(kybersql, 'src'), join(kyber, 'src'));
  symlinkSync(join(kybersql, 'node_modules'), join(kyber, 'node_modules'));
  writeFileSync(join(kyber, 'dist/index.js'), `export function postgres() { throw new Error(${JSON.stringify(DECOY)}); }\nexport default postgres;\n`);
  const copy = join(root, 'examples/draw');
  mkdirSync(join(copy, 'node_modules'), { recursive: true });
  for (const file of ['package.json', 'tsconfig.json', 'vite.config.ts', 'server.ts']) copyFileSync(join(draw, file), join(copy, file));
  symlinkSync(join(draw, 'src'), join(copy, 'src'));
  for (const name of readdirSync(join(draw, 'node_modules'))) symlinkSync(name === 'kybersql' ? kyber : join(draw, 'node_modules', name), join(copy, 'node_modules', name));
  const output = (await build({ root: copy, configFile: join(copy, 'vite.config.ts'), logLevel: 'silent', build: { ssr: 'server.ts', outDir: join(root, 'dist-server') } })) as Rolldown.RolldownOutput;
  chunk = output.output[0];
});

after(() => {
  if (!process.env.KYBER_TEST_KEEP) rmSync(root, { recursive: true, force: true });
});

test('the server bundle holds kybersql from its source, beside a kybersql/dist built at an older commit', () => {
  const ours = chunk.moduleIds.filter((id) => [kybersql, decoy].some((dir) => id.startsWith(dir + sep)) && !id.includes(`${sep}node_modules${sep}`));
  assert.ok(ours.includes(join(kybersql, 'src', 'live.ts')), `kybersql's modules in the bundle: ${ours.join(', ')}`);
  assert.deepEqual(ours.filter((id) => !id.startsWith(join(kybersql, 'src') + sep)), []);
  assert.ok(!chunk.code.includes(DECOY));
});

test('the bundle starts on a host that runs live queries on a standby, and a cursor posted to it comes back', { skip: routed }, async () => {
  const { proxy } = await import('../../kybersql/test/helpers.ts');
  const clusters = join(root, 'clusters');
  const primary = join(clusters, 'primary');
  const standby = join(clusters, 'standby');
  const conf = (dir: string, ...lines: string[]) => appendFileSync(join(dir, 'postgresql.conf'), lines.join('\n') + '\n');
  const start = (dir: string, port: number) => {
    try {
      run('pg_ctl', '-D', dir, '-o', `-p ${port} -k /tmp`, '-l', `${dir}.log`, '-w', 'start');
    } catch (e) {
      throw new Error(`${dir} did not start: ${readFileSync(`${dir}.log`, 'utf8').split('\n').slice(-6).join('\n')}`, { cause: e });
    }
  };
  const url = `http://127.0.0.1:${base + 2}`;
  let host: Awaited<ReturnType<typeof proxy>> | undefined;
  let server: ReturnType<typeof spawn> | undefined;
  try {
    run('initdb', '-D', primary, '-U', 'postgres', '--auth=trust', '-E', 'UTF8', '--locale=C');
    conf(primary, 'wal_level = logical', 'max_wal_senders = 10', 'max_replication_slots = 10', "listen_addresses = '127.0.0.1'");
    start(primary, base);
    run('pg_basebackup', '-h', '127.0.0.1', '-p', String(base), '-U', 'postgres', '-D', standby, '-R', '-X', 'stream');
    conf(standby, 'hot_standby = on', 'hot_standby_feedback = on');
    start(standby, base + 1);
    host = await proxy(`postgres://postgres@127.0.0.1:${base}/postgres`, true, false, `postgres://postgres@127.0.0.1:${base + 1}/postgres`);
    const started = (server = spawn(process.execPath, [join(root, 'dist-server/server.js')], {
      env: { ...process.env, DATABASE_URL: host.url, HOST: '127.0.0.1', PORT: String(base + 2) },
      stdio: ['ignore', 'pipe', 'pipe'],
    }));
    let printed = '';
    // It makes its tables on startup, then watches them: up once it prints its address, and a failure exits.
    await new Promise<void>((resolve, reject) => {
      const take = (d: Buffer) => {
        printed += d;
        if (printed.includes(url)) resolve();
      };
      started.stdout!.on('data', take);
      started.stderr!.on('data', take);
      started.once('exit', (code) => reject(new Error(`the server exited ${code}: ${printed.trim()}`)));
      setTimeout(() => reject(new Error(`the server printed no address in 60 s: ${printed.trim()}`)), 60_000).unref();
    });
    const client = `bundle-${process.pid}`;
    const stream = await fetch(`${url}/api/demo/stream`);
    const reader = stream.body!.getReader();
    const back = (async () => {
      let text = '';
      for (;;) {
        const { value, done } = await reader.read();
        if (done) return false;
        text += new TextDecoder().decode(value);
        if (text.split('\n\n').some((frame) => frame.includes('"kind":"cursors"') && frame.includes(client))) return true;
      }
    })();
    const posted = await fetch(`${url}/api/demo/events`, { method: 'POST', body: JSON.stringify({ clientId: client, events: [{ type: 'cursor_moved', data: { x: 10, y: 20, t: 1 } }] }) });
    assert.equal(posted.status, 204);
    assert.ok(await Promise.race([back, new Promise((r) => setTimeout(() => r(false), 15_000).unref())]), 'no cursors frame carried the posted cursor');
    await reader.cancel();
    // The standby was asked for each live query, and main for the one on `cursors`.
    const asked = host.seen.map((s) => s['kyber.live']).filter(Boolean);
    assert.ok(asked.includes('on') && asked.includes('main'), `kyber.live asked for: ${asked.join(', ')}`);
  } finally {
    if (server && server.exitCode === null) await new Promise((r) => (server!.once('exit', r), server!.kill('SIGTERM')));
    await host?.close();
    for (const dir of [standby, primary]) {
      try {
        run('pg_ctl', '-D', dir, '-m', 'immediate', '-w', 'stop');
      } catch {}
    }
  }
});
