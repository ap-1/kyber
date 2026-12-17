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
import { connect } from 'node:net';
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

test('the bundle starts on a host that runs live queries on a standby, sends a posted cursor back, drops what a blocked visitor sends, and outlives requests that each stopped it once', { skip: routed }, async () => {
  const { proxy } = await import('../../kybersql/test/helpers.ts');
  const { postgres } = await import('../../kybersql/src/index.ts');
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
    // The server takes a database with the extension, and watches on the standby, which must have replayed its creation by then.
    const psql = (port: number, text: string) => run('psql', '-XAtq', '-h', '127.0.0.1', '-p', String(port), '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c', text).trim();
    psql(base, 'create extension kyber');
    for (const until = Date.now() + 30_000; psql(base + 1, "select count(*) from pg_extension where extname = 'kyber'") !== '1'; ) {
      assert.ok(Date.now() < until, 'the standby never replayed the extension');
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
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
    const stream = await fetch(`${url}/api/demo/stream`);
    const reader = stream.body!.getReader();
    let streamed = '';
    void (async () => {
      const text = new TextDecoder();
      for (;;) {
        const { value, done } = await reader.read();
        if (done) return;
        streamed += text.decode(value, { stream: true });
      }
    })().catch(() => {}); // The server goes before the stream when an assertion fails.
    const until = async (what: string, met: () => boolean | Promise<boolean>) => {
      for (const end = Date.now() + 15_000; !(await met()); await new Promise((r) => setTimeout(r, 20))) assert.ok(Date.now() < end, what);
    };
    // Cloudflare names the visitor's address in this header.
    const draw = async (clientId: string, address: string) => {
      const events = [
        { type: 'cursor_moved', data: { x: 10, y: 20, t: 1 } },
        { type: 'clicked', data: { x: 10, y: 20, color: 'red', width: 8 } },
      ];
      const { status } = await fetch(`${url}/api/demo/events`, { method: 'POST', headers: { 'cf-connecting-ip': address }, body: JSON.stringify({ clientId, events }) });
      assert.equal(status, 204);
    };
    const shows = (clientId: string) => until(`nothing ${clientId} drew came back`, () =>
      ['cursors', 'batch'].every((kind) => streamed.split('\n\n').some((frame) => frame.includes(`"kind":"${kind}"`) && frame.includes(`"${clientId}"`))));
    await draw('vandal', '203.0.113.7');
    await draw('vandal6', '2001:db8:1:2::a');
    await shows('vandal');
    await shows('vandal6');

    // The live files: the next waits for its turn, the current one arrives as it is written, and what a page that joins
    // it needs first holds only what came before it. Every reader gets the same bytes.
    const { now, every } = (await (await fetch(`${url}/api/demo/live`)).json()) as { now: number; every: number };
    const n = Math.floor(now / every) + 1;
    const next = await fetch(`${url}/api/demo/live/${n}.bin`);
    assert.equal(next.headers.get('cache-control'), 'public, max-age=30, no-transform');
    let written = '';
    const whole = (async () => {
      const file = next.body!.getReader();
      const text = new TextDecoder();
      for (let part = await file.read(); !part.done; part = await file.read()) written += text.decode(part.value, { stream: true });
    })();
    const before = (await (await fetch(`${url}/api/demo/start/${n}.bin`)).json()) as { lastId: number; strokes: Array<{ client: string; points: number[]; ended: boolean }> };
    assert.deepEqual(before.strokes.map((d) => [d.client, d.points, d.ended]), [['vandal', [10, 20], true], ['vandal6', [10, 20], true]]);
    await draw('late', '203.0.113.9');
    await until('what was drawn did not reach the live file as it was written', () => written.includes('"late"') && written.includes('"kind":"status"'));
    assert.ok(!written.includes('"kind":"end"'), 'the file was held until it ended');
    await whole;
    assert.ok(written.endsWith('{"kind":"end"}\n'));
    assert.equal(await (await fetch(`${url}/api/demo/live/${n}.bin`)).text(), written);
    const events = written.split('\n').filter((l) => l.includes('"kind":"batch"')).flatMap((l) => (JSON.parse(l) as { events: Array<{ id: number }> }).events);
    assert.ok(events.length > 0 && events.every((e) => e.id > before.lastId));
    assert.equal((await fetch(`${url}/api/demo/live/${n + 9}.bin`)).status, 404);

    // Blocked by name, by the address they drew from, and, for one this server hasn't heard from, from the first they send.
    const db = postgres(host.url, { max: 1 });
    try {
      await db`insert into blocks (client) values ('vandal'), ('vandal6'), ('unheard')`;
      const located = (n: number) => until(`${n} blocked visitors' addresses weren't written down`, async () => (await db`select from blocks where address is not null`).length === n);
      await located(2);
      await draw('unheard', '198.51.100.9');
      await located(3);
      // Past the live query's delivery of those addresses, so a page with a new name is stopped by its address alone.
      await new Promise((r) => setTimeout(r, 500));
      streamed = '';
      await draw('vandal', '192.0.2.50');
      await draw('reloaded', '203.0.113.7');
      await draw('reloaded6', '2001:db8:1:2:ffff::1');
      await draw('unheard2', '198.51.100.9');
      await draw('neighbor', '203.0.113.8');
      await draw('neighbor6', '2001:db8:1:3::a');
      await shows('neighbor');
      await shows('neighbor6');
      for (const name of ['vandal', 'reloaded', 'reloaded6', 'unheard2']) assert.ok(!streamed.includes(`"${name}"`), `${name} was drawn`);
      assert.deepEqual((await db`select distinct client from events order by 1`).map((r) => r.client), ['late', 'neighbor', 'neighbor6', 'vandal', 'vandal6']);

      await db`delete from blocks`;
      await new Promise((r) => setTimeout(r, 500));
      await draw('reloaded', '203.0.113.7');
      await shows('reloaded');
    } finally {
      await db.end();
    }

    // Requests that each stopped the server once: a body of `null`, a path `URL` can't read, as a request and as a
    // socket's upgrade, a socket's message of `null`, and times `cursors.t` can't hold, which the next flush wrote.
    const raw = (text: string) =>
      new Promise<string>((resolve) => {
        let reply = '';
        const socket = connect(base + 2, '127.0.0.1', () => socket.write(text));
        socket.on('data', (d) => (reply += d)).on('error', () => {}).on('close', () => resolve(reply.split('\r\n')[0]!));
      });
    const post = async (body: string) => (await fetch(`${url}/api/demo/events`, { method: 'POST', headers: { 'cf-connecting-ip': '203.0.113.20' }, body })).status;
    assert.equal(await post('null'), 400);
    assert.equal(await post('"text"'), 400);
    assert.equal(await raw('GET //a:b HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'), 'HTTP/1.1 400 Bad Request');
    await raw('GET //a:b HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
    const ws = new WebSocket(`${url.replace('http:', 'ws:')}/api/demo/events`);
    await new Promise((resolve) => ws.addEventListener('open', resolve));
    ws.send('null');
    assert.equal(await new Promise((resolve) => ws.addEventListener('close', (e) => resolve(e.code))), 1003);
    const timed = (t: number) => [
      { type: 'cursor_moved', data: { x: 1, y: 2, t } },
      { type: 'clicked', data: { x: 1, y: 2, color: 'red', width: 8, t } },
      { type: 'drag_started', data: { x: 3, y: 4, color: 'red', width: 8, t } },
      { type: 'drag_moved', data: { x: 5, y: 6, t } },
      { type: 'drag_ended', data: { x: 7, y: 8, t } },
    ];
    for (const t of [1e300, -1e300, 2 ** 63]) assert.equal(await post(JSON.stringify({ clientId: 'reloaded', events: timed(t) })), 204);
    await new Promise((r) => setTimeout(r, 300));
    await draw('survivor', '203.0.113.21');
    await shows('survivor');
    assert.equal(server.exitCode, null);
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
