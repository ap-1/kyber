// cutover.sh on a stand-in for Draw's host: a container running systemd, with the service set up as the host had it
// before adoption (the bundle in place, `Restart=always` and no start limit), and a poller beside it that asks the live
// port for health every 100 ms, so each test says how long visitors would have had no answer. The database is
// routed-db.ts's, on this machine, reached through host.docker.internal: a primary, a standby and a proxy that routes
// live queries to the standby.
//
// DRAW_TEST_DOCKER names the Docker context to run the container in, KYBER_TEST_BIN a Postgres bin directory with
// kyber installed, KYBER_TEST_PORT the first of five free ports (two for the database, three for the bundle test
// rollout.sh runs). It runs the checkout's build (`nub run build` in examples/draw), and skips without any of them.
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { after, before, test } from 'node:test';
import { serverHash, staticHash } from '../release.ts';


const context = process.env.DRAW_TEST_DOCKER;
const bin = process.env.KYBER_TEST_BIN;
const port = Number(process.env.KYBER_TEST_PORT ?? 0);
const draw = path.resolve(import.meta.dirname, '../..');
const built = existsSync(path.join(draw, 'dist-server/server.js')) && existsSync(path.join(draw, 'dist/index.html'));
const skip = !context
  ? 'DRAW_TEST_DOCKER names no Docker context'
  : !bin || !port
    ? 'KYBER_TEST_BIN and KYBER_TEST_PORT name no Postgres to make a stand-in with'
    : !built && 'examples/draw is not built: nub run build';

const name = `draw-rollout-host-${process.pid}`;
const docker = (...args: string[]) => execFileSync('docker', ['--context', context!, ...args], { encoding: 'utf8' });
/** A command in the container, as root, its output and status. */
const sh = (command: string) => {
  const r = spawnSync('docker', ['--context', context!, 'exec', name, 'bash', '-c', command], { encoding: 'utf8' });
  return { status: r.status, out: `${r.stdout}${r.stderr}` };
};
const ok = (command: string) => {
  const r = sh(command);
  assert.equal(r.status, 0, `${command}\n${r.out}`);
  return r.out.trim();
};
const prop = (property: string) => ok(`systemctl show kyber-canvas -p ${property} --value`);
const live = () => ok('readlink /opt/kyber-canvas/current | sed s#releases/##');

/** routed-db.ts, a process of its own: its proxy must answer while this one waits on docker. */
let db: ChildProcess | undefined;
let work = '';
let goodServer = '';
/** The service listens on the container's own address, not the loopback, so every check must ask where it listens. */
let origin = '';

/** A release from the checkout's build: `server` replaces its server.js, `page` its index.html. */
function release(id: string, opts: { server?: string | false; page?: (html: string) => string; asset?: string; manifest?: object } = {}): string {
  const dir = path.join(work, id);
  cpSync(path.join(draw, 'dist'), path.join(dir, 'dist'), { recursive: true });
  mkdirSync(path.join(dir, 'dist-server'), { recursive: true });
  mkdirSync(path.join(dir, 'deploy'), { recursive: true });
  const real = readFileSync(path.join(draw, 'dist-server/server.js'), 'utf8');
  if (opts.server === undefined) writeFileSync(path.join(dir, 'dist-server/server.js'), real);
  else if (opts.server !== false) {
    writeFileSync(path.join(dir, 'dist-server/real.js'), real);
    writeFileSync(path.join(dir, 'dist-server/server.js'), opts.server);
  }
  if (opts.page) {
    const index = path.join(dir, 'dist/index.html');
    writeFileSync(index, opts.page(readFileSync(index, 'utf8')));
  }
  if (opts.asset) writeFileSync(path.join(dir, 'dist/assets', opts.asset), `/* ${id} */\n`);
  for (const file of ['cutover.sh', 'probe.ts']) cpSync(path.join(draw, 'deploy', file), path.join(dir, 'deploy', file));
  const server = opts.server === false ? '' : serverHash(dir);
  writeFileSync(path.join(dir, 'manifest.json'), JSON.stringify({ id, server, static: staticHash(dir), ...opts.manifest }));
  const tgz = `${dir}.tgz`;
  execFileSync('tar', ['--no-xattrs', '-C', dir, '-czf', tgz, '.'], { env: { ...process.env, COPYFILE_DISABLE: '1' } });
  docker('cp', tgz, `${name}:/root/${id}.tgz`);
  return `/root/${id}.tgz`;
}

/** Runs cutover.sh from a release's own copy, as rollout.sh does, with short checks. */
function cutover(args: string) {
  return sh(`DRAW_SETTLE=4 DRAW_DEADLINE=20 bash /root/deploy/cutover.sh ${args}`);
}

/** The longest stretch, in ms, the poller found the live port without a healthy answer since `from`. */
function outage(from: number): number {
  const rows = ok('cat /run/poll.log').split('\n').map((l) => l.split(' ').map(Number) as [number, number]);
  let longest = 0;
  let down: number | undefined;
  for (const [t, up] of rows) {
    if (t < from) continue;
    if (!up) down ??= t;
    else if (down !== undefined) {
      longest = Math.max(longest, t - down);
      down = undefined;
    }
  }
  return down === undefined ? longest : Infinity;
}
const now = () => Number(ok('date +%s%3N'));

before(async () => {
  if (skip) return;
  work = mkdtempSync(path.join(tmpdir(), 'draw-host-'));
  db = spawn(process.execPath, [path.join(import.meta.dirname, 'routed-db.ts'), bin!, String(port)], { stdio: ['pipe', 'pipe', 'inherit'] });
  const [line] = (await Promise.race([once(createInterface({ input: db.stdout! }), 'line'), once(db, 'exit').then(() => assert.fail('the database exited'))])) as [string];
  const url = new URL(line);
  url.hostname = 'host.docker.internal';
  docker('build', '-q', '-t', 'draw-rollout-host:test', import.meta.dirname);
  docker('run', '-d', '--name', name, '--privileged', '--cgroupns=host', '-v', '/sys/fs/cgroup:/sys/fs/cgroup:rw', '--tmpfs', '/run', '--tmpfs', '/run/lock', '--add-host', 'host.docker.internal:host-gateway', 'draw-rollout-host:test');
  for (let i = 0; !/running|degraded/.test(sh('systemctl is-system-running').out); i++) {
    assert.ok(i < 100, 'systemd did not boot');
    await new Promise((r) => setTimeout(r, 100));
  }
  goodServer = serverHash(draw);
  origin = `http://${ok('hostname -i').split(' ')[0]}:3415`;
  // The host as it was: the bundle in place, macOS's AppleDouble files and a hand-made backup beside it.
  docker('cp', path.join(draw, 'dist'), `${name}:/opt/kyber-canvas-dist`);
  ok('mkdir -p /opt/kyber-canvas/dist-server && mv /opt/kyber-canvas-dist /opt/kyber-canvas/dist && touch /opt/kyber-canvas/dist/._index.html /opt/kyber-canvas/dist/index.html.bak');
  docker('cp', path.join(draw, 'dist-server/server.js'), `${name}:/opt/kyber-canvas/dist-server/server.js`);
  docker('cp', path.join(draw, 'deploy'), `${name}:/root/deploy`);
  ok(`printf 'DATABASE_URL=%s\\nHOST=%s\\nPORT=3415\\nSTATIC=/opt/kyber-canvas/dist\\n' '${url}' '${new URL(origin).hostname}' > /etc/kyber-canvas.env && chmod 600 /etc/kyber-canvas.env`);
  ok(`cat > /etc/systemd/system/kyber-canvas.service <<'UNIT'
[Unit]
Description=Kyber shared canvas (examples/draw)
After=docker.service network-online.target
Wants=network-online.target
StartLimitIntervalSec=0
[Service]
EnvironmentFile=/etc/kyber-canvas.env
ExecStart=/opt/node/bin/node /opt/kyber-canvas/dist-server/server.js
Restart=always
RestartSec=2
DynamicUser=yes
LimitNOFILE=65536
MemoryMax=2G
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload && systemctl start kyber-canvas`);
  ok(`cat > /root/poll.mjs <<'POLL'
import { appendFileSync } from 'node:fs';
for (;;) {
  const t = Date.now();
  let up = 0;
  try {
    const res = await fetch('${origin}/api/demo/health', { signal: AbortSignal.timeout(1000) });
    up = res.status === 200 ? 1 : 0;
    await res.arrayBuffer();
  } catch {}
  appendFileSync('/run/poll.log', t + ' ' + up + '\\n');
  await new Promise((r) => setTimeout(r, 100));
}
POLL
systemd-run --quiet --unit=poller /opt/node/bin/node /root/poll.mjs`);
  ok(`/opt/node/bin/node /root/deploy/probe.ts --url ${origin} --deadline 30`);
});

after(async () => {
  if (skip) return;
  if (!process.env.DRAW_TEST_KEEP) spawnSync('docker', ['--context', context!, 'rm', '-f', name]);
  db?.stdin?.end();
  if (db && db.exitCode === null) await once(db, 'exit');
  rmSync(work, { recursive: true, force: true });
});

/** rollout.sh, as an operator runs it, with the container as the host. */
function rollout(...args: string[]) {
  const r = spawnSync('bash', [path.join(draw, 'deploy/rollout.sh'), ...args], {
    encoding: 'utf8',
    env: { ...process.env, DRAW_SSH: `docker --context ${context} exec -i ${name} bash -c`, KYBER_TEST_BIN: bin, KYBER_TEST_PORT: String(port + 2) },
  });
  return { status: r.status, out: `${r.stdout}${r.stderr}` };
}

test('adopt makes the bundle running in place the first release, and the same server.js keeps serving from it', { skip }, () => {
  const from = now();
  assert.match(rollout('status').out, /not adopted; run cutover\.sh adopt/);
  const r = rollout('adopt');
  assert.equal(r.status, 0, r.out);
  assert.equal(live(), `adopted-${goodServer.slice(0, 12)}`);
  assert.match(ok('grep ^ExecStart= /etc/systemd/system/kyber-canvas.service'), /STATIC=\/opt\/kyber-canvas\/current\/dist .*\/opt\/kyber-canvas\/current\/dist-server\/server\.js/);
  assert.equal(ok('ls /opt/kyber-canvas/current/dist | grep -c -e "^\\._" -e "\\.bak$" || true'), '0');
  assert.equal(ok(`stat -c %a /opt/kyber-canvas/current/dist/index.html`), '644');
  assert.ok(outage(from) < 5000, `down ${outage(from)} ms`);
  // Again, it changes nothing.
  const pid = prop('MainPID');
  assert.equal(cutover('adopt').status, 0);
  assert.equal(prop('MainPID'), pid);
});

test('a release whose page is not the one its manifest names, or with no server.js, is refused, and nothing changes', { skip }, () => {
  const pid = prop('MainPID');
  const before = live();
  let r = cutover(`deploy ${release('other-page', { manifest: { static: '0'.repeat(64) } })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /dist\/ is not the page its manifest names/);
  r = cutover(`deploy ${release('no-server', { server: false })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /holds no dist-server\/server\.js/);
  assert.equal(prop('MainPID'), pid);
  assert.equal(live(), before);
  assert.equal(ok('ls -A /opt/kyber-canvas/releases | grep -c incoming || true'), '0');
});

test("a page-only release goes live with no restart, and a page loaded before still gets its old assets", { skip }, () => {
  const pid = prop('MainPID');
  const from = now();
  const old = ok("ls /opt/kyber-canvas/current/dist/assets | grep '\\.js$' | head -1");
  const r = cutover(`deploy ${release('page', { page: (html) => html.replace('</head>', '<meta name="draw-test" content="page" /></head>'), asset: 'page-only.js' })}`);
  assert.equal(r.status, 0, r.out);
  assert.match(r.out, /page only: .* no restart/);
  assert.equal(live(), 'page');
  assert.equal(prop('MainPID'), pid);
  assert.match(ok(`curl -fsS ${origin}/`), /draw-test/);
  ok(`curl -fsS -o /dev/null ${origin}/assets/${old}`);
  ok(`curl -fsS -o /dev/null ${origin}/assets/page-only.js`);
  assert.equal(outage(from), 0);
});

test('a page-only release whose page the server cannot serve is refused, and `previous` stays', { skip }, () => {
  const pid = prop('MainPID');
  const [cur, prev] = [live(), ok('readlink /opt/kyber-canvas/previous')];
  const r = cutover(`deploy ${release('broken-page', { page: (html) => html.replace('</head>', '<script type="module" src="/assets/missing.js"></script></head>') })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /did not serve broken-page's page/);
  assert.equal(live(), cur);
  assert.equal(ok('readlink /opt/kyber-canvas/previous'), prev);
  assert.equal(prop('MainPID'), pid);
});

test('--static-only keeps the live server.js even when the release brings another', { skip }, () => {
  const pid = prop('MainPID');
  const r = cutover(`deploy --static-only ${release('static-only', { server: "await import('./real.js');\n", page: (html) => html.replace('</head>', '<meta name="draw-test" content="static-only" /></head>') })}`);
  assert.equal(r.status, 0, r.out);
  assert.match(r.out, /live server\.js is carried over/);
  assert.equal(live(), `static-only-on-${goodServer.slice(0, 8)}`);
  assert.equal(ok('sha256sum /opt/kyber-canvas/current/dist-server/server.js | cut -d" " -f1'), goodServer);
  assert.equal(prop('MainPID'), pid);
  assert.match(ok(`curl -fsS ${origin}/`), /content="static-only"/);
  // Its manifest and status name the server it runs, not the one the build made.
  assert.match(cutover('status').out, new RegExp(`current: +static-only-on-\\w+ \\(server ${goodServer.slice(0, 12)}\\)`));
  assert.equal(ok("/opt/node/bin/node -p 'JSON.parse(require(\"fs\").readFileSync(\"/opt/kyber-canvas/current/manifest.json\", \"utf8\")).server'"), goodServer);
  // Only the assets the page it replaced names come along: page-only.js, which that page never named, doesn't.
  assert.equal(sh(`curl -fsS -o /dev/null ${origin}/assets/page-only.js`).status, 22);
});

test("a server.js whose driver can't run cursors on a routed host never reaches the live port", { skip }, () => {
  // The checkout's bundle with its driver's fallback taken out: a routed host's standby refuses the cursors live query
  // and nothing moves it to main, as in the bundle that took the site down.
  const real = readFileSync(path.join(draw, 'dist-server/server.js'), 'utf8');
  const patched = real.replace(/function unloggedInRecovery\(e\) \{/, '$& return false;');
  assert.notEqual(patched, real, "the bundle has no unloggedInRecovery(e) to take out: update this test to the driver's fallback");
  const pid = prop('MainPID');
  const before = live();
  const from = now();
  const r = cutover(`deploy ${release('no-fallback', { server: patched })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /dark start/);
  assert.match(r.out, /cannot access temporary or unlogged relations during recovery/);
  assert.match(r.out, /did not start beside the live server/);
  assert.equal(prop('MainPID'), pid);
  assert.equal(live(), before);
  assert.equal(outage(from), 0);
  assert.equal(sh('systemctl is-active kyber-canvas-candidate').out.trim(), 'inactive');
});

test("a server.js whose live feed pages can't read never reaches the live port", { skip }, () => {
  // The checkout's bundle with the feed's files gone: its health and stream are fine, but a page that follows the feed
  // finds nothing to start from.
  const real = readFileSync(path.join(draw, 'dist-server/server.js'), 'utf8');
  const patched = real.replace(String.raw`/^\/api\/demo\/(live|start)\/(\d{1,12})\.bin$/`, '/^$/');
  assert.notEqual(patched, real, "the bundle has no route for the feed's files: update this test to the feed");
  const pid = prop('MainPID');
  const before = live();
  const from = now();
  const r = cutover(`deploy ${release('no-feed', { server: patched })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /start\/\d+\.bin answered 404/);
  assert.match(r.out, /did not start beside the live server/);
  assert.equal(prop('MainPID'), pid);
  assert.equal(live(), before);
  assert.equal(outage(from), 0);
});

test('a server change goes live once its dark start is ready, and `previous` is what was live', { skip }, () => {
  const pid = prop('MainPID');
  const before = live();
  const from = now();
  const r = cutover(`deploy ${release('server-change', { server: "await import('./real.js');\n" })}`);
  assert.equal(r.status, 0, r.out);
  assert.match(r.out, /dark start: server-change/);
  assert.equal(live(), 'server-change');
  assert.equal(ok('readlink /opt/kyber-canvas/previous'), `releases/${before}`);
  assert.notEqual(prop('MainPID'), pid);
  const down = outage(from);
  assert.ok(down < 5000, `down ${down} ms`);
  console.log(`# a cutover left the live port without an answer for ${down} ms`);
});

test('a server.js that fails only once it is the live service is rolled back, and systemd is left running the old one', { skip }, async () => {
  const before = live();
  const from = now();
  // Ready on the dark start's port, refused on the live one: the failure lands after the cutover.
  const r = cutover(`deploy ${release('live-port-only', { server: "if (process.env.PORT === '3415') { console.error('start: refused on the live port'); process.exit(1); }\nawait import('./real.js');\n" })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /dark start: live-port-only/);
  assert.match(r.out, /start: refused on the live port/);
  assert.match(r.out, /rolled back: .* is live/);
  assert.equal(live(), before);
  const down = outage(from);
  assert.ok(down < 15_000, `down ${down} ms`);
  console.log(`# a failed cutover and its rollback left the live port without an answer for ${down} ms`);
  const pid = prop('MainPID');
  await new Promise((resolve) => setTimeout(resolve, 3000));
  assert.equal(prop('MainPID'), pid);
  assert.equal(`${prop('ActiveState')}/${prop('SubState')}`, 'active/running');
});

test('a server.js that dies after it is ready, while settling, is rolled back', { skip }, () => {
  const before = live();
  const r = cutover(`deploy ${release('dies-later', { server: "if (process.env.PORT === '3415') setTimeout(() => process.exit(1), 2500);\nawait import('./real.js');\n" })}`);
  assert.notEqual(r.status, 0);
  assert.match(r.out, /rolled back: .* is live/);
  assert.equal(live(), before);
});

test('a rollout finishes, rollback and all, when the connection that started it drops', { skip }, async () => {
  const before = live();
  const tgz = release('dropped', { server: "if (process.env.PORT === '3415') process.exit(1);\nawait import('./real.js');\n" });
  const client = spawn('docker', ['--context', context!, 'exec', name, 'bash', '-c', `DRAW_SETTLE=4 DRAW_DEADLINE=20 bash /root/deploy/cutover.sh deploy ${tgz}`], { stdio: 'ignore' });
  await new Promise((resolve) => setTimeout(resolve, 1500));
  // A second rollout while it runs is refused.
  const second = cutover(`deploy ${tgz}`);
  assert.notEqual(second.status, 0);
  assert.match(second.out, /another rollout is running/);
  // Reading what's live needs no lock.
  const status = cutover('status');
  assert.equal(status.status, 0, status.out);
  assert.match(status.out, new RegExp(`current: +${before}`));
  client.kill('SIGKILL');
  for (let i = 0; sh('systemctl is-active kyber-canvas-rollout').out.trim() === 'active'; i++) {
    assert.ok(i < 600, 'the rollout did not finish');
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.match(ok('journalctl -t kyber-canvas-rollout -o cat --no-pager | tail -n 40'), /rolled back: .* is live/);
  assert.equal(live(), before);
  ok(`/opt/node/bin/node /root/deploy/probe.ts --url ${origin} --deadline 10`);
});

test('rollback puts `previous` back, checked the same way', { skip }, () => {
  const cur = live();
  const prev = ok('readlink /opt/kyber-canvas/previous | sed s#releases/##');
  const r = cutover('rollback');
  assert.equal(r.status, 0, r.out);
  assert.equal(live(), prev);
  assert.equal(ok('readlink /opt/kyber-canvas/previous | sed s#releases/##'), cur);
  assert.match(cutover('status').out, new RegExp(`current: +${prev}`));
});

test("rollout.sh builds the checkout, runs Draw's tests on a routed database, and puts it live through a dark start", { skip }, () => {
  // A live server.js that isn't the build's, so that the rollout takes the whole road.
  if (ok('sha256sum /opt/kyber-canvas/current/dist-server/server.js | cut -d" " -f1') === goodServer) assert.equal(cutover('rollback').status, 0);
  const pid = prop('MainPID');
  const from = now();
  const r = rollout('--allow-dirty');
  const out = r.out;
  assert.equal(r.status, 0, out);
  assert.match(out, /running Draw's tests/);
  assert.match(out, /Draw's tests passed/);
  assert.match(out, /dark start: /);
  assert.match(live(), new RegExp(`-${goodServer.slice(0, 8)}$`));
  assert.equal(ok('sha256sum /opt/kyber-canvas/current/dist-server/server.js | cut -d" " -f1'), goodServer);
  assert.notEqual(prop('MainPID'), pid);
  assert.ok(outage(from) < 5000, `down ${outage(from)} ms`);
  // Old releases are pruned to the newest five, `current` and `previous` among what's left.
  const kept = ok('ls /opt/kyber-canvas/releases').split('\n');
  assert.ok(kept.length <= 5, kept.join(' '));
  assert.ok(kept.includes(live()) && kept.includes(ok('readlink /opt/kyber-canvas/previous | sed s#releases/##')), kept.join(' '));
});
