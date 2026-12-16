// standin.ts's gate on three releases made from the checkout's build: the build itself, which passes every step; the
// same bundle with its driver's fallback for unlogged tables taken out, as the bundle that took the site down lacked
// it, which a routed standby refuses; and a partial build that still imports `postgres`.
//
// KYBER_TEST_BIN names a Postgres bin directory with kyber installed, KYBER_TEST_PORT the first of two free ports. It
// runs the checkout's build (`nub run build` in examples/draw), and skips without either.
import assert from 'node:assert/strict';
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { after, before, test } from 'node:test';
import { gate } from '../standin.ts';

const bin = process.env.KYBER_TEST_BIN;
const port = Number(process.env.KYBER_TEST_PORT ?? 0);
const draw = path.resolve(import.meta.dirname, '../..');
const skip = !bin || !port
  ? 'KYBER_TEST_BIN and KYBER_TEST_PORT name no Postgres to make a stand-in with'
  : !existsSync(path.join(draw, 'dist-server/server.js')) && 'examples/draw is not built: nub run build';

let work = '';
const release = (id: string, server?: (code: string) => string) => {
  const dir = path.join(work, id);
  cpSync(path.join(draw, 'dist'), path.join(dir, 'dist'), { recursive: true });
  const code = readFileSync(path.join(draw, 'dist-server/server.js'), 'utf8');
  cpSync(path.join(draw, 'dist-server'), path.join(dir, 'dist-server'), { recursive: true });
  if (server) writeFileSync(path.join(dir, 'dist-server/server.js'), server(code));
  return dir;
};

before(() => {
  if (!skip) work = mkdtempSync(path.join(tmpdir(), 'draw-gate-'));
});
after(() => {
  if (work) rmSync(work, { recursive: true, force: true });
});

test('the build passes: it starts on what the previous release left, survives being killed, and the previous one starts again on what it left', { skip }, async () => {
  const record = await gate({ bin: bin!, port, candidate: release('build'), previous: release('live'), log: () => {} });
  assert.equal(record.passed, true, JSON.stringify(record.failed));
  assert.deepEqual(record.steps.map((s) => s.step), [
    'the candidate imports nothing but Node builtins',
    'the previous release starts on a fresh database and draws',
    'the candidate starts on what it left, and keeps its tables and strokes',
    'the candidate is killed and starts again (1 of 2)',
    'the candidate is killed and starts again (2 of 2)',
    'rolled back, the previous release starts on what the candidate left and draws',
    'the candidate starts beside it, as the dark start does, while it keeps drawing',
  ]);
  assert.deepEqual(record.schemaChanges, []);
  // The stand-in routed live queries to the standby, and the driver moved the unlogged one to main.
  assert.ok(record.connections.standby > 0 && record.connections.main > 0, JSON.stringify(record.connections));
});

test("a driver without the fallback for unlogged tables fails as it did on the host, before anything else", { skip }, async () => {
  const candidate = release('no-fallback', (code) => {
    const patched = code.replace(/function unloggedInRecovery\(e\) \{/, '$& return false;');
    assert.notEqual(patched, code, "the bundle has no unloggedInRecovery(e) to take out: update this test to the driver's fallback");
    return patched;
  });
  const record = await gate({ bin: bin!, port, candidate, previous: release('live'), log: () => {} });
  assert.equal(record.passed, false);
  assert.equal(record.failed?.step, 'the candidate starts on what it left, and keeps its tables and strokes');
  assert.match(record.failed!.reason, /^exited 1: start: cannot access temporary or unlogged relations during recovery/);
});

test('a partial build, which still imports postgres, fails before it starts', { skip }, async () => {
  const record = await gate({ bin: bin!, port, candidate: release('partial', (code) => `import postgres from "postgres";\n${code}`), log: () => {} });
  assert.equal(record.passed, false);
  assert.equal(record.failed?.step, 'the candidate imports nothing but Node builtins');
  assert.match(record.failed!.reason, /imports postgres/);
});
