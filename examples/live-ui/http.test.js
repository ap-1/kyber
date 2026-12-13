import test from 'node:test';
import assert from 'node:assert/strict';
import { liveStream } from 'kybersql/http';

const request = signal => new Request('https://example.org/departures', { signal });
const seed = [{ id: 1, city: 'London' }];

async function read(reader) {
  const { value } = await reader.read();
  const text = new TextDecoder().decode(value);
  assert.match(text, /^data: .*\n\n$/);
  return JSON.parse(text.slice(6));
}

test('Web response: snapshots, edits, empty resync, slow reader and cancellation', async () => {
  let input;
  const batches = new ReadableStream({ start(controller) { input = controller; } });
  const stream = liveStream({ initialData: seed, batches: () => batches });
  const abort = new AbortController();
  const response = stream.respond(request(abort.signal));
  assert.equal(response.headers.get('content-type'), 'text/event-stream');
  const reader = response.body.getReader();
  const slow = stream.respond(request()).body.getReader();
  assert.deepEqual(await read(reader), { version: 0, rows: seed });

  const row = { id: 1, city: 'Lille' };
  const edit = { kind: 'changed', key: 1, oldIndex: 0, newIndex: 0, row };
  input.enqueue({ events: [{ ...edit, previous: seed[0], txids: ['12'] }], value: [row] });
  assert.deepEqual(await read(reader), { base: 0, version: 1, edits: [edit] });
  assert.equal(stream.connections, 1);
  assert.deepEqual(await read(slow), { version: 0, rows: seed });
  assert.ok((await slow.read()).done);

  const rejoined = stream.respond(request()).body.getReader();
  assert.deepEqual(await read(rejoined), { version: 1, rows: [row] });
  await rejoined.cancel();
  assert.equal(stream.connections, 1);
  input.enqueue({ events: [], value: [row], resynced: true });
  assert.deepEqual(await read(reader), { version: 2, rows: [row] });
  abort.abort();
  assert.equal(stream.connections, 0);
  assert.ok((await reader.read()).done);
  assert.throws(() => stream.respond(request(abort.signal)), { name: 'AbortError' });
  input.close();
  await stream.finished;
  assert.equal(stream.respond(request()).status, 204);
});

test('terminal watch error closes each response and rejects finished', async () => {
  const stream = liveStream({
    initialData: seed,
    async *batches() { throw Error('watch ended'); },
  });
  const reader = stream.respond(request()).body.getReader();
  await assert.rejects(stream.finished, /watch ended/);
  assert.equal(stream.initial, null);
  assert.equal(stream.connections, 0);
  assert.deepEqual(await read(reader), { version: 0, rows: seed });
  assert.ok((await reader.read()).done);
});
