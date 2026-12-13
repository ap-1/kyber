export { follow } from './feed.js';

// The caller owns the watch. One public board fans its deliveries out to many responses.
export function liveStream(watch) {
  const clients = new Set();
  const encoder = new TextEncoder();
  let current = { version: 0, rows: watch.initialData };

  function encode(frame) {
    return encoder.encode('data: ' + JSON.stringify(frame) + '\n\n');
  }

  function disconnect() {
    for (const client of clients) client.close();
  }

  async function pump() {
    try {
      for await (const { value, events, resynced } of watch.batches()) {
        const base = current.version;
        current = { version: base + 1, rows: value };
        if (!clients.size) continue;
        const frame = encode(resynced ? current : {
          base, version: current.version,
          edits: events.map(({ kind, key, oldIndex, newIndex, row }) =>
            ({ kind, key, oldIndex, newIndex, row: kind === 'removed' ? undefined : row })),
        });
        for (const client of clients) client.send(frame);
      }
    } finally {
      current = null;
      disconnect();
    }
  }

  function respond(request) {
    if (request.method !== 'GET') return new Response(null, { status: 405, headers: { Allow: 'GET' } });
    if (!current) return new Response(null, { status: 204 }); // stop EventSource retries
    const { signal } = request;
    signal.throwIfAborted();
    const seed = encode(current);
    let client;
    function detach() {
      signal.removeEventListener('abort', client.close);
      return clients.delete(client);
    }
    const body = new ReadableStream({
      start(controller) {
        client = {
          send(bytes) {
            // A slow tab reconnects for a snapshot rather than queuing a history.
            if (controller.desiredSize <= 0) client.close();
            else controller.enqueue(bytes);
          },
          close() {
            if (detach()) controller.close();
          },
        };
        clients.add(client);
        signal.addEventListener('abort', client.close);
        client.send(seed);
      },
      cancel() {
        detach();
      },
    });
    return new Response(body, { headers: {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-store, no-transform',
      'X-Accel-Buffering': 'no',
    } });
  }

  return {
    get initial() { return current; },
    get connections() { return clients.size; },
    respond, disconnect, finished: pump(),
  };
}
