import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import postgres from 'kybersql';
import { proposedLive } from './proposal.js';
import { render as react } from './server-build/react.js';
import { render as solid } from './server-build/solid.js';
import { render as qwik } from './server-build/entry.ssr.js';

const pages = new Map([['/react', react], ['/solid', solid], ['/qwik', qwik]]);

async function page(path, initial) {
  const render = pages.get(path);
  const html = await render(initial);
  const boot = render === qwik ? '' : `
    <script>window.initial=${JSON.stringify(initial).replaceAll('<', '\\u003c')}</script>
    <script type="module" src="${path}.js"></script>`;
  return `<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width">
    <title>Departures</title>
    <style>
      :root { color-scheme: light dark; font: 18px system-ui }
      body { max-width: 24rem; margin: 3rem auto; padding: 0 1rem }
      nav { display:flex; gap: 1rem; font-size: 15px }
      a { color: inherit; padding-bottom: 3px }
      h1 { font-size: 1.6rem; margin: 1.5rem 0 .5rem }
      ul { margin: 0; padding: 0; list-style: none }
      li { border-top: 1px solid color-mix(in srgb, currentColor 20%, transparent); padding: .65rem 0 }
    </style>
    <nav><a href="/react">React</a><a href="/solid">Solid</a><a href="/qwik">Qwik</a></nav>
    <h1>Departures</h1><main>${html}</main>${boot}`;
}

function send(response, data) {
  // Don't queue an unlimited history for a slow tab. Reconnecting gets the latest list.
  if (response.writableEnded) return;
  if (response.writableNeedDrain) response.end();
  else response.write('data: ' + data + '\n\n');
}

// One public board. Never share this across users with different permissions.
export function board(watch, proposed = false) {
  const clients = new Set();
  const live = proposed ? proposedLive(watch) : null;
  let current = { version: 0, rows: live ? live.value : watch.initialData };
  function disconnect() {
    for (const res of clients) res.end();
    clients.clear();
  }

  function publish(rows, change) {
    const base = current.version;
    current = { version: base + 1, rows };
    const frame = JSON.stringify(change.resynced ? current : {
      base, version: current.version,
      edits: change.events.map(({ kind, key, oldIndex, newIndex, row }) =>
        ({ kind, key, oldIndex, newIndex, row: kind === 'removed' ? undefined : row })),
    });
    for (const res of clients) send(res, frame);
  }

  async function pump() {
    try {
      if (live) {
        // Proposed: a value with optional delivery metadata.
        const stop = live.subscribe(publish);
        try {
          await live.finished;
        } finally {
          stop();
        }
      } else {
        for await (const batch of watch.batches()) publish(batch.value, batch);
      }
    } finally {
      current = null;
      disconnect();
    }
  }

  async function serve(req, res) {
    const path = req.url;
    res.setHeader('Cache-Control', 'no-store');
    if (!current) return res.writeHead(503).end();
    if (path === '/departures') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'X-Accel-Buffering': 'no' });
      clients.add(res);
      res.on('close', () => clients.delete(res));
      send(res, JSON.stringify(current));
    } else if (pages.has(path)) {
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.end(await page(path, current));
    } else if (/^\/(?:build\/|assets\/)?[\w-]+\.(js|json)$/.test(path)) {
      const file = await readFile('dist' + path).catch(() => null);
      if (!file) return res.writeHead(404).end();
      res.setHeader('Content-Type', path.endsWith('.js') ? 'text/javascript' : 'application/json');
      res.end(file);
    } else res.writeHead(404).end();
  }

  const server = createServer((req, res) => serve(req, res).catch(error => {
    console.error(error);
    res.destroy();
  }));
  return { server, disconnect, finished: pump() };
}

if (import.meta.main) {
  if (!process.env.KYBER_TEST_PG) throw Error('Set KYBER_TEST_PG to the throwaway cluster');
  const sql = postgres(process.env.KYBER_TEST_PG);
  try {
    await using live = await sql`select id, city from departures order by position, id`
      .watch({ key: row => row.id });
    const { server, finished } = board(live);
    server.listen(58711, '127.0.0.1', () => console.log('http://127.0.0.1:58711/react'));
    try {
      await finished;
    } finally {
      server.close();
    }
  } finally {
    await sql.end();
  }
}
