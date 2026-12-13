import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { pipeline } from 'node:stream/promises';
import postgres from 'kybersql';
import { liveStream } from 'kybersql/http';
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

// Only this bridge uses Node. A Fetch route can return stream.respond(request) directly.
async function pipe(stream, req, res) {
  const abort = new AbortController();
  res.once('close', () => abort.abort());
  const request = new Request('http://localhost/departures', {
    method: req.method, headers: req.headers, signal: abort.signal,
  });
  const response = stream.respond(request);
  res.writeHead(response.status, Object.fromEntries(response.headers));
  if (!response.body) return res.end();
  try {
    await pipeline(response.body, res);
  } catch (error) {
    if (!abort.signal.aborted) throw error;
  }
}

export function board(watch) {
  const stream = liveStream(watch);

  async function serve(req, res) {
    const path = req.url;
    res.setHeader('Cache-Control', 'no-store');
    if (path === '/departures') return pipe(stream, req, res);
    if (!stream.initial) return res.writeHead(503).end();
    if (pages.has(path)) {
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      res.end(await page(path, stream.initial));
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
  return { server, stream };
}

if (import.meta.main) {
  if (!process.env.KYBER_TEST_PG) throw Error('Set KYBER_TEST_PG to the throwaway cluster');
  const sql = postgres(process.env.KYBER_TEST_PG);
  try {
    await using live = await sql`select id, city from departures order by position, id limit 50`
      .watch({ key: row => row.id });
    const { server, stream } = board(live);
    server.listen(58711, '127.0.0.1', () => console.log('http://127.0.0.1:58711/react'));
    try {
      await stream.finished;
    } finally {
      server.close();
    }
  } finally {
    await sql.end();
  }
}
