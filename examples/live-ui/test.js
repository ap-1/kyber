import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import postgres from 'kybersql';
import puppeteer from 'puppeteer';
import { board } from './server.js';
import { apply } from './preview/feed.js';
import { follow } from 'kybersql/http';

test('a missed delivery or wrong row requires a fresh snapshot', () => {
  const old = { version: 1, rows: [{ id: 1 }, { id: 2 }] };
  const frame = { base: 1, version: 2, edits: [{ kind: 'removed', oldIndex: 0, key: 1 }] };
  const next = apply(old, frame);
  assert.equal(old.rows.length, 2);
  assert.equal(next.rows[0], old.rows[1]);
  assert.throws(() => apply(next, frame), /Missed/);
  assert.throws(() => apply({ ...old, rows: [] }, frame), /Wrong/);
  assert.equal(apply(next, old), old);
});

test('a stopped feed ignores late messages and cancels a pending retry', t => {
  const opened = [];
  class Source {
    constructor() { opened.push(this); }
    close() { this.closed = true; }
  }
  const original = globalThis.EventSource;
  globalThis.EventSource = Source;
  t.after(() => { globalThis.EventSource = original; });
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const stop = follow({ url: '/departures', initial: { version: 0, rows: [] } }, assert.fail);
  opened[0].onmessage({ data: '{"base":2,"version":3,"edits":[]}' });
  assert.ok(opened[0].closed);
  stop();
  opened[0].onmessage({ data: '{"version":1,"rows":[]}' });
  t.mock.timers.runAll();
  assert.equal(opened.length, 1);
});

test('SSR, late join, keyed edits, reconnect and cleanup',
  { skip: !process.env.KYBER_TEST_PG, timeout: 45000 }, exercise);

async function exercise(t) {
  const sql = postgres(process.env.KYBER_TEST_PG);
  async function subscriptions() {
    const [row] = await sql`select (kyber.server()::json->>'subscriptions')::int as n`;
    return row.n;
  }
  const before = await subscriptions();
  const table = sql('board_' + process.pid);
  let created = false;
  t.after(async () => {
    try {
      if (created) await sql`drop table ${table}`;
    } finally {
      await sql.end();
    }
  });
  await sql`create table ${table} (id int primary key, city text not null, position int not null)`;
  created = true;
  await sql`insert into ${table} values (1, 'London', 1), (2, 'Brussels', 2), (3, 'Paris', 3)`;
  await using live = await sql`select id, city from ${table} order by position, id limit 50`.watch({ key: r => r.id });
  const { server, stream } = board(live);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => { server.close(); await stream.finished; });
  const browser = await puppeteer.launch({ headless: 'shell' });
  t.after(() => browser.close());
  const errors = [];
  const pages = await Promise.all(['react', 'solid', 'qwik'].map(async name => {
    const page = await browser.newPage();
    page.on('pageerror', e => errors.push(String(e)));
    page.on('console', m => { if (m.type() === 'error') errors.push(m.text()); });
    const url = 'http://127.0.0.1:' + server.address().port + '/' + name;
    const html = await (await fetch(url)).text();
    assert.match(html, /<li[^>]*>London<\/li>/);
    await page.setRequestInterception(true);
    const first = Promise.withResolvers();
    const reconnect = Promise.withResolvers();
    let next = first;
    page.on('request', request => {
      if (!next || !request.url().endsWith('/departures')) return request.continue();
      next.resolve(request);
      next = next === first ? reconnect : null;
    });
    await page.goto(url, { waitUntil: 'domcontentloaded' });
    const held = await first.promise;
    return { page, held, reconnect: reconnect.promise };
  }));

  async function expectCities(expected) {
    await Promise.all(pages.map(({ page }) => page.waitForFunction(
      cities => Array.from(document.querySelectorAll('li'), li => li.textContent).join(',') === cities,
      {}, expected)));
    assert.deepEqual(errors, []);
  }

  await expectCities('London,Brussels,Paris');
  await sql`update ${table} set city = 'Lille' where id = 1`;
  await live.sync();
  await t.waitFor(() => stream.initial.rows[0].city === 'Lille');
  await Promise.all(pages.map(({ held }) => held.continue()));
  await expectCities('Lille,Brussels,Paris');
  for (const { page } of pages) await page.evaluate(() => {
    window.original = document.querySelector('[data-id="2"]');
  });
  await sql.begin(async tx => {
    await tx`delete from ${table} where id = 1`;
    await tx`update ${table} set city = 'Lyon', position = 0 where id = 3`;
    await tx`insert into ${table} values (4, 'Nice', 4)`;
  });
  await expectCities('Lyon,Brussels,Nice');
  for (const { page } of pages) assert.ok(await page.evaluate(() =>
    window.original === document.querySelector('[data-id="2"]')), page.url());

  assert.equal(stream.connections, 3);
  assert.equal(await subscriptions(), before + 1);
  stream.disconnect();
  assert.equal(stream.connections, 0);
  await sql`delete from ${table}`;
  await live.sync();
  await t.waitFor(() => stream.initial.rows.length === 0);
  await Promise.all(pages.map(async ({ reconnect }) => (await reconnect).continue()));
  await expectCities('');
  await sql`insert into ${table} values (5, 'Berlin', 1)`;
  await expectCities('Berlin');
  assert.equal(stream.connections, 3);
  // Closing the tab would close its sockets even if a framework forgot cleanup.
  await Promise.all(pages.map(({ page }) => page.evaluate(() => {
    document.dispatchEvent(new Event('dispose'));
  })));
  await expectCities('');
  await t.waitFor(() => stream.connections === 0);
  assert.equal(live.status, 'live');
  await live.close();
  await stream.finished;
  await t.waitFor(async () => await subscriptions() === before);
}
