import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import postgres from 'kybersql';
import puppeteer from 'puppeteer';
import { board } from './server.js';
import { apply } from './src/feed.js';
import { proposedLive } from './proposal.js';

test('proposed live: replace before notifying, including a resync without edits', async () => {
  const first = [{ id: 1 }];
  const second = [...first, { id: 2 }];
  const reset = [...second];
  const live = proposedLive({
    initialData: first,
    async *batches() {
      yield { value: second, events: [{ kind: 'added', row: second[1], newIndex: 1 }], resynced: false };
      yield { value: reset, events: [], resynced: true };
    },
  });
  assert.equal(live.value, first);
  const seen = [];
  const stop = live.subscribe((rows, change) => {
    assert.equal(live.value, rows);
    seen.push(change.resynced);
  });
  const once = live.subscribe(() => {
    assert.equal(live.value, second);
    once();
  });
  await live.finished;
  stop();
  assert.equal(live.value, reset);
  assert.deepEqual(seen, [false, true]);
});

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

for (const proposed of [false, true]) {
  test(`SSR, late join, keyed edits and reconnect: ${proposed ? 'proposed live' : 'watch'}`,
    { skip: !process.env.KYBER_TEST_PG, timeout: 45000 }, t => exercise(t, proposed));
}

async function exercise(t, proposed) {
  const sql = postgres(process.env.KYBER_TEST_PG);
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
  await using live = await sql`select id, city from ${table} order by position, id`.watch({ key: r => r.id });
  const { server, disconnect, finished } = board(live, proposed);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => { server.close(); await finished; });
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
    let held;
    page.on('request', request => {
      if (!held && request.url().endsWith('/departures')) held = request;
      else request.continue();
    });
    const stream = page.waitForRequest(request => request.url().endsWith('/departures'));
    await page.goto(url, { waitUntil: 'domcontentloaded' });
    await stream;
    return { page, resume: () => held.continue() };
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
  await Promise.all(pages.map(({ resume }) => resume()));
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

  disconnect();
  await sql`delete from ${table}`;
  await expectCities('');
  await sql`insert into ${table} values (5, 'Berlin', 1)`;
  await expectCities('Berlin');
}
