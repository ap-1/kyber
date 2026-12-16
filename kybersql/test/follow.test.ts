// A list's events made from the worker's own edits, against the server: random commits that add,
// remove, change and move the rows of two statements, watched by handles keyed by a function (two
// sharing it, and one alone), by the rows' content, and through a statement whose order is a column
// it does not return, so that rows move as they are. A delivery is dropped now and then, so that a
// result built from edits is made again. Each handle's data must be a fresh run's, its events must
// rebuild it, and a row whose key stays must be changed, never removed and added in one batch. Then a ranking of
// hundreds of rows reordered whole and in part, which the driver makes at once rather than splice by splice.
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults, type LiveBatch, type LiveQuery } from "../src/live.ts";
import { apply, liveSkip, randomFrom, Reader, sameRows } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);

type Row = { id: number; pos: number; v: string };

describe("events from the worker's edits", { skip }, () => {
  const sql = new Postgres(url!, { max: 4 });
  before(async () => {
    await sql.query("drop table if exists follow_rows");
    await sql.query("create table follow_rows (id int primary key, pos int not null, hidden int not null, v text not null)");
    await sql.query("insert into follow_rows select g, g % 13, g % 7, 'v' || (g % 5) from generate_series(1, 40) g");
  });
  afterEach(() => {
    faults.body = undefined;
  });
  after(async () => {
    faults.body = undefined;
    await sql.query("drop table if exists follow_rows");
    await sql.query("drop table if exists follow_ranked");
    await sql.end();
  });

  test("random commits: each handle's data is a fresh run's, its events rebuild it, and a row whose key stays is changed", async () => {
    const random = randomFrom(Number(process.env.KYBER_FOLLOW_SEED ?? 7));
    const byPos = "select id, pos, v from follow_rows order by pos, id";
    const alone = "select id, pos, v from follow_rows where id > 0 order by pos, id";
    // Rows of one content, many of them alike, ordered by a column they do not show: a change to it moves a row as it is.
    const byHidden = "select v from follow_rows order by hidden, id";
    const key = (r: Row) => r.id;
    const handles: { name: string; text: string; live: LiveQuery<Row[]>; reader: Reader<Row[]>; mirror: Row[]; keyed: boolean }[] = [];
    const add = async (name: string, text: string, keyed: boolean) => {
      const live = (await sql.watch<Row>(text, [], keyed ? { key } : {})) as LiveQuery<Row[]>;
      const reader = new Reader(live);
      handles.push({ name, text, live, reader, mirror: [...(await reader.next()).value], keyed });
    };
    // Two handles of one key function share their group's edits, each with rows decoded for it; the same statement by content is another group of that subscription.
    await add("keyed", byPos, true);
    await add("keyed, its group's second", byPos, true);
    await add("by content", byPos, false);
    await add("keyed, alone", alone, true);
    await add("moved as they are", byHidden, false);

    let next = 1000;
    let dropped = 0;
    // Losses so far by subscription. The worker can deliver a commit's bodies in one order every time, as the commit ring does, so each loss goes to a subscription that has lost the fewest, not to whichever comes first. A subscription made again after a loss has a number of its own, and takes the count of the one it replaces.
    const lost = new Map<number, number>();
    let replacing: number | undefined;
    for (let round = 0; round < 220; round++) {
      if (round % 9 === 4) {
        // The next body with edits is lost: the delivery numbers catch it, and the subscription is made again.
        let done = false;
        faults.body = (sub, body) => {
          if (!lost.has(sub)) {
            lost.set(sub, replacing ?? 0);
            replacing = undefined;
          }
          if (!Array.isArray(body.edits) || (body.edits as unknown[]).length === 0) return body;
          const n = lost.get(sub)!;
          if (done || n > Math.min(...lost.values())) return body;
          done = true;
          dropped++;
          lost.delete(sub);
          replacing = n + 1;
          return null;
        };
      } else
        faults.body = (sub, body) => {
          if (!lost.has(sub)) {
            lost.set(sub, replacing ?? 0);
            replacing = undefined;
          }
          return body;
        };
      const ids = ((await sql.query<{ id: number }>("select id from follow_rows")) as { id: number }[]).map((r) => r.id);
      const pick = () => ids[random(ids.length)]!;
      await sql.transaction(async (tx) => {
        for (let k = 1 + random(4); k > 0; k--) {
          const what = random(6);
          if (what === 0 || ids.length < 10) await tx.query(`insert into follow_rows values (${next++}, ${random(13)}, ${random(7)}, 'v${random(5)}')`);
          else if (what === 1) await tx.query(`delete from follow_rows where id = ${pick()}`);
          else if (what === 2) await tx.query(`update follow_rows set v = 'v${random(5)}' where id = ${pick()}`);
          else if (what === 3) await tx.query(`update follow_rows set pos = ${random(13)} where id = ${pick()}`);
          else await tx.query(`update follow_rows set hidden = ${random(7)} where id = ${pick()}`);
        }
      });
      for (const h of handles) await h.live.sync();
      if (round % 9 === 4) {
        // A lost body is found by the next one's number: a row every statement reads sends each subscription one, none of them lost.
        faults.body = undefined;
        await sql.query(`insert into follow_rows values (${next++}, ${random(13)}, ${random(7)}, 'v${random(5)}')`);
        for (const h of handles) await h.live.sync();
      }
      for (const h of handles) {
        const fresh = (await sql.query<Row>(h.text)) as Row[];
        for (const batch of h.reader.drain()) {
          h.mirror = apply(h.mirror, batch.events);
          if (!h.keyed || batch.resynced) continue;
          const removed = new Set(batch.events.flatMap((e) => (e.kind === "removed" ? [e.row.id] : [])));
          for (const e of batch.events) if (e.kind === "added") assert.ok(!removed.has(e.row.id), `${h.name}, round ${round}: row ${e.row.id} removed and added in one batch, where it is changed`);
        }
        sameRows(h.live.data, fresh, h.text, `${h.name}, round ${round}: its data is a fresh run's`);
        assert.deepEqual(h.mirror, h.live.data, `${h.name}, round ${round}: its events rebuild it`);
      }
    }
    assert.ok(dropped >= 20, `${dropped} deliveries were dropped`);
    assert.ok(handles.every((h) => h.live.repairCount > 0), "every subscription was made again at least once");
    for (const h of handles) await h.live.close();
  });

  test("a ranking reordered whole, reversed, rotated and moved in part, with rows changed, added and removed: each handle's data is a fresh run's, its events rebuild it, a row that only moved keeps its object, and a reader that reads only at the end reads each result", async () => {
    const random = randomFrom(Number(process.env.KYBER_FOLLOW_SEED ?? 11));
    const n = 800;
    await sql.query("drop table if exists follow_ranked");
    await sql.query("create table follow_ranked (id int primary key, k int not null, v text not null)");
    await sql.query(`insert into follow_ranked select g, g, 'v' || (g % 4) from generate_series(1, ${n}) g`);
    await sql.query("create index on follow_ranked (k, id)");
    type Ranked = { id?: number; v: string };
    // Rows ordered by a column they do not show, so a change to it moves them as they are; the first 300 of them; and their content alone, much of it alike.
    const all = "select id, v from follow_ranked order by k, id";
    const top = "select id, v from follow_ranked order by k, id limit 300";
    const alike = "select v from follow_ranked order by k, id";
    // `kept`: each row is its own identity, so one whose content stays keeps its object.
    const handles: { name: string; text: string; live: LiveQuery<Ranked[]>; mirror: Ranked[]; waiting: AsyncIterator<unknown>; results: Ranked[][]; kept: boolean }[] = [];
    const add = async (name: string, text: string, kept: boolean, key?: (r: Ranked) => unknown) => {
      const mirror: Ranked[] = [];
      const live = (await sql.watch<Ranked>(text, [], {
        ...(key ? { key } : {}),
        onAdded: (e) => void mirror.splice(e.newIndex, 0, e.row),
        onRemoved: (e) => void assert.equal(mirror.splice(e.oldIndex, 1)[0], e.row, `${name}: a removed row is the one held at its index`),
        onChanged: (e) => {
          assert.equal(mirror.splice(e.oldIndex, 1)[0], e.previous, `${name}: a changed row's previous is the one held at its index`);
          mirror.splice(e.newIndex, 0, e.row);
        },
      })) as LiveQuery<Ranked[]>;
      mirror.push(...live.data);
      handles.push({ name, text, live, mirror, waiting: live.batches()[Symbol.asyncIterator](), results: [], kept });
    };
    await add("all, keyed", all, true, (r) => r.id);
    await add("all, by a key that repeats", all, false, (r) => r.id! % 5);
    await add("all, by content", all, true);
    await add("the first 300, keyed", top, true, (r) => r.id);
    await add("content much alike", alike, false);
    let next = n + 1;
    for (let round = 0; round < 40; round++) {
      const before = handles.map((h) => new Map(h.live.data.map((r) => [JSON.stringify(r), r])));
      const what = round % 8;
      const p = [7, 13, 101, 389, 997][random(5)]!;
      await sql.transaction(async (tx) => {
        // Reordered whole, reversed, the first row to the last, or a few rows moved and a few changed.
        if (what === 0 || what === 5) await tx.query(`update follow_ranked set k = (id * ${p}) % 1009`);
        else if (what === 1) await tx.query("update follow_ranked set k = -k");
        else if (what === 2) await tx.query("update follow_ranked set k = (select max(k) + 1 from follow_ranked) where id = (select id from follow_ranked order by k, id limit 1)");
        else if (what === 3) for (let k = 0; k < 6; k++) await tx.query(`update follow_ranked set k = ${random(1009)} where id = (select id from follow_ranked order by id offset ${random(n - 10)} limit 1)`);
        else if (what === 4) await tx.query(`update follow_ranked set k = (id * ${p}) % 1009, v = 'w' || (id % 3) where id % 10 = ${random(10)}`);
        else if (what === 6) {
          await tx.query(`delete from follow_ranked where id in (select id from follow_ranked order by random() limit 5)`);
          await tx.query(`insert into follow_ranked select g, (g * ${p}) % 1009, 'n' || (g % 2) from generate_series(${next}, ${next + 4}) g`);
          next += 5;
          await tx.query(`update follow_ranked set k = (id * ${p}) % 1013`);
        } else await tx.query(`update follow_ranked set v = 'u${round}' where id % 9 = ${random(9)}`);
      });
      for (const h of handles) await h.live.sync();
      for (const [i, h] of handles.entries()) {
        const fresh = (await sql.query<Ranked>(h.text)) as Ranked[];
        assert.deepEqual(h.live.data, fresh, `${h.name}, round ${round}: its data is a fresh run's`);
        assert.deepEqual(h.mirror, h.live.data, `${h.name}, round ${round}: its events rebuild it`);
        h.mirror.forEach((r, j) => assert.equal(r, h.live.data[j], `${h.name}, round ${round}: row ${j} is the object its events gave`));
        // A row of the same content as one before is the object it was: it moved, or stayed.
        if (h.kept) for (const r of h.live.data) if (before[i]!.has(JSON.stringify(r))) assert.equal(r, before[i]!.get(JSON.stringify(r)), `${h.name}, round ${round}: a row that only moved keeps its object`);
        if (h.results.length === 0 || JSON.stringify(h.results[h.results.length - 1]) !== JSON.stringify(fresh)) h.results.push(fresh);
      }
    }
    // The readers that waited: one batch per result delivered, each that result, though `data` changed in place after it.
    for (const h of handles) {
      for (const result of h.results.slice(h.results[0] && JSON.stringify(h.results[0]) === JSON.stringify(h.live.initialData) ? 1 : 0)) {
        const b = (await h.waiting.next()).value as LiveBatch<Ranked[]>;
        assert.deepEqual(b.value, result, `${h.name}: a batch read late is the result it delivered`);
      }
      await h.live.close();
    }
  });
});
