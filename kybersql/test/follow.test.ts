// A list's events made from the worker's own edits, against the server: random commits that add,
// remove, change and move the rows of two statements, watched by handles keyed by a function (two
// sharing it, and one alone), by the rows' content, and through a statement whose order is a column
// it does not return, so that rows move as they are. A delivery is dropped now and then, so that a
// result built from edits is made again. Each handle's data must be a fresh run's, its events must
// rebuild it, and a row whose key stays must be changed, never removed and added in one batch.
import assert from "node:assert/strict";
import { after, afterEach, before, describe, test } from "node:test";
import { Postgres } from "./reference/index.ts";
import { faults, type LiveQuery } from "../src/live.ts";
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
});
