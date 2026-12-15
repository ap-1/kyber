// The conformance vectors (conformance/, from conformance/generate.ts) hold for kybersql: the digest, the
// events between two lists, the settings a connection's options give, and a recorded channel replayed by
// the reader docs/protocol.md describes. Needs no server.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { diff } from "../src/diff.ts";
import { Digest } from "../src/digest.ts";
import { sessionSettings } from "../src/options.ts";

const vectors = (name: string) => JSON.parse(readFileSync(new URL(`../../conformance/${name}`, import.meta.url), "utf8"));
type Text = (string | null)[];

test("every digest is the worker's", () => {
  for (const v of vectors("digest.json") as { case: string; rows: Text[]; digest: string }[]) assert.equal(Digest.of(v.rows).of(v.rows), v.digest, v.case);
});

test("every list's events are the reference's", () => {
  for (const v of vectors("diff.json")) assert.deepEqual(diff(v.old_ids, v.old_sigs, v.new_ids, v.new_sigs), v.events, v.case);
});

test("every connection's options give the settings a live query runs under", () => {
  for (const v of vectors("settings.json") as { options: string; settings?: Record<string, string>; error?: true }[]) {
    if (v.error) assert.throws(() => sessionSettings({ options: v.options }, {}), v.options);
    else assert.deepEqual(sessionSettings({ options: v.options }, {}), v.settings, v.options);
  }
});

test("a throttled subscription's one body for several commits is their net change, and names each", () => {
  const { bodies, xids, final } = vectors("throttle.json") as { bodies: string[]; xids: string[]; final: Text[] };
  const [whole, ...edits] = bodies.map((b) => JSON.parse(b) as { rows: Text[]; edits: [string, number, unknown?][]; txids: string[]; digest: string });
  const rows = whole!.rows;
  for (const body of edits) {
    for (const [op, i, x] of body.edits) {
      if (op === "r") rows.splice(i, 1);
      else if (op === "a") rows.splice(i, 0, x as Text);
      else rows.splice(x as number, 0, ...rows.splice(i, 1));
    }
    assert.equal(Digest.of(rows).of(rows), body.digest);
  }
  assert.deepEqual(rows, final);
  assert.deepEqual(edits.at(-1)!.txids, xids);
});

test("the recorded channel, read as docs/protocol.md says, ends at each subscription's fresh result", () => {
  const session = vectors("session.json") as {
    subscriptions: { name: string; id: string }[];
    reads: [string, string, string][][];
    final: Record<string, { rows: Text[] } | { error: string }>;
  };
  let after = 0n;
  let partial: [string, string, Record<string, unknown>][] = [];
  const held = new Map<string, { rows: Text[]; n: number; digest: Digest }>();
  const ended = new Map<string, string>();

  const receive = (sub: string, body: Record<string, unknown>) => {
    if (typeof body.error === "string") return void ended.set(sub, body.code as string);
    if (body.warning) return;
    const n = body.n as number;
    if (Array.isArray(body.cols)) {
      const rows = body.rows as Text[];
      held.set(sub, { rows, n, digest: Digest.of(rows) });
    } else {
      const h = held.get(sub);
      assert.ok(h, `edits for ${sub} follow a whole result`);
      assert.equal(n, h.n + 1, `edits for ${sub} follow its last body`);
      const rows = [...h.rows];
      for (const [op, i, x] of body.edits as [string, number, unknown?][]) {
        if (op === "r") h.digest.toggle(rows.splice(i, 1)[0]!);
        else if (op === "a") {
          rows.splice(i, 0, x as Text);
          h.digest.toggle(x as Text);
        } else rows.splice(x as number, 0, ...rows.splice(i, 1));
      }
      held.set(sub, { rows, n, digest: h.digest });
    }
    assert.equal(held.get(sub)!.digest.of(held.get(sub)!.rows), body.digest, `the rows held for ${sub} have the worker's digest`);
  };

  for (const read of session.reads) {
    const fresh = read.filter(([seq, sub]) => sub === "0" || sub === "-1" || BigInt(seq) > after);
    const bodies: [string, string, Record<string, unknown>][] = [];
    for (const [seq, sub, text] of fresh) {
      const body = JSON.parse(text) as Record<string, unknown>;
      if (sub !== "-2") {
        bodies.push([seq, sub, body]);
        continue;
      }
      const runs = (body.same as string).split(";");
      for (const [r, run] of runs.entries()) {
        const [same, ...subs] = run.split(" ");
        const named = fresh.find(([s, id]) => s === same && id !== "-2")?.[2] ?? partial.find(([s]) => s === same)?.[2];
        assert.ok(named, `an alias names a body of its publication (${same})`);
        for (const [k, each] of subs.entries()) {
          const [id, n] = each.split(":");
          const copy = { ...(typeof named === "string" ? JSON.parse(named) : named), n: Number(n), continues: true };
          if (body.continues !== true && r === runs.length - 1 && k === subs.length - 1) delete copy.continues;
          bodies.push([seq, id!, copy]);
        }
      }
    }
    for (const [seq, sub, body] of bodies) {
      if (sub === "-1") continue;
      assert.notEqual(sub, "0", "the recording has no notice: no worker restarted and no lease was lost");
      after = BigInt(seq);
      partial.push([seq, sub, body]);
      if (body.continues === true) continue;
      // A publication applies whole, once its last body has come.
      const publication = partial;
      partial = [];
      for (const [, id, { continues: _, ...rest }] of publication) receive(id, rest);
    }
  }
  assert.equal(partial.length, 0, "every publication ended");
  for (const s of session.subscriptions) {
    const final = session.final[s.name]!;
    if ("error" in final) assert.equal(ended.get(s.id), final.error, s.name);
    else assert.deepEqual(held.get(s.id)?.rows, final.rows, s.name);
  }
});
