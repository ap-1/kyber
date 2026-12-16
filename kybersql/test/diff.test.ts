// The edits between two results: applied in order they give the new list, and no more rows move than must. Needs no server.
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { applyEdits, atOnce, diff, type Edit, follow, relay, script, splice, type Splice } from "../src/diff.ts";
import { randomFrom } from "./helpers.ts";

/** Applies the edits to the old rows as a consumer applies events, checking each index as it goes, and compares with the new rows. */
function applied(oldIds: readonly string[], oldSigs: readonly string[], newIds: readonly string[], newSigs: readonly string[]): Edit[] {
  const edits = diff(oldIds, oldSigs, newIds, newSigs);
  const list = oldIds.map((id, i) => ({ id, sig: oldSigs[i]! }));
  for (const e of edits) {
    if (e.kind === "removed") {
      assert.equal(list[e.index]?.id, oldIds[e.oldIndex], "a removal names the row at its index");
      list.splice(e.index, 1);
    } else if (e.kind === "added") {
      assert.ok(e.index <= list.length, "an addition's index is in the list");
      list.splice(e.index, 0, { id: newIds[e.newIndex]!, sig: newSigs[e.newIndex]! });
    } else {
      assert.equal(list[e.from]?.id, oldIds[e.oldIndex], "a change names the row it comes from");
      assert.equal(oldIds[e.oldIndex], newIds[e.newIndex], "a change keeps the row's identity");
      list.splice(e.from, 1);
      list.splice(e.index, 0, { id: newIds[e.newIndex]!, sig: newSigs[e.newIndex]! });
    }
  }
  assert.deepEqual(list, newIds.map((id, i) => ({ id, sig: newSigs[i]! })));
  return edits;
}

/** The length of the longest rising run in a sequence of distinct numbers. */
function longestRising(seq: readonly number[]): number {
  const tails: number[] = [];
  for (const x of seq) {
    let lo = 0;
    let hi = tails.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (tails[mid]! < x) lo = mid + 1;
      else hi = mid;
    }
    tails[lo] = x;
  }
  return tails.length;
}

describe("the edits between two results", () => {
  const n = 1000;
  const rows = Array.from({ length: n }, (_, i) => String(i));

  test("one row moved is one edit, wherever it goes and however many rows lie between", () => {
    const moves: [string, number, number][] = [
      ["the first row to the end", 0, n - 1],
      ["the last row to the front", n - 1, 0],
      ["a row forward", 100, 900],
      ["a row back", 900, 100],
      ["a row past its neighbour", 500, 501],
    ];
    for (const [what, from, to] of moves) {
      const next = [...rows];
      next.splice(to, 0, ...next.splice(from, 1));
      assert.deepEqual(applied(rows, rows, next, next), [{ kind: "changed", index: to, from, oldIndex: from, newIndex: to, same: true }], what);
    }
  });

  test("a row that moved and changed is one edit, and a row changed where it stands names its own index", () => {
    const next = [...rows.slice(1), rows[0]!];
    const sigs = next.map((id) => (id === "0" || id === "7" ? `${id}!` : id));
    assert.deepEqual(applied(rows, rows, next, sigs), [
      // The seventh row is at index 6 once the first has left.
      { kind: "changed", index: n - 1, from: 0, oldIndex: 0, newIndex: n - 1 },
      { kind: "changed", index: 6, from: 6, oldIndex: 7, newIndex: 6 },
    ]);
  });

  test("rows added and removed around rows that stay move none of them", () => {
    const next = ["new first", ...rows.filter((_, i) => i % 10 !== 3), "new last"];
    const edits = applied(rows, rows, next, next);
    assert.equal(edits.filter((e) => e.kind === "removed").length, n / 10);
    assert.equal(edits.filter((e) => e.kind === "added").length, 2);
    assert.equal(edits.filter((e) => e.kind === "changed").length, 0);
  });

  test("a list reversed moves every row but one", () => {
    const next = [...rows].reverse();
    assert.equal(applied(rows, rows, next, next).length, n - 1);
  });

  test("any two lists: the edits give the new one, each row changes at most once, and the rows that move are as few as can", () => {
    let seed = 12345;
    const random = (below: number) => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return seed % below;
    };
    const pick = (count: number) => {
      const chosen = new Set<number>();
      while (chosen.size < count) chosen.add(random(14));
      return [...chosen];
    };
    for (let round = 0; round < 20000; round++) {
      const a = pick(random(12));
      const b = pick(random(12));
      for (let i = b.length - 1; i > 0; i--) {
        const j = random(i + 1);
        [b[i], b[j]] = [b[j]!, b[i]!];
      }
      const aSigs = a.map((x) => `${x}:${random(2)}`);
      const bSigs = b.map((x) => `${x}:${random(2)}`);
      const edits = applied(a.map(String), aSigs, b.map(String), bSigs);
      const changed = edits.filter((e) => e.kind === "changed");
      assert.equal(new Set(changed.map((e) => e.oldIndex)).size, changed.length, "one change for a row at most");
      const kept = a.filter((x) => b.includes(x));
      const mustMove = kept.length - longestRising(kept.map((x) => b.indexOf(x)));
      const inPlace = kept.filter((x) => aSigs[a.indexOf(x)] !== bSigs[b.indexOf(x)]).length;
      assert.ok(changed.length <= mustMove + inPlace, `${changed.length} changes for ${mustMove} rows that must move and ${inPlace} changed: ${JSON.stringify({ a, b, edits })}`);
      assert.equal(edits.length - changed.length, a.length + b.length - 2 * kept.length, "one edit for each row added or removed");
    }
  });

  test("identities that repeat are matched by their occurrence", () => {
    let seed = 54321;
    const random = (below: number) => {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      return Math.floor((seed / 2 ** 32) * below);
    };
    for (let round = 0; round < 5000; round++) {
      const base = String.fromCharCode(...Array.from({ length: random(10) }, () => random(65536)));
      const keys = [base, base + "\0" + 1, base + "\0" + 2, "\0"];
      const list = () => Array.from({ length: random(10) }, () => keys[random(keys.length)]!);
      const a = list();
      const b = list();
      const sigs = (ids: string[]) => ids.map(() => String(random(3)));
      const old = sigs(a);
      const next = sigs(b);
      const edits = applied(a, old, b, next);
      // Compare with distinct identities made independently of the driver's matching.
      const distinct = (ids: string[]) => ids.map((id, i) => JSON.stringify([id, ids.slice(0, i).filter((x) => x === id).length]));
      assert.deepEqual(edits, diff(distinct(a), old, distinct(b), next));
    }
    assert.deepEqual(applied(["a", "a", "b"], ["1", "2", "3"], ["b", "a", "a"], ["3", "1", "2"]), [{ kind: "changed", index: 0, from: 2, oldIndex: 2, newIndex: 0, same: true }]);
  });
});

describe("splices made at once", () => {
  /** The splices made one at a time: the rows they leave, and the rows they removed, or undefined at an index past the end. */
  const oneByOne = (rows: number[], splices: Splice<number>[]) => {
    const list = [...rows];
    const removed: number[] = [];
    for (const s of splices) {
      if (s.insert ? s.at > list.length : s.at >= list.length) return undefined;
      if (s.insert) list.splice(s.at, 0, s.row);
      else removed.push(list.splice(s.at, 1)[0]!);
    }
    return { list, removed };
  };

  test("any splices: the rows and the removed rows are those of the splices made one at a time, and an index past the end is undefined", () => {
    let seed = 777;
    const random = (below: number) => {
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return seed % below;
    };
    let fast = 0;
    for (let round = 0; round < 4000; round++) {
      const rows = Array.from({ length: random(200) }, (_, i) => i);
      const splices: Splice<number>[] = [];
      let length = rows.length;
      // From the end, as diff removes; then down the list, as a result's edits run; then anywhere, as a move or a wrong index lands.
      const shape = random(4);
      let at = length;
      if (shape <= 1)
        for (let n = random(60); n > 0 && at > 0; n--) {
          at -= 1 + random(4);
          if (at < 0) break;
          splices.push({ at, insert: false });
          length--;
        }
      let down = 0;
      for (let n = shape === 3 ? 0 : random(80); n > 0; n--) {
        down += random(4);
        if (random(2) && down < length) {
          splices.push({ at: down, insert: false });
          length--;
        } else if (down <= length) {
          splices.push({ at: down, insert: true, row: 1000 + splices.length });
          length++;
          down++;
        }
      }
      for (let n = random(shape === 3 ? 40 : 3); n > 0; n--) {
        const insert = random(2) === 1;
        const where = random(length + (random(20) === 0 ? 3 : 1));
        splices.push(insert ? { at: where, insert, row: 2000 + splices.length } : { at: where, insert });
        length += insert ? 1 : -1;
      }
      if (splices.length > 16) fast++;
      const want = oneByOne(rows, splices);
      const list = [...rows];
      const removed = splice(list, splices);
      if (want === undefined) assert.equal(removed, undefined, JSON.stringify({ rows: rows.length, splices }));
      else {
        assert.deepEqual(removed, want.removed);
        assert.deepEqual(list, want.list);
      }
    }
    assert.ok(fast > 1000, `${fast} rounds took the passes`);
  });

  test("a row taken out and another put at its index replaces it, and the rows after it stay", () => {
    const list = [0, 1, 2, 3, 4];
    assert.deepEqual(splice(list, [{ at: 2, insert: false }, { at: 2, insert: true, row: 9 }, { at: 4, insert: false }, { at: 0, insert: true, row: 8 }]), [2, 4]);
    assert.deepEqual(list, oneByOne([0, 1, 2, 3, 4], [{ at: 2, insert: false }, { at: 2, insert: true, row: 9 }, { at: 4, insert: false }, { at: 0, insert: true, row: 8 }])!.list);
    assert.equal(splice([0], [{ at: 1, insert: false }, { at: 1, insert: true, row: 9 }]), undefined, "an index past the end is still caught");
  });

  test("a row taken out and another put in near it or far from it, at every pair of indexes: the splices made one at a time", () => {
    // By hand while no more rows lie between the two than after both, by splices past that: both sides of it at every length.
    for (const n of [1, 2, 3, 10, 50]) {
      const rows = Array.from({ length: n }, (_, i) => i);
      for (let a = 0; a < n; a++)
        for (let b = 0; b < n; b++) {
          const splices: Splice<number>[] = [{ at: a, insert: false }, { at: b, insert: true, row: -1 }];
          const list = [...rows];
          assert.deepEqual(splice(list, splices), [a]);
          assert.deepEqual(list, oneByOne(rows, splices)!.list, `${n} rows, from ${a} to ${b}`);
        }
    }
  });

  test("rows taken out and put in near and far, replaced, added and removed, few or past the most made one at a time: the splices made one at a time", () => {
    const random = randomFrom(31);
    let many = 0;
    for (let round = 0; round < 4000; round++) {
      const rows = Array.from({ length: random(400) }, (_, i) => i);
      let length = rows.length;
      const splices: Splice<number>[] = [];
      for (let k = random(4) === 0 ? random(80) : random(24); k > 0; k--) {
        const what = random(6);
        if (what === 0) {
          // One alone, which moves every row after it.
          if (random(2) && length > 0) splices.push({ at: random(length), insert: false });
          else splices.push({ at: random(length + 1), insert: true, row: 1000 + splices.length });
          length += splices[splices.length - 1]!.insert ? 1 : -1;
        } else if (length > 0) {
          // Taken out and put in: where it was, a step or a few either way, or anywhere.
          const a = random(length);
          const b = what === 1 ? a : what === 2 ? Math.min(length - 1, a + random(4)) : what === 3 ? Math.max(0, a - random(4)) : random(length);
          splices.push({ at: a, insert: false }, { at: b, insert: true, row: 1000 + splices.length });
        }
      }
      if (splices.length > 16) many++;
      const want = oneByOne(rows, splices)!;
      const list = [...rows];
      assert.deepEqual(splice(list, splices), want.removed);
      assert.deepEqual(list, want.list, JSON.stringify({ rows: rows.length, splices }));
    }
    assert.ok(many > 1000, `${many} rounds had more splices than are made one at a time`);
  });
});

describe("the edits from a result's own", () => {
  type Row = { id: string; sig: string };
  let seed = 4242;
  const random = (below: number) => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed % below;
  };

  /** The worker's run path (worker.c, edits_json): rows matched by content, removals from the end, then each new index in order, the first kept row of its content moved there or the row added. */
  function runEdits(before: readonly Row[], after: readonly Row[]): [string, number, unknown?][] {
    const edits: [string, number, unknown?][] = [];
    const unclaimed = new Map<string, number>();
    for (const r of after) unclaimed.set(r.sig, (unclaimed.get(r.sig) ?? 0) + 1);
    const kept: Row[] = [];
    for (let i = before.length - 1; i >= 0; i--) {
      const n = unclaimed.get(before[i]!.sig) ?? 0;
      if (n > 0) {
        unclaimed.set(before[i]!.sig, n - 1);
        kept.unshift(before[i]!);
      } else edits.push(["r", i]);
    }
    const list = [...kept];
    for (let i = 0; i < after.length; i++) {
      if (list[i]?.sig === after[i]!.sig && kept.includes(list[i]!)) continue;
      const from = list.findIndex((r, j) => j > i && r.sig === after[i]!.sig && kept.includes(r));
      if (from >= 0) {
        edits.push(["m", from, i]);
        list.splice(i, 0, ...list.splice(from, 1));
      } else {
        edits.push(["a", i, after[i]]);
        list.splice(i, 0, after[i]!);
      }
      // A row placed is not a kept row the head can stay on again.
      list[i] = { ...list[i]! };
    }
    return edits;
  }

  /** The delta path (delta.c): the rows under the keys a commit named go, from the last, and the rows its probes returned come, each at its place. */
  function deltaEdits(before: readonly Row[], gone: readonly number[], after: readonly Row[], come: readonly number[]): [string, number, unknown?][] {
    return [...[...gone].reverse().map((i): [string, number] => ["r", i]), ...come.map((i): [string, number, unknown] => ["a", i, after[i]])];
  }

  /** The edits from the result's own, checked as a consumer applies them, each identity once at most, against the new rows. */
  function followed(before: readonly Row[], after: readonly Row[], raw: [string, number, unknown?][]): Edit[] {
    const read = script(raw, before.length);
    assert.ok(read, `the worker's order: ${JSON.stringify(raw)}`);
    const added = read.added as Row[];
    const edits = follow(before.map((r) => r.id), before.map((r) => r.sig), read.gone, read.placed, added.map((r) => r.id), added.map((r) => r.sig), after.length);
    const list = before.map((r) => ({ ...r }));
    const seen = new Set<number>();
    for (const e of edits) {
      if (e.kind === "removed") {
        assert.equal(list[e.index]?.id, before[e.oldIndex]!.id, "a removal names the row at its index");
        list.splice(e.index, 1);
      } else if (e.kind === "added") {
        assert.ok(e.index <= list.length, "an addition's index is in the list");
        list.splice(e.index, 0, { ...after[e.newIndex]! });
      } else {
        assert.equal(list[e.from]?.id, before[e.oldIndex]!.id, "a change names the row it comes from");
        assert.equal(before[e.oldIndex]!.id, after[e.newIndex]!.id, "a change keeps the row's identity");
        list.splice(e.from, 1);
        list.splice(e.index, 0, { ...after[e.newIndex]! });
      }
      if (e.kind !== "added") {
        assert.ok(!seen.has(e.oldIndex), "each old row once at most");
        seen.add(e.oldIndex);
      }
    }
    assert.deepEqual(list, after.map((r) => ({ ...r })), JSON.stringify({ before, after, raw, edits }));
    return edits;
  }

  const rows = (n: number, from = 0) => Array.from({ length: n }, (_, i) => ({ id: `k${from + i}`, sig: `k${from + i}:0` }));

  test("a row changed in place, added or removed is diff's edit exactly", () => {
    const before = rows(1000);
    const cases: [string, Row[], number[], number[]][] = [
      ["changed in place", before.map((r, i) => (i === 500 ? { id: r.id, sig: `${r.id}:1` } : r)), [500], [500]],
      ["added", [...before.slice(0, 10), { id: "new", sig: "new:0" }, ...before.slice(10)], [], [10]],
      ["removed", before.filter((_, i) => i !== 999), [999], []],
      ["moved by its sort and changed", [{ id: "k700", sig: "k700:1" }, ...before.filter((_, i) => i !== 700)], [700], [0]],
      ["the first to the last, changed", [...before.slice(1), { id: "k0", sig: "k0:1" }], [0], [999]],
    ];
    for (const [what, after, gone, come] of cases) {
      const ids = (l: Row[]) => l.map((r) => r.id);
      const sigs = (l: Row[]) => l.map((r) => r.sig);
      assert.deepEqual(followed(before, after, deltaEdits(before, gone, after, come)), diff(ids(before), sigs(before), ids(after), sigs(after)), what);
    }
  });

  test("a row moved with its content the same is one edit, as the run path writes it", () => {
    const before = rows(1000);
    const after = [...before];
    after.splice(100, 0, ...after.splice(900, 1));
    assert.deepEqual(followed(before, after, runEdits(before, after)), [{ kind: "changed", index: 100, from: 900, oldIndex: 900, newIndex: 100, same: true }]);
  });

  test("a row changed in place behind one that waits to move, and two rows that change and trade places", () => {
    const [a, b, c, x, y] = ["a", "b", "c", "x", "y"].map((id) => ({ id, sig: `${id}:0` }));
    const changed = (r: Row) => ({ id: r.id, sig: `${r.id}:1` });
    // a moves past c by its sort while b, behind it, changes where it stands.
    const after = [changed(b!), c!, changed(a!)];
    assert.deepEqual(followed([a!, b!, c!], after, deltaEdits([a!, b!, c!], [0, 1], after, [0, 2])), [
      { kind: "changed", index: 1, from: 1, oldIndex: 1, newIndex: 0 },
      { kind: "changed", index: 2, from: 0, oldIndex: 0, newIndex: 2 },
    ]);
    // a and b both change and trade places between x and y: one of them stays, the other moves.
    const traded = [x!, changed(b!), changed(a!), y!];
    const edits = followed([x!, a!, b!, y!], traded, deltaEdits([x!, a!, b!, y!], [1, 2], traded, [1, 2]));
    assert.equal(edits.length, 2);
    assert.equal(edits.filter((e) => e.kind === "changed" && e.from !== e.index).length, 1, "one moves");
  });

  test("any change of a keyed result, as either path writes it: the edits give the new rows, each identity once", () => {
    for (let round = 0; round < 20000; round++) {
      const n = random(14);
      const before = rows(n);
      // Rows that go, rows that change (and so may move, by their sort), rows that come, and for the run path rows that move as they are.
      const gone = new Set<number>();
      for (let k = random(5); k > 0; k--) gone.add(random(Math.max(n, 1)));
      const after: Row[] = before.filter((_, i) => !gone.has(i)).map((r) => ({ ...r }));
      const changed: Row[] = [];
      for (const i of gone) if (i < n && random(2)) changed.push({ id: before[i]!.id, sig: `${before[i]!.id}:${1 + random(2)}` });
      for (let k = random(4); k > 0; k--) changed.push({ id: `n${round}:${k}`, sig: `n${k}:${random(3)}` });
      for (const r of changed) after.splice(random(after.length + 1), 0, r);
      if (random(3) === 0)
        for (let k = random(3); k > 0 && after.length > 1; k--) after.splice(random(after.length), 0, ...after.splice(random(after.length), 1));
      followed(before, after, runEdits(before, after));
      // The delta path places rows among those that stay, which keep their order.
      const stays = before.filter((_, i) => !gone.has(i));
      const comeAfter: Row[] = [...stays];
      const come: number[] = [];
      for (const r of changed) comeAfter.splice(random(comeAfter.length + 1), 0, r);
      comeAfter.forEach((r, i) => !stays.includes(r) && come.push(i));
      if (gone.size > 0 && [...gone].every((i) => i < n)) followed(before, comeAfter, deltaEdits(before, [...gone].sort((a, b) => a - b), comeAfter, come));
    }
  });

  test("identities that repeat are claimed by their occurrence", () => {
    for (let round = 0; round < 5000; round++) {
      const before = Array.from({ length: random(10) }, () => {
        const id = String(random(3));
        return { id, sig: `${id}:${random(2)}` };
      });
      const after = Array.from({ length: random(10) }, () => {
        const id = String(random(3));
        return { id, sig: `${id}:${random(2)}` };
      });
      followed(before, after, runEdits(before, after));
    }
  });

  test("edits out of the worker's order are not read", () => {
    assert.equal(script([["a", 0, {}], ["r", 0]], 1), undefined);
    assert.equal(script([["r", 0], ["r", 1]], 2), undefined);
    assert.equal(script([["a", 1, {}], ["a", 1, {}]], 1), undefined);
    assert.equal(script([["m", 0, 1]], 2), undefined);
    assert.equal(script([["r", 2]], 2), undefined);
    assert.equal(script([["a", 1, {}], ["m", 3, 1]], 4), undefined);
    assert.equal(script([["r", 1], ["a", 2, {}]], 2), undefined, "an addition past the end");
    assert.equal(script([["a", 2, {}], ["a", 3, {}]], 2)?.placed.length, 2, "each addition lengthens the list for the next");
    assert.equal(script([["m", 2, 0]], 2), undefined, "a move from past the end");
  });

  /** The worker's edits made one at a time on the old indexes: the list they leave, an old index or the row added, and the old index each move took. */
  function made(raw: readonly [string, number, unknown?][], length: number): { list: unknown[]; took: number[] } {
    const list: unknown[] = Array.from({ length }, (_, i) => i);
    const took: number[] = [];
    for (const [kind, at, more] of raw) {
      if (kind === "r") list.splice(at, 1);
      else if (kind === "a") list.splice(at, 0, more);
      else {
        const [o] = list.splice(at, 1);
        took.push(o as number);
        list.splice(more as number, 0, o);
      }
    }
    return { list, took };
  }

  /** `script` against the edits made one at a time: each move's old index, each row added, and the layout where there is one. */
  function read(raw: [string, number, unknown?][], length: number) {
    const done = made(raw, length);
    const r = script(raw, length);
    assert.ok(r, JSON.stringify(raw));
    const moves = r.placed.filter((p) => !("add" in p)) as { at: number; old: number }[];
    assert.deepEqual(
      moves.map((p) => p.old),
      done.took,
      JSON.stringify({ length, raw }),
    );
    for (const p of r.placed) assert.equal(done.list[p.at], "add" in p ? r.added[p.add] : p.old);
    if (r.layout) {
      const list: unknown[] = Array.from({ length }, (_, i) => i);
      relay(list, r.layout);
      for (const p of r.placed) if ("add" in p) list[p.at] = r.added[p.add];
      assert.deepEqual(list, done.list, JSON.stringify({ length, raw, layout: r.layout }));
    }
    return r;
  }

  test("every script of moves alone through 7 rows: each move takes the row the edits before it left there, the handles' edits rebuild the list, and the worker's layout moves a handle's rows as its own edits do", () => {
    let count = 0;
    const cutoff = atOnce.past;
    const walk = (n: number, to: number, raw: [string, number, unknown?][]) => {
      if (to === n) {
        const { placed, layout } = read(raw, n);
        const before = rows(n);
        followed(before, made(raw, n).list.map((o) => before[o as number]!), raw);
        if (raw.length > 0) {
          const edits = follow(before.map((r) => r.id), before.map((r) => r.sig), [], placed, [], [], n);
          const puts = edits.map((e) => before[(e as { oldIndex: number }).oldIndex]!);
          const alone = [...before];
          const shared = [...before];
          const made = applyEdits(alone, edits, puts);
          assert.deepEqual(applyEdits(shared, edits, puts, layout), made);
          assert.deepEqual(shared, alone);
        }
        count++;
        return;
      }
      walk(n, to + 1, raw);
      for (let i = to; i < n; i++) walk(n, to + 1, [...raw, ["m", i, to]]);
    };
    atOnce.past = -1;
    try {
      for (let n = 1; n <= 7; n++) walk(n, 0, []);
    } finally {
      atOnce.past = cutoff;
    }
    assert.equal(count, 46232);
  });

  test("random scripts of removals, additions and moves, a few moves found by a walk back and many by a tree: each move takes the row the edits before it left there", () => {
    const random = randomFrom(127373);
    let tree = 0;
    let walked = 0;
    for (let round = 0; round < 3000; round++) {
      const length = 1 + random(round % 3 === 0 ? 600 : 80);
      const cur = Array.from({ length }, (_, i) => i);
      const raw: [string, number, unknown?][] = [];
      const gone = random(4);
      const add = 2 + random(10);
      const move = 1 + random(6);
      for (let i = length - 1; i >= 0; i--)
        if (gone && random(5 * gone) === 0) {
          cur.splice(i, 1);
          raw.push(["r", i]);
        }
      for (let i = 0; i < cur.length + (random(2) ? 1 : 0); i++) {
        if (random(add) === 0) {
          cur.splice(i, 0, -1 - i);
          raw.push(["a", i, { added: i }]);
        } else if (random(move) === 0 && i < cur.length) {
          const j = i + random(cur.length - i);
          cur.splice(i, 0, ...cur.splice(j, 1));
          raw.push(["m", j, i]);
        }
      }
      const r = read(raw, length);
      const moves = r.placed.filter((p) => !("add" in p)).length;
      if (moves > 64 && moves * r.placed.length > 4 * length) tree++;
      else if (moves > 0) walked++;
    }
    assert.ok(tree > 100 && walked > 1000, `${tree} scripts by the tree, ${walked} by the walk`);
  });

  test("a script whose splices would move more than atOnce times the rows from the first it touches to the last is read as where those rows go as well, and one whose fewer is not", () => {
    const n = 100;
    const reversed = (length: number) => Array.from({ length: length - 1 }, (_, i): [string, number, unknown?] => ["m", length - 1, i]);
    const cutoff = atOnce.past;
    try {
      atOnce.past = 2;
      // The last row to the front: spliced out from the end and in at the front, about n rows moved, within twice the n rows it touches.
      assert.equal(read([["m", n - 1, 0]], n).layout, undefined);
      // The last two to the front, past twice.
      assert.ok(read([["m", n - 1, 0], ["m", n - 1, 1]], n).layout);
      // Every row a step back moves a row each: within the list, however many.
      assert.equal(read(Array.from({ length: n - 1 }, (_, i): [string, number, unknown?] => ["m", i + 1, i]), n).layout, undefined);
      // Additions and removals alone are splices whatever their number: no row moves.
      assert.equal(read([...Array.from({ length: 50 }, (_, i): [string, number] => ["r", 98 - 2 * i]), ...Array.from({ length: 60 }, (_, i): [string, number, unknown] => ["a", i, i])] as [string, number, unknown?][], n).layout, undefined);
      // The first ten of a thousand rows reversed: those ten alone, the rows after them where they were.
      const top = read(reversed(10), 1000).layout!;
      assert.deepEqual([top.lo, top.from.length, top.before, top.length], [0, 10, 1000, 1000]);
      // Rows reversed and a row added at the end: every row from the first touched to the end, since the length changes.
      const grown = read([...reversed(n), ["a", n, "new"]], n).layout!;
      assert.deepEqual([grown.lo, grown.from.length, grown.before, grown.length], [0, n + 1, n, n + 1]);
      atOnce.past = Infinity;
      assert.equal(read(reversed(n), n).layout, undefined, "never");
      atOnce.past = -1;
      assert.ok(read([["m", 1, 0]], n).layout, "always, where a row moves");
    } finally {
      atOnce.past = cutoff;
    }
    assert.ok(read(reversed(n), n).layout, "a list reversed, by default");
  });

  test("a handle's edits made by splices or at once, from either path's edits and diff's: the rows, the rows taken out, and where each row went, those of the edits made one at a time", () => {
    const random = randomFrom(5150);
    const cutoff = atOnce.past;
    let atOnceToo = 0;
    for (let round = 0; round < 3000; round++) {
      // Rows of a few identities, some repeated, and their next result: rows gone, changed, added and moved.
      const n = random(round % 4 === 0 ? 300 : 30);
      const before: Row[] = Array.from({ length: n }, (_, i) => {
        const id = `k${random(2) ? i : random(Math.max(1, n >> 2))}`;
        return { id, sig: `${id}:${random(2)}` };
      });
      let after = before.filter(() => random(6) !== 0).map((r) => (random(5) === 0 ? { id: r.id, sig: `${r.id}:${2 + random(2)}` } : r));
      for (let k = random(4); k > 0; k--) after.splice(random(after.length + 1), 0, { id: `n${k}`, sig: `n${k}:0` });
      if (random(2)) after = after.map((_, i, all) => all[(i * 7 + round) % all.length]!).filter((r, i, all) => all.indexOf(r) === i);
      else for (let k = random(after.length + 1); k > 0; k--) after.splice(random(after.length), 0, ...after.splice(random(after.length), 1));
      const ids = (l: Row[]) => l.map((r) => r.id);
      const sigs = (l: Row[]) => l.map((r) => r.sig);
      const ways: Edit[][] = [diff(ids(before), sigs(before), ids(after), sigs(after)), followed(before, after, runEdits(before, after))];
      for (const edits of ways) {
        const objects = before.map((r) => ({ ...r }));
        const puts = edits.map((e) => (e.kind === "removed" ? undefined : { ...after[e.newIndex]! }));
        // The edits made one at a time, as a consumer applies events.
        const list = [...objects];
        const removed: unknown[] = [];
        for (let i = 0; i < edits.length; i++) {
          const e = edits[i]!;
          if (e.kind === "removed") removed.push(...list.splice(e.index, 1));
          else if (e.kind === "added") list.splice(e.index, 0, puts[i]!);
          else {
            removed.push(...list.splice(e.from, 1));
            list.splice(e.index, 0, puts[i]!);
          }
        }
        for (const past of [Infinity, cutoff, -1]) {
          atOnce.past = past;
          try {
            const rows = [...objects];
            const made = applyEdits<unknown>(rows, edits, puts);
            assert.equal(rows.length, list.length);
            rows.forEach((row, i) => assert.equal(row, list[i], `${past}: row ${i} is the object the edits leave there`));
            assert.deepEqual(made.removed, removed);
            made.removed.forEach((row, i) => assert.equal(row, removed[i], `${past}: the rows taken out are the objects held`));
            if (past === Infinity) assert.equal(made.moved, undefined);
            if (past === -1 && edits.some((e) => e.kind === "changed" && e.from !== e.index)) assert.ok(made.moved, "at once, wherever a row moves");
            if (made.moved) {
              if (past === cutoff) atOnceToo++;
              const { lo, from, before, length } = made.moved.layout;
              assert.equal(made.moved.edits, edits);
              const named = new Map(edits.flatMap((e, i) => (e.kind === "removed" ? [] : [[e.newIndex, i] as const])));
              assert.deepEqual([before, length], [objects.length, rows.length]);
              for (let i = 0; i < lo; i++) assert.equal(rows[i], objects[i], `${past}: row ${i}, before the first an edit touches, stays`);
              for (let i = lo + from.length; i < length; i++) assert.equal(rows[i], objects[i - length + before], `${past}: row ${i}, after the last, stays`);
              from.forEach((o, i) => {
                const edit = named.get(lo + i);
                assert.equal(rows[lo + i], edit === undefined ? objects[o] : puts[edit], `${past}: where row ${lo + i} came from`);
                if (edit !== undefined && edits[edit]!.kind === "changed") assert.equal(objects[o], removed[edits.slice(0, edit).filter((e) => e.kind !== "added").length], `${past}: the row before, which its edit replaced`);
              });
            }
          } finally {
            atOnce.past = cutoff;
          }
        }
      }
    }
    assert.ok(atOnceToo > 100, `${atOnceToo} rounds made at once by default`);
    // No edits, as a result made again the same as the last gives: nothing taken out, nothing moved, whatever the cutoff.
    for (const past of [Infinity, cutoff, -1]) {
      atOnce.past = past;
      try {
        const rows = [1, 2, 3];
        assert.deepEqual(applyEdits(rows, [], []), { removed: [] });
        assert.deepEqual(rows, [1, 2, 3]);
      } finally {
        atOnce.past = cutoff;
      }
    }
  });
});
