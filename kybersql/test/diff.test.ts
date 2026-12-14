// The edits between two results: applied in order they give the new list, and no more rows move than must. Needs no server.
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { diff, type Edit, splice, type Splice } from "../src/diff.ts";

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
      assert.deepEqual(applied(rows, rows, next, next), [{ kind: "changed", index: to, from, oldIndex: from, newIndex: to }], what);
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
      seed = (seed * 1103515245 + 12345) & 0x7fffffff;
      return seed % below;
    };
    for (let round = 0; round < 5000; round++) {
      const a = Array.from({ length: random(10) }, () => String(random(4)));
      const b = Array.from({ length: random(10) }, () => String(random(4)));
      applied(
        a,
        a.map((x) => `${x}:${random(2)}`),
        b,
        b.map((x) => `${x}:${random(2)}`),
      );
    }
    assert.deepEqual(applied(["a", "a", "b"], ["1", "2", "3"], ["b", "a", "a"], ["3", "1", "2"]), [{ kind: "changed", index: 0, from: 2, oldIndex: 2, newIndex: 0 }]);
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
});
