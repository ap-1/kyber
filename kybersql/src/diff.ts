// What changed between two results, as edits applied in order: each index is into the list as the
// earlier edits left it. Rows are matched by identity: the caller's key, or else the row's whole
// content (so a row that changed in place is removed and added). Identities that repeat are told
// apart by their occurrence, the first old one matching the first new one.

export type Edit =
  | { kind: "removed"; index: number; oldIndex: number }
  | { kind: "added"; index: number; newIndex: number }
  | { kind: "changed"; index: number; from: number; oldIndex: number; newIndex: number; same?: true };

/** A removal, or an insertion of `row`, at an index into the list as the splices before it left it. */
export type Splice<R> = { at: number; insert: false } | { at: number; insert: true; row: R };

/** The most splices made one at a time: each moves every row after its index. */
const FEW_SPLICES = 16;

/**
 * Makes the splices on `rows`, in place, and returns the rows they removed, in order: undefined where
 * an index is past the end, which leaves `rows` part way. Past a few, they go in passes that each move
 * a row once: a run of removals from the end, as `diff` makes them, then a run that each lands at or
 * past where the one before it left off, as a result's edits run down it. A splice that comes back
 * up the list ends the run, and it and those after it are made one at a time, a removal and an
 * insertion at the one index as the row there replaced.
 */
export function splice<R>(rows: R[], splices: readonly Splice<R>[]): R[] | undefined {
  const removed: R[] = [];
  let i = 0;
  if (splices.length > FEW_SPLICES) {
    // Removals from the end leave the rows before each where they were, so each index is the old one.
    let end = 0;
    while (end < splices.length && !splices[end]!.insert && (end === 0 || splices[end]!.at < splices[end - 1]!.at)) end++;
    if (end > 1) {
      if (splices[0]!.at >= rows.length) return undefined;
      const gone = new Uint8Array(rows.length);
      for (; i < end; i++) {
        gone[splices[i]!.at] = 1;
        removed.push(rows[splices[i]!.at]!);
      }
      let kept = 0;
      for (let r = 0; r < rows.length; r++) if (!gone[r]) rows[kept++] = rows[r]!;
      rows.length = kept;
    }
    if (splices.length - i > FEW_SPLICES) {
      const out: R[] = [];
      let from = 0;
      for (; i < splices.length; i++) {
        const s = splices[i]!;
        if (s.at < out.length) break;
        const before = s.at - out.length;
        if (from + before + (s.insert ? 0 : 1) > rows.length) return undefined;
        for (let k = 0; k < before; k++) out.push(rows[from++]!);
        if (s.insert) out.push(s.row);
        else removed.push(rows[from++]!);
      }
      while (from < rows.length) out.push(rows[from++]!);
      for (let k = 0; k < out.length; k++) rows[k] = out[k]!;
      rows.length = out.length;
    }
  }
  for (; i < splices.length; i++) {
    const s = splices[i]!;
    if (s.insert ? s.at > rows.length : s.at >= rows.length) return undefined;
    const then = splices[i + 1];
    if (!s.insert && then?.insert && then.at === s.at) {
      // A row taken out and another put where it was, as a row changed in place is: each row after it stays where it is.
      removed.push(rows[s.at]!);
      rows[s.at] = then.row;
      i++;
    } else if (s.insert) rows.splice(s.at, 0, s.row);
    else removed.push(rows.splice(s.at, 1)[0]!);
  }
  return removed;
}

/** Which of these distinct numbers are in one longest run that rises: the most rows that can stay where they are, in the order they have. */
function rising(seq: readonly number[]): boolean[] {
  // tails[k] is the index in seq of the smallest number that ends a rising run of k + 1.
  const tails: number[] = [];
  const prev = new Array<number>(seq.length).fill(-1);
  for (let i = 0; i < seq.length; i++) {
    let lo = 0;
    let hi = tails.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (seq[tails[mid]!]! < seq[i]!) lo = mid + 1;
      else hi = mid;
    }
    if (lo > 0) prev[i] = tails[lo - 1]!;
    tails[lo] = i;
  }
  const kept = new Array<boolean>(seq.length).fill(false);
  for (let i = tails.length ? tails[tails.length - 1]! : -1; i >= 0; i = prev[i]!) kept[i] = true;
  return kept;
}

/**
 * The edits that turn the old rows into the new. `oldIds` and `newIds` identify rows, `oldSigs` and
 * `newSigs` are their contents: a row whose identity stays and whose content changes is `changed`,
 * and so is a row that moved, `same` where its content is as it was. As few rows move as can: the longest run of rows already in their new
 * order stays, so one row moved, to either end, is one edit, whatever lies between.
 */
export function diff(oldIds: readonly string[], oldSigs: readonly string[], newIds: readonly string[], newSigs: readonly string[]): Edit[] {
  // Keep occurrences outside the key: every string, including any suffix, is itself a valid key.
  // Only repeated keys need a stack, filled backwards so the first match comes off first.
  const inNew = new Map<string, number | number[]>();
  for (let i = newIds.length - 1; i >= 0; i--) {
    const id = newIds[i]!;
    const at = inNew.get(id);
    if (at === undefined) inNew.set(id, i);
    else if (typeof at === "number") inNew.set(id, [at, i]);
    else at.push(i);
  }

  const edits: Edit[] = [];
  // The list as it stands, each surviving row by its new position, and each new position's old one, -1 for a row added.
  const cur: number[] = [];
  const oldOf = new Int32Array(newIds.length).fill(-1);
  oldIds.forEach((id, o) => {
    const positions = inNew.get(id);
    const at = typeof positions === "number" ? positions : positions?.pop();
    if (at === undefined) {
      edits.push({ kind: "removed", index: o, oldIndex: o });
      return;
    }
    if (typeof positions === "number") inNew.delete(id);
    cur.push(at);
    oldOf[at] = o;
  });
  // Removals from the end, so each index is still the old one.
  edits.reverse();
  // The rows that are where they belong among those placed so far: at first the ones that stay, then each row as it is moved or added. They are always in their new order.
  const placed = new Uint8Array(newIds.length);
  rising(cur).forEach((stays, i) => (placed[cur[i]!] = stays ? 1 : 0));
  const moved = new Uint8Array(newIds.length);

  // Then each new position in order: in place, moved here, or added.
  for (let i = 0; i < newIds.length; i++) {
    if (oldOf[i]! < 0) {
      cur.splice(i, 0, i);
      placed[i] = 1;
      edits.push({ kind: "added", index: i, newIndex: i });
      continue;
    }
    if (!placed[i]) {
      // A row that moves, met at its new position: it comes here from wherever it is.
      placed[i] = 1;
      if (cur[i] !== i) {
        const j = cur.indexOf(i, i + 1);
        cur.splice(j, 1);
        cur.splice(i, 0, i);
        edits.push({ kind: "changed", index: i, from: j, oldIndex: oldOf[i]!, newIndex: i, ...(oldSigs[oldOf[i]!] === newSigs[i] ? { same: true as const } : {}) });
        continue;
      }
    }
    // A row that stays, with rows before it that belong later: each goes to its place among the rows placed, before the first of them that comes after it.
    while (cur[i] !== i) {
      const other = cur[i]!;
      cur.splice(i, 1);
      let to = i;
      while (to < cur.length && !(placed[cur[to]!] && cur[to]! > other)) to++;
      cur.splice(to, 0, other);
      placed[other] = 1;
      moved[other] = 1;
      edits.push({ kind: "changed", index: to, from: i, oldIndex: oldOf[other]!, newIndex: other, ...(oldSigs[oldOf[other]!] === newSigs[other] ? { same: true as const } : {}) });
    }
    if (!moved[i] && oldSigs[oldOf[i]!] !== newSigs[i]) edits.push({ kind: "changed", index: i, from: i, oldIndex: oldOf[i]!, newIndex: i });
  }
  return edits;
}

/** A result's own edits as `script` reads them. */
export interface Script {
  gone: number[];
  placed: Placed[];
  added: unknown[];
}

/** A row a result's own edits place at its new index `at`: one that stays, moved from its old index `old` (from `from` as the edits before it left the list), or the `add`th row they add. */
export type Placed = { at: number; old: number; from: number } | { at: number; add: number };

/**
 * A result's own edits, as the worker writes them, read as the old indexes they remove, ascending,
 * the rows they place, by new index, ascending, and the rows they add: undefined unless they run as
 * both of the worker's paths write them, removals from the end and then each new index in order,
 * and every index is in the list as the edits before it left it.
 * A move takes a row from an index into the list as the edits before it left it, which only the
 * rows themselves turn into an old index, so a result with moves costs its length here.
 */
export function script(edits: readonly (readonly [string, number, unknown?])[], length: number): Script | undefined {
  const gone: number[] = [];
  let i = 0;
  for (; i < edits.length && edits[i]![0] === "r"; i++) {
    const at = edits[i]![1];
    if (!(at < (gone.length ? gone[gone.length - 1]! : length)) || at < 0) return undefined;
    gone.push(at);
  }
  gone.reverse();
  const placed: Placed[] = [];
  const added: unknown[] = [];
  let moves = false;
  // How many rows the list holds as the edits before this one left it.
  let size = length - gone.length;
  for (; i < edits.length; i++) {
    const [kind, at, more] = edits[i]!;
    if (kind === "r" || at < 0) return undefined;
    // An addition's index is `at`; a move's is `more`, from `at`.
    const to = kind === "m" ? (more as number) : at;
    if (placed.length > 0 && to <= placed[placed.length - 1]!.at) return undefined;
    if (kind === "a" && at <= size) {
      placed.push({ at, add: added.push(more) - 1 });
      size++;
    } else if (kind === "m" && typeof more === "number" && more <= at && at < size) {
      placed.push({ at: more, old: -1, from: at });
      moves = true;
    } else return undefined;
  }
  if (moves) {
    // Which old row each move takes: the rows the removals leave, followed through the edits.
    const order: number[] = [];
    for (let o = 0, g = 0; o < length; o++) {
      if (g < gone.length && gone[g] === o) g++;
      else order.push(o);
    }
    for (const p of placed) {
      if ("add" in p) order.splice(p.at, 0, -1);
      else {
        const [o] = order.splice(p.from, 1);
        order.splice(p.at, 0, o!);
        p.old = o!;
      }
    }
  }
  return { gone, placed, added };
}

/** The most removed rows times rows placed that `followSimple` pairs by a walk, with no map. */
const SIMPLE_PAIRS = 1024;

/**
 * `follow`'s edits where they are simple to make, else undefined: no row the worker moved, and each
 * row added that pairs with a removed row of its identity takes that row's place among the rows
 * that stay, the pairs in the order the old rows were. Then no row moves, and the edits are the
 * removals of the rows no added row claimed, from the end, and each new index in order: the row
 * added, or the row that changed where it stands. A delivery of a few rows changed, added or
 * removed is this, and makes no map, set, sort or closure.
 */
export function followSimple(oldIds: readonly string[], oldSigs: readonly string[], gone: readonly number[], placed: readonly Placed[], addIds: readonly string[], addSigs: readonly string[]): Edit[] | undefined {
  if (gone.length * placed.length > SIMPLE_PAIRS) return undefined;
  // The old row each placed row pairs with, -1 for none, and which removed rows are claimed.
  const pairs: number[] = [];
  const claimed: boolean[] = [];
  let lastOld = -1;
  for (let i = 0; i < placed.length; i++) {
    const p = placed[i]!;
    if (!("add" in p)) return undefined;
    const id = addIds[p.add];
    // The removed rows of one identity are claimed by occurrence, the first first.
    let g = 0;
    while (g < gone.length && (claimed[g] || oldIds[gone[g]!] !== id)) g++;
    if (g === gone.length) {
      pairs.push(-1);
      continue;
    }
    claimed[g] = true;
    const old = gone[g]!;
    // As many rows that stay come before it in the old list (all but the g removed before it) as in the new (all but the i added before it), and after the last pair's.
    if (old - g !== p.at - i || old <= lastOld) return undefined;
    lastOld = old;
    pairs.push(old);
  }
  const edits: Edit[] = [];
  for (let g = gone.length - 1; g >= 0; g--) if (!claimed[g]) edits.push({ kind: "removed", index: gone[g]!, oldIndex: gone[g]! });
  for (let i = 0; i < placed.length; i++) {
    const p = placed[i] as { at: number; add: number };
    const old = pairs[i]!;
    if (old < 0) edits.push({ kind: "added", index: p.at, newIndex: p.at });
    else if (oldSigs[old] !== addSigs[p.add]) edits.push({ kind: "changed", index: p.at, from: p.at, oldIndex: old, newIndex: p.at });
  }
  return edits;
}

/** How many of these ascending numbers are below `x`. */
function below(sorted: readonly number[], x: number): number {
  let lo = 0;
  let hi = sorted.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (sorted[mid]! < x) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/**
 * The edits for the handles of a result whose own edits are `gone` and `placed` (`script`), the rows
 * they add of the identities `addIds` and the contents `addSigs`, every row they do not name staying
 * in its order: `diff`'s, for the cost of the rows they name rather
 * than the length of the result. A row removed and a row added of one identity are one row,
 * changed where it stands when it keeps its place among the rows that stay, else moved; a row
 * moved is changed, its content the same, and `same` says so for it and for a pair whose content is. Removals go from the end, then each new index in order,
 * a row that moves going straight to its place, so a row that waits to move later sits among the
 * placed ones until it does: each edit's indexes count it there.
 */
export function follow(oldIds: readonly string[], oldSigs: readonly string[], gone: readonly number[], placed: readonly Placed[], addIds: readonly string[], addSigs: readonly string[], length: number): Edit[] {
  // The removed rows of each identity, in their old order, for the added ones to claim by occurrence.
  const byId = new Map<string, number[]>();
  for (const o of gone) {
    const id = oldIds[o]!;
    const same = byId.get(id);
    if (same) same.push(o);
    else byId.set(id, [o]);
  }
  const claimed = new Map<string, number>();
  type Row = { old: number; at: number; sig?: string };
  const pairs: Row[] = [];
  const moved: Row[] = [];
  const added: number[] = [];
  const addedAt: number[] = [];
  const movedAt: number[] = [];
  for (const p of placed) {
    if (!("add" in p)) {
      moved.push({ old: p.old, at: p.at });
      movedAt.push(p.at);
      continue;
    }
    addedAt.push(p.at);
    const id = addIds[p.add]!;
    const same = byId.get(id);
    const n = claimed.get(id) ?? 0;
    if (same && n < same.length) {
      claimed.set(id, n + 1);
      pairs.push({ old: same[n]!, at: p.at, sig: addSigs[p.add]! });
    } else added.push(p.at);
  }
  const movedOld = moved.map((m) => m.old).sort((a, b) => a - b);
  // A pair can stay where as many of the rows that stay come before it in the old list as in the new, and of those the most that keep their order with each other do.
  const candidates = pairs.filter((p) => p.old - below(gone, p.old) - below(movedOld, p.old) === p.at - below(addedAt, p.at) - below(movedAt, p.at)).sort((a, b) => a.old - b.old);
  const fits = rising(candidates.map((c) => c.at));
  const stay = new Set<Row>();
  candidates.forEach((c, i) => fits[i] && stay.add(c));
  // The rows that move, by old index, with how many rows that stay come before each.
  const moves = [...pairs.filter((p) => !stay.has(p)), ...moved].sort((a, b) => a.old - b.old);
  const paired = new Set(pairs.map((p) => p.old));
  const removed = gone.filter((o) => !paired.has(o));
  const elsewhereOld = [...removed, ...moves.map((m) => m.old)].sort((a, b) => a - b);
  const elsewhereAt = [...added, ...moves.map((m) => m.at)].sort((a, b) => a - b);
  const staying = moves.map((m) => m.old - below(elsewhereOld, m.old));
  // How many rows that stay end before new index `at`; and the new index of the one after `m` of them.
  const before = (at: number) => at - below(elsewhereAt, at);
  const nth = (m: number) => {
    let lo = 0;
    let hi = elsewhereAt.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (elsewhereAt[mid]! - mid <= m) lo = mid + 1;
      else hi = mid;
    }
    return m + lo < length ? m + lo : Infinity;
  };
  // The rows that wait to move, counted by a Fenwick tree in their old order.
  const tree = new Int32Array(moves.length + 1);
  for (let k = 1; k <= moves.length; k++) tree[k] = k & -k;
  const waiting = (count: number) => {
    let sum = 0;
    for (let k = count; k > 0; k -= k & -k) sum += tree[k]!;
    return sum;
  };
  // The waiting rows that sit before the row that stays numbered `m`: those with fewer than `m` rows that stay before them.
  const waitingBefore = (m: number) => waiting(below(staying, m));

  const edits: Edit[] = [];
  for (let i = removed.length - 1; i >= 0; i--) edits.push({ kind: "removed", index: removed[i]!, oldIndex: removed[i]! });
  const steps: { at: number; kind: 0 | 1 | 2; k: number }[] = [];
  for (const at of added) steps.push({ at, kind: 0, k: 0 });
  moves.forEach((m, k) => steps.push({ at: m.at, kind: 1, k }));
  for (const c of candidates) if (stay.has(c) && oldSigs[c.old] !== c.sig) steps.push({ at: c.at, kind: 2, k: c.old });
  steps.sort((a, b) => a.at - b.at);
  for (const { at, kind, k } of steps) {
    const settled = before(at);
    if (kind === 0) edits.push({ kind: "added", index: at + waitingBefore(settled), newIndex: at });
    else if (kind === 2) {
      // A row that stays has every new index before it placed, and the waiting rows whose old place is before it.
      const index = at + waitingBefore(settled + 1);
      edits.push({ kind: "changed", index, from: index, oldIndex: k, newIndex: at });
    } else {
      const m = staying[k]!;
      const next = nth(m);
      // Before it: the rows that stay ahead of it in the old list, the rows placed after each of them so far, and the rows waiting ahead of it.
      const from = (next <= at ? next : m + at - settled) + waiting(k);
      for (let t = k + 1; t <= moves.length; t += t & -t) tree[t]!--;
      const row = moves[k]!;
      edits.push({ kind: "changed", index: at + waitingBefore(settled), from, oldIndex: row.old, newIndex: at, ...(row.sig === undefined || row.sig === oldSigs[row.old] ? { same: true as const } : {}) });
    }
  }
  return edits;
}
