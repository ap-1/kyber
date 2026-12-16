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

/** The most splices made one at a time that each move every row after their index. */
const FEW_SPLICES = 16;

/**
 * Past how many times the rows from the first an edit touches to the last the rows that splices made one at a time
 * would move, a list is put in its new order at once instead, those rows copied and put back (`Layout`): a splice
 * moves rows natively, and often costs less a row than that copy. Tests set it to hold each way against the other,
 * as `delivery.fast` holds the delivery paths.
 */
export const atOnce = { past: 4 };

/**
 * Where a list's rows go when its edits are made at once: new index `lo + i` takes the row at old index `from[i]`,
 * and the rows the edits put in are then written over theirs. Every row before `lo` stays where it is; so does every
 * row after `from`'s where the list keeps its length, and where it does not, `from` runs to the end. `before` is the
 * list's length before, and `length` after.
 */
export interface Layout {
  lo: number;
  from: Int32Array;
  before: number;
  length: number;
}

/** Puts `list` in `layout`'s order, in place: the rows the edits put in are then to be written. */
export function relay<V>(list: V[], layout: Layout): void {
  const lo = layout.lo;
  const from = layout.from;
  const old = list.slice(lo, layout.before - layout.length + lo + from.length);
  if (layout.length < layout.before) {
    list.length = layout.length;
    for (let i = 0; i < from.length; i++) list[lo + i] = old[from[i]! - lo]!;
    return;
  }
  // Bounded by `old.length` itself, V8 runs this loop about a sixth faster than to the end of `from` or to a bound
  // worked out first (measured delivering 100,000 rows). A list that grows takes the rest after, past its end a row
  // at a time, as `push` would.
  for (let i = 0; i < old.length; i++) list[lo + i] = old[from[i]! - lo]!;
  for (let i = old.length; i < from.length; i++) list[lo + i] = old[from[i]! - lo]!;
}

/**
 * Whether a row taken out at index `a` of a list of `length` rows and another put in at `b` cost less
 * made by hand, each row between them stepping over by one, than spliced out and in, which moves every
 * row after each index: when no more rows lie between them than after both.
 */
function near(a: number, b: number, length: number): boolean {
  return (a < b ? b - a : a - b) <= length - 1 - (a < b ? b : a);
}

/** Takes the row at `a` out of `rows` and puts `row` in at `b`, by hand: each row between them steps over by one. */
function replace<R>(rows: R[], a: number, b: number, row: R): void {
  if (b < a) for (let k = a; k > b; k--) rows[k] = rows[k - 1]!;
  else for (let k = a; k < b; k++) rows[k] = rows[k + 1]!;
  rows[b] = row;
}

/** Whether splice `i` takes a row out and the next puts one in that `near` makes by hand: at one index, or near it. */
function byHand<R>(splices: readonly Splice<R>[], i: number, length: number): boolean {
  const s = splices[i]!;
  const then = splices[i + 1];
  return !s.insert && then !== undefined && then.insert && then.at < length && (then.at === s.at || near(s.at, then.at, length));
}

/**
 * Makes the splices on `rows`, in place, and returns the rows they removed, in order: undefined where
 * an index is past the end, which leaves `rows` part way. A removal and the insertion after it are
 * made by hand where few rows lie between them (`near`), as a row changed in place or moved a little
 * way is: each row after both stays where it is. Past a few splices that move every row after them,
 * they go in passes that each move a row once: a run of removals from the end, as `diff` makes them,
 * then a run that each lands at or past where the one before it left off, as a result's edits run
 * down it. A splice that comes back up the list ends the run, and it and those after it are made one
 * at a time.
 */
export function splice<R>(rows: R[], splices: readonly Splice<R>[]): R[] | undefined {
  const removed: R[] = [];
  let i = 0;
  let shifting = 0;
  if (splices.length > FEW_SPLICES)
    for (let k = 0, length = rows.length; k < splices.length && shifting <= FEW_SPLICES; k++) {
      if (byHand(splices, k, length)) k++;
      else {
        shifting++;
        length += splices[k]!.insert ? 1 : -1;
      }
    }
  if (shifting > FEW_SPLICES) {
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
    if (byHand(splices, i, rows.length)) {
      removed.push(rows[s.at]!);
      replace(rows, s.at, splices[i + 1]!.at, (splices[i + 1] as { row: R }).row);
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
  /** Where edits that splices would cost more than `atOnce` allows put every row: each list kept beside the rows takes it (`relay`). */
  layout?: Layout;
}

/** A row a result's own edits place at its new index `at`: one that stays, moved from its old index `old` (from `from` as the edits before it left the list), or the `add`th row they add. */
export type Placed = { at: number; old: number; from: number } | { at: number; add: number };

/**
 * A result's own edits, as the worker writes them, read as the old indexes they remove, ascending,
 * the rows they place, by new index, ascending, and the rows they add: undefined unless they run as
 * both of the worker's paths write them, removals from the end and then each new index in order,
 * and every index is in the list as the edits before it left it.
 * A move takes a row from an index into the list as the edits before it left it, which `sources` turns
 * into an old index. Where splices made one at a time would move more rows than the list holds, as a
 * result reordered makes them, the edits are also read as where every row goes (`layout`).
 */
export function script(edits: readonly (readonly [string, number, unknown?])[], length: number): Script | undefined {
  const gone: number[] = [];
  // How many rows splices made one at a time, as `placeAll` makes them, would move: what decides `layout`.
  let shifts = 0;
  let i = 0;
  for (; i < edits.length && edits[i]![0] === "r"; i++) {
    const at = edits[i]![1];
    if (!(at < (gone.length ? gone[gone.length - 1]! : length)) || at < 0) return undefined;
    gone.push(at);
    shifts += length - gone.length - at;
  }
  gone.reverse();
  const placed: Placed[] = [];
  const added: unknown[] = [];
  let moves = 0;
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
      shifts += size - at;
      size++;
    } else if (kind === "m" && typeof more === "number" && more <= at && at < size) {
      placed.push({ at: more, old: -1, from: at });
      shifts += near(at, more, size) ? at - more : 2 * size - at - more;
      moves++;
    } else return undefined;
  }
  if (!moves) return { gone, placed, added };
  sources(gone, placed, moves);
  const where = layout(gone, placed, length, size, shifts);
  return where ? { gone, placed, added, layout: where } : { gone, placed, added };
}

/** The most moves `sources` follows back past the edits before each, whatever the list's length, rather than by a tree of the rows left. */
const FEW_MOVES = 64;

/**
 * Sets the old index of each row `placed` moves. The edits before a move placed their rows at lower new
 * indexes than its own, and every row they did not place is where the removals left it, in its old order,
 * after them: so the move takes the row numbered `from`, less the rows placed before it, among the rows the
 * removals left that no move has taken yet. A few moves each step back past the edits before it; many take
 * their rows by that number from a Fenwick tree of the rows left that a move can take.
 */
function sources(gone: readonly number[], placed: Placed[], moves: number): void {
  // A move takes a row numbered from the first new index placed, `first`, to `top`: that number less the rows taken before it is at least `first`, and the most it can be is `from` less the rows added before it.
  const first = placed[0]!.at;
  let top = first;
  for (let i = 0, adds = 0; i < placed.length; i++) {
    const p = placed[i]!;
    if ("add" in p) adds++;
    else if (p.from - adds > top) top = p.from - adds;
  }
  // A walk steps past every row placed before each move; a tree costs the rows from `first` to `top` to make.
  if (moves <= FEW_MOVES || moves * placed.length <= 4 * (top - first + 1)) {
    for (let i = 0; i < placed.length; i++) {
      const p = placed[i]!;
      if ("add" in p) continue;
      // Its index before each edit before it: an addition put a row before it, and a move one before it from at or after it.
      let x = p.from;
      for (let j = i - 1; j >= 0; j--) {
        const q = placed[j]!;
        if ("add" in q || x <= q.from) x--;
      }
      p.old = kept(gone, x);
    }
    return;
  }
  // The old index of each row the removals left, numbered from `first` to `top`.
  const left = new Int32Array(top - first + 1);
  for (let o = kept(gone, first), g = below(gone, o), k = 0; k < left.length; o++) {
    if (g < gone.length && gone[g] === o) g++;
    else left[k++] = o;
  }
  const take = ranks(left.length);
  for (let i = 0; i < placed.length; i++) {
    const p = placed[i]!;
    if (!("add" in p)) p.old = left[take(p.from - i - first)]!;
  }
}

/** The old index of the row numbered `x` among those the removals `gone`, ascending, leave. */
function kept(gone: readonly number[], x: number): number {
  // The first removal with more than `x` rows left before it: `x` rows left, and every removal before that one, come first.
  let lo = 0;
  let hi = gone.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (gone[mid]! - mid <= x) lo = mid + 1;
    else hi = mid;
  }
  return x + lo;
}

/** Takes rows from `count` in a row by their number among those left, 0 the first: each taken leaves the rows after it a number lower. */
function ranks(count: number): (rank: number) => number {
  // tree[k] counts the rows left among the k & -k rows that end at k, numbered from 1.
  const tree = new Int32Array(count + 1);
  for (let k = 1; k <= count; k++) tree[k] = k & -k;
  let top = 1;
  while (top * 2 <= count) top *= 2;
  return (rank) => {
    // Down the tree, past every block whose rows left are all at or below `rank`.
    let x = 0;
    for (let step = top; step > 0; step >>= 1) {
      const next = x + step;
      if (next <= count && tree[next]! <= rank) {
        rank -= tree[next]!;
        x = next;
      }
    }
    for (let k = x + 1; k <= count; k += k & -k) tree[k]!--;
    return x;
  };
}

/**
 * `Script.layout`, where the rows splices would move, `shifts`, are past `atOnce` times the rows from the first an
 * edit touches to the last: those the edits place where they place them, and every other in its old order.
 */
function layout(gone: readonly number[], placed: readonly Placed[], length: number, size: number, shifts: number): Layout | undefined {
  let lo = placed[0]!.at;
  if (gone.length > 0 && gone[0]! < lo) lo = gone[0]!;
  // The rows after the last an edit touches stay where they are, where the list keeps its length.
  let end = size;
  if (size === length) {
    end = placed[placed.length - 1]!.at + 1;
    if (gone.length > 0 && gone[gone.length - 1]! >= end) end = gone[gone.length - 1]! + 1;
    for (let i = 0; i < placed.length; i++) {
      const p = placed[i]!;
      if (!("add" in p) && p.old >= end) end = p.old + 1;
    }
  }
  if (!(shifts > atOnce.past * (end - lo))) return undefined;
  const taken = new Uint8Array((size === length ? end : length) - lo);
  for (let g = 0; g < gone.length; g++) taken[gone[g]! - lo] = 1;
  for (let i = 0; i < placed.length; i++) {
    const p = placed[i]!;
    if (!("add" in p)) taken[p.old - lo] = 1;
  }
  const from = new Int32Array(end - lo);
  for (let at = lo, i = 0, o = 0; at < end; at++) {
    const p = placed[i];
    if (p !== undefined && p.at === at) {
      from[at - lo] = "add" in p ? lo : p.old;
      i++;
    } else {
      while (taken[o]) o++;
      from[at - lo] = lo + o++;
    }
  }
  return { lo, from, before: length, length: size };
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
  // Moves alone, as a result reordered sends them: nothing waits, so each handle's edit is the worker's, the row's content the same.
  if (gone.length === 0 && addIds.length === 0) {
    const edits: Edit[] = [];
    for (let i = 0; i < placed.length; i++) {
      const p = placed[i] as { at: number; old: number; from: number };
      edits.push({ kind: "changed", index: p.at, from: p.from, oldIndex: p.old, newIndex: p.at, same: true });
    }
    return edits;
  }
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

/** Where `applyEdits` put rows at once: their layout, and the edits, whose rows went in after. */
export interface Moved {
  layout: Layout;
  edits: readonly Edit[];
}

/**
 * Makes a handle's `edits` on its `rows`, in place, each edit putting in its row from `puts`, by edit, and
 * returns the rows they take out, in the edits' order: the row each removal and each change took. Where
 * splices made one at a time would cost more than `atOnce` allows, as a result reordered makes them, the
 * rows are put in their new order at once instead, every row the edits do not name keeping its order, and
 * `moved` says how, for a list kept beside them to follow. Where the result's own edits are moves alone,
 * `layout` is the worker's: a handle's edits are those moves, so its rows go where the result's do.
 */
export function applyEdits<R>(rows: R[], edits: readonly Edit[], puts: readonly R[], layout?: Layout): { removed: R[]; moved?: Moved } {
  if (edits.length === 0) return { removed: [] };
  if (!layout) {
    let shifts = 0;
    let size = rows.length;
    // The first index an edit touches, old or new, and the last.
    let lo = Infinity;
    let hi = -1;
    for (let i = 0; i < edits.length; i++) {
      const e = edits[i]!;
      if (e.kind !== "added") {
        if (e.oldIndex < lo) lo = e.oldIndex;
        if (e.oldIndex > hi) hi = e.oldIndex;
      }
      if (e.kind !== "removed") {
        if (e.newIndex < lo) lo = e.newIndex;
        if (e.newIndex > hi) hi = e.newIndex;
      }
      if (e.kind === "removed") shifts += --size - e.index;
      else if (e.kind === "added") shifts += size++ - e.index;
      else if (e.from !== e.index) shifts += near(e.from, e.index, size) ? Math.abs(e.from - e.index) : 2 * size - e.from - e.index;
    }
    // The rows after the last an edit touches stay where they are, where the list keeps its length.
    const end = size === rows.length ? hi + 1 : size;
    if (!(shifts > atOnce.past * (end - lo))) {
      const splices: Splice<R>[] = [];
      for (let i = 0; i < edits.length; i++) {
        const e = edits[i]!;
        if (e.kind === "removed") splices.push({ at: e.index, insert: false });
        else if (e.kind === "added") splices.push({ at: e.index, insert: true, row: puts[i]! });
        else splices.push({ at: e.from, insert: false }, { at: e.index, insert: true, row: puts[i]! });
      }
      return { removed: splice(rows, splices)! };
    }
    layout = { lo, from: new Int32Array(end - lo), before: rows.length, length: size };
    spread(layout.from, edits, lo, size === rows.length ? end : rows.length);
  }
  const removed: R[] = [];
  for (let i = 0; i < edits.length; i++) {
    const e = edits[i]!;
    if (e.kind !== "added") removed.push(rows[e.oldIndex]!);
  }
  relay(rows, layout);
  for (let i = 0; i < edits.length; i++) {
    const e = edits[i]!;
    if (e.kind !== "removed") rows[e.newIndex] = puts[i]!;
  }
  return { removed, moved: { layout, edits } };
}

/** Fills a layout's `from`, which starts at `lo`, from a handle's `edits`: each row they do not name, of those before `end`, keeps its order among the rest. */
function spread(from: Int32Array, edits: readonly Edit[], lo: number, end: number): void {
  const taken = new Uint8Array(end - lo);
  // A new index an edit names holds its old index by its complement until the rest are in.
  for (let i = 0; i < edits.length; i++) {
    const e = edits[i]!;
    if (e.kind !== "added") taken[e.oldIndex - lo] = 1;
    if (e.kind !== "removed") from[e.newIndex - lo] = ~(e.kind === "added" ? lo : e.oldIndex);
  }
  for (let i = 0, o = 0; i < from.length; i++) {
    if (from[i]! < 0) from[i] = ~from[i]!;
    else {
      while (taken[o]) o++;
      from[i] = lo + o++;
    }
  }
}
