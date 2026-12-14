// What changed between two results, as edits applied in order: each index is into the list as the
// earlier edits left it. Rows are matched by identity: the caller's key, or else the row's whole
// content (so a row that changed in place is removed and added). Identities that repeat are told
// apart by their occurrence, the first old one matching the first new one.

export type Edit =
  | { kind: "removed"; index: number; oldIndex: number }
  | { kind: "added"; index: number; newIndex: number }
  | { kind: "changed"; index: number; from: number; oldIndex: number; newIndex: number };

/** A removal, or an insertion of `row`, at an index into the list as the splices before it left it. */
export type Splice<R> = { at: number; insert: false } | { at: number; insert: true; row: R };

/** The most splices made one at a time: each moves every row after its index. */
const FEW_SPLICES = 16;

/**
 * Makes the splices on `rows`, in place, and returns the rows they removed, in order: undefined where
 * an index is past the end, which leaves `rows` part way. Past a few, they go in passes that each move
 * a row once: a run of removals from the end, as `diff` makes them, then a run that each lands at or
 * past where the one before it left off, as a result's edits run down it. A splice that comes back
 * up the list ends the run, and it and those after it are made one at a time.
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
    if (s.insert) rows.splice(s.at, 0, s.row);
    else removed.push(rows.splice(s.at, 1)[0]!);
  }
  return removed;
}

/** Makes repeated identities unique by their occurrence. */
function occurrences(ids: readonly string[]): string[] {
  const seen = new Map<string, number>();
  return ids.map((id) => {
    const n = seen.get(id) ?? 0;
    seen.set(id, n + 1);
    return n === 0 ? id : `${id}\u0000${n}`;
  });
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
 * and so is a row that moved. As few rows move as can: the longest run of rows already in their new
 * order stays, so one row moved, to either end, is one edit, whatever lies between.
 */
export function diff(oldIds: readonly string[], oldSigs: readonly string[], newIds: readonly string[], newSigs: readonly string[]): Edit[] {
  const before = occurrences(oldIds);
  const after = occurrences(newIds);
  const inNew = new Map<string, number>();
  after.forEach((id, i) => inNew.set(id, i));

  const edits: Edit[] = [];
  // Removals from the end, so each index is still the old one.
  for (let i = before.length - 1; i >= 0; i--) {
    if (!inNew.has(before[i]!)) edits.push({ kind: "removed", index: i, oldIndex: i });
  }
  // The list as it stands, each surviving row by its new position, and each new position's old one, -1 for a row added.
  const cur: number[] = [];
  const oldOf = new Int32Array(after.length).fill(-1);
  before.forEach((id, o) => {
    const at = inNew.get(id);
    if (at === undefined) return;
    cur.push(at);
    oldOf[at] = o;
  });
  // The rows that are where they belong among those placed so far: at first the ones that stay, then each row as it is moved or added. They are always in their new order.
  const placed = new Uint8Array(after.length);
  rising(cur).forEach((stays, i) => (placed[cur[i]!] = stays ? 1 : 0));
  const moved = new Uint8Array(after.length);

  // Then each new position in order: in place, moved here, or added.
  for (let i = 0; i < after.length; i++) {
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
        edits.push({ kind: "changed", index: i, from: j, oldIndex: oldOf[i]!, newIndex: i });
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
      edits.push({ kind: "changed", index: to, from: i, oldIndex: oldOf[other]!, newIndex: other });
    }
    if (!moved[i] && oldSigs[oldOf[i]!] !== newSigs[i]) edits.push({ kind: "changed", index: i, from: i, oldIndex: oldOf[i]!, newIndex: i });
  }
  return edits;
}
