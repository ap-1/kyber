// What changed between two results, as edits applied in order: each index is into the list as the
// earlier edits left it. Rows are matched by identity: the caller's key, or else the row's whole
// content (so a row that changed in place is removed and added). Identities that repeat are told
// apart by their occurrence, the first old one matching the first new one.

export type Edit =
  | { kind: "removed"; index: number; oldIndex: number }
  | { kind: "added"; index: number; newIndex: number }
  | { kind: "changed"; index: number; from: number; oldIndex: number; newIndex: number };

/** Makes repeated identities unique by their occurrence. */
function occurrences(ids: readonly string[]): string[] {
  const seen = new Map<string, number>();
  return ids.map((id) => {
    const n = seen.get(id) ?? 0;
    seen.set(id, n + 1);
    return n === 0 ? id : `${id}\u0000${n}`;
  });
}

/**
 * The edits that turn the old rows into the new. `oldIds` and `newIds` identify rows, `oldSigs` and
 * `newSigs` are their contents: a row whose identity stays and whose content changes is `changed`,
 * and so is a row that moved.
 */
export function diff(oldIds: readonly string[], oldSigs: readonly string[], newIds: readonly string[], newSigs: readonly string[]): Edit[] {
  const before = occurrences(oldIds);
  const after = occurrences(newIds);
  const inNew = new Map<string, number>();
  after.forEach((id, i) => inNew.set(id, i));
  const oldIndex = new Map<string, number>();
  before.forEach((id, i) => oldIndex.set(id, i));

  const edits: Edit[] = [];
  // Removals from the end, so each index is still the old one.
  const cur: string[] = [];
  for (let i = before.length - 1; i >= 0; i--) {
    if (!inNew.has(before[i]!)) edits.push({ kind: "removed", index: i, oldIndex: i });
  }
  for (const id of before) if (inNew.has(id)) cur.push(id);

  // Then each new position in order: in place, moved here, or added.
  for (let i = 0; i < after.length; i++) {
    const id = after[i]!;
    if (cur[i] === id) {
      const o = oldIndex.get(id)!;
      if (oldSigs[o] !== newSigs[i]) edits.push({ kind: "changed", index: i, from: i, oldIndex: o, newIndex: i });
      continue;
    }
    const j = cur.indexOf(id, i + 1);
    if (j >= 0) {
      cur.splice(j, 1);
      cur.splice(i, 0, id);
      edits.push({ kind: "changed", index: i, from: j, oldIndex: oldIndex.get(id)!, newIndex: i });
    } else {
      cur.splice(i, 0, id);
      edits.push({ kind: "added", index: i, newIndex: i });
    }
  }
  return edits;
}
