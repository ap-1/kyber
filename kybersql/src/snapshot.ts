// A Postgres snapshot, `pg_current_snapshot()` (`xmin:xmax:xip,…`), and whether it already shows a
// committed transaction: the test that keeps a commit the rerun saw from triggering it again.

export interface Snapshot {
  xmin: bigint;
  xmax: bigint;
  xip: Set<bigint>;
}

export function parseSnapshot(text: string): Snapshot {
  const [xmin, xmax, xip] = text.split(":");
  return { xmin: BigInt(xmin!), xmax: BigInt(xmax!), xip: new Set(xip ? xip.split(",").map(BigInt) : []) };
}

/** A 32-bit xid from the stream as the 64-bit one nearest `reference`, which is in its epoch or the next. */
export function widen(xid: number, reference: bigint): bigint {
  let full = (reference & ~0xffffffffn) | BigInt(xid >>> 0);
  if (full > reference + 0x80000000n) full -= 0x100000000n;
  else if (full < reference - 0x80000000n) full += 0x100000000n;
  return full;
}

/** Whether a committed transaction's effects are visible in the snapshot. */
export function visible(s: Snapshot, xid: bigint): boolean {
  if (xid < s.xmin) return true;
  if (xid >= s.xmax) return false;
  return !s.xip.has(xid);
}
