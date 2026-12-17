// The digest of a live result inside the server, which the worker writes with every result body
// and the client checks against the rows it rebuilt from the edits (extension/src/worker.c, at the
// top): `<rows>:<xor>:<first>:<last>`, the row count, then in 16 hexadecimal digits the XOR of
// every row's hash, the first row's hash and the last's (0 for none). A row's hash is FNV-1a 64 over
// its values in order, each as its length in four bytes, little-endian, and its text's UTF-8
// bytes, a NULL as the length 0xFFFFFFFF alone. The XOR is kept as rows are added and removed, so a
// delivery costs the hashes of the rows it changes and of the first and last, never the result's.
//
// What it catches: a row lost, doubled or altered (the count or the XOR), and a result whose ends
// are not the worker's (the first and last). What it does not: rows exchanged between positions
// that are neither the first nor the last, and a set of alterations whose hashes cancel in the XOR
// (a chance of 2^-64 for alterations that are not chosen to collide).

/** A 64-bit hash as two unsigned 32-bit halves. */
export type Hash = [hi: number, lo: number];

const encoder = new TextEncoder();
let scratch = new Uint8Array(256);

/** The hash `hashOf` last worked out, as its two halves. */
export const hash = { hi: 0, lo: 0 };

/**
 * A row's hash: its values' text in order, each with its length in front; NULL its own marker.
 *
 * FNV-1a 64 one byte at a time: the hash XOR the byte, × (2^40 + 0x1b3) modulo 2^64. The hash is kept as four 16-bit
 * limbs, least significant first, in local variables, where each stays a small integer: a limb × 0x1b3, plus the limb two
 * below shifted by 8 (the 2^40), plus a carry, fits 31 bits. A module's variables would hold numbers past 31 bits as heap
 * objects, and halves of 32 bits need a division for the high product's carry; either costs two to four times as much.
 */
export function rowHash(row: readonly (string | null)[]): Hash {
  hashInto(row);
  return [hash.hi, hash.lo];
}

/** `rowHash` into `hash`, its two halves, where no array is made for it: the one loop both run. */
function hashInto(row: readonly (string | null)[]): void {
  let h0 = 0x2325;
  let h1 = 0x8422;
  let h2 = 0x9ce4;
  let h3 = 0xcbf2;
  for (let k = 0; k < row.length; k++) {
    const v = row[k]!;
    let n: number;
    let bytes: Uint8Array | undefined;
    if (v === null) n = 0xffffffff;
    else {
      n = v.length;
      for (let i = 0; i < v.length; i++)
        if (v.charCodeAt(i) > 0x7f) {
          if (scratch.length < v.length * 3) scratch = new Uint8Array(v.length * 3);
          n = encoder.encodeInto(v, scratch).written;
          bytes = scratch;
          break;
        }
    }
    // The length's four bytes, little-endian, then the text's: ASCII as its UTF-16 units, any other as its UTF-8.
    const end = v === null ? 0 : n;
    for (let i = -4; i < end; i++) {
      h0 ^= i < 0 ? (n >>> (8 * (i + 4))) & 0xff : bytes ? bytes[i]! : v!.charCodeAt(i);
      const t0 = h0 * 0x1b3;
      let t1 = h1 * 0x1b3;
      let t2 = h2 * 0x1b3 + (h0 << 8);
      let t3 = h3 * 0x1b3 + (h1 << 8);
      t1 += t0 >>> 16;
      h0 = t0 & 0xffff;
      t2 += t1 >>> 16;
      h1 = t1 & 0xffff;
      t3 += t2 >>> 16;
      h2 = t2 & 0xffff;
      h3 = t3 & 0xffff;
    }
  }
  hash.hi = ((h3 << 16) | h2) >>> 0;
  hash.lo = ((h1 << 16) | h0) >>> 0;
}

const hex = (h: Hash) => h[0].toString(16).padStart(8, "0") + h[1].toString(16).padStart(8, "0");

/** A row's values together, in UTF-16 units, up to which it is hashed again where it is needed: below it, hashing costs less than remembering the hash by the row (a WeakMap entry, which every collection walks). */
export const SHORT_ROW = 256;

/** Whether a row is short: its values' text together under SHORT_ROW. */
export function short(row: readonly (string | null)[]): boolean {
  let n = 0;
  for (let i = 0; i < row.length; i++) {
    const v = row[i];
    if (v !== null && v !== undefined && (n += v.length) >= SHORT_ROW) return false;
  }
  return true;
}

/** The hashes of long rows, by their text arrays, which nothing changes once they hold a row. */
const LONG = new WeakMap<readonly (string | null)[], Hash>();

/** Puts a row's hash in `hash`: worked out again for a short row and remembered for a long one, and no array made for it. */
export function hashOf(row: readonly (string | null)[]): void {
  if (short(row)) return hashInto(row);
  let h = LONG.get(row);
  if (h === undefined) {
    hashInto(row);
    LONG.set(row, (h = [hash.hi, hash.lo]));
  }
  hash.hi = h[0];
  hash.lo = h[1];
}

/** Whether `text` has the hex digits of the 32 bits `x` at `at`, lowercase as the worker writes them. */
function hexAt(text: string, at: number, x: number): boolean {
  for (let i = at + 7; i >= at; i--, x >>>= 4) {
    const d = x & 15;
    if (text.charCodeAt(i) !== (d < 10 ? 48 + d : 87 + d)) return false;
  }
  return true;
}

/**
 * Whether `text` is the digest of `count` rows whose XOR is `xhi`, `xlo` and whose first and last rows are these: the
 * string `Digest.ends` writes, compared digit by digit, so that no string is made for a delivery's check.
 */
export function digestIs(text: string, count: number, xhi: number, xlo: number, first: readonly (string | null)[] | undefined, last: readonly (string | null)[] | undefined): boolean {
  let digits = 1;
  for (let x = count; x >= 10; x = Math.floor(x / 10)) digits++;
  if (text.length !== digits + 51) return false;
  for (let i = digits - 1, x = count; i >= 0; i--, x = Math.floor(x / 10)) if (text.charCodeAt(i) !== 48 + (x % 10)) return false;
  return (
    text.charCodeAt(digits) === 58 &&
    hexAt(text, digits + 1, xhi) &&
    hexAt(text, digits + 9, xlo) &&
    text.charCodeAt(digits + 17) === 58 &&
    rowAt(text, digits + 18, count && first) &&
    text.charCodeAt(digits + 34) === 58 &&
    rowAt(text, digits + 35, count && last)
  );
}

/** Whether `text` has a row's hash at `at`, or 0 for none. */
function rowAt(text: string, at: number, row: readonly (string | null)[] | undefined | 0): boolean {
  if (!row) return hexAt(text, at, 0) && hexAt(text, at + 8, 0);
  hashOf(row);
  const rhi = hash.hi;
  const rlo = hash.lo;
  return hexAt(text, at, rhi) && hexAt(text, at + 8, rlo);
}

/** A row's hash as the worker writes it, 0 for none. */
function rowHex(row: readonly (string | null)[] | undefined | 0): string {
  if (!row) return "0000000000000000";
  hashOf(row);
  return hex([hash.hi, hash.lo]);
}

/** The digests of whole results, by the array a body carried their rows in. */
const BODIES = new WeakMap<readonly (readonly (string | null)[])[], Digest>();

/** The digest a held result is kept with: its rows' XOR, updated row by row. */
export class Digest {
  hi = 0;
  lo = 0;

  /** Adds a row to the XOR, or takes it out: XOR is its own inverse. */
  toggle(row: readonly (string | null)[]): void {
    hashOf(row);
    this.hi = (this.hi ^ hash.hi) >>> 0;
    this.lo = (this.lo ^ hash.lo) >>> 0;
  }

  /** The digest of `rows`, whose XOR this holds, as the worker writes it. */
  of(rows: readonly (readonly (string | null)[])[]): string {
    return this.ends(rows.length, rows[0], rows[rows.length - 1]);
  }

  /** The digest of `count` rows, whose XOR this holds, from the first and the last of them alone. */
  ends(count: number, first: readonly (string | null)[] | undefined, last: readonly (string | null)[] | undefined): string {
    return `${count}:${hex([this.hi, this.lo])}:${rowHex(count && first)}:${rowHex(count && last)}`;
  }

  /** Another digest holding this one's XOR, to change without changing this one. */
  copy(): Digest {
    const d = new Digest();
    d.hi = this.hi;
    d.lo = this.lo;
    return d;
  }

  /** A digest kept from scratch: every row of a whole result. */
  static of(rows: readonly (readonly (string | null)[])[]): Digest {
    const d = new Digest();
    for (const row of rows) d.toggle(row);
    return d;
  }

  /** The same of a body's own rows, which nothing changes: one body can be many subscriptions' result, and is read once. */
  static ofBody(rows: readonly (readonly (string | null)[])[]): Digest {
    let d = BODIES.get(rows);
    if (d === undefined) BODIES.set(rows, (d = Digest.of(rows)));
    return d.copy();
  }
}
