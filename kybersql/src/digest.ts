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

/** The hash being computed, as two unsigned 32-bit halves. */
let hi = 0;
let lo = 0;

/** One byte into the hash: (hi, lo) XOR the byte, × (2^40 + 0x1b3) modulo 2^64; each product fits a double exactly. */
function step(b: number): void {
  lo = (lo ^ b) >>> 0;
  const low = lo * 0x1b3;
  hi = (hi * 0x1b3 + ((lo << 8) >>> 0) + Math.floor(low / 4294967296)) >>> 0;
  lo = low >>> 0;
}

/** A length as four bytes, little-endian. */
function length(n: number): void {
  step(n & 0xff);
  step((n >>> 8) & 0xff);
  step((n >>> 16) & 0xff);
  step((n >>> 24) & 0xff);
}

/** A row's hash: its values' text in order, each with its length in front; NULL its own marker. */
export function rowHash(row: readonly (string | null)[]): Hash {
  hi = 0xcbf29ce4;
  lo = 0x84222325;
  for (const v of row) {
    if (v === null) {
      length(0xffffffff);
      continue;
    }
    const n = v.length;
    let ascii = true;
    for (let i = 0; i < n; i++)
      if (v.charCodeAt(i) > 0x7f) {
        ascii = false;
        break;
      }
    if (ascii) {
      length(n);
      for (let i = 0; i < n; i++) step(v.charCodeAt(i));
    } else {
      if (scratch.length < n * 3) scratch = new Uint8Array(n * 3);
      const written = encoder.encodeInto(v, scratch).written;
      length(written);
      for (let i = 0; i < written; i++) step(scratch[i]!);
    }
  }
  return [hi, lo];
}

const hex = (h: Hash) => h[0].toString(16).padStart(8, "0") + h[1].toString(16).padStart(8, "0");

/**
 * A held row's hash and its hex, by its text array, which nothing changes once it holds a row: a row is hashed once
 * however many deliveries name it as the first or the last, and however many subscriptions it was delivered to in one body.
 */
const HELD = new WeakMap<readonly (string | null)[], { hash: Hash; hex: string }>();

function held(row: readonly (string | null)[]): { hash: Hash; hex: string } {
  let h = HELD.get(row);
  if (h === undefined) {
    const hash = rowHash(row);
    h = { hash, hex: hex(hash) };
    HELD.set(row, h);
  }
  return h;
}

const NONE = hex([0, 0]);

/** The digest a held result is kept with: its rows' XOR, updated row by row. */
export class Digest {
  hi = 0;
  lo = 0;

  /** Adds a row to the XOR, or takes it out: XOR is its own inverse. */
  toggle(row: readonly (string | null)[]): void {
    const [hi, lo] = held(row).hash;
    this.hi = (this.hi ^ hi) >>> 0;
    this.lo = (this.lo ^ lo) >>> 0;
  }

  /** The digest of `rows`, whose XOR this holds, as the worker writes it. */
  of(rows: readonly (readonly (string | null)[])[]): string {
    return this.ends(rows.length, rows[0], rows[rows.length - 1]);
  }

  /** The digest of `count` rows, whose XOR this holds, from the first and the last of them alone. */
  ends(count: number, first: readonly (string | null)[] | undefined, last: readonly (string | null)[] | undefined): string {
    return `${count}:${hex([this.hi, this.lo])}:${count && first ? held(first).hex : NONE}:${count && last ? held(last).hex : NONE}`;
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
}
