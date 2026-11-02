// Values between JavaScript and the text format. kybersql binds every parameter as text of no
// declared type (oid 0), so the server reads it as whatever the statement makes the parameter, and
// reads every result as text.
//
// SQL written by hand gets the values below, one representation per type, the same as a Reylo
// import's: `bool` a boolean; `int2`, `int4`, `oid`, `float4`, `float8` a number; `int8` a BigInt;
// `numeric` its exact text; `date` its text; `timestamp` the wall-clock text with `T`;
// `timestamptz` the instant in UTC as ISO 8601 text with `Z`; `json` and `jsonb` the parsed value;
// `bytea` a Uint8Array; an array of these an array; every other type its text. No value is a Date:
// a Date cannot hold a timestamp's microseconds. A Standard Query decodes its own rows and never
// sees these.

/** A value as the text Postgres's input function reads; null for NULL. */
export function encode(v: unknown): string | null {
  if (v === null || v === undefined) return null;
  switch (typeof v) {
    case "string":
      return v;
    case "number":
    case "bigint":
      return String(v);
    case "boolean":
      return v ? "t" : "f";
  }
  if (v instanceof Date) return v.toISOString();
  if (v instanceof Uint8Array) return `\\x${Buffer.from(v.buffer, v.byteOffset, v.byteLength).toString("hex")}`;
  if (Array.isArray(v)) return arrayLiteral(v);
  return JSON.stringify(v);
}

/** A JavaScript array as Postgres's array literal: `{1,NULL,"a b"}`. */
export function arrayLiteral(values: readonly unknown[]): string {
  return `{${values
    .map((v) => {
      if (v === null || v === undefined) return "NULL";
      if (Array.isArray(v)) return arrayLiteral(v);
      const s = encode(v)!;
      return `"${s.replace(/[\\"]/g, "\\$&")}"`;
    })
    .join(",")}}`;
}

type Decoder = (text: string) => unknown;

const number: Decoder = (x) => Number(x);
const identity: Decoder = (x) => x;

/** Days from 1970-01-01 to a date of the proleptic Gregorian calendar (H. Hinnant's days_from_civil). */
function daysFromCivil(y: number, m: number, d: number): number {
  if (m <= 2) y -= 1;
  const era = Math.floor(y / 400);
  const yoe = y - era * 400;
  const doy = Math.floor((153 * (m > 2 ? m - 3 : m + 9) + 2) / 5) + d - 1;
  return era * 146097 + yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy - 719468;
}

const TWO = Array.from({ length: 100 }, (_, i) => String(i).padStart(2, "0"));
const digit = (x: string, i: number) => x.charCodeAt(i) - 48;
const two = (x: string, i: number) => digit(x, i) * 10 + digit(x, i + 1);

/**
 * A `timestamptz` as an instant in UTC, its fraction kept: `2026-10-22T14:46:00.123456Z`. The
 * server's usual text, `YYYY-MM-DD HH:MM:SS[.ffffff]±HH[:MM[:SS]]` with a year from 1000 to 9999,
 * is read by position and shifted by integer arithmetic; anything else (BC, infinity, other
 * years) goes to `slowInstant`.
 */
export function instant(x: string): string {
  const n = x.length;
  if (n < 22 || x.charCodeAt(4) !== 45 || x.charCodeAt(10) !== 32 || x.charCodeAt(0) === 48 || x.charCodeAt(n - 1) === 67 /* …BC */) return slowInstant(x);
  let i = 19;
  if (x.charCodeAt(19) === 46) {
    i = 20;
    while (i < n && x.charCodeAt(i) >= 48 && x.charCodeAt(i) <= 57) i++;
  }
  const sign = x.charCodeAt(i);
  if (sign !== 43 && sign !== 45) return slowInstant(x);
  const frac = i > 19 ? x.slice(19, i) : "";
  const zone = n - i - 1;
  if (zone === 2 && x.charCodeAt(i + 1) === 48 && x.charCodeAt(i + 2) === 48) return `${x.slice(0, 10)}T${x.slice(11, 19)}${frac}Z`;
  if (zone !== 2 && zone !== 5 && zone !== 8) return slowInstant(x);
  const offset = (sign === 45 ? -1 : 1) * (two(x, i + 1) * 3600 + (zone >= 5 ? two(x, i + 4) * 60 : 0) + (zone === 8 ? two(x, i + 7) : 0));
  const year = two(x, 0) * 100 + two(x, 2);
  let seconds = two(x, 11) * 3600 + two(x, 14) * 60 + two(x, 17) - offset;
  let days = daysFromCivil(year, two(x, 5), two(x, 8));
  const shift = Math.floor(seconds / 86400);
  days += shift;
  seconds -= shift * 86400;
  // Back from days to a date (H. Hinnant's civil_from_days).
  const z = days + 719468;
  const era = Math.floor(z / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const d = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const m = mp < 10 ? mp + 3 : mp - 9;
  const y = yoe + era * 400 + (m <= 2 ? 1 : 0);
  if (y < 1000 || y > 9999) return slowInstant(x);
  const h = Math.floor(seconds / 3600);
  const mi = Math.floor((seconds % 3600) / 60);
  return `${y}-${TWO[m]}-${TWO[d]}T${TWO[h]}:${TWO[mi]}:${TWO[seconds % 60]}${frac}Z`;
}

/** A `timestamptz` of any text the server writes: BC dates and years below 1000 or past 9999 included. */
export function slowInstant(x: string): string {
  const m = /^(\d{4,})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)(\.\d+)?([+-])(\d\d)(?::?(\d\d))?(?::?(\d\d))?( BC)?$/.exec(x);
  if (!m || m[12]) return x; // infinity, -infinity, BC: the server's text
  const offset = (m[8] === "-" ? -1 : 1) * (Number(m[9]) * 3600 + Number(m[10] ?? 0) * 60 + Number(m[11] ?? 0));
  const d = new Date(0);
  d.setUTCFullYear(Number(m[1]), Number(m[2]) - 1, Number(m[3])); // setUTCFullYear keeps years below 100
  d.setUTCHours(Number(m[4]), Number(m[5]), Number(m[6]) - offset, 0);
  const iso = d.toISOString(); // YYYY-MM-DDTHH:MM:SS.sssZ
  return `${iso.slice(0, 19)}${m[7] ?? ""}Z`;
}

function bytea(x: string): Uint8Array {
  if (x.startsWith("\\x")) return new Uint8Array(Buffer.from(x.slice(2), "hex"));
  // The escape format, from a server with bytea_output = escape.
  const out: number[] = [];
  for (let i = 0; i < x.length; i++) {
    if (x[i] !== "\\") out.push(x.charCodeAt(i));
    else if (x[i + 1] === "\\") out.push(92), i++;
    else out.push(parseInt(x.slice(i + 1, i + 4), 8)), (i += 3);
  }
  return new Uint8Array(out);
}

const SCALARS: Record<number, Decoder> = {
  16: (x) => x === "t", // bool
  20: (x) => BigInt(x), // int8
  21: number, // int2
  23: number, // int4
  26: number, // oid
  700: number, // float4
  701: number, // float8
  114: (x) => JSON.parse(x), // json
  3802: (x) => JSON.parse(x), // jsonb
  17: bytea,
  1114: (x) => x.replace(" ", "T"), // timestamp
  1184: instant, // timestamptz
};

/** Each array type's element type. */
const ARRAYS: Record<number, number> = {
  1000: 16, 1016: 20, 1005: 21, 1007: 23, 1028: 26, 1021: 700, 1022: 701, 199: 114, 3807: 3802, 1001: 17, 1115: 1114, 1185: 1184,
  1009: 25, 1015: 1043, 1014: 1042, 2951: 2950, 1231: 1700, 1182: 1082, 1183: 1083, 1187: 1186,
};

/** The decoder for a result column of type `oid`. */
export function decoderFor(oid: number): Decoder {
  const scalar = SCALARS[oid];
  if (scalar) return scalar;
  const element = ARRAYS[oid];
  if (element !== undefined) {
    const each = SCALARS[element] ?? identity;
    return (x) => parseArray(x, each);
  }
  return identity;
}

/**
 * Postgres's array output: `{a,"b,c",NULL,{d}}`, optionally after its bounds (`[0:1]={...}`). An
 * element is quoted when it holds the delimiter, a brace, a quote, a backslash or white space, or
 * is empty or the word NULL; inside quotes a backslash escapes the next character.
 */
export function parseArray(text: string, element: Decoder, delim = ","): unknown[] {
  const n = text.length;
  let i = text[0] === "[" ? text.indexOf("=") + 1 : 0;
  const level = (): unknown[] => {
    const out: unknown[] = [];
    i++; // {
    if (text[i] === "}") return i++, out;
    while (i < n) {
      if (text[i] === "{") out.push(level());
      else if (text[i] === '"') {
        let s = "";
        let from = ++i;
        while (i < n && text[i] !== '"') {
          if (text[i] === "\\") (s += text.slice(from, i)), (from = ++i);
          i++;
        }
        out.push(element(s + text.slice(from, i++)));
      } else {
        const from = i;
        while (i < n && text[i] !== delim && text[i] !== "}") i++;
        const raw = text.slice(from, i);
        out.push(raw === "NULL" ? null : element(raw));
      }
      if (text[i] === delim) i++;
      else if (text[i] === "}") return i++, out;
    }
    return out;
  };
  return level();
}
