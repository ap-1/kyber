// Values between JavaScript and the text format. kybersql binds every parameter as text of no
// declared type (oid 0), so the server reads it as whatever the statement makes the parameter, and
// reads every result as text.
//
// SQL written by hand gets the values below, one representation per type, the same as a Reylo
// import's: `bool` a boolean; `int2`, `int4`, `oid`, `float4`, `float8` a number; `int8` a BigInt;
// `numeric` its exact text; `date` its text and `timestamp` the wall-clock text with `T`, each year
// outside 0000–9999 in ISO 8601's extended form (`+012345`, `-000001` for 2 BC);
// `timestamptz` the instant in UTC as ISO 8601 text with `Z`; `interval` an ISO 8601 duration with
// its sign in front; `json` and `jsonb` the parsed value; `bytea` a Uint8Array; an array of these an
// array; every other type its text. No value is a Date: a Date cannot hold a timestamp's
// microseconds. A Standard Query decodes its own rows and never sees these. The decoders are
// Reylo's (its `src/values.ts` and `src/decode.ts`), which `test/values.test.ts` holds this copy to.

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
  if (v instanceof Date) {
    if (Number.isNaN(v.getTime())) throw new TypeError("An invalid Date has no value to bind");
    // A year outside 0000–9999 in the form Postgres reads.
    return postgresYear(v.toISOString());
  }
  if (v instanceof Uint8Array) return `\\x${Buffer.from(v.buffer, v.byteOffset, v.byteLength).toString("hex")}`;
  if (v instanceof ArrayBuffer) return `\\x${Buffer.from(v).toString("hex")}`;
  // Any other typed array or DataView would bind as JSON of its indexes: its bytes are ambiguous, so it is refused.
  if (ArrayBuffer.isView(v)) throw new TypeError(`A ${v.constructor.name} is bound as bytea only as a Uint8Array`);
  if (Array.isArray(v)) return arrayLiteral(v);
  if (typeof v === "function" || typeof v === "symbol") throw new TypeError(`A ${typeof v} has no value to bind`);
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

export type Decoder = (text: string) => unknown;

const number: Decoder = (x) => Number(x);
// Marked as postgres.js marks its own, so that its row reader keeps the text without a call.
const identity: Decoder = Object.assign((x: string) => x, { identity: true });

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

/** The date `days` after 1970-01-01, the inverse of `daysFromCivil` (H. Hinnant's civil_from_days). */
function civilFromDays(days: number): [number, number, number] {
  const z = days + 719468;
  const era = Math.floor(z / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const d = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const m = mp < 10 ? mp + 3 : mp - 9;
  return [era * 400 + yoe + (m <= 2 ? 1 : 0), m, d];
}

const pad = (n: number, width = 2) => String(n).padStart(width, "0");

/**
 * An ISO 8601 year: four digits from 0000 (1 BC) to 9999, and the extended form, a sign and six
 * digits, outside them (`+010000`, `-000001` for 2 BC), as `Temporal.Instant` reads and writes it.
 */
const isoYear = (y: number) => (y >= 0 && y <= 9999 ? pad(y, 4) : `${y < 0 ? "-" : "+"}${pad(Math.abs(y), 6)}`);

/**
 * A date's or timestamp's text with its year as `isoYear` writes it: Postgres writes a year past
 * 9999 with more digits (`12345-01-01`) and one before 1 AD in its own form (`0002-06-01 BC`), which
 * `Temporal.PlainDate.from` refuses, so `12345-01-01` is `+012345-01-01` and `0002-06-01 BC` is
 * `-000001-06-01`; past six digits the year keeps its sign and the digits it needs (`+5874897`). A
 * four-digit year after 1 BC, `infinity` and `-infinity` are left as they are. Reylo's rule (its
 * src/values.ts).
 */
export function isoDate(x: string): string {
  const dash = x.indexOf("-");
  const bc = x.endsWith(" BC");
  if (dash < 4 || (dash === 4 && !bc)) return x;
  const digits = x.slice(0, dash);
  if (!/^\d+$/.test(digits)) return x;
  return isoYear(bc ? 1 - +digits : +digits) + x.slice(dash, bc ? -3 : undefined);
}

/**
 * A `timestamp`'s text with `T` between its date and its time, its year as a date's (`isoDate`):
 * `2026-10-20 10:00:00.5` is `2026-10-20T10:00:00.5`. Text in another DateStyle than ISO, which a
 * session's own SET makes, and `infinity`, are left as they are.
 */
function timestamp(x: string): string {
  if (x.charCodeAt(4) === 45 && x.charCodeAt(10) === 32) return isoDate(`${x.slice(0, 10)}T${x.slice(11)}`);
  return /^\d{4,}-\d\d-\d\d /.test(x) ? isoDate(x.replace(" ", "T")) : x;
}

/**
 * A date or time parameter's text as Postgres reads it, the inverse of `isoYear`: Postgres refuses
 * an ISO 8601 extended year (`+010000-01-01`) and the year 0000, and reads `10000-01-01` and a year
 * before 1 as its own ` BC` form, year 1 − n, so `-000001` is `0002 … BC`. Any other text is left as
 * it is. Reylo's rule (its src/values.ts).
 */
export function postgresYear(text: string): string {
  const m = /^([+-]\d{6,}|0000)(-.*)$/.exec(text);
  if (m === null || /\sbc$/i.test(text)) return text;
  const year = +m[1]!;
  return year > 0 ? `${pad(year, 4)}${m[2]}` : `${pad(1 - year, 4)}${m[2]} BC`;
}

const TSTZ = /^(\d{4,})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)(\.\d{1,6})?([+-])(\d\d)(?::(\d\d))?(?::(\d\d))?( BC)?$/;

/**
 * A `timestamptz` of any text the server writes, BC dates and years below 1000 or past 9999
 * included, in whole seconds on a day count, so that no year is out of range: `2 BC` is year
 * `-000001`. `infinity` and `-infinity` stay those words.
 */
export function slowInstant(x: string): string {
  const m = TSTZ.exec(x);
  if (m === null) return x;
  const year = m[12] === undefined ? +m[1]! : 1 - +m[1]!;
  const offset = (m[8] === "-" ? -1 : 1) * (+m[9]! * 3600 + (m[10] === undefined ? 0 : +m[10] * 60) + (m[11] === undefined ? 0 : +m[11]));
  const seconds = daysFromCivil(year, +m[2]!, +m[3]!) * 86400 + +m[4]! * 3600 + +m[5]! * 60 + +m[6]! - offset;
  const days = Math.floor(seconds / 86400);
  const s = seconds - days * 86400;
  const [y, mo, d] = civilFromDays(days);
  return `${isoYear(y)}-${pad(mo)}-${pad(d)}T${pad(Math.floor(s / 3600))}:${pad(Math.floor(s / 60) % 60)}:${pad(s % 60)}${m[7] ?? ""}Z`;
}

// interval in IntervalStyle postgres: `1 year 2 mons 3 days 04:05:06.789`. Postgres keeps three
// parts, each signed on its own: months (written as years and months), days, and a time that may
// pass 24 hours; a part after a negative one carries `+` (`-1 days +01:00:00`).
const INTERVAL = /^(?:([+-]?\d+) years? ?)?(?:([+-]?\d+) mons? ?)?(?:([+-]?\d+) days? ?)?(?:([+-]?)(\d+):(\d\d):(\d\d)(?:\.(\d+))?)?$/;

/**
 * An interval as an ISO 8601 duration, which `Temporal.Duration.from` reads: `1 year 2 mons 3 days
 * 04:05:06.789` is `P1Y2M3DT4H5M6.789S`, zero is `PT0S`, and a negative interval has one sign in
 * front (`-P1D`). An interval whose parts differ in sign has no ISO 8601 form, so it keeps
 * Postgres's, each part signed on its own: `1 mon -1 days` is `P1M-1D`. `infinity` and `-infinity`
 * stay those words.
 */
export function duration(x: string): string {
  const m = INTERVAL.exec(x);
  if (m === null || x === "") return x;
  const time = m[4] === "-" ? -1 : 1;
  const parts: [designator: string, magnitude: string, sign: number][] = [];
  for (const [designator, digits] of [["Y", m[1]], ["M", m[2]], ["D", m[3]]] as const) {
    if (digits !== undefined && +digits !== 0) parts.push([designator, String(Math.abs(+digits)), digits.startsWith("-") ? -1 : 1]);
  }
  const date = parts.length;
  if (+(m[5] ?? 0) !== 0) parts.push(["H", String(+m[5]!), time]);
  if (+(m[6] ?? 0) !== 0) parts.push(["M", String(+m[6]!), time]);
  const fraction = (m[8] ?? "").replace(/0+$/, "");
  if (+(m[7] ?? 0) !== 0 || fraction !== "") parts.push(["S", `${+(m[7] ?? 0)}${fraction && `.${fraction}`}`, time]);
  if (parts.length === 0) return "PT0S";
  const negative = parts.every(([, , sign]) => sign < 0);
  const write = ([designator, magnitude, sign]: [string, string, number]) => `${sign < 0 && !negative ? "-" : ""}${magnitude}${designator}`;
  const clock = parts.slice(date).map(write).join("");
  return `${negative ? "-" : ""}P${parts.slice(0, date).map(write).join("")}${clock && `T${clock}`}`;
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
  1082: isoDate, // date
  1114: timestamp,
  1184: instant, // timestamptz
  1186: duration, // interval
};

// Every built-in array type and its element, as Postgres 18's pg_type lists them (none was ever
// renumbered): `_record` is left out, since an array of row values is its text.
const ARRAYS = new Map<number, number>([
  [143, 142], [199, 114], [271, 5069], [629, 628], [651, 650], [719, 718], [775, 774], [791, 790], [1000, 16], [1001, 17],
  [1002, 18], [1003, 19], [1005, 21], [1006, 22], [1007, 23], [1008, 24], [1009, 25], [1010, 27], [1011, 28], [1012, 29],
  [1013, 30], [1014, 1042], [1015, 1043], [1016, 20], [1017, 600], [1018, 601], [1019, 602], [1020, 603], [1021, 700],
  [1022, 701], [1027, 604], [1028, 26], [1034, 1033], [1040, 829], [1041, 869], [1115, 1114], [1182, 1082], [1183, 1083],
  [1185, 1184], [1187, 1186], [1231, 1700], [1263, 2275], [1270, 1266], [1561, 1560], [1563, 1562], [2201, 1790],
  [2207, 2202], [2208, 2203], [2209, 2204], [2210, 2205], [2211, 2206], [2949, 2970], [2951, 2950], [3221, 3220],
  [3643, 3614], [3644, 3642], [3645, 3615], [3735, 3734], [3770, 3769], [3807, 3802], [3905, 3904], [3907, 3906],
  [3909, 3908], [3911, 3910], [3913, 3912], [3927, 3926], [4073, 4072], [4090, 4089], [4097, 4096], [4192, 4191],
  [5039, 5038], [6150, 4451], [6151, 4532], [6152, 4533], [6153, 4534], [6155, 4535], [6157, 4536],
]);
/** `box[]`, whose elements are separated by `;`, since a box's own text holds commas. */
const BOX_ARRAY = 1020;

/**
 * Every oid postgres.js 4.0 parses by default (its scalars and its arrays' oids), which a client
 * kybersql makes keeps as the server's text: postgres.js parses no value, and kybersql decodes each.
 */
export const TEXT_OIDS: readonly number[] = [16, 17, 21, 23, 26, 114, 700, 701, 1082, 1114, 1184, 3802, ...ARRAYS.keys(), 2287];

/**
 * Whether the row postgres.js is reading now wants each value's text rather than its decoded value:
 * a Standard Query's, a live query's, the catalog's. The client sets it as postgres.js starts each
 * row (client.ts, `readAs`); every parser below reads it.
 */
let asText = false;
export function readAsText(on: boolean): void {
  asText = on;
}

/**
 * The scalars postgres.js 4.0 decodes itself from their bytes, to the value kybersql's decoders
 * give (`bool` a boolean, `int2`, `int4` and `oid` a number), and whose text a row that wants text
 * gets back exactly with `textOf` (client.ts): left to postgres.js, the fastest read of either.
 */
export const POSTGRESJS_EXACT: ReadonlySet<number> = new Set([16, 21, 23, 26]);

/**
 * kybersql's decoders as postgres.js's parsers, so that a row of SQL written by hand comes out of
 * postgres.js in kybersql's representation, decoded once as it is read; and a row that wants text
 * gets the server's text from the same parsers (`asText`). Every scalar and every array kybersql
 * decodes has one but `POSTGRESJS_EXACT`, so that postgres.js's own parsers never split an array or
 * read a float; an array of row values is its text. Every other built-in type is its text there and here.
 */
export function builtinParsers(): Record<string, { to: number; from: number[]; serialize: (x: unknown) => unknown; parse: Decoder }> {
  const out: Record<string, { to: number; from: number[]; serialize: (x: unknown) => unknown; parse: Decoder }> = {};
  // One entry per decoder, its oids together: postgres.js makes a helper per entry for every
  // reserved connection and transaction. An array decodes by its element's decoder and delimiter,
  // so the arrays of text-like elements share one.
  const groups = new Map<string, { oids: number[]; decode: Decoder }>();
  const scalars = Object.keys(SCALARS).map(Number).filter((oid) => !POSTGRESJS_EXACT.has(oid));
  for (const oid of scalars) groups.set(`s${oid}`, { oids: [oid], decode: decoderFor(oid) });
  for (const [oid, element] of ARRAYS) {
    const key = SCALARS[element] ? `a${element}` : `t${oid === BOX_ARRAY ? ";" : ","}`;
    const group = groups.get(key);
    if (group) group.oids.push(oid);
    else groups.set(key, { oids: [oid], decode: decoderFor(oid) });
  }
  for (const [key, { oids, decode }] of groups) out[`kybersql_${key}`] = { to: 25, from: oids, serialize: (x) => x, parse: (x) => (asText ? x : decode(x)) };
  out.kybersql_2287 = { to: 25, from: [2287], serialize: (x) => x, parse: identity };
  return out;
}

/** Below it the built-in types, whose oids every database shares (FirstGenbkiObjectId). */
export const FIRST_CREATED_OID = 10000;

/** The decoder for a result column of a built-in type `oid`; undefined for a type the database created. */
function builtinDecoder(oid: number): Decoder | undefined {
  const scalar = SCALARS[oid];
  if (scalar) return scalar;
  const element = ARRAYS.get(oid);
  if (element !== undefined) {
    const each = SCALARS[element] ?? identity;
    const delim = oid === BOX_ARRAY ? ";" : ",";
    return (x) => parseArray(x, each, delim);
  }
  return oid < FIRST_CREATED_OID ? identity : undefined;
}

const builtins = new Map<number, Decoder>();

/** The decoder for a result column of a built-in type `oid`; a type the database created is its text. */
export function decoderFor(oid: number): Decoder {
  let d = builtins.get(oid);
  if (d === undefined) builtins.set(oid, (d = builtinDecoder(oid) ?? identity));
  return d;
}

/**
 * An hstore's text as an object of its keys: `"a"=>"1", "b c"=>NULL` is `{ a: "1", "b c": null }`.
 * The server quotes every key and value, escapes `"` and `\` with a backslash, writes a null value
 * as a bare NULL and separates the pairs with `, `. A key such as `__proto__` is a key like any other.
 */
export function hstore(x: string): Record<string, string | null> {
  const pairs: [string, string | null][] = [];
  const n = x.length;
  let i = 0;
  const quoted = (): string => {
    let s = "";
    let from = ++i;
    while (i < n && x[i] !== '"') {
      if (x[i] === "\\") (s += x.slice(from, i)), (from = ++i);
      i++;
    }
    s += x.slice(from, i++);
    return s;
  };
  while (i < n) {
    while (x[i] === " " || x[i] === ",") i++;
    if (i >= n || x[i] !== '"') break;
    const key = quoted();
    i += 2;
    if (x[i] === '"') pairs.push([key, quoted()]);
    else (pairs.push([key, null]), (i += 4));
  }
  return Object.fromEntries(pairs);
}

/**
 * The types an extension or a database created, decoded by their names, as Reylo decodes them:
 * pgvector's `vector` and `halfvec` are arrays of their numbers (pgvector prints the shortest text
 * of each float, which JSON reads exactly), an `hstore` an object of its keys. Every other created
 * type (an enum, a composite, a range) is its text.
 */
const CREATED: Readonly<Record<string, Decoder>> = {
  vector: (x) => JSON.parse(x),
  halfvec: (x) => JSON.parse(x),
  hstore,
};

/** Rows as arrays of text, from a query that reads the catalog. */
export type Load = (sql: string) => Promise<(string | null)[][]>;

// Every type among `oids`, and every array type's element, with its base type through any number
// of domains and that base type's name (an array of row values, or of a type whose own output is
// an array, stays text). An oid goes out as int8, since one above 2^31 would wrap as int4. Reylo's
// catalog query (its src/decode.ts), so that both read a database's types alike.
const catalogSql = (oids: number[]) => {
  const list = `'{${oids.map((o) => Math.trunc(o)).join(",")}}'::pg_catalog.oid[]`;
  return `with recursive d(oid, base) as (
  select oid, typbasetype from pg_catalog.pg_type where typtype = 'd'
  union all
  select d.oid, t.typbasetype from d join pg_catalog.pg_type t on t.oid = d.base where t.typtype = 'd'
)
select e.typarray::int8::text, b.oid::int8::text, (b.typtype = 'c' or b.typcategory = 'A')::text, e.typdelim::text, e.oid::int8::text, b.typname::text
from pg_catalog.pg_type e
join pg_catalog.pg_type b on b.oid = coalesce((select d.base from d join pg_catalog.pg_type t on t.oid = d.base where d.oid = e.oid and t.typtype <> 'd'), e.oid)
where e.typarray = any(${list}) or (e.oid = any(${list}) and e.typcategory <> 'A')`;
};

/**
 * The decoders of one client's types: a built-in type's by its oid, and a type the database
 * created (an enum's or a domain's array, a domain, `hstore`, pgvector's `vector`) by what one
 * catalog query said of it, asked the first time a result names it and kept for the client's life.
 */
export class Types {
  readonly #known = new Map<number, Decoder>();
  /** Lookups on the shared pool still running, by each oid they read: one asked again waits for it. */
  readonly #pending = new Map<number, Promise<void>>();

  /** The decoder for a column of type `oid`: a built-in type's, a learned one's, or else its text. */
  decoder(oid: number): Decoder {
    return oid < FIRST_CREATED_OID ? decoderFor(oid) : (this.#known.get(oid) ?? identity);
  }

  /** The created types among `oids` this client has not learned yet. */
  missing(oids: Iterable<number>): number[] {
    const out: number[] = [];
    for (const oid of oids) if (oid >= FIRST_CREATED_OID && !this.#known.has(oid) && !out.includes(oid)) out.push(oid);
    return out;
  }

  /**
   * Reads the decoders of the created types among `oids` from the catalog, through `load`; rejects
   * when the catalog query fails, learning nothing, so the next result asks again. A lookup on
   * the shared pool (`shared`) waits for one already running there for the same oid, rather than
   * asking twice. A lookup on a connection of the caller's own (a transaction's, a live query's)
   * never waits for another: one on the pool may be waiting for that very connection, which would
   * be a deadlock on a pool of one. Two lookups of one type at once at worst ask the catalog twice.
   */
  async learn(oids: Iterable<number>, load: Load, shared: boolean): Promise<void> {
    let missing = this.missing(oids);
    if (shared) {
      const running = [...new Set(missing.map((oid) => this.#pending.get(oid)).filter((p) => p !== undefined))];
      if (running.length) await Promise.all(running);
      missing = this.missing(missing);
    }
    if (missing.length === 0) return;
    const lookup = this.#lookup(missing, load);
    if (shared) {
      const settled = lookup.catch(() => {});
      for (const oid of missing) this.#pending.set(oid, settled);
      void settled.then(() => {
        for (const oid of missing) if (this.#pending.get(oid) === settled) this.#pending.delete(oid);
      });
    }
    await lookup;
  }

  async #lookup(missing: number[], load: Load): Promise<void> {
    const rows = await load(catalogSql(missing));
    const wanted = new Set(missing);
    const arrays = new Set<number>();
    for (const [array, base, isText, delim, oid, name] of rows) {
      // An element's decoder: a built-in base type's, else by the base type's name; none for a row value or an array.
      const element = isText === "true" ? undefined : (builtinDecoder(Number(base)) ?? CREATED[name ?? ""] ?? identity);
      if (wanted.has(Number(array))) {
        arrays.add(Number(array));
        const d = delim ?? ",";
        this.#known.set(Number(array), element === undefined ? identity : (x) => parseArray(x, element, d));
      }
      if (wanted.has(Number(oid)) && !arrays.has(Number(oid))) this.#known.set(Number(oid), element ?? identity);
    }
    for (const oid of missing) if (!this.#known.has(oid)) this.#known.set(oid, identity);
  }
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
