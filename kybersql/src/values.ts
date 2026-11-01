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

/** A `timestamptz` as an instant in UTC, its fraction kept: `2026-10-22T14:46:00.123456Z`. */
export function instant(x: string): string {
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
