// A live query's values as @effect/sql-pg reads them. Effect's client reads every result in the
// binary format and decodes it with its own codecs (its PgTypes), while a live query's rows arrive
// as the server's text. So each value is made here from its text into what Effect's codec makes of
// the same value: a live row is the row the same statement returns awaited through Effect.
//
// Each type follows the codec Effect registers for it, as @effect/sql-pg 4.2 decodes it, and
// test/effect.test.ts holds the two to each other for every type below. A type Effect has no codec
// for is read as its text, as Effect reads such a type (an enum, a domain's base type is reported
// in its place). `regclass` and `record` are refused: Effect reads the first as its oid and the
// second by the types of its fields, which their text does not carry.

/** A value from its text. */
type Decode = (text: string) => unknown;

/** Effect's range, a range's value. */
interface Range {
  lower: unknown;
  upper: unknown;
  lowerInclusive: boolean;
  upperInclusive: boolean;
  empty: boolean;
}

const asText: Decode = (text) => text;
const asNumber: Decode = (text) => Number(text);
const asBigInt: Decode = (text) => BigInt(text);
const asJson: Decode = (text) => JSON.parse(text);

/** Days from 1970-01-01 to a date of the proleptic Gregorian calendar, its year astronomical. */
function daysFromCivil(year: number, month: number, day: number): number {
  const y = month <= 2 ? year - 1 : year;
  const era = Math.floor(y / 400);
  const yoe = y - era * 400;
  const doy = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return era * 146097 + doe - 719468;
}

/** 2000-01-01, Postgres's epoch, in days from 1970-01-01 and in milliseconds. */
const PG_EPOCH_DAYS = 10957n;
const PG_EPOCH_MS = 946684800000n;

/** A date or time the session did not print in the ISO style, which these read alone. */
function notIso(kind: string, text: string): Error {
  return new TypeError(`A live query reads a ${kind} as the server prints it in DateStyle ISO, and this session printed "${text}": set DateStyle to ISO`);
}

const DATE = /^(\d{4,})-(\d\d)-(\d\d)( BC)?$/;

/** Effect's date: its text, the year astronomical (1 BC is 0000, 2 BC -0001). */
const asDate: Decode = (text) => {
  if (text === "infinity" || text === "-infinity") return text;
  const m = DATE.exec(text);
  if (!m) throw notIso("date", text);
  if (!m[4]) return text;
  const year = 1 - Number(m[1]);
  const yearText = year < 0 ? `-${String(-year).padStart(4, "0")}` : String(year).padStart(4, "0");
  return `${yearText}-${m[2]}-${m[3]}`;
};

const TIME = /^(\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?/;

/** Microseconds since midnight, from the start of `text`, and where its time ends. */
function timeOfDay(text: string, kind: string): [bigint, number] {
  const m = TIME.exec(text);
  if (!m) throw notIso(kind, text);
  const seconds = Number(m[1]) * 3600 + Number(m[2]) * 60 + Number(m[3]);
  return [BigInt(seconds) * 1_000_000n + BigInt((m[4] ?? "").padEnd(6, "0")), m[0].length];
}

/** An offset east of UTC, in seconds, from `+HH`, `+HH:MM` or `+HH:MM:SS`. */
function zone(text: string, kind: string, whole: string): number {
  const m = /^([+-])(\d\d)(?::(\d\d))?(?::(\d\d))?$/.exec(text);
  if (!m) throw notIso(kind, whole);
  const seconds = Number(m[2]) * 3600 + Number(m[3] ?? 0) * 60 + Number(m[4] ?? 0);
  return m[1] === "-" ? -seconds : seconds;
}

/** Effect's time: microseconds since midnight. */
const asTime: Decode = (text) => {
  const [micros, end] = timeOfDay(text, "time");
  if (end !== text.length) throw notIso("time", text);
  return micros;
};

/** Effect's timetz: the time of day, its fraction without trailing zeros, and the zone to the minute. */
const asTimetz: Decode = (text) => {
  const [micros, end] = timeOfDay(text, "timetz");
  const east = zone(text.slice(end), "timetz", text);
  const seconds = Number(micros / 1_000_000n);
  const fraction = Number(micros % 1_000_000n);
  const two = (n: number) => String(n).padStart(2, "0");
  const base = `${two(Math.floor(seconds / 3600))}:${two(Math.floor(seconds / 60) % 60)}:${two(seconds % 60)}`;
  const time = fraction === 0 ? base : `${base}.${String(fraction).padStart(6, "0").replace(/0+$/, "")}`;
  const total = Math.abs(east);
  return `${time}${east < 0 ? "-" : "+"}${two(Math.floor(total / 3600))}:${two(Math.floor(total / 60) % 60)}`;
};

const TIMESTAMP = /^(\d{4,})-(\d\d)-(\d\d) (\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?([+-][\d:]+)?( BC)?$/;

/**
 * Effect's timestamp and timestamptz: a Date, at the microseconds since 2000-01-01 divided by 1000
 * and truncated toward zero, as Effect makes one; an Invalid Date for an infinity, and for a time
 * past a Date's range.
 */
function asTimestamp(zoned: boolean): Decode {
  const kind = zoned ? "timestamptz" : "timestamp";
  return (text) => {
    if (text === "infinity" || text === "-infinity") return new Date(Number.NaN);
    const m = TIMESTAMP.exec(text);
    if (!m || (m[8] !== undefined) !== zoned) throw notIso(kind, text);
    const year = m[9] ? 1 - Number(m[1]) : Number(m[1]);
    const days = BigInt(daysFromCivil(year, Number(m[2]), Number(m[3]))) - PG_EPOCH_DAYS;
    const seconds = BigInt(Number(m[4]) * 3600 + Number(m[5]) * 60 + Number(m[6]) - (m[8] ? zone(m[8], kind, text) : 0));
    const micros = days * 86_400_000_000n + seconds * 1_000_000n + BigInt((m[7] ?? "").padEnd(6, "0"));
    return new Date(Number(micros / 1000n + PG_EPOCH_MS));
  };
}

const INTERVAL = /^(?:([+-]?\d+) years? ?)?(?:([+-]?\d+) mons? ?)?(?:([+-]?\d+) days? ?)?(?:([+-])?(\d+):(\d\d):(\d\d)(?:\.(\d{1,6}))?)?$/;

/** Effect's interval: its months, days and microseconds, the last a BigInt. */
const asInterval: Decode = (text) => {
  const m = text === "" ? null : INTERVAL.exec(text);
  if (!m) throw new TypeError(`A live query reads an interval as the server prints it in IntervalStyle postgres, and this session printed "${text}": set IntervalStyle to postgres`);
  const months = Number(m[1] ?? 0) * 12 + Number(m[2] ?? 0);
  let micros = 0n;
  if (m[5] !== undefined) {
    micros = (BigInt(m[5]) * 3600n + BigInt(m[6]!) * 60n + BigInt(m[7]!)) * 1_000_000n + BigInt((m[8] ?? "").padEnd(6, "0"));
    if (m[4] === "-") micros = -micros;
  }
  return { months, days: Number(m[3] ?? 0), microseconds: micros };
};

/** Effect's bytea: a Uint8Array, from the hex output or the escape output. */
const asBytes: Decode = (text) => {
  if (text.startsWith("\\x")) {
    const out = new Uint8Array((text.length - 2) / 2);
    for (let i = 0; i < out.length; i++) out[i] = Number.parseInt(text.slice(2 + i * 2, 4 + i * 2), 16);
    return out;
  }
  const bytes: number[] = [];
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c !== 92) bytes.push(c);
    else if (text[i + 1] === "\\") bytes.push(92), i++;
    else bytes.push(Number.parseInt(text.slice(i + 1, i + 4), 8)), (i += 3);
  }
  return Uint8Array.from(bytes);
};

/** Each type's decoder, by its oid, as Effect registers a codec for it. */
const SCALARS = new Map<number, Decode>([
  [16, (text) => text === "t"],
  [17, asBytes],
  [19, asText],
  [20, asBigInt],
  [21, asNumber],
  [23, asNumber],
  [25, asText],
  [26, asNumber],
  [114, asJson],
  [650, asText],
  [700, (text) => Math.fround(Number(text))],
  [701, asNumber],
  [869, asText],
  [1042, asText],
  [1043, asText],
  [1082, asDate],
  [1083, asTime],
  [1114, asTimestamp(false)],
  [1184, asTimestamp(true)],
  [1186, asInterval],
  [1266, asTimetz],
  [1700, asText],
  [2950, asText],
  [3802, asJson],
]);

/** Each range type's oid, its element's, and its multirange's. */
const RANGES: readonly (readonly [range: number, element: number, multirange: number])[] = [
  [3904, 23, 4451],
  [3906, 1700, 4532],
  [3908, 1114, 4533],
  [3910, 1184, 4534],
  [3912, 1082, 4535],
  [3926, 20, 4536],
];

/** Each array type's oid, and its element's. */
const ARRAYS = new Map<number, number>([
  [1000, 16], [1001, 17], [1003, 19], [1016, 20], [1005, 21], [1007, 23], [1009, 25], [1028, 26], [199, 114], [651, 650],
  [1021, 700], [1022, 701], [1041, 869], [1014, 1042], [1015, 1043], [1182, 1082], [1183, 1083], [1115, 1114], [1185, 1184],
  [1187, 1186], [1270, 1266], [1231, 1700], [2210, 2205], [2287, 2249], [2951, 2950], [3807, 3802],
  [3905, 3904], [3907, 3906], [3909, 3908], [3911, 3910], [3913, 3912], [3927, 3926],
  [6150, 4451], [6151, 4532], [6152, 4533], [6153, 4534], [6155, 4535], [6157, 4536],
]);

/** The types whose text does not say what Effect makes of them: `regclass`, read as its oid, and `record`, read by its fields' types. */
const REFUSED = new Map<number, string>([
  [2205, "regclass, which Effect reads as its oid: select it as oid"],
  [2249, "record, which Effect reads by its fields' types: select the fields as columns of their own"],
]);

/** The quoted or bare items of an array's or a multirange's text, each with whether it was quoted. */
function items(text: string, open: string, close: string, kind: string): [string, boolean][] {
  if (text[0] !== open || text[text.length - 1] !== close) throw new TypeError(`Effect reads a one-dimensional ${kind} whose bounds start at 1, and the server sent ${JSON.stringify(text.slice(0, 40))}`);
  const out: [string, boolean][] = [];
  let i = 1;
  const end = text.length - 1;
  if (i === end) return out;
  while (i <= end) {
    if (text[i] === "\"") {
      let item = "";
      i++;
      while (text[i] !== "\"") {
        if (text[i] === "\\") i++;
        item += text[i++];
      }
      out.push([item, true]);
      i++;
    } else if (text[i] === "[" || text[i] === "(") {
      // A range in a multirange: up to its closing bracket, past any quoted bound.
      let j = i + 1;
      while (text[j] !== "]" && text[j] !== ")") j = text[j] === "\"" ? pastQuoted(text, j) : j + 1;
      out.push([text.slice(i, j + 1), true]);
      i = j + 1;
    } else {
      if (text[i] === open) throw new TypeError(`Effect reads a one-dimensional ${kind}, and the server sent one of more dimensions`);
      let j = i;
      while (j < end && text[j] !== ",") j++;
      out.push([text.slice(i, j), false]);
      i = j;
    }
    i++;
  }
  return out;
}

/** The index past a quoted range bound that starts at `i`, where `""` and a backslash escape a character. */
function pastQuoted(text: string, i: number): number {
  for (let j = i + 1; j < text.length; j++) {
    if (text[j] === "\\") j++;
    else if (text[j] === "\"") {
      if (text[j + 1] !== "\"") return j + 1;
      j++;
    }
  }
  return text.length;
}

/** A bound of a range's text: unquoted, or quoted with `""` and backslashes escaping. Empty is no bound. */
function bound(text: string): string | null {
  if (text === "") return null;
  if (text[0] !== "\"") return text;
  let out = "";
  for (let i = 1; i < text.length - 1; i++) {
    if (text[i] === "\\" || (text[i] === "\"" && text[i + 1] === "\"")) i++;
    out += text[i];
  }
  return out;
}

/** Effect's range from its text, each bound by the element's decoder. */
function asRange(element: Decode): Decode {
  return (text): Range => {
    if (text === "empty") return { lower: null, upper: null, lowerInclusive: false, upperInclusive: false, empty: true };
    let comma = 1;
    while (text[comma] !== ",") comma = text[comma] === "\"" ? pastQuoted(text, comma) : comma + 1;
    const lower = bound(text.slice(1, comma));
    const upper = bound(text.slice(comma + 1, -1));
    return {
      lower: lower === null ? null : element(lower),
      upper: upper === null ? null : element(upper),
      lowerInclusive: text[0] === "[",
      upperInclusive: text[text.length - 1] === "]",
      empty: false,
    };
  };
}

/** Effect's array, each item by the element's decoder. */
function asArray(element: Decode, kind: string): Decode {
  return (text) => items(text, "{", "}", kind).map(([item, quoted]) => (!quoted && item === "NULL" ? null : element(item)));
}

/** The decoder for a type, by its oid, or why a live query cannot read it as Effect does. */
export function decoderFor(type: number): Decode | { refused: string } {
  const refused = REFUSED.get(type) ?? REFUSED.get(ARRAYS.get(type) ?? 0);
  if (refused) return { refused };
  return scalar(type) ?? array(type) ?? asText;
}

function scalar(type: number): Decode | undefined {
  const found = SCALARS.get(type);
  if (found) return found;
  for (const [range, element, multirange] of RANGES) {
    if (type === range) return asRange(SCALARS.get(element)!);
    if (type === multirange) {
      const each = asRange(SCALARS.get(element)!);
      return (text) => items(text, "{", "}", "multirange").map(([item]) => each(item));
    }
  }
  return undefined;
}

function array(type: number): Decode | undefined {
  const element = ARRAYS.get(type);
  return element === undefined ? undefined : asArray(scalar(element)!, "array");
}
