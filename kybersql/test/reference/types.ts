import { builtinDecoder, type Decoder, decoderFor, FIRST_CREATED_OID, identity, parseArray } from "../../src/values.ts";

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
