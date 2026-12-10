// The functions of one schema as the function server (serve.ts) exposes them, read from the catalog:
// each one's arguments by name and type, what its result is, and whether it only reads, which is
// whether it can be called live. And their TypeScript declarations, which the browser client
// (browser.ts) takes as its type parameter.
import type { Sql } from "./compat.ts";

export interface Column {
  name: string;
  type: number;
  /** A table's column declared NOT NULL; a view's, a composite type's and a function's columns can always be null. */
  notNull: boolean;
}

export interface PgType {
  oid: number;
  /** As `format_type` prints it, schema-qualified where the search path would not find it. */
  name: string;
  typtype: string;
  category: string;
  /** An array's element type. */
  elem: number;
  /** A domain's base type. */
  base: number;
  /** An enum's labels, in order. */
  labels: string[] | null;
  /** A composite type's columns. */
  columns: Column[] | null;
}

export interface Arg {
  name: string;
  type: number;
  /** It has a default, so a call may leave it out. */
  optional: boolean;
}

/**
 * `rows`: a set of rows (`RETURNS TABLE`, `SETOF` a table or composite), a JSON array of objects.
 * `values`: a set of one value each (`SETOF integer`), a JSON array of values. `row`: one row (a
 * composite, or OUT parameters), an object. `value`: one value.
 */
export type ResultKind = "rows" | "values" | "row" | "value";

export interface Fn {
  name: string;
  args: Arg[];
  kind: ResultKind;
  /** The result's type: the row type for `rows` and `row`, the value's for `values` and `value`. */
  type: number;
  columns: Column[] | null;
  /** STABLE or IMMUTABLE, so a live call can rerun it as often as commits ask. */
  live: boolean;
  comment: string | null;
}

export interface Catalog {
  schema: string;
  functions: Map<string, Fn>;
  types: Map<number, PgType>;
  /** The functions the server cannot expose, each with why. */
  refused: string[];
}

const RECORD = 2249;

export async function readCatalog(sql: Sql, schema: string): Promise<Catalog> {
  const rows = await sql.unsafe<
    { name: string; set: boolean; volatility: string; result: number; argnames: string[]; argmodes: string[]; argtypes: number[]; ndefaults: number; comment: string | null }[]
  >(
    `select p.proname as name, p.proretset as set, p.provolatile::text as volatility, p.prorettype as result,
       coalesce(p.proargnames, '{}') as argnames, coalesce(p.proargmodes::text[], '{}') as argmodes,
       coalesce(p.proallargtypes, p.proargtypes::oid[]) as argtypes, p.pronargdefaults as ndefaults,
       obj_description(p.oid, 'pg_proc') as comment
     from pg_proc p join pg_namespace n on n.oid = p.pronamespace
     where n.nspname = $1 and p.prokind = 'f'
     order by p.proname, p.oid`,
    [schema],
  );
  const refused: string[] = [];
  const counts = new Map<string, number>();
  for (const r of rows) counts.set(r.name, (counts.get(r.name) ?? 0) + 1);
  const found: { r: (typeof rows)[number]; inputs: Arg[]; outputs: Column[] }[] = [];
  for (const r of rows) {
    if (counts.get(r.name)! > 1) {
      if (!refused.some((x) => x.startsWith(`${r.name}:`))) refused.push(`${r.name}: overloaded, and a call names its arguments, not their types`);
      continue;
    }
    const inputs: Arg[] = [];
    const outputs: Column[] = [];
    let why: string | null = null;
    r.argtypes.forEach((type, i) => {
      const mode = r.argmodes[i] ?? "i";
      const name = r.argnames[i] ?? "";
      if (mode === "v") why = "VARIADIC";
      if (mode === "i" || mode === "b" || mode === "v") {
        if (!name) why = "an argument with no name";
        inputs.push({ name, type, optional: false });
      }
      if (mode === "o" || mode === "b" || mode === "t") outputs.push({ name, type, notNull: false });
    });
    if (why) {
      refused.push(`${r.name}: ${why}, and a call names its arguments`);
      continue;
    }
    inputs.forEach((a, i) => (a.optional = i >= inputs.length - r.ndefaults));
    found.push({ r, inputs, outputs });
  }
  const types = await readTypes(sql, [...new Set(found.flatMap(({ r, inputs, outputs }) => [r.result, ...inputs.map((a) => a.type), ...outputs.map((c) => c.type)]))]);
  const functions = new Map<string, Fn>();
  for (const { r, inputs, outputs } of found) {
    const result = types.get(r.result);
    // Two OUT columns or more make the result a record; one makes it that column's type.
    const columns = r.result === RECORD && outputs.length > 1 ? outputs : result?.typtype === "c" ? result.columns : null;
    if (r.result === RECORD && !columns) {
      refused.push(`${r.name}: returns a record with no column list`);
      continue;
    }
    const kind: ResultKind = columns ? (r.set ? "rows" : "row") : r.set ? "values" : "value";
    functions.set(r.name, { name: r.name, args: inputs, kind, type: r.result, columns, live: r.volatility !== "v", comment: r.comment });
  }
  return { schema, functions, types, refused };
}

/** The types named, and every type they name in turn: elements, bases, columns. */
async function readTypes(sql: Sql, oids: number[]): Promise<Map<number, PgType>> {
  const types = new Map<number, PgType>();
  let next = oids;
  while (next.length > 0) {
    const rows = await sql.unsafe<PgType[]>(
      `select t.oid, format_type(t.oid, null) as name, t.typtype::text as typtype, t.typcategory::text as category, t.typelem as elem, t.typbasetype as base,
         case when t.typtype = 'e' then array(select e.enumlabel::text from pg_enum e where e.enumtypid = t.oid order by e.enumsortorder) end as labels,
         case when t.typrelid <> 0 then (
           select coalesce(json_agg(json_build_object('name', a.attname, 'type', a.atttypid::int8, 'notNull', a.attnotnull and c.relkind in ('r', 'p')) order by a.attnum), '[]')
           from pg_attribute a join pg_class c on c.oid = a.attrelid
           where a.attrelid = t.typrelid and a.attnum > 0 and not a.attisdropped) end as columns
       from pg_type t where t.oid = any($1::oid[])`,
      [next],
    );
    for (const t of rows) types.set(t.oid, t);
    next = [...new Set(rows.flatMap((t) => [t.category === "A" ? t.elem : 0, t.base, ...(t.columns ?? []).map((c) => c.type)]))].filter((o) => o !== 0 && !types.has(o));
  }
  return types;
}

// ---------------------------------------------------------------------------------------------

/** The TypeScript for a catalog's functions: `Api`, which `connect<Api>()` takes. */
export function declarations(c: Catalog): string {
  const out = [
    `// The functions of the ${c.schema} schema, as the function server reads them. Generated: do not edit.`,
    "export type Json = string | number | boolean | null | Json[] | { [key: string]: Json };",
    "",
    "export interface Api {",
  ];
  for (const fn of c.functions.values()) {
    if (fn.comment) out.push(`  /** ${fn.comment.replace(/\*\//g, "*\\/").split("\n").join("\n   * ")} */`);
    const args = fn.args.map((a) => `${key(a.name)}${a.optional ? "?" : ""}: ${tsType(c.types, a.type)}`).join("; ");
    out.push(`  ${key(fn.name)}: { args: { ${args}${args ? " " : ""}}; result: ${resultType(c.types, fn)}; live: ${fn.live} };`);
  }
  out.push("}", "");
  return out.join("\n");
}

function resultType(types: Map<number, PgType>, fn: Fn): string {
  switch (fn.kind) {
    case "rows":
      return `${rowType(types, fn.columns!)}[]`;
    case "row":
      return `${rowType(types, fn.columns!)} | null`;
    case "values":
      return `(${tsType(types, fn.type)} | null)[]`;
    case "value": {
      const t = tsType(types, fn.type);
      return t === "null" ? t : `${t} | null`;
    }
  }
}

function rowType(types: Map<number, PgType>, columns: Column[]): string {
  return `{ ${columns.map((c) => `${key(c.name)}: ${tsType(types, c.type)}${c.notNull ? "" : " | null"}`).join("; ")} }`;
}

/** The type of a value as the server writes it in JSON: int8, numeric, dates and bytea as their text. */
function tsType(types: Map<number, PgType>, oid: number): string {
  switch (oid) {
    case 16:
      return "boolean";
    case 21:
    case 23:
    case 26:
    case 700:
    case 701:
      return "number";
    case 114:
    case 3802:
      return "Json";
    case 2278:
      return "null";
    case RECORD:
      return "unknown";
  }
  const t = types.get(oid);
  if (!t) return "unknown";
  if (t.typtype === "d") return tsType(types, t.base);
  if (t.typtype === "e") return t.labels!.map((l) => JSON.stringify(l)).join(" | ") || "never";
  if (t.category === "A") return `(${tsType(types, t.elem)} | null)[]`;
  if (t.typtype === "c") return rowType(types, t.columns!);
  return "string";
}

function key(name: string): string {
  return /^[A-Za-z_$][\w$]*$/.test(name) ? name : JSON.stringify(name);
}
