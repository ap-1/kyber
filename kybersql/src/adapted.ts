// The one way a library that writes its own SQL, such as an ORM, hands a query to `watch`:
// the statement it would send, and how the rows the client reads become what that library returns.
// The client knows no library: an adapter (`drizzle.ts`, `kysely.ts`) builds this object, and the client
// reads it as it reads SQL written by hand, its parameters through the client's serializers and its rows through its parsers.

/** A query another library wrote, for `sql.watch`: its SQL, and the mapping of its rows. */
export interface AdaptedQuery<Result = unknown> {
  readonly "~kybersql": AdaptedQuery.Props<Result>;
}

export declare namespace AdaptedQuery {
  interface Props<Result = unknown> {
    readonly version: 1;
    /** The statement, with `$1`, `$2` placeholders. */
    readonly text: string;
    /** Its parameters, as `sql.unsafe(text, params)` takes them. */
    readonly params: readonly unknown[];
    /** Whether `row` takes each row as an array of its values, by position, or an object by column name (the default). */
    readonly rows?: "array" | "object";
    /** Each row of a list, from the row as the client read it. */
    readonly row?: (row: any) => unknown;
    /** A result that is one value, from every row as `row` mapped it. Without it, the result is a list of rows. */
    readonly result?: (rows: any[]) => Result;
    /**
     * Types, by oid, that skip the client's parsers (`read`: their values reach `row` as Postgres's
     * text) or its serializers (`bind`: their parameters are sent as given), for an adapter whose
     * mapping reads and writes them itself.
     */
    readonly raw?: { readonly read?: readonly number[]; readonly bind?: readonly number[] };
    /**
     * Live queries share a subscription where their text, parameters and `share` are the same, so an
     * adapter gives one object only to queries whose rows it maps alike. Without it, none share.
     */
    readonly share?: object;
    /** The result's type, for inference alone. */
    readonly types?: { readonly result: Result };
  }
}

/** The result an adapted query delivers. */
export type AdaptedResult<Q> = Q extends AdaptedQuery<infer R> ? R : never;

/** Whether an adapted query's result is a list of rows. */
export type AdaptedList<Q> = [AdaptedResult<Q>] extends [readonly unknown[]] ? true : false;

/** Whether `value` is an adapted query. */
export function adaptedQuery(value: unknown): value is AdaptedQuery {
  return typeof value === "object" && value !== null && typeof (value as Partial<AdaptedQuery>)["~kybersql"] === "object";
}

/** An adapted query's props, checked. */
export function adaptedProps(value: AdaptedQuery): AdaptedQuery.Props {
  const props = value["~kybersql"];
  if (props.version !== 1) throw new TypeError(`This adapted query is version ${String(props.version)}, from another copy of kybersql: this one reads version 1. Install one kybersql`);
  if (typeof props.text !== "string" || !Array.isArray(props.params)) throw new TypeError("An adapted query names its statement as text and its parameters as an array");
  return props;
}

type Leaves = Map<string, WeakRef<object>>;
type Node = { next: WeakMap<object, Node>; leaves: Leaves };
const root: Node = { next: new WeakMap(), leaves: new Map() };
const forget = new FinalizationRegistry<{ leaves: Leaves; text: string; ref: WeakRef<object> }>(({ leaves, text, ref }) => {
  if (leaves.get(text) === ref) leaves.delete(text);
});

/**
 * One object for the same keys in order and the same text, for an adapter's `share`. Each key holds its branch weakly, so a
 * mapping is forgotten once something it depends on is, and the object itself is held weakly: once no
 * live query holds it, nothing is shared through it.
 */
export function intern(keys: readonly object[], text = ""): object {
  let node = root;
  for (const key of keys) {
    let next = node.next.get(key);
    if (!next) node.next.set(key, (next = { next: new WeakMap(), leaves: new Map() }));
    node = next;
  }
  let share = node.leaves.get(text)?.deref();
  if (!share) {
    const ref = new WeakRef((share = {}));
    node.leaves.set(text, ref);
    forget.register(share, { leaves: node.leaves, text, ref });
  }
  return share;
}
