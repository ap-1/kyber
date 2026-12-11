// Standard Typed, from @standard-schema/spec 1.1.0 (MIT License, Copyright (c) 2024 Colin
// McDonnell), and Standard Query, a draft that extends it. The specs are designed to be copied,
// so that an implementer carries no dependency.

/** The Standard Typed interface. This is a base type extended by other specs. */
export interface StandardTypedV1<Input = unknown, Output = Input> {
  /** The Standard properties. */
  readonly "~standard": StandardTypedV1.Props<Input, Output>;
}

export declare namespace StandardTypedV1 {
  /** The Standard Typed properties interface. */
  export interface Props<Input = unknown, Output = Input> {
    /** The version number of the standard. */
    readonly version: 1;
    /** The vendor name of the schema library. */
    readonly vendor: string;
    /** Inferred types associated with the schema. */
    readonly types?: Types<Input, Output> | undefined;
  }

  /** The Standard Typed types interface. */
  export interface Types<Input = unknown, Output = Input> {
    /** The input type of the schema. */
    readonly input: Input;
    /** The output type of the schema. */
    readonly output: Output;
  }

  /** Infers the input type of a Standard Typed. */
  export type InferInput<Schema extends StandardTypedV1> = NonNullable<Schema["~standard"]["types"]>["input"];

  /** Infers the output type of a Standard Typed. */
  export type InferOutput<Schema extends StandardTypedV1> = NonNullable<Schema["~standard"]["types"]>["output"];
}

/**
 * The Standard Query interface: a SQL statement a driver can execute, as a typed function from
 * an input to an output. The types are Standard Typed's: `~standard.types.input` and `.output`.
 */
export interface StandardQueryV1<Input = unknown, Output = Input, Dialect extends StandardQueryV1.Dialect = StandardQueryV1.Dialect>
  extends StandardTypedV1<Input, Output> {
  /** The Standard properties. */
  readonly "~standard": StandardQueryV1.Props<Input, Output, Dialect>;
}

export declare namespace StandardQueryV1 {
  /** The Standard Query properties interface. */
  export interface Props<Input = unknown, Output = Input, Dialect extends StandardQueryV1.Dialect = StandardQueryV1.Dialect>
    extends StandardTypedV1.Props<Input, Output> {
    /** The statement and its two mappings. */
    readonly query: Query<Output, Dialect>;
  }

  /** The Standard Query query interface. */
  export interface Query<Output = unknown, Dialect extends StandardQueryV1.Dialect = StandardQueryV1.Dialect> {
    /** The database the statement is written for. A driver refuses a query for another one. */
    readonly dialect: Dialect;
    /** The statement, with the database's positional placeholders: `$1`, `$2` on Postgres, `?` on MySQL and SQLite. */
    readonly text: string;
    /**
     * Maps the input to the values to bind, one per placeholder, in order, each in its database's
     * raw form. The driver passes the input as the caller gave it, `undefined` when it was left
     * out. Throws a `TypeError` for an input it cannot bind.
     */
    encode(input: unknown): readonly RawValue<Dialect>[];
    /**
     * Maps the raw result to the output: every row the statement returned, each an array of raw
     * values in the order the statement selects them. Throws for a result that does not fit the
     * output (a second row where at most one is expected, say).
     */
    decode(rows: readonly (readonly RawValue<Dialect>[])[]): Output;
    /**
     * How many rows the statement returns: any number, exactly one, at most one, or none. A driver
     * that treats a list of rows otherwise than one value reads it here, since an output that is an
     * array may be one row's value (`select array_agg(id) from t`). Absent where it is not known.
     */
    readonly cardinality?: Cardinality;
    /**
     * The output columns whose values identify each row of a result that can hold more than one:
     * no two rows of any result agree on all of them. Absent when none is known, or when the
     * result holds at most one row. Reylo infers it from the database's unique keys.
     */
    readonly key?: readonly string[];
    /**
     * `true` when the statement's ORDER BY orders every result totally: no two rows of a result
     * tie on it, so each row's position is the result's own. Absent otherwise, and on a result that
     * holds at most one row. A driver that keeps a list's rows in place across results needs it.
     */
    readonly ordered?: true;
    /**
     * Each output column, in the order the statement selects them: its name, and `decode`, which
     * maps one raw value of the column, never NULL, to the value `decode` puts in the row. With
     * `output`, it lets a driver that reads a result value by value decode each value once, as it
     * reads it, rather than hand `decode` the raw rows. NULL is null in the row, and a driver
     * never calls a column's `decode` for it. Absent where the columns are not known.
     */
    readonly columns?: readonly Column<Dialect>[];
    /**
     * Maps rows already decoded through `columns`, each an object keyed by the columns' names, to
     * the output, as `decode` does once it has decoded them: `decode(rows)` equals `output` of the
     * same rows with each value through its column's `decode`. Throws as `decode` does for a result
     * that does not fit the output (a second row where at most one is expected, say). Present
     * wherever `columns` is.
     */
    output?(rows: readonly Record<string, unknown>[]): Output;
  }

  /** One output column of a query: its name, and the decoder of its raw values. */
  export interface Column<D extends Dialect = Dialect> {
    /** The column's name, as the output's rows are keyed by it. */
    readonly name: string;
    /** Maps one raw value of the column, never NULL, to its value in the output's rows. */
    decode(value: Exclude<RawValue<D>, null>): unknown;
  }

  /** How many rows a statement returns: any number, exactly one, at most one, or none. */
  export type Cardinality = "many" | "one" | "maybeOne" | "none";

  /** The database a statement is written for. */
  export type Dialect =
    | "postgres"
    | "mysql"
    | "sqlite"
    // Accepts any string: allows other databases while preserving autocomplete
    | ({} & string);

  /**
   * A value in its raw form: what a driver of the database reads before converting anything,
   * and binds without converting anything. NULL is `null`.
   */
  export type RawValue<D extends Dialect = Dialect> =
    | null
    | (D extends "postgres" ? string : D extends "mysql" | "sqlite" ? string | number | bigint | Uint8Array : unknown);

  /**
   * The arguments a driver takes after the query: optional when the input can be left out. A query
   * that takes nothing takes `undefined` alone, so that an object there (options meant for the
   * argument after it) is refused rather than dropped; an input that may be `undefined` is optional
   * as it is, and an `any` or `unknown` input takes anything.
   */
  export type InferArgs<Q extends StandardTypedV1> = StandardTypedV1.InferInput<Q> extends infer I
    ? unknown extends I
      ? [input?: I]
      : undefined extends I
        ? [input?: I]
        : [keyof I] extends [never]
          ? [input?: undefined]
          : {} extends I
            ? [input?: I]
            : [input: I]
    : never;
}

/**
 * The Standard Watch interface, Reylo's (reylosql/reylo#877): a client that makes a Standard Query
 * live. A query library calls `~standard.watch.subscribe(query, input, options)` for
 * `query.watch(client, input, options)`, and types it by `~standard.watch.types`, whose
 * `options`, `result` and `requires` the client writes in terms of the members the library sets.
 */
export interface StandardWatchV1<D extends StandardQueryV1.Dialect = StandardQueryV1.Dialect, T extends StandardWatchV1.Types = StandardWatchV1.Types> {
  /** The Standard properties. */
  readonly "~standard": StandardWatchV1.Props<D, T>;
}

export declare namespace StandardWatchV1 {
  /** The Standard Watch properties interface. */
  export interface Props<D extends StandardQueryV1.Dialect = StandardQueryV1.Dialect, T extends Types = Types> {
    /** The version number of the standard. */
    readonly version: 1;
    /** The vendor name of the client. */
    readonly vendor: string;
    /** What makes a query live. */
    readonly watch: Watch<D, T>;
  }

  /** The Standard Watch watch interface. */
  export interface Watch<D extends StandardQueryV1.Dialect = StandardQueryV1.Dialect, T extends Types = Types> {
    /** The database the client runs. A query library refuses a query for another one. */
    readonly dialect: D;
    /** Makes `query` live with its input as the caller gave it, `undefined` when left out, and the caller's options, `undefined` when left out. */
    subscribe(query: StandardQueryV1<unknown, unknown, D>, input: unknown, options: unknown): unknown;
    /** The types of a call, read with the query's members set: never present at run time. */
    readonly types?: T | undefined;
  }

  /** The members a query library sets for one query, and the types a client writes in terms of them. */
  export interface Types {
    /** The query's input. */
    readonly input: unknown;
    /** The query's output. */
    readonly output: unknown;
    /** The query's cardinality. */
    readonly cardinality: StandardQueryV1.Cardinality;
    /** `true` where the result is a list of rows (`many`), `boolean` where that is not known. */
    readonly isList: boolean;
    /** `true` where the query's `~standard.query.ordered` is declared `true`. */
    readonly ordered: boolean;
    /** The options the call takes. */
    readonly options: unknown;
    /** What the call returns. */
    readonly result: unknown;
    /** `unknown` where the call is accepted; otherwise an object type whose one property's name says why not. */
    readonly requires: unknown;
  }
}

/** A Postgres Standard Query: what `query` and `watch` run. */
export type PostgresQuery = StandardQueryV1<any, any, "postgres">;

/** The query members of `value`, when it is a Standard Query; undefined otherwise. */
export function standardQuery(value: unknown): StandardQueryV1.Query | undefined {
  const q = (value as { "~standard"?: { query?: StandardQueryV1.Query } } | null | undefined)?.["~standard"]?.query;
  return q && typeof q === "object" && typeof q.text === "string" ? q : undefined;
}
