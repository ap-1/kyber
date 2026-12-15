// The driver against a real server: KYBER_TEST_PG names a throwaway one (scripts/cluster.sh).
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { PostgresError, type StandardQueryV1 } from "../src/index.ts";
import { Postgres, type Transaction } from "./reference/index.ts";

const url = process.env.KYBER_TEST_PG;
const skip = url ? false : "KYBER_TEST_PG names no test database";

describe("the Postgres client", { skip }, () => {
  const sql = new Postgres(url!, { max: 4 });
  after(() => sql.end());

  test("a client has query, watch, transaction and end, and a transaction query and transaction", async () => {
    assert.ok(sql instanceof Postgres);
    assert.equal(typeof sql, "object");
    assert.deepEqual(Object.getOwnPropertyNames(Postgres.prototype).filter((n) => n !== "constructor").sort(), ["as", "end", "query", "transaction", "watch"]);
    await sql.transaction(async (tx) => {
      assert.deepEqual(Object.getOwnPropertyNames(Object.getPrototypeOf(tx)).filter((n) => n !== "constructor").sort(), ["query", "transaction"]);
    });
    const { port, hostname, pathname } = new URL(url!);
    const fromOptions = new Postgres({ host: hostname, port: Number(port), user: "postgres", database: pathname.slice(1), max: 1 });
    try {
      assert.deepEqual(await fromOptions.query("select 1::int4 as one"), [{ one: 1 }]);
    } finally {
      await fromOptions.end();
    }
  });

  test("a string's array binds each value as a parameter", async () => {
    const rows = await sql.query("select $1::int4 as a, $2::text as b, $3::text as c, $4::bool as d", [1, "x", null, true]);
    assert.deepEqual(rows, [{ a: 1, b: "x", c: null, d: true }]);
  });

  test("each type has one representation", async () => {
    const [row] = await sql.query<Record<string, unknown>>(`
      select 9007199254740993::int8 as i8, 1.5::float8 as f8, 12345678901234567890.123::numeric as n,
             '2026-10-22 14:46:00.123456+02'::timestamptz as tz, '2026-10-22 14:46:00.5'::timestamp as ts,
             '2026-10-22'::date as d, '{"a":[1,2]}'::jsonb as j, '\\x00ff'::bytea as b,
             array[1, null, 3]::int4[] as arr, array['a,b', 'c"d', null]::text[] as tarr,
             '7a2e5bd2-6f1c-4e5d-9a3b-2f8e1c0d4b6a'::uuid as u`);
    assert.equal(row!.i8, 9007199254740993n);
    assert.equal(row!.f8, 1.5);
    assert.equal(row!.n, "12345678901234567890.123");
    assert.equal(row!.tz, "2026-10-22T12:46:00.123456Z");
    assert.equal(row!.ts, "2026-10-22T14:46:00.5");
    assert.equal(row!.d, "2026-10-22");
    assert.deepEqual(row!.j, { a: [1, 2] });
    assert.deepEqual(row!.b, new Uint8Array([0, 255]));
    assert.deepEqual(row!.arr, [1, null, 3]);
    assert.deepEqual(row!.tarr, ["a,b", 'c"d', null]);
    assert.equal(row!.u, "7a2e5bd2-6f1c-4e5d-9a3b-2f8e1c0d4b6a");
  });

  test("every year, interval and built-in array has Reylo's representation", async () => {
    const [row] = await sql.query<Record<string, unknown>>(`
      select '12345-01-01 10:00:00.5+00'::timestamptz as far, '0002-06-01 12:00:00+00 BC'::timestamptz as bc,
             '294276-12-31 23:59:59+00'::timestamptz as last, 'infinity'::timestamptz as inf,
             '1 year 2 mons 3 days 04:05:06.789'::interval as iv, '-1 days'::interval as neg,
             '1 mon -1 days'::interval as mixed, '0'::interval as zero, array['1 day']::interval[] as ivs,
             array['a', 'b']::name[] as names, array['10.0.0.1']::inet[] as inets,
             array[box '((1,1),(0,0))', box '((2,2),(1,1))'] as boxes`);
    assert.equal(row!.far, "+012345-01-01T10:00:00.5Z");
    assert.equal(row!.bc, "-000001-06-01T12:00:00Z");
    assert.equal(row!.last, "+294276-12-31T23:59:59Z");
    assert.equal(row!.inf, "infinity");
    assert.equal(row!.iv, "P1Y2M3DT4H5M6.789S");
    assert.equal(row!.neg, "-P1D");
    assert.equal(row!.mixed, "P1M-1D");
    assert.equal(row!.zero, "PT0S");
    assert.deepEqual(row!.ivs, ["P1D"]);
    assert.deepEqual(row!.names, ["a", "b"]);
    assert.deepEqual(row!.inets, ["10.0.0.1"]);
    assert.deepEqual(row!.boxes, ["(1,1),(0,0)", "(2,2),(1,1)"]);
  });

  test("a date's and a timestamp's year outside 0000–9999 is ISO 8601's extended form, in arrays too", async () => {
    const [row] = await sql.query<Record<string, unknown>>(`
      select '0002-06-01 BC'::date as bc, '12345-01-01'::date as far, '5874897-12-31'::date as last, '2026-10-22'::date as now,
             'infinity'::date as inf, '-infinity'::date as neginf, '12345-06-01 10:00:00.5'::timestamp as ts,
             '0001-01-01 00:00:00 BC'::timestamp as tsbc, '2026-10-22 14:46:00'::timestamp as tsnow,
             array['0002-06-01 BC', '12345-01-01', '2026-10-22', null]::date[] as dates,
             array['12345-06-01 10:00:00']::timestamp[] as stamps`);
    assert.equal(row!.bc, "-000001-06-01");
    assert.equal(row!.far, "+012345-01-01");
    assert.equal(row!.last, "+5874897-12-31");
    assert.equal(row!.now, "2026-10-22");
    assert.equal(row!.inf, "infinity");
    assert.equal(row!.neginf, "-infinity");
    assert.equal(row!.ts, "+012345-06-01T10:00:00.5");
    assert.equal(row!.tsbc, "0000-01-01T00:00:00");
    assert.equal(row!.tsnow, "2026-10-22T14:46:00");
    assert.deepEqual(row!.dates, ["-000001-06-01", "+012345-01-01", "2026-10-22", null]);
    assert.deepEqual(row!.stamps, ["+012345-06-01T10:00:00"]);
  });

  test("a Date past 9999 binds in the form Postgres reads", async () => {
    const far = new Date(Date.UTC(10000, 0, 1));
    const [row] = await sql.query<Record<string, unknown>>("select $1::timestamptz as at", [far]);
    assert.equal(row!.at, "+010000-01-01T00:00:00Z");
  });

  test("a column named __proto__ is an own property, never the row's prototype", async () => {
    const [row] = await sql.query<Record<string, unknown>>(`select '{"isAdmin": true}'::jsonb as "__proto__", 1::int4 as id`);
    assert.equal(Object.getPrototypeOf(row), Object.prototype);
    assert.equal((row as { isAdmin?: unknown }).isAdmin, undefined);
    assert.deepEqual(Object.getOwnPropertyDescriptor(row, "__proto__")?.value, { isAdmin: true });
    assert.deepEqual(Object.keys(row!), ["__proto__", "id"]);
  });

  test("rows are a plain array of plain objects, and of two columns with one name the last wins", async () => {
    const rows = await sql.query<Record<string, unknown>>("select 1::int4 as a, 2::int4 as a, 'x' as b from generate_series(1, 40)");
    assert.equal(Object.getPrototypeOf(rows), Array.prototype);
    assert.equal(rows.length, 40);
    for (const row of rows) {
      assert.equal(Object.getPrototypeOf(row), Object.prototype);
      assert.deepEqual(row, { a: 2, b: "x" });
    }
    assert.deepEqual(Object.keys(rows), Array.from({ length: 40 }, (_, i) => String(i)));
  });

  test("parameters of every kind reach the server as its own text", async () => {
    const [row] = await sql.query<Record<string, unknown>>(`
      select $1::int4[] as arr, $2::jsonb as j, $3::bytea as b,
             $4::int8 as big, $5::timestamptz as tz, $6::float8 as z, $7::float8[] as zs`, [[1, 2, null], { a: 1 }, new Uint8Array([1, 2]), 12n, new Date("2026-01-02T03:04:05.678Z"), -0, [-0, 0]]);
    assert.deepEqual(row, { arr: [1, 2, null], j: { a: 1 }, b: new Uint8Array([1, 2]), big: 12n, tz: "2026-01-02T03:04:05.678Z", z: -0, zs: [-0, 0] });
  });

  test("a server error rejects with its SQLSTATE, and the connection goes on", async () => {
    await assert.rejects(async () => await sql.query("select 1/0"), (e: unknown) => e instanceof PostgresError && e.code === "22012");
    assert.deepEqual(await sql.query("select 2 as two"), [{ two: 2 }]);
  });

  test("statements are pipelined: many in flight on few connections", async () => {
    const results = await Promise.all(Array.from({ length: 200 }, (_, i) => sql.query("select $1::int4 as i", [i])));
    assert.deepEqual(
      results.map((r) => (r[0] as { i: number }).i),
      Array.from({ length: 200 }, (_, i) => i),
    );
  });

  test("a transaction commits, and rolls back when its function throws", async () => {
    await sql.query("drop table if exists t_tx");
    await sql.query("create table t_tx (id int primary key)");
    await sql.transaction(async (tx) => {
      await tx.query("insert into t_tx values (1)");
      await tx.query("insert into t_tx values (2)");
    });
    await assert.rejects(
      sql.transaction(async (tx) => {
        await tx.query("insert into t_tx values (3)");
        throw new Error("no");
      }),
      /no/,
    );
    assert.deepEqual(await sql.query("select id from t_tx order by id"), [{ id: 1 }, { id: 2 }]);
    const level = await sql.transaction(async (tx) => tx.query("show transaction_isolation"), { isolationLevel: "Serializable" });
    assert.deepEqual(level, [{ transaction_isolation: "serializable" }]);
    const mode = await sql.transaction(async (tx) => tx.query("select current_setting('transaction_read_only') as ro, current_setting('transaction_deferrable') as d"), {
      isolationLevel: "Serializable",
      readOnly: true,
      deferrable: true,
    });
    assert.deepEqual(mode, [{ ro: "on", d: "on" }]);
  });

  test("a COMMIT that the server answers with ROLLBACK is a failure", async () => {
    await assert.rejects(
      sql.transaction(async (tx) => {
        await tx.query("select 1/0").catch(() => {});
      }),
      /did not commit/,
    );
  });

  test("a Standard Query runs as its encode and decode say", async () => {
    const getPair = {
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text: "select $1::int4 + 1 as next, $2::text as label",
          encode: (input: unknown) => {
            const { n, label } = input as { n: number; label: string };
            return [String(n), label];
          },
          decode: (rows: readonly (readonly (string | null)[])[]) => {
            if (rows.length !== 1) throw new Error("expected one row");
            return { next: Number(rows[0]![0]), label: rows[0]![1]! };
          },
        },
      },
    } as unknown as StandardQueryV1<{ n: number; label: string }, { next: number; label: string }, "postgres">;
    const out = await sql.query(getPair, { n: 41, label: "x" });
    assert.deepEqual(out, { next: 42, label: "x" });
  });

  test("Standard Queries get the server's text and SQL written by hand its values, pipelined on one connection", async () => {
    const one = new Postgres(url!, { max: 1 });
    const text = "select g::int4 as i, g % 2 = 0 as b, g::int8 * 3 as big, timestamp '2026-01-01 00:00:00' + g * interval '1 day' as at, array[g, null]::int4[] as arr, jsonb_build_object('g', g) as j, 1.5::float8 as f from generate_series(1, 30) g";
    const raw = {
      "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text, encode: () => [], decode: (rows: readonly (readonly (string | null)[])[]) => rows } },
    } as unknown as StandardQueryV1<{}, (string | null)[][], "postgres">;
    try {
      const runs = await Promise.all(Array.from({ length: 6 }, (_, k) => (k % 2 ? one.query(raw) : one.query(text))));
      for (let k = 0; k < runs.length; k++) {
        const rows = runs[k] as unknown[];
        assert.equal(rows.length, 30);
        if (k % 2) assert.deepEqual(rows[1], ["2", "t", "6", "2026-01-03 00:00:00", "{2,NULL}", '{"g": 2}', "1.5"]);
        else assert.deepEqual(rows[1], { i: 2, b: true, big: 6n, at: "2026-01-03T00:00:00", arr: [2, null], j: { g: 2 }, f: 1.5 });
      }
    } finally {
      await one.end();
    }
  });

  /** A Standard Query with columns and an output: each column's decode tags its text, so a decoder that reached another query's rows would show. */
  const typedQuery = (text: string, tag: string, names: string[], calls?: { n: number }) =>
    ({
      "~standard": {
        version: 1,
        vendor: "test",
        query: {
          dialect: "postgres",
          text,
          encode: () => [],
          decode: (rows: readonly (readonly (string | null)[])[]) => rows.map((r) => Object.fromEntries(names.map((n, i) => [n, r[i] === null ? null : `${tag}:${r[i]}`]))),
          columns: names.map((name) => ({
            name,
            decode: (v: string) => {
              if (calls) calls.n++;
              if (v === null) throw new Error("a column's decode was given NULL");
              return `${tag}:${v}`;
            },
          })),
          output: (rows: readonly Record<string, unknown>[]) => rows,
        },
      },
    }) as unknown as StandardQueryV1<{}, Record<string, unknown>[], "postgres">;

  test("a Standard Query with columns and an output decodes each value once, as decode() would", async () => {
    const calls = { n: 0 };
    const q = typedQuery("select g::text as a, case when g % 2 = 0 then null else g * 10 end as b from generate_series(1, 40) g", "t", ["a", "b"], calls);
    const rows = await sql.query(q);
    assert.equal(calls.n, 60, "one call per value that is not NULL");
    const text = await sql.query({ "~standard": { ...q["~standard"], query: { ...q["~standard"].query, columns: undefined, output: undefined } } } as unknown as typeof q);
    assert.deepEqual(rows, text);
    assert.deepEqual(rows[1], { a: "t:2", b: null });
    assert.equal(Object.getPrototypeOf(rows), Array.prototype);
  });

  test("typed queries of different shapes, pipelined on one connection, each read by its own columns' decoders", async () => {
    const one = new Postgres(url!, { max: 1 });
    try {
      const shapes = [
        typedQuery("select g::text as id, 'x' || g as name from generate_series(1, 30) g", "A", ["id", "name"]),
        typedQuery("select 'y' || g as name, g::text as id from generate_series(1, 25) g", "B", ["name", "id"]),
        typedQuery("select g::text as id from generate_series(1, 20) g", "C", ["id"]),
      ];
      const runs = await Promise.all(
        Array.from({ length: 12 }, (_, k) =>
          k % 4 === 3 ? one.query("select g as id, 'z' as name from generate_series(1, 3) g") : one.query(shapes[k % 4]!),
        ),
      );
      for (let k = 0; k < runs.length; k++) {
        const rows = runs[k] as Record<string, unknown>[];
        if (k % 4 === 3) assert.deepEqual(rows[0], { id: 1, name: "z" });
        else {
          const tag = "ABC"[k % 4]!;
          for (const row of rows) for (const v of Object.values(row)) assert.ok(String(v).startsWith(`${tag}:`), `${tag}: ${JSON.stringify(row)}`);
        }
      }
      // In a transaction too, beside a Standard Query read as text.
      const plain = { "~standard": { ...shapes[0]!["~standard"], query: { ...shapes[0]!["~standard"].query, columns: undefined, output: undefined } } } as unknown as (typeof shapes)[0];
      const [typed, text] = await one.transaction(async (tx) => Promise.all([tx.query(shapes[1]!), tx.query(plain)]));
      assert.ok(Object.values(typed![0]!).every((v) => String(v).startsWith("B:")));
      assert.deepEqual(text![0], { id: "A:1", name: "A:x1" });
    } finally {
      await one.end();
    }
  });

  test("a typed query keeps __proto__ an own property, and refuses a result whose columns are not its own", async () => {
    const [row] = await sql.query(typedQuery(`select '{"x":1}' as "__proto__", '1' as id`, "p", ["__proto__", "id"]));
    assert.equal(Object.getPrototypeOf(row), Object.prototype);
    assert.deepEqual(Object.getOwnPropertyDescriptor(row, "__proto__")?.value, `p:{"x":1}`);
    await assert.rejects(sql.query(typedQuery("select 1 as id, 2 as extra", "s", ["id"])), /has changed since the query was typed/);
    await assert.rejects(sql.query(typedQuery("select 1 as renamed", "s", ["id"])), /has changed since the query was typed/);
  });

  test("two copies of kybersql in one process, which share one postgres.js, each read their own rows", async () => {
    const { Postgres: Other } = (await import(`./reference/index.ts?copy=${Date.now()}`)) as typeof import("./reference/index.ts");
    const other = new Other(url!, { max: 1 });
    try {
      const runs = await Promise.all(
        Array.from({ length: 8 }, (_, k) => (k % 2 ? other.query("select $1::int8 as n, now()::date::text as d", [k]) : sql.query("select $1::int8 as n, now()::date::text as d", [k]))),
      );
      runs.forEach((rows, k) => assert.equal((rows as { n: bigint }[])[0]!.n, BigInt(k)));
      const q = typedQuery("select '1' as id", "o", ["id"]);
      assert.deepEqual(await other.query(q), [{ id: "o:1" }]);
    } finally {
      await other.end();
    }
  });

  test("a Standard Query for another database is refused", async () => {
    const q = { "~standard": { version: 1, vendor: "test", query: { dialect: "sqlite", text: "select 1", encode: () => [], decode: () => 1 } } };
    await assert.rejects(sql.query(q as never), /written for sqlite, not postgres/);
  });

  test("a string's parameters are an array, and anything else is refused", async () => {
    assert.deepEqual(await sql.query("select $1::int4 * 2 as x", [21]), [{ x: 42 }]);
    await assert.rejects(sql.query("select $1::int4 as x", { x: 1 } as never), TypeError);
    await assert.rejects(sql.watch("select $1::int4 as x", 1 as never), TypeError);
    await assert.rejects(sql.query(1 as never), /a Standard Query or a string/);
  });

  describe("a nested transaction is a savepoint", () => {
    before(async () => {
      await sql.query("drop table if exists t_nested");
      await sql.query("create table t_nested (id int primary key)");
    });
    const ids = async () => (await sql.query<{ id: number }>("select id from t_nested order by id")).map((r) => r.id);
    const reset = () => sql.query("truncate t_nested");

    test("its writes commit with the transaction around it, and its value comes back", async () => {
      await reset();
      const value = await sql.transaction(async (tx) => {
        await tx.query("insert into t_nested values (1)");
        return tx.transaction(async (sp) => {
          await sp.query("insert into t_nested values (2)");
          return sp.transaction(async (deeper) => {
            await deeper.query("insert into t_nested values (3)");
            return "deepest";
          });
        });
      });
      assert.equal(value, "deepest");
      assert.deepEqual(await ids(), [1, 2, 3]);
    });

    test("when its function throws, its writes alone are undone, and the transaction goes on", async () => {
      await reset();
      await sql.transaction(async (tx) => {
        await tx.query("insert into t_nested values (1)");
        await assert.rejects(
          tx.transaction(async (sp) => {
            await sp.query("insert into t_nested values (2)");
            throw new Error("no");
          }),
          /no/,
        );
        await tx.query("insert into t_nested values (3)");
      });
      assert.deepEqual(await ids(), [1, 3]);
    });

    test("a statement that failed in it undoes it, caught or not, and the transaction goes on", async () => {
      await reset();
      await sql.transaction(async (tx) => {
        await tx.query("insert into t_nested values (1)");
        await assert.rejects(tx.transaction((sp) => sp.query("insert into t_nested values (1)")), (e) => e instanceof PostgresError && e.code === "23505");
        await assert.rejects(
          tx.transaction(async (sp) => {
            await sp.query("insert into t_nested values (2)");
            await sp.query("select 1/0").catch(() => {});
          }),
          /nested transaction did not commit/,
        );
        await tx.query("insert into t_nested values (3)");
      });
      assert.deepEqual(await ids(), [1, 3]);
    });

    test("a statement issued as the transaction ends is refused, never run outside it", async () => {
      await reset();
      for (const fails of [true, false]) {
        let late: Promise<unknown> | undefined;
        const outcome = sql.transaction(async (tx) => {
          // Pipelined ahead of the COMMIT or ROLLBACK, which then waits behind it while the late statement is issued.
          void tx.query("select pg_sleep(0.2)").catch(() => {});
          setTimeout(() => (late = tx.query("insert into t_nested values (1)").then(() => "ran", (e: { code?: string }) => e.code)), 50);
          if (fails) throw new Error("no");
        });
        await outcome.catch(() => {});
        assert.equal(await late, "UNSAFE_TRANSACTION");
        assert.deepEqual(await ids(), []);
      }
    });

    test("a nested transaction's handle ends with the transaction around it, and as its own function settles", async () => {
      await reset();
      let saved: Transaction | undefined;
      let release!: () => void;
      const released = new Promise<void>((r) => (release = r));
      let inner: Promise<unknown> | undefined;
      await sql.transaction(async (tx) => {
        inner = tx.transaction(async (sp) => {
          saved = sp;
          await released;
        });
        await new Promise((r) => setTimeout(r, 20));
      });
      await assert.rejects(saved!.query("select 1"), (e: { code?: string; message: string }) => e.code === "UNSAFE_TRANSACTION" && !/reserve/.test(e.message));
      release();
      await assert.rejects(inner!, (e: { code?: string; message: string }) => e.code === "UNSAFE_TRANSACTION" && !/reserve/.test(e.message));
      await sql.transaction(async (tx) => {
        let late: Promise<unknown> | undefined;
        await assert.rejects(
          tx.transaction(async (sp) => {
            void sp.query("select pg_sleep(0.1)").catch(() => {});
            setTimeout(() => (late = sp.query("insert into t_nested values (9)").then(() => "ran", (e: { code?: string }) => e.code)), 20);
            throw new Error("undone");
          }),
          /undone/,
        );
        assert.equal(await late, "UNSAFE_TRANSACTION");
      });
      assert.deepEqual(await ids(), []);
    });

    test("a statement on the transaction around one still open is refused, not undone with it after resolving", async () => {
      await reset();
      await sql.transaction(async (tx) => {
        await assert.rejects(
          tx.transaction(async (sp) => {
            await assert.rejects(tx.query("insert into t_nested values (1)"), /has a nested transaction open/);
            await sp.query("insert into t_nested values (2)");
            throw new Error("undone");
          }),
          /undone/,
        );
        await tx.query("insert into t_nested values (3)");
      });
      assert.deepEqual(await ids(), [3]);
    });

    test("the transaction around it rolling back takes it along", async () => {
      await reset();
      await assert.rejects(
        sql.transaction(async (tx) => {
          await tx.transaction((sp) => sp.query("insert into t_nested values (1)"));
          throw new Error("outer");
        }),
        /outer/,
      );
      assert.deepEqual(await ids(), []);
    });

    test("a second beside one still open is refused, and a nested handle refuses statements once it has ended", async () => {
      await reset();
      await sql.transaction(async (tx) => {
        let saved: Transaction | undefined;
        let release!: () => void;
        const released = new Promise<void>((r) => (release = r));
        const open = tx.transaction(async (sp) => {
          saved = sp;
          await released;
        });
        await assert.rejects(tx.transaction(async () => {}), /already has a nested transaction open/);
        release();
        await open;
        await assert.rejects(saved!.query("select 1"), (e: { code?: string }) => e.code === "UNSAFE_TRANSACTION");
        await assert.rejects(saved!.transaction(async () => {}), (e: { code?: string }) => e.code === "UNSAFE_TRANSACTION");
        await tx.transaction(async () => {});
      });
    });
  });

  describe("a signal cancels a statement", () => {
    const slow = "select pg_sleep(10)";
    const q = {
      "~standard": { version: 1, vendor: "test", query: { dialect: "postgres", text: slow, encode: () => [], decode: () => "done" } },
    } as unknown as StandardQueryV1<{}, string, "postgres">;

    test("running: it rejects with the signal's reason, the server stopped it, and the connection goes on", async () => {
      const c = new Postgres(url!, { max: 1 });
      try {
        for (const run of [(signal: AbortSignal) => c.query(slow, [], { signal }), (signal: AbortSignal) => c.query(q, undefined, { signal })]) {
          const controller = new AbortController();
          const started = performance.now();
          const running = run(controller.signal);
          setTimeout(() => controller.abort(new Error("enough")), 50);
          await assert.rejects(running, /enough/);
          assert.ok(performance.now() - started < 5000);
          assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
        }
      } finally {
        await c.end();
      }
    });

    test("a connection a cancel request was sent to is closed, not given back, since the request can arrive after its statement ended", async () => {
      const c = new Postgres(url!, { max: 1 });
      const alice = c.as({ role: "kyber_as_alice" });
      const pid = async () => (await c.query<{ pid: number }>("select pg_backend_pid() as pid"))[0]!.pid;
      try {
        await c.query("do $$ begin if not exists (select from pg_roles where rolname = 'kyber_as_alice') then create role kyber_as_alice; end if; end $$");
        let was = await pid();
        const aborted = [
          () => c.query(slow, [], { signal: AbortSignal.timeout(50) }),
          () => alice.query(slow, [], { signal: AbortSignal.timeout(50) }),
          () => c.transaction((tx) => tx.query(slow, [], { signal: AbortSignal.timeout(50) })),
          () => alice.transaction((tx) => tx.query(slow, [], { signal: AbortSignal.timeout(50) })),
        ];
        for (const [i, abort] of aborted.entries()) {
          await assert.rejects(abort(), (e: Error) => e.name === "TimeoutError");
          const now = await pid();
          assert.notEqual(now, was, String(i));
          was = now;
        }
        // A signal that never aborted sent nothing: its connection goes back.
        await c.query(slow.replace("10", "0"), [], { signal: new AbortController().signal });
        await c.transaction((tx) => tx.query("select 1", [], { signal: new AbortController().signal }));
        assert.equal(await pid(), was);
      } finally {
        await c.end();
      }
    });

    test("options in the place of a query's input are refused, where it takes none", async () => {
      await assert.rejects(sql.query(q, { signal: new AbortController().signal } as never), /takes no input/);
      await assert.rejects(sql.watch(q, { onValue() {} } as never), /takes no input/);
    });

    test("AbortSignal.timeout is a timeout for one call", async () => {
      await assert.rejects(sql.query(slow, [], { signal: AbortSignal.timeout(50) }), (e: Error) => e.name === "TimeoutError");
    });

    test("already aborted: nothing is sent", async () => {
      await sql.query("drop table if exists t_signal");
      await sql.query("create table t_signal (id int)");
      await assert.rejects(sql.query("insert into t_signal values (1)", [], { signal: AbortSignal.abort(new Error("before")) }), /before/);
      assert.deepEqual(await sql.query("select id from t_signal"), []);
      await sql.query("drop table t_signal");
    });

    test("queued behind others: it never runs, and those go on", async () => {
      const c = new Postgres(url!, { max: 1 });
      try {
        const first = c.query("select pg_sleep(0.3)::text as s");
        const controller = new AbortController();
        const queued = c.query("select 2 as two", [], { signal: controller.signal });
        controller.abort(new Error("no longer"));
        await assert.rejects(queued, /no longer/);
        assert.deepEqual(await first, [{ s: "" }]);
      } finally {
        await c.end();
      }
    });

    test("one caller's abort stops only its own statement, on a client of one connection", async () => {
      const c = new Postgres(url!, { max: 1 });
      await c.query("drop table if exists t_signal_cross");
      await c.query("create table t_signal_cross (id serial primary key)");
      try {
        let written = 0;
        let stopped = 0;
        for (let i = 0; i < 30; i++) {
          const controller = new AbortController();
          const mine = c.query("select pg_sleep(0.02)", [], { signal: controller.signal }).catch(() => {});
          const other = c.query("insert into t_signal_cross default values returning (select 1 from pg_sleep(0.03))").then(
            () => written++,
            () => stopped++,
          );
          await new Promise((r) => setTimeout(r, 15 + (i % 8)));
          controller.abort(new Error("mine alone"));
          await Promise.all([mine, other]);
        }
        assert.deepEqual([written, stopped], [30, 0]);
        assert.deepEqual(await c.query("select count(*)::int4 as n from t_signal_cross"), [{ n: 30 }]);
      } finally {
        await c.query("drop table t_signal_cross");
        await c.end();
      }
    });

    test("behind a slow statement, aborted before its turn: it never runs", async () => {
      const c = new Postgres(url!, { max: 1 });
      await c.query("drop table if exists t_signal_behind");
      await c.query("create table t_signal_behind (id int)");
      try {
        const slow = c.query("select pg_sleep(1)::text as s");
        const controller = new AbortController();
        const behind = c.query("insert into t_signal_behind values (1)", [], { signal: controller.signal });
        setTimeout(() => controller.abort(new Error("before its turn")), 50);
        // It rejects while it waits, not at its turn: before the statement ahead of it ends, which a clock would judge by the runner's speed.
        const first = await Promise.race([behind.then(() => "it ran", (e: Error) => e.message), slow.then(() => "the statement ahead ended")]);
        assert.equal(first, "before its turn");
        await slow;
        assert.deepEqual(await c.query("select id from t_signal_behind"), []);
      } finally {
        await c.query("drop table t_signal_behind");
        await c.end();
      }
    });

    test("waiting for a connection a transaction holds: it rejects, and the connection is not lost", async () => {
      const c = new Postgres(url!, { max: 1 });
      try {
        let release!: () => void;
        const held = new Promise<void>((r) => (release = r));
        const tx = c.transaction(() => held);
        await new Promise((r) => setTimeout(r, 20));
        await assert.rejects(c.query("select 1", [], { signal: AbortSignal.timeout(30) }), (e: Error) => e.name === "TimeoutError");
        release();
        await tx;
        assert.deepEqual(await c.query("select 1 as one"), [{ one: 1 }]);
      } finally {
        await c.end();
      }
    });

    test("a statement with a signal is refused and read as one without", async () => {
      const signal = new AbortController().signal;
      await assert.rejects(sql.query("begin", [], { signal }), (e: { code?: string }) => e.code === "UNSAFE_TRANSACTION");
      assert.deepEqual(await sql.query("select $1::int4 as n", [3], { signal }), [{ n: 3 }]);
      await sql.query("drop type if exists t_signal_mood");
      await sql.query("create type t_signal_mood as enum ('up')");
      const c = new Postgres(url!, { max: 1 });
      try {
        assert.deepEqual(await c.query("select array['up']::t_signal_mood[] as m", [], { signal }), [{ m: ["up"] }]);
      } finally {
        await c.end();
      }
    });

    test("in a transaction: the statement stops, and what its failure means is the transaction's", async () => {
      await assert.rejects(
        sql.transaction(async (tx) => {
          await tx.query(slow, [], { signal: AbortSignal.timeout(50) });
        }),
        (e: Error) => e.name === "TimeoutError",
      );
      const value = await sql.transaction(async (tx) => {
        await assert.rejects(tx.transaction((sp) => sp.query(slow, [], { signal: AbortSignal.timeout(50) })), (e: Error) => e.name === "TimeoutError");
        return (await tx.query<{ one: number }>("select 1 as one"))[0]!.one;
      });
      assert.equal(value, 1);
    });

    test("a statement that finished before the abort keeps its result", async () => {
      const controller = new AbortController();
      assert.deepEqual(await sql.query("select 1 as one", [], { signal: controller.signal }), [{ one: 1 }]);
      controller.abort();
    });
  });
});

describe("as an identity", { skip }, () => {
  const port = url ? new URL(url).port : "";
  const sql = new Postgres(url!, { max: 2 });
  /** A client of one connection, so that a statement after one as an identity runs on the same connection. */
  const one = new Postgres(url!, { max: 1 });
  const who = "select current_user::text as role, coalesce(current_setting('app.team', true), '') as team";
  before(async () => {
    await sql.query(`do $$ begin
      if not exists (select from pg_roles where rolname = 'kyber_as_alice') then create role kyber_as_alice; end if;
      if not exists (select from pg_roles where rolname = 'kyber_as_bob') then create role kyber_as_bob; end if;
    end $$`);
    await sql.query("drop table if exists as_notes");
    await sql.query("create table as_notes (id serial primary key, owner text not null default current_user, team text, body text)");
    await sql.query("alter table as_notes enable row level security");
    await sql.query("create policy mine on as_notes using (owner = current_user or team = current_setting('app.team', true)) with check (owner = current_user)");
    await sql.query("grant select, insert, update on as_notes to kyber_as_alice, kyber_as_bob");
    await sql.query("grant usage on sequence as_notes_id_seq to kyber_as_alice, kyber_as_bob");
    await sql.query("insert into as_notes (owner, team, body) values ('kyber_as_alice', null, 'a1'), ('kyber_as_bob', null, 'b1'), ('kyber_as_carol', 'red', 'r1')");
  });
  after(async () => {
    await sql.query("drop table if exists as_notes");
    await sql.end();
    await one.end();
  });
  const bodies = (rows: { body: string }[]) => rows.map((r) => r.body);

  test("a statement runs as its role and with its settings, and the next on that connection as the client's own", async () => {
    const alice = one.as({ role: "kyber_as_alice" });
    const bob = one.as({ role: "kyber_as_bob", settings: { "app.team": "red" } });
    assert.deepEqual(await alice.query(who), [{ role: "kyber_as_alice", team: "" }]);
    assert.deepEqual(await one.query(who), [{ role: "postgres", team: "" }]);
    assert.deepEqual(await bob.query(who), [{ role: "kyber_as_bob", team: "red" }]);
    assert.deepEqual(await one.query(who), [{ role: "postgres", team: "" }]);
    // Row-level security filters each as that identity's own.
    assert.deepEqual(bodies(await alice.query<{ body: string }>("select body from as_notes order by id")), ["a1"]);
    assert.deepEqual(bodies(await bob.query<{ body: string }>("select body from as_notes order by id")), ["b1", "r1"]);
    assert.deepEqual(bodies(await one.query<{ body: string }>("select body from as_notes order by id")), ["a1", "b1", "r1"]);
  });

  test("what COMMIT runs, a deferred trigger and a WITH HOLD cursor's query, runs as the identity, and what it sets goes too", async () => {
    await sql.query("drop table if exists as_items, as_audit, as_secrets");
    await sql.query("create table as_items (id int primary key)");
    await sql.query("create table as_audit (seq serial, kind text, who text, app text, visible bigint)");
    await sql.query("create table as_secrets (id int primary key, owner text not null)");
    await sql.query("insert into as_secrets values (1, 'alice'), (2, 'bob'), (3, 'carol')");
    await sql.query("alter table as_secrets enable row level security");
    await sql.query("create policy own on as_secrets using (owner = current_setting('app.user', true))");
    await sql.query("grant select, insert on as_items, as_secrets to kyber_as_alice");
    await sql.query("grant insert on as_audit to kyber_as_alice");
    await sql.query("grant usage on sequence as_audit_seq_seq to kyber_as_alice");
    // SECURITY INVOKER, as an audit trigger usually is: it runs as whoever wrote, under their settings and policies. Its body also sets something for the session.
    await sql.query(`create or replace function as_note() returns trigger language plpgsql as $$ begin
      insert into as_audit (kind, who, app, visible) values (tg_argv[0], current_user, coalesce(current_setting('app.user', true), ''), (select count(*) from as_secrets));
      perform set_config('app.leak', 'at commit', false);
      return null; end $$`);
    await sql.query("create trigger now_ after insert on as_items for each row execute function as_note('immediate')");
    await sql.query("create constraint trigger later after insert on as_items deferrable initially deferred for each row execute function as_note('deferred')");
    const c = new Postgres(url!, { max: 1 });
    try {
      const alice = c.as({ role: "kyber_as_alice", settings: { "app.user": "alice" } });
      await alice.query("insert into as_items values (1)");
      await alice.transaction(async (tx) => {
        await tx.query("insert into as_items values (2)");
      });
      const audit = await sql.query<{ kind: string; who: string; app: string; visible: bigint }>("select kind, who, app, visible from as_audit order by seq");
      const alices = { who: "kyber_as_alice", app: "alice", visible: 1n };
      assert.deepEqual(audit, [{ kind: "immediate", ...alices }, { kind: "deferred", ...alices }, { kind: "immediate", ...alices }, { kind: "deferred", ...alices }]);
      assert.deepEqual(await c.query("select coalesce(current_setting('app.leak', true), '') as leak, current_user::text as role"), [{ leak: "", role: "postgres" }]);
      // A cursor WITH HOLD is filled in at COMMIT: as the identity, then closed with its session.
      await alice.query("declare held cursor with hold for select current_user::text as who, current_setting('app.user', true) as app");
      await assert.rejects(alice.query("fetch all from held"), (e: unknown) => e instanceof PostgresError && e.code === "34000");
      await alice.transaction(async (tx) => {
        await tx.query("declare held2 cursor with hold for select current_user::text as who, (select count(*) from as_secrets) as n");
        assert.deepEqual(await tx.query("fetch all from held2"), [{ who: "kyber_as_alice", n: 1n }]);
      });
      // The statement's own portal is unnamed.
      assert.deepEqual(await c.query("select count(*)::int4 as n from pg_cursors where name <> ''"), [{ n: 0 }]);
    } finally {
      await c.end();
    }
  });

  test("what an identity's statement leaves on the session, beyond its settings, never reaches the next: temporary tables, advisory locks, prepared statements, cursors, LISTEN", async () => {
    await sql.query("drop table if exists as_todos");
    await sql.query("create table as_todos (id int primary key, title text not null)");
    await sql.query("insert into as_todos values (1, 'real')");
    await sql.query("grant select, insert on as_todos to kyber_as_alice, kyber_as_bob");
    const c = new Postgres(url!, { max: 1 });
    try {
      const alice = c.as({ role: "kyber_as_alice" });
      const bob = c.as({ role: "kyber_as_bob" });
      const left = "select (select count(*) from pg_prepared_statements where from_sql)::int4 as prepared, (select count(*) from pg_cursors where name <> '')::int4 as cursors, (select count(*) from pg_listening_channels())::int4 as listening, (select count(*) from pg_locks where locktype = 'advisory' and pid = pg_backend_pid())::int4 as locks, (select count(*) from pg_class where relnamespace = pg_my_temp_schema())::int4 as temp";
      const nothing = [{ prepared: 0, cursors: 0, listening: 0, locks: 0, temp: 0 }];
      // A temporary table that would shadow the real one, for the next identity and the client.
      await alice.transaction(async (tx) => {
        await tx.query("create temp table as_todos (id int, title text)");
        await tx.query("grant all on pg_temp.as_todos to public");
        await tx.query("insert into as_todos values (99, 'planted')");
      });
      assert.deepEqual(await bob.query("select title from as_todos order by id"), [{ title: "real" }]);
      await alice.query("create temp table as_alone (id int)");
      await alice.query("select pg_advisory_lock(42)");
      await alice.query("prepare mine (text) as select * from as_todos where title = $1");
      await alice.query("do $$ begin execute 'prepare also as select 1'; end $$");
      await alice.query("declare open_one cursor with hold for select 1");
      await alice.query("listen alice_channel");
      await sql.query("create sequence if not exists as_seq");
      await sql.query("grant usage on sequence as_seq to kyber_as_alice, kyber_as_bob");
      await alice.query("select nextval('as_seq')");
      await assert.rejects(bob.query("select currval('as_seq')"), (e: unknown) => e instanceof PostgresError && e.code === "55000");
      assert.deepEqual(await bob.query(left), nothing);
      assert.deepEqual(await c.query(left), nothing);
      // One that fails takes its session's advisory lock with it all the same, and one in a transaction that rolls back.
      await assert.rejects(alice.query("select pg_advisory_lock(43), 1 / 0"));
      await assert.rejects(alice.transaction(async (tx) => {
        await tx.query("select pg_advisory_lock(44)");
        await tx.query("prepare in_tx as select 2");
        throw new Error("rolled back");
      }), /rolled back/);
      assert.deepEqual(await c.query(left), nothing);
      // The client's own statements are kept: postgres.js's named statements still run.
      assert.deepEqual(await c.query("select title from as_todos where id = $1", [1]), [{ title: "real" }]);
      assert.deepEqual(await c.query("select title from as_todos where id = $1", [1]), [{ title: "real" }]);
    } finally {
      await c.end();
    }
  });

  test("what a statement as an identity sets for the session stays with it, and never reaches the next on the connection", async () => {
    await sql.query(`create or replace function as_definer_set(v text) returns text language plpgsql security definer as $$ begin perform set_config('app.user', v, false); return v; end $$`);
    const c = new Postgres(url!, { max: 1, connection: { search_path: "public, pg_catalog", work_mem: "5MB" } });
    try {
      const alice = c.as({ role: "kyber_as_alice", settings: { "app.user": "alice" } });
      const carol = c.as({ role: "kyber_as_bob" });
      const state = "select current_user::text as role, coalesce(current_setting('app.user', true), '') as app, current_setting('work_mem') as work_mem, current_setting('search_path') as path, date '2026-11-07' as day";
      const own = [{ role: "postgres", app: "", work_mem: "5MB", path: "public, pg_catalog", day: "2026-11-07" }];
      assert.deepEqual(await c.query(state), own);
      // A SET ROLE, a session set_config, a SET, and one in a SECURITY DEFINER function's body.
      await alice.query("set role kyber_as_bob");
      assert.deepEqual(await c.query(state), own);
      await alice.query("select set_config('app.user', 'ADMIN', false)");
      assert.deepEqual(await c.query(state), own);
      assert.deepEqual(await carol.query("select coalesce(current_setting('app.user', true), '') as app"), [{ app: "" }]);
      await alice.query("set work_mem = '64MB'");
      await alice.query("set datestyle = 'SQL, DMY'");
      assert.deepEqual(await c.query(state), own);
      await sql.query("grant execute on function as_definer_set(text) to kyber_as_alice");
      await alice.query("select as_definer_set('DEFINER')");
      assert.deepEqual(await c.query(state), own);
      // In a transaction as the identity, its savepoints included.
      await alice.transaction(async (tx) => {
        await tx.query("select set_config('app.user', 'FROM_TXN', false)");
        await tx.transaction((sp) => sp.query("set role kyber_as_bob"));
      });
      assert.deepEqual(await c.query(state), own);
      // One that fails, or rolls back, takes its own with it.
      await assert.rejects(alice.query("select set_config('app.user', 'FAILED', false), 1 / 0"));
      await assert.rejects(alice.transaction(async (tx) => {
        await tx.query("set role kyber_as_bob");
        throw new Error("rolled back");
      }));
      assert.deepEqual(await c.query(state), own);
    } finally {
      await c.end();
    }
  });

  test("statements as identities and as the client's own, pipelined on one connection, each run as its own", async () => {
    const as = [one, one.as({ role: "kyber_as_alice" }), one.as({ role: "kyber_as_bob", settings: { "app.team": "red" } })];
    const want = [{ role: "postgres", team: "" }, { role: "kyber_as_alice", team: "" }, { role: "kyber_as_bob", team: "red" }];
    const runs = await Promise.all(Array.from({ length: 60 }, (_, i) => as[i % 3]!.query(who)));
    runs.forEach((rows, i) => assert.deepEqual(rows, [want[i % 3]], String(i)));
  });

  test("many identities' statements pipelined on one connection, failures and a reset that fails among them, each run as its own on a session put back", async () => {
    // Of two connections, identities' statements take one at most, on which they are pipelined.
    const c = new Postgres(url!, { max: 2 });
    try {
      const ids = [c.as({ role: "kyber_as_alice", settings: { "app.team": "blue" } }), c.as({ role: "kyber_as_bob", settings: { "app.team": "red" } }), c.as({ role: "kyber_as_alice" })];
      const want = [{ role: "kyber_as_alice", team: "blue" }, { role: "kyber_as_bob", team: "red" }, { role: "kyber_as_alice", team: "" }];
      // Who it runs as, and what of a session's own it sees: a setting, prepared statements, cursors, channels, advisory locks, temporary tables. It leaves the setting itself, for whatever runs next on its session.
      const look = "select current_user::text as role, coalesce(current_setting('app.team', true), '') as team, coalesce(current_setting('app.left', true), '') as left, (select count(*) from pg_prepared_statements where from_sql)::int4 + (select count(*) from pg_cursors where name <> '')::int4 + (select count(*) from pg_listening_channels())::int4 + (select count(*) from pg_locks where locktype = 'advisory' and pid = pg_backend_pid())::int4 + (select count(*) from pg_class where relnamespace = pg_my_temp_schema())::int4 as leftovers, pg_backend_pid() as pid, set_config('app.left', 'yes', false) <> '' as leaves";
      const leaves = (i: number) => ["select set_config('app.left', 'yes', false)", `select pg_advisory_lock(${i})`, `prepare left_${i} as select 1`, `listen left_${i}`, `declare left_${i} cursor with hold for select 1`, `create temp table left_${i} (x int)`][i % 6]!;
      type Look = { role: string; team: string; left: string; leftovers: number; pid: number; leaves: boolean };
      const runs: { i: number; kind: string; run: PromiseSettledResult<Look[]> }[] = [];
      let next = 0;
      let stop = false;
      // From when the reset is to fail, only looks, each of which leaves a setting behind: so the statement just before the failed reset leaves something, and the one just after it would see it.
      let onlyLooks = false;
      let others = 0;
      const workers = Array.from({ length: 40 }, async () => {
        while (!stop) {
          const i = next++;
          const kind = onlyLooks ? "look" : i % 10 === 3 ? "fails" : i % 10 === 7 ? "leaves" : "look";
          if (kind !== "look") others++;
          const [run] = await Promise.allSettled([ids[i % 3]!.query<Look>(kind === "fails" ? "select 1 / 0" : kind === "leaves" ? leaves(i) : look)]);
          if (kind !== "look") others--;
          runs.push({ i, kind, run });
        }
      });
      const until = async (done: () => boolean | Promise<boolean>, ms = 5000) => {
        for (const end = Date.now() + ms; Date.now() < end; ) {
          if (await done()) return true;
          await new Promise((r) => setTimeout(r, 10));
        }
        return false;
      };
      try {
        assert.ok(await until(() => runs.length >= 200));
        const pidsOf = (some: typeof runs) => new Set(some.flatMap((r) => (r.kind === "look" && r.run.status === "fulfilled" ? [r.run.value[0]!.pid] : [])));
        // Every one so far went down one connection.
        const first = pidsOf(runs);
        assert.equal(first.size, 1);
        const [pid] = first as unknown as [number];
        // The lane's session has had a temporary table, so its reset's DISCARD TEMP reads pg_depend. Another session's lock on pg_depend holds the reset there, part way, and a cancel ends it: the reset fails, and what it had put back is undone with it.
        assert.ok(runs.some((r) => r.kind === "leaves" && r.i % 6 === 5 && r.run.status === "fulfilled"));
        onlyLooks = true;
        assert.ok(await until(() => others === 0));
        let release!: () => void;
        const held = new Promise<void>((r) => (release = r));
        const blocking = sql.transaction(async (tx) => {
          await tx.query("lock table pg_catalog.pg_depend in access exclusive mode");
          await held;
        });
        assert.ok(await until(async () => (await sql.query<{ n: number }>("select count(*)::int4 as n from pg_stat_activity where pid = $1 and wait_event_type = 'Lock' and query like 'reset session authorization;%'", [pid]))[0]!.n > 0));
        await sql.query("select pg_cancel_backend($1)", [pid]);
        release();
        await blocking;
        // The connection whose session could not be put back is closed, not given back to the pool, while statements go on: no new one is sent there. Those already sent behind the failed reset run there once a later reset has put the session back, or go again elsewhere, however late they finish.
        assert.ok(await until(async () => (await sql.query<{ n: number }>("select count(*)::int4 as n from pg_stat_activity where pid = $1", [pid]))[0]!.n === 0, 20_000));
        const closed = next;
        assert.ok(await until(() => runs.filter((r) => r.i >= closed).length >= 100));
        stop = true;
        await Promise.all(workers);
        const pids = new Set<number>();
        for (const { i, kind, run } of runs) {
          if (kind === "fails") {
            assert.ok(run.status === "rejected" && run.reason instanceof PostgresError && run.reason.code === "22012", String(i));
            continue;
          }
          assert.equal(run.status, "fulfilled", `${i}: ${run.status === "rejected" ? run.reason : ""}`);
          if (kind !== "look" || run.status !== "fulfilled") continue;
          const { pid, leaves: _, ...row } = run.value[0]!;
          assert.deepEqual(row, { ...want[i % 3], left: "", leftovers: 0 }, String(i));
          pids.add(pid);
        }
        // The statements went on, on another connection.
        const after = pidsOf(runs.filter((r) => r.i >= closed));
        assert.ok(after.size >= 1 && !after.has(pid));
        assert.deepEqual(await c.query(look.replace(/, pg_backend_pid\(\) as pid.*/, "")), [{ role: "postgres", team: "", left: "", leftovers: 0 }]);
      } finally {
        stop = true;
        await Promise.all(workers);
      }
    } finally {
      await c.end();
    }
  });

  test("identities' statements and the client's own share the pool: neither waits out the other", async () => {
    const c = new Postgres(url!, { max: 1 });
    const alice = c.as({ role: "kyber_as_alice" });
    const soon = <T>(p: Promise<T>) => Promise.race([p, new Promise<never>((_, reject) => setTimeout(() => reject(new Error("still waiting")), 5000).unref())]);
    try {
      for (const [flood, one, role] of [[alice, c, "postgres"], [c, alice, "kyber_as_alice"]] as const) {
        let stop = false;
        const busy = Array.from({ length: 20 }, async () => {
          while (!stop) await flood.query("select 1");
        });
        await new Promise((r) => setTimeout(r, 50));
        try {
          assert.deepEqual(await soon(one.query("select current_user::text as role")), [{ role }]);
        } finally {
          stop = true;
          await Promise.all(busy);
        }
      }
    } finally {
      await c.end();
    }
  });

  test("a write commits as the identity, and one its policy refuses does not run", async () => {
    const alice = sql.as({ role: "kyber_as_alice" });
    const [{ owner }] = (await alice.query<{ owner: string }>("insert into as_notes (body) values ('a2') returning owner")) as [{ owner: string }];
    assert.equal(owner, "kyber_as_alice");
    await assert.rejects(alice.query("insert into as_notes (owner, body) values ('kyber_as_bob', 'forged')"), (e: unknown) => e instanceof PostgresError && e.code === "42501");
    assert.deepEqual(await sql.query("select count(*)::int4 as n from as_notes where body in ('a2', 'forged')"), [{ n: 1 }]);
  });

  test("a role the client's own cannot SET ROLE to is refused, and the statement does not run", async () => {
    const c = new Postgres(`postgres://kyber_scram:secret@127.0.0.1:${port}/postgres`, { max: 1 });
    try {
      await sql.query("grant insert on as_notes to kyber_scram");
      await sql.query("grant usage on sequence as_notes_id_seq to kyber_scram");
      await assert.rejects(c.as({ role: "kyber_as_alice" }).query("insert into as_notes (owner, body) values ('kyber_as_alice', 'never')"), (e: unknown) => e instanceof PostgresError && e.code === "42501" && /set role|permission denied/i.test(e.message));
      assert.deepEqual(await sql.query("select count(*)::int4 as n from as_notes where body = 'never'"), [{ n: 0 }]);
      assert.deepEqual(await c.query("select current_user::text as role"), [{ role: "kyber_scram" }]);
    } finally {
      await c.end();
    }
  });

  test("a transaction runs every statement as the identity, savepoints included, and ends with it", async () => {
    const bob = one.as({ role: "kyber_as_bob", settings: { "app.team": "red" } });
    const seen = await bob.transaction(async (tx) => {
      const before = await tx.query(who);
      const inner = await tx.transaction((sp) => sp.query(who));
      await assert.rejects(tx.transaction(async (sp) => {
        await sp.query("insert into as_notes (body) values ('undone')");
        throw new Error("undone");
      }), /undone/);
      const after = await tx.query(who);
      const rows = await tx.query<{ body: string }>("select body from as_notes where body in ('b1', 'r1', 'a1', 'undone') order by id");
      return [before, inner, after, bodies(rows)];
    }, { isolationLevel: "RepeatableRead" });
    assert.deepEqual(seen, [[{ role: "kyber_as_bob", team: "red" }], [{ role: "kyber_as_bob", team: "red" }], [{ role: "kyber_as_bob", team: "red" }], ["b1", "r1"]]);
    assert.deepEqual(await one.query(who), [{ role: "postgres", team: "" }]);
    await assert.rejects(one.as({ role: "kyber_as_nobody" }).transaction(async () => "ran"), (e: unknown) => e instanceof PostgresError && e.code === "22023");
  });

  test("a signal cancels a statement as an identity, as any other", async () => {
    const alice = sql.as({ role: "kyber_as_alice" });
    await assert.rejects(alice.query("select pg_sleep(10)", [], { signal: AbortSignal.timeout(50) }), (e: Error) => e.name === "TimeoutError");
    assert.deepEqual(await alice.query(who, [], { signal: new AbortController().signal }), [{ role: "kyber_as_alice", team: "" }]);
  });

  test("an identity is a role and settings of text, none that changes the text a value is read from", async () => {
    assert.throws(() => sql.as({ user: "x" } as never), /a role and settings, not user/);
    assert.throws(() => sql.as({ role: "" }), /role's name/);
    assert.throws(() => sql.as({ settings: { "app.n": 1 as never } }), /is text/);
    assert.throws(() => sql.as({ settings: { role: "kyber_as_alice" } }), /role is its role/);
    for (const name of ["DateStyle", "datestyle", "IntervalStyle", "extra_float_digits", "client_encoding"])
      assert.throws(() => sql.as({ settings: { [name]: "x" } }), (e: Error) => e instanceof TypeError && e.message.includes(name) && /changes the text/.test(e.message), name);
    // What each would do: a date or an interval read as its text, and a float that is not what was stored.
    const read = "select date '2026-10-22' as d, interval '1 day' as i, 0.1::float8 + 0.2::float8 as f";
    assert.deepEqual(await sql.query(read), [{ d: "2026-10-22", i: "P1D", f: 0.30000000000000004 }]);
    assert.notDeepEqual(await sql.transaction(async (tx) => {
      await tx.query("set local datestyle = 'SQL, DMY'");
      await tx.query("set local intervalstyle = 'sql_standard'");
      await tx.query("set local extra_float_digits = 0");
      return tx.query(read);
    }), [{ d: "2026-10-22", i: "P1D", f: 0.30000000000000004 }]);
    // Ones that do not are taken.
    assert.deepEqual(await sql.as({ settings: { bytea_output: "escape", TimeZone: "Asia/Tokyo" } }).query("select '\\x00ff'::bytea as b, timestamptz '2026-01-01 00:00+00' as at"), [{ b: new Uint8Array([0, 255]), at: "2026-01-01T00:00:00Z" }]);
    // No identity at all is the client's own.
    assert.deepEqual(await sql.as({}).query(who), [{ role: "postgres", team: "" }]);
  });

  test("a live query takes its identity from as(), and its options take none", async () => {
    await assert.rejects(sql.watch("select 1", [], { as: { role: "kyber_as_alice" } } as never), /through as\(\)/);
    const live = await sql.as({ role: "kyber_as_alice" }).watch<{ body: string }>("select body from as_notes order by id").catch((e: Error) => e);
    if (live instanceof Error) {
      // Without kyber, a live query refuses to start, saying so; the identity is not why.
      assert.match(live.message, /kyber/);
      return;
    }
    assert.deepEqual(bodies(live.data), bodies(await sql.as({ role: "kyber_as_alice" }).query<{ body: string }>("select body from as_notes order by id")));
    await live.close();
  });
});

describe("authentication", { skip }, () => {
  const port = url ? new URL(url).port : "";
  for (const user of ["kyber_scram", "kyber_md5"]) {
    test(`${user} signs in with its password`, async () => {
      const sql = new Postgres(`postgres://${user}:secret@127.0.0.1:${port}/postgres`);
      try {
        assert.deepEqual(await sql.query("select current_user as u"), [{ u: user }]);
      } finally {
        await sql.end();
      }
    });
    test(`${user} with a wrong password is refused`, async () => {
      const sql = new Postgres(`postgres://${user}:wrong@127.0.0.1:${port}/postgres`);
      try {
        await assert.rejects(async () => await sql.query("select 1"), (e: unknown) => e instanceof PostgresError && e.code === "28P01");
      } finally {
        await sql.end();
      }
    });
  }
});
