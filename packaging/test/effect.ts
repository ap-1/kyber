// kybersql/effect's README example, made whole and run against a server with kyber, from the packed package with effect and @effect/sql-pg installed: type-checked in a fresh project, and run, compiled, by Node 22.
//
//   DATABASE_URL=postgres://… node effect.ts
import { PgClient } from "@effect/sql-pg";
import { Effect, Fiber, Queue, Redacted, Stream } from "effect";
import { SqlClient, type SqlError } from "effect/sql";
import type { StandardQueryV1 } from "kybersql";
import { watch } from "kybersql/effect";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL names the server");
const deadline = setTimeout(() => {
  console.error("the README's Effect example did not finish within 120 s");
  process.exit(1);
}, 120_000);
deadline.unref();

function check(ok: boolean, what: string): void {
  if (!ok) throw new Error(`README example failed: ${what}`);
  console.log(`ok: ${what}`);
}
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

type Todo = { id: number; title: string };
const owner = "ada";

const todo = (r: readonly (string | null)[]): Todo => ({ id: Number(r[0]), title: r[1]! });
const listTodos: StandardQueryV1<{ owner: string }, Todo[], "postgres"> = {
  "~standard": { version: 1, vendor: "readme", query: { dialect: "postgres", text: "select id, title from todos where owner = $1 order by id", encode: (i) => [(i as { owner: string }).owner], decode: (rows) => rows.map(todo), key: ["id"], ordered: true } },
};

// The README's example, as it is there: it logs every result until it is interrupted.
export const program = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient; // @effect/sql-pg's
  // a Stream<ReadonlyArray<Todo>, SqlError, SqlClient>
  const todos = watch(sql<Todo>`select id, title from todos where owner = ${owner} order by id`);
  yield* Stream.runForEach(todos, (rows) => Effect.log(rows));
});

export const types = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const todos: Stream.Stream<ReadonlyArray<Todo>, SqlError.SqlError, SqlClient.SqlClient> = watch(sql<Todo>`select id, title from todos order by id`);
  const mine: Stream.Stream<Todo[], SqlError.SqlError, SqlClient.SqlClient> = watch(listTodos, { owner: "ada" });
  // @ts-expect-error A Standard Query's input is required where its type requires it.
  watch(listTodos);
  return [todos, mine] as const;
});

/** A stream's results, one `next` at a time, read by a fiber of its own until `stop`. */
function reader<A>(stream: Stream.Stream<A, SqlError.SqlError, SqlClient.SqlClient>) {
  return Effect.gen(function* () {
    const results = yield* Queue.unbounded<A, SqlError.SqlError>();
    const fiber = yield* Stream.runForEach(stream, (a) => Queue.offer(results, a)).pipe(
      Effect.catch((e) => Queue.fail(results, e)),
      Effect.forkChild,
    );
    return { next: Queue.take(results), stop: Fiber.interrupt(fiber) };
  });
}

const run = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`drop table if exists todos`;
  yield* sql`create table todos (id int primary key, owner text not null, title text not null)`;
  yield* sql`insert into todos values (1, 'ada', 'tea'), (2, 'bob', 'post')`;

  const todos = yield* reader(watch(sql<Todo>`select id, title from todos where owner = ${owner} order by id`));
  const mine = yield* reader(watch(listTodos, { owner: "ada" }));
  const tea = [{ id: 1, title: "tea" }];
  check(same(yield* todos.next, tea), "watch() starts from the rows the statement returns");
  check(same(yield* mine.next, tea), "and a Standard Query from its output");

  yield* sql`insert into todos values (3, 'ada', 'bins')`;
  const both = [...tea, { id: 3, title: "bins" }];
  check(same(yield* todos.next, both), "a commit reaches the statement");
  check(same(yield* mine.next, both), "and the Standard Query");

  yield* todos.stop;
  yield* mine.stop;
  yield* sql`drop table todos`;
});

await Effect.runPromise(run.pipe(Effect.provide(PgClient.layer({ url: Redacted.make(url) }))));
console.log("every README Effect example ran");
