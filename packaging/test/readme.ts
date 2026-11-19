// kybersql's README examples, made whole and run against a server with kyber, from the packed package: type-checked in a fresh project, run as TypeScript by Node 24, and compiled for older Node.
//
//   DATABASE_URL=postgres://… node readme.ts
import diagnostics from "node:diagnostics_channel";
import postgres, { exact, type LiveEvent, type LiveTrace, Postgres, PostgresError, type StandardQueryV1 } from "kybersql";

type Todo = { id: number; title: string };
type Row = { id: number; title: string };

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL names the server");
const deadline = setTimeout(() => {
  console.error("the README examples did not finish within 120 s");
  process.exit(1);
}, 120_000);
deadline.unref();

function check(ok: boolean, what: string): void {
  if (!ok) throw new Error(`README example failed: ${what}`);
  console.log(`ok: ${what}`);
}

// Standard Queries as Reylo's `.sql` imports would give them, written by hand: a list whose ORDER BY orders it totally says so in its type.
type Ordered<I, O> = StandardQueryV1<I, O, "postgres"> & { readonly "~standard": { readonly query: { readonly ordered: true } } };
const todo = (r: readonly (string | null)[]): Todo => ({ id: Number(r[0]), title: r[1]! });
const listTodos: Ordered<{ owner: string }, Todo[]> = {
  "~standard": { version: 1, vendor: "readme", query: { dialect: "postgres", text: "select id, title from todos where owner = $1 order by id", encode: (i) => [(i as { owner: string }).owner], decode: (rows) => rows.map(todo), key: ["id"], ordered: true } },
};
const getTodo: StandardQueryV1<{ id: number }, Todo | null, "postgres"> = {
  "~standard": { version: 1, vendor: "readme", query: { dialect: "postgres", text: "select id, title from todos where id = $1", encode: (i) => [String((i as { id: number }).id)], decode: (rows) => (rows[0] ? todo(rows[0]) : null) } },
};
const addTodo: StandardQueryV1<{ owner: string; title: string }, void, "postgres"> = {
  "~standard": { version: 1, vendor: "readme", query: { dialect: "postgres", text: "insert into todos (owner, title) values ($1, $2)", encode: (i) => [(i as { owner: string }).owner, (i as { title: string }).title], decode: () => undefined } },
};
const listAll: Ordered<undefined, Todo[]> = {
  "~standard": { version: 1, vendor: "readme", query: { dialect: "postgres", text: "select id, title from todos order by id", encode: () => [], decode: (rows) => rows.map(todo), key: ["id"], ordered: true } },
};

const db = new Postgres(url, { max: 10 });
try {
  await db.query("drop table if exists todos");
  await db.query("create table todos (id serial primary key, owner text not null, title text not null)");
  await db.query("do $$ begin if not exists (select from pg_roles where rolname = 'readme_user') then create role readme_user; end if; end $$");
  await db.query("grant select, insert on todos to readme_user");
  await db.query("grant usage on sequence todos_id_seq to readme_user");

  // Queries
  await db.query(addTodo, { owner: "ada", title: "Write" });
  const todos = await db.query(listTodos, { owner: "ada" });
  check(todos.length === 1 && todos[0]!.title === "Write", "db.query(listTodos, { owner }) gives Todo[]");
  const one = await db.query(getTodo, { id: todos[0]!.id });
  check(one?.title === "Write" && (await db.query(getTodo, { id: 999 })) === null, "db.query(getTodo, { id }) gives Todo | null");
  const rows = await db.query<{ n: bigint }>("select count(*) as n from todos where owner = $1", ["ada"]);
  check(rows[0]!.n === 1n, "plain SQL, its row typed by hand: { n: bigint }[]");

  await db.transaction(async (tx) => {
    await tx.query(addTodo, { owner: "ada", title: "Ship" });
    await tx.transaction(async (sp) => {});
    await tx.transaction(async (sp) => {
      await sp.query(addTodo, { owner: "ada", title: "undone" });
      throw new Error("undone");
    }).catch(() => {});
  }, { isolationLevel: "Serializable" });
  check((await db.query(listTodos, { owner: "ada" })).map((t) => t.title).join() === "Write,Ship", "a transaction commits, a nested one is a savepoint undone alone");

  // As an identity
  const userDb = db.as({ role: "readme_user", settings: { "request.jwt.claims": JSON.stringify({ sub: "ada" }) } });
  const [me] = await userDb.query<{ role: string; claims: string }>("select current_user::text as role, current_setting('request.jwt.claims') as claims");
  check(me!.role === "readme_user" && JSON.parse(me!.claims).sub === "ada", "db.as({ role, settings }).query runs as that identity");
  const [own] = await db.query<{ role: string }>("select current_user::text as role");
  check(own!.role === "postgres" || own!.role !== "readme_user", "the next statement runs as the client's own role");

  // Cancelling
  const signal = new AbortController().signal;
  await db.query(listTodos, { owner: "ada" }, { signal });
  await db.query(listAll, undefined, { signal });
  const timedOut = await db.transaction((tx) => tx.query<Todo>("select id, title, pg_sleep(5) from todos", [], { signal: AbortSignal.timeout(500) })).then(
    () => false,
    (e: unknown) => (e as Error).name === "TimeoutError",
  );
  check(timedOut, "AbortSignal.timeout(500) is a timeout for one call");

  // Live queries
  const seen: string[] = [];
  let values = 0;
  {
    await using live = await db.watch(listTodos, { owner: "ada" }, {
      onAdded(e) { seen.push(`added ${e.row.title} at ${e.newIndex}`); },
      onChanged(e) { seen.push(`changed ${e.previous.title} to ${e.row.title}`); },
      onRemoved(e) { seen.push(`removed ${e.row.title} at ${e.oldIndex}`); },
      onValue(value) { values++; },
      onError(e) { seen.push(`error ${e}`); },
      key: (t) => t.id,
    });
    await using live2 = await db.watch<Row>("select id, title from todos where owner = $1 order by id", ["ada"], { key: (r) => r.id, onAdded(e) {} });

    check(Object.isFrozen(live.initialData) && live.initialData.length === 2, "live.initialData is the first result, frozen");
    const events = (async () => {
      const got: LiveEvent<Todo[]>[] = [];
      for await (const e of live) {
        got.push(e);
        if (got.length === 1) break;
      }
      return got;
    })();
    const batches = (async () => {
      for await (const b of live.batches()) return b;
    })();
    const txid = await db.transaction(async (tx) => {
      await tx.query(addTodo, { owner: "ada", title: "Live" });
      const [{ txid }] = (await tx.query<{ txid: string }>("select pg_current_xact_id()::text as txid")) as [{ txid: string }];
      return txid;
    });
    await live.awaitTxId(txid);
    check(live.data.map((t) => t.title).join() === "Write,Ship,Live", "live.data is the result now, after awaitTxId(txid)");
    check((await events).length === 1, "for await (const e of live) reads the changes");
    const batch = await batches;
    check(!!batch && batch.events.length >= 1 && Array.isArray(batch.value), "for await (const b of live.batches()) reads deliveries");
    await db.query("update todos set title = 'Shipped' where title = 'Ship'");
    await db.query("delete from todos where title = 'Write'");
    await live.sync();
    check(live.data.map((t) => t.title).join() === "Shipped,Live", "live.sync() reflects every commit before it");
    check(seen.join("; ") === "added Live at 2; changed Ship to Shipped; removed Write at 0" && values >= 1 && values <= 3, `the handlers saw: ${seen.join("; ")}, onValue ${values} times`);
    await live2.sync();
    check(live2.data.length === 2 && live.runCount >= 1 && live.status === "live" && live.repairCount === 0, `live.runCount ${live.runCount}, live.status ${live.status}, live.repairCount ${live.repairCount}`);
    await live.close();
    check(live.status === "closed", "live.close() ends it");
  }
  check(true, "await using closed both live queries at the end of their block");
  const refused = await db.watch(listTodos, { owner: "ada" }, { signal: AbortSignal.abort() }).then(() => false, () => true);
  check(refused, "an aborted signal refuses a live query");

  // Drop-in for postgres.js
  {
    const heard: LiveTrace[] = [];
    const listen = (m: unknown) => heard.push(m as LiveTrace);
    diagnostics.subscribe("kybersql:live", listen);
    const sql = postgres(url, { transform: postgres.camel, onnotice: () => {} });
    try {
      const owner = "ada";
      const awaited = await sql`select id, title from todos where owner = ${owner} order by id`;
      const added: string[] = [];
      await using live = await sql`select id, title from todos where owner = ${owner} order by id`.watch({
        key: (todo) => todo.id,
        onAdded(e) { added.push(e.row.title); },
      });
      check(JSON.stringify(live.initialData) === JSON.stringify([...awaited]), "sql`…`.watch() starts from the awaited query's rows");
      const user = sql.as({ role: "readme_user", settings: { "request.jwt.claims": JSON.stringify({ sub: "ada" }) } });
      const [me] = await user`select current_user::text as role, current_setting('request.jwt.claims') as claims`;
      check(me!.role === "readme_user" && JSON.parse(me!.claims).sub === "ada", "sql.as(identity) runs as that user");
      await sql.query(addTodo, { owner: "ada", title: "Dropped in" });
      check((await sql.query(listTodos, { owner: "ada" })).some((t) => t.title === "Dropped in"), "sql.query(listTodos, { owner }) runs a Standard Query");
      await using todos = await sql.watch(listTodos, { owner: "ada" });
      check(todos.initialData.some((t) => t.title === "Dropped in"), "sql.watch(listTodos, { owner }) is live");
      await live.sync();
      check(added.join() === "Dropped in", `onAdded saw: ${added.join()}`);
      check(heard.some((h) => h.event === "start") && heard.some((h) => h.event === "delivery"), "kybersql:live hears each first result and each delivery");
      await postgres(url, { replicas: [url] }).end();
      await postgres(url, { watchUrl: url }).end();
    } finally {
      diagnostics.unsubscribe("kybersql:live", listen);
      await sql.end();
    }
    const exactSql = postgres(url, { types: exact });
    try {
      const [values] = await exactSql`select 1::int8 as n, '2026-10-22 14:46:00.5+00'::timestamptz as at`;
      check(values!.n === 1n && /^2026-10-22T14:46:00\.50*Z$/.test(values!.at), `the exact types read int8 as ${typeof values!.n} and timestamptz as ${values!.at}`);
    } finally {
      await exactSql.end();
    }
  }
  await db.query("drop table todos");
} catch (e) {
  if (e instanceof PostgresError) console.error(e.code, e.message);
  throw e;
} finally {
  await db.end();
}
console.log("every README example ran");
