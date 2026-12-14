// kybersql's README examples, made whole and run against a server with kyber, from the packed package: type-checked in a fresh project, run as TypeScript by Node 24, and compiled for older Node.
//
//   DATABASE_URL=postgres://… node readme.ts
import diagnostics from "node:diagnostics_channel";
import postgres, { exact, type LiveEvent, type LiveTrace, Postgres, PostgresError, type StandardQueryV1 } from "kybersql";

type Todo = { id: number; title: string };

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

const cancelled = (e: unknown) => e instanceof PostgresError && e.code === "57014";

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

const heard: LiveTrace[] = [];
const listen = (m: unknown) => heard.push(m as LiveTrace);
diagnostics.subscribe("kybersql:live", listen);

const sql = postgres(url, { onnotice: () => {} });
try {
  await sql`drop table if exists todos`;
  await sql`create table todos (id serial primary key, owner text not null, title text not null)`;
  await sql`do $$ begin if not exists (select from pg_roles where rolname = 'readme_user') then create role readme_user; end if; end $$`;
  await sql`grant select, insert on todos to readme_user`;
  await sql`grant usage on sequence todos_id_seq to readme_user`;
  const owner = "ada";

  // The first example
  {
    await sql`insert into todos (owner, title) values (${owner}, 'Write')`;
    const todos = await sql`select id, title from todos where owner = ${owner} order by id`;
    const added: string[] = [];
    await using live = await sql`select id, title from todos where owner = ${owner} order by id`.watch({
      key: (todo) => todo.id,
      onAdded(e) { added.push(e.row.title); },
    });
    check(JSON.stringify(live.initialData) === JSON.stringify([...todos]), "sql`…`.watch() starts from the awaited query's rows");
    await sql`insert into todos (owner, title) values (${owner}, 'Ship')`;
    await live.sync();
    check(added.join() === "Ship", `onAdded saw: ${added.join()}`);
  }

  // What kybersql adds
  {
    const user = sql.as({ role: "readme_user", settings: { "request.jwt.claims": JSON.stringify({ sub: "ada" }) } });
    const [me] = await user`select current_user::text as role, current_setting('request.jwt.claims') as claims`;
    check(me!.role === "readme_user" && JSON.parse(me!.claims).sub === "ada", "sql.as(identity) runs as that user");
    const [own] = await sql`select current_user::text as role`;
    check(own!.role !== "readme_user", "the next statement runs as the client's own role");
    check((await sql.query(listTodos, { owner: "ada" })).length === 2, "sql.query(listTodos, { owner }) runs a Standard Query");
    await using todos = await sql.watch(listTodos, { owner: "ada" });
    check(todos.initialData.length === 2, "sql.watch(listTodos, { owner }) is live");
    const replicated = postgres(url, { replicas: [url], onnotice: () => {} });
    check((await replicated.query(listTodos, { owner: "ada" })).length === 2, "a client with replicas reads, on the primary where no replica can");
    await replicated.end();
    const standby = postgres(url, { watchUrl: url });
    {
      await using live = await standby.watch(listTodos, { owner: "ada" });
      check(live.initialData.length === 2, "a client with watchUrl runs live queries there");
    }
    await standby.end();
  }

  // Exact values
  {
    const exactSql = postgres(url, { types: exact });
    try {
      const [v] = await exactSql`select 1::int8 as n, '2026-10-22 14:46:00.5+00'::timestamptz as at, '2026-10-22 14:46'::timestamp as local, '2026-10-22'::date as day, '1 day 02:03:04.5'::interval as span, '\\x0102'::bytea as bytes`;
      check(v!.n === 1n, `int8 reads as ${typeof v!.n}`);
      check(/^2026-10-22T14:46:00\.50*Z$/.test(v!.at), `timestamptz reads as ${v!.at}`);
      check(v!.local === "2026-10-22T14:46:00" && v!.day === "2026-10-22", `timestamp reads as ${v!.local}, date as ${v!.day}`);
      check(v!.span === "P1DT2H3M4.5S", `interval reads as ${v!.span}`);
      check(v!.bytes instanceof Uint8Array && !Buffer.isBuffer(v!.bytes) && v!.bytes.length === 2, "bytea reads as a Uint8Array");
    } finally {
      await exactSql.end();
    }
  }

  // Tracing
  check(heard.some((h) => h.event === "start") && heard.some((h) => h.event === "delivery"), "kybersql:live hears each first result and each delivery");

  // Queries
  {
    const todos = await sql.query(listTodos, { owner: "ada" });
    check(todos.map((t) => t.title).join() === "Write,Ship", "sql.query(listTodos, { owner }) gives Todo[]");
    const one = await sql.query(getTodo, { id: todos[0]!.id });
    check(one?.title === "Write" && (await sql.query(getTodo, { id: 999 })) === null, "sql.query(getTodo, { id }) gives Todo | null");
    await sql.begin(async (tx) => {
      await tx.query(addTodo, { owner: "ada", title: "Test" });
    });
    check((await sql.query(listTodos, { owner: "ada" })).length === 3, "tx.query(addTodo, …) in sql.begin() commits with it");
  }

  // As an identity
  {
    const user = sql.as({ role: "readme_user", settings: { "request.jwt.claims": JSON.stringify({ sub: "ada" }) } });
    check((await user.query(listTodos, { owner })).length === 3, "user.query(listTodos, { owner }) runs as that user");
    const roles = await user.begin(async (tx) => {
      const [a] = await tx`select current_user::text as role`;
      const [b] = await tx.savepoint((sp) => sp`select current_user::text as role`);
      return [a!.role, b!.role];
    });
    check(roles.join() === "readme_user,readme_user", "every statement in user.begin() runs as that user, savepoints included");
    await using live = await user.watch(listTodos, { owner });
    check(live.initialData.length === 3, "user.watch(listTodos, { owner }) is live as that user");
  }

  // Prepared statements
  for (const options of [{ prepare: false }, { prepareWrites: false }]) {
    const other = postgres(url, options);
    await other`insert into todos (owner, title) values (${"bob"}, ${"Plan"})`;
    await other.end();
  }
  check((await sql`select count(*)::int as n from todos where owner = 'bob'`)[0]!.n === 2, "prepare: false and prepareWrites: false write as any client does");

  // Cancelling
  {
    const timedOut = await sql`select id, title, pg_sleep(5) from todos`.signal(AbortSignal.timeout(500)).then(() => false, cancelled);
    check(timedOut, "AbortSignal.timeout(500) is a timeout for one call");
    const signal = new AbortController().signal;
    await sql.query(listTodos, { owner: "ada" }, { signal });
    await sql.query(listAll, undefined, { signal });
    const isolated = postgres(url, { isolateCancels: true });
    const stopped = await isolated`select pg_sleep(5)`.signal(AbortSignal.timeout(500)).then(() => false, cancelled);
    check(stopped && (await isolated`select 1 as n`)[0]!.n === 1, "isolateCancels: true cancels on a connection of its own, and the client goes on");
    await isolated.end();
  }

  // Live queries
  {
    const todos = sql<Todo[]>`select id, title from todos where owner = ${owner} order by id`;
    const key = (row: Todo) => row.id;
    const snapshots: Todo[][] = [];
    await using live = await todos.watch({ key, onValue: (rows) => snapshots.push(rows) });
    const changes = live[Symbol.asyncIterator]();
    check(live.initialData[0]!.title === "Write", "watch() gives the first result");
    // The loop omits its seed. Wait for its start before writing the first change.
    let ready!: () => void;
    const started = new Promise<void>((resolve) => (ready = resolve));
    const onStart = (m: unknown) => { if ((m as LiveTrace).event === "start") ready(); };
    diagnostics.subscribe("kybersql:live", onStart);
    const first = (async () => {
      for await (const change of todos.changes({ key })) return change;
    })();
    await started;
    diagnostics.unsubscribe("kybersql:live", onStart);
    await sql`update todos set title = 'Draft' where title = 'Write'`;
    await live.sync();
    check(live.data[0]!.title === "Draft" && snapshots.map((r) => r[0]!.title).join() === "Draft", "onValue sees only changed results");
    check((await first)?.kind === "changed" && (await changes.next()).value.kind === "changed", "changes() and watch() see the same edit");
    await sql`update todos set title = 'Write' where title = 'Draft'`;
    await live.sync();
    check(live.data[0]!.title === "Write" && snapshots.length === 2, "leaving the changes() loop keeps the watch running");
  }
  {
    const seen: string[] = [];
    let values = 0;
    await using live = await sql.watch(listTodos, { owner: "ada" }, {
      onAdded(e) { seen.push(`added ${e.row.title} at ${e.newIndex}`); },
      onChanged(e) { seen.push(`changed ${e.previous.title} to ${e.row.title}`); },
      onRemoved(e) { seen.push(`removed ${e.row.title} at ${e.oldIndex}`); },
      onValue(value) { values++; },
      onError(e) { seen.push(`error ${e}`); },
      key: (t) => t.id,
    });
    await using live2 = await sql`select id, title from todos where owner = ${"ada"} order by id`.watch({ key: (r) => r.id, onAdded(e) {} });

    check(Object.isFrozen(live.initialData) && live.initialData.length === 3, "live.initialData is the first result, frozen");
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
    const txid = await sql.begin(async (tx) => {
      await tx.query(addTodo, { owner: "ada", title: "Live" });
      const [row] = await tx`select pg_current_xact_id()::text as txid`;
      return row!.txid as string;
    });
    await live.awaitTxId(txid);
    check(live.data.map((t) => t.title).join() === "Write,Ship,Test,Live", "live.data is the result now, after awaitTxId(txid)");
    check((await events).length === 1, "for await (const e of live) reads the changes");
    const batch = await batches;
    check(!!batch && batch.events.length >= 1 && Array.isArray(batch.value), "for await (const b of live.batches()) reads deliveries");
    await sql`update todos set title = 'Shipped' where title = 'Ship'`;
    await sql`delete from todos where title = 'Write'`;
    await live.sync();
    check(live.data.map((t) => t.title).join() === "Shipped,Test,Live", "live.sync() reflects every commit before it");
    check(seen.join("; ") === "added Live at 3; changed Ship to Shipped; removed Write at 0" && values >= 1 && values <= 3, `the handlers saw: ${seen.join("; ")}, onValue ${values} times`);
    await live2.sync();
    check(live2.data.length === 3 && live.runCount >= 1 && live.status === "live" && live.repairCount === 0, `live.runCount ${live.runCount}, live.status ${live.status}, live.repairCount ${live.repairCount}`);
    await live.close();
    check(live.status === "closed", "live.close() ends it");
  }
  const refused = await sql.watch(listTodos, { owner: "ada" }, { signal: AbortSignal.abort() }).then(() => false, () => true);
  check(refused, "an aborted signal refuses a live query");

  // The Postgres class
  {
    const db = new Postgres(url, { max: 10 });
    try {
      const rows = await db.query<{ n: bigint }>("select count(*) as n from todos where owner = $1", ["ada"]);
      check(rows[0]!.n === 3n, "the class's db.query(text, params) reads int8 as a BigInt");
      await db.transaction(async (tx) => {
        await tx.query(addTodo, { owner: "ada", title: "Old" });
      }, { isolationLevel: "Serializable" });
      await using live = await db.watch(listTodos, { owner: "ada" });
      check(live.initialData.some((t) => t.title === "Old"), "the class's db.transaction() and db.watch() still run");
      const [me] = await db.as({ role: "readme_user" }).query<{ role: string }>("select current_user::text as role");
      check(me!.role === "readme_user", "the class's db.as(identity) runs as that user");
    } finally {
      await db.end();
    }
  }
  await sql`drop table todos`;
} catch (e) {
  if (e instanceof PostgresError) console.error(e.code, e.message);
  throw e;
} finally {
  diagnostics.unsubscribe("kybersql:live", listen);
  await sql.end();
}
console.log("every README example ran");
