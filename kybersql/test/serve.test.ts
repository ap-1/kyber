// KyberAPI and its browser client, end to end: calls as the caller's role and claims,
// statuses a function chooses, live calls over a streamed response, tokens, uploads and types.
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, before, describe, test } from "node:test";
import { ApiError, connect, type Live } from "../src/browser.ts";
import postgres, { type Sql } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { type FunctionServer, serve } from "../src/serve.ts";
import { dropWithWorker, liveSkip, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const DB = "kyber_test_serve";
const SECRET = "a secret of the test's own, long enough for HS256";

type Todo = { id: string; owner: string; org: number; title: string; done: boolean; attachment: string | null };
type Api = {
  my_todos: { args: {}; result: Todo[]; live: true };
  org_todos: { args: { org: number }; result: { id: string | null; title: string | null; done: boolean | null }[]; live: true };
  add_todo: { args: { org: number; title: string; attachment?: string }; result: Todo | null; live: false };
  join_org: { args: { org: number }; result: null; live: false };
  leave_org: { args: { org: number }; result: null; live: false };
  todo_count: { args: {}; result: string | null; live: true };
  whoami: { args: {}; result: string | null; live: true };
  titles: { args: {}; result: (string | null)[]; live: true };
};

function sign(claims: Record<string, unknown>, secret = SECRET, alg = "HS256"): string {
  const part = (o: object) => Buffer.from(JSON.stringify(o)).toString("base64url");
  const body = `${part({ alg, typ: "JWT" })}.${part(claims)}`;
  return `${body}.${createHmac("sha256", secret).update(body).digest("base64url")}`;
}
const tokenOf = (sub: string, seconds = 3600) => sign({ sub, exp: Math.floor(Date.now() / 1000) + seconds });

/** Waits for a condition a live call reaches by itself. */
async function until(what: string, ok: () => boolean, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!ok()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(20);
  }
}

describe("KyberAPI", { skip, concurrency: false }, () => {
  let admin: Postgres;
  let db: Sql;
  let server: FunctionServer;
  let base: string;
  let uploads: string;
  const post = (name: string, body: unknown, token?: string) =>
    fetch(`${base}/rpc/${name}`, { method: "POST", headers: { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) }, body: JSON.stringify(body) });
  const as = (sub: string) => connect<Api>(base, { token: () => tokenOf(sub) });

  before(async () => {
    admin = new Postgres(url!, { max: 2 });
    await dropWithWorker(admin, DB);
    await admin.query(`create database ${DB}`);
    await admin.query(`
      do $$ begin
        if not exists (select from pg_roles where rolname = 'kyber_serve_anon') then create role kyber_serve_anon; end if;
        if not exists (select from pg_roles where rolname = 'kyber_serve_user') then create role kyber_serve_user; end if;
      end $$`);
    const dbUrl = Object.assign(new URL(url!), { pathname: `/${DB}` }).href;
    db = postgres(dbUrl, { max: 2, onnotice: () => {} });
    await db.unsafe(`
      create extension kyber;
      create schema api;
      create schema auth;
      grant usage on schema api, auth to kyber_serve_anon, kyber_serve_user;
      alter default privileges in schema api revoke execute on functions from public;

      create function auth.uid() returns text language sql stable
        return nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub';

      create table todos (
        id bigint generated always as identity primary key, owner text not null default auth.uid(), org int not null,
        title text not null unique, done boolean not null default false, attachment text);
      create table members (org int, user_id text, primary key (org, user_id));
      grant select, insert, update, delete on todos, members to kyber_serve_user;

      create function auth.require_member(o int) returns boolean language plpgsql stable as $f$
      begin
        if auth.uid() is null then raise exception 'Sign in first' using errcode = 'PT401'; end if;
        if not exists (select from members m where m.org = o and m.user_id = auth.uid()) then
          raise exception 'Not a member of org %', o using errcode = 'PT403';
        end if;
        return true;
      end $f$;

      create function api.my_todos() returns setof todos language sql stable
        begin atomic select * from todos where owner = auth.uid() order by id; end;
      comment on function api.my_todos() is 'The caller''s todos.';
      create function api.org_todos(org int) returns table (id bigint, title text, done boolean) language sql stable
        begin atomic select t.id, t.title, t.done from todos t where t.org = org_todos.org and auth.require_member(org_todos.org) order by t.id; end;
      create function api.add_todo(org int, title text, attachment text default null) returns todos language plpgsql as $f$
      declare r todos;
      begin
        perform auth.require_member(org);
        if attachment is not null and split_part(attachment, '/', 1) <> auth.uid() then
          raise exception 'Not your file' using errcode = 'PT403';
        end if;
        insert into todos (org, title, attachment) values (add_todo.org, add_todo.title, add_todo.attachment) returning * into r;
        return r;
      end $f$;
      create function api.join_org(org int) returns void language sql begin atomic insert into members values (org, auth.uid()); end;
      create function api.leave_org(org int) returns void language sql
        begin atomic delete from members m where m.org = leave_org.org and m.user_id = auth.uid(); end;
      create function api.todo_count() returns bigint language sql stable begin atomic select count(*) from todos where owner = auth.uid(); end;
      create function api.whoami() returns text language sql stable return auth.uid();
      create function api.titles() returns setof text language sql stable begin atomic select title from todos where owner = auth.uid() order by title; end;
      create function api.echo(x int) returns int language sql immutable return x;
      create function api.echo(x text) returns text language sql immutable return x;
      grant execute on all functions in schema api to kyber_serve_user;
      grant execute on function api.whoami() to kyber_serve_anon;
    `);
    uploads = mkdtempSync(join(tmpdir(), "kyber-serve-"));
    server = await serve({ url: dbUrl, schema: "api", auth: { app: { jwt: { secret: SECRET, role: "kyber_serve_user" } } }, anon: "kyber_serve_anon", uploads: { dir: uploads, maxBytes: 1024 } });
    base = await server.listen(0);
  });

  after(async () => {
    await server?.close();
    await db?.end();
    if (admin) {
      await dropWithWorker(admin, DB);
      await admin.end();
    }
    if (uploads) rmSync(uploads, { recursive: true, force: true });
  });

  test("a call runs its function as the caller's role, with the caller's claims", async () => {
    const ada = as("ada");
    await ada.join_org({ org: 1 });
    const todo = await ada.add_todo({ org: 1, title: "ship" });
    assert.deepEqual(todo, { id: todo!.id, owner: "ada", org: 1, title: "ship", done: false, attachment: null });
    assert.equal(typeof todo!.id, "string", "an int8 is its text");
    assert.deepEqual(await ada.my_todos(), [todo]);
    assert.deepEqual(await as("bo").my_todos(), [], "another caller's claims");
    assert.equal(await ada.whoami(), "ada");
    assert.equal(await ada.todo_count(), "1");
    assert.deepEqual(await ada.titles(), ["ship"]);
    assert.equal(await connect<Api>(base).whoami(), null, "no token: the anon role, with no claims");
  });

  test("the status is the one the function raises, or PostgREST's for the SQLSTATE", async () => {
    const status = async (p: Promise<unknown>) => {
      try {
        await p;
      } catch (e) {
        assert.ok(e instanceof ApiError);
        return [e.status, e.code];
      }
      return [200, ""];
    };
    const ada = as("ada");
    const bo = as("bo");
    assert.deepEqual(await status(bo.org_todos({ org: 1 })), [403, "PT403"], "a reusable check that raises");
    assert.deepEqual(await status(bo.add_todo({ org: 1, title: "x" })), [403, "PT403"], "the same check, from another function");
    assert.deepEqual(await status(connect<Api>(base).my_todos()), [401, "42501"], "no EXECUTE, and no token");
    assert.deepEqual(await status(ada.join_org({ org: 1 })), [409, "23505"], "a unique violation");
    assert.deepEqual(await status(ada.add_todo({ org: 1, title: "ship" })), [409, "23505"]);
    assert.deepEqual(await status(ada.add_todo({ org: "one" as never, title: "x" })), [400, "22P02"], "a value its type refuses");
    assert.deepEqual(await status(ada.add_todo({ org: 1 } as never)), [400, "KY400"], "a missing argument");
    assert.deepEqual(await status(ada.add_todo({ org: 1, title: "x", nope: 1 } as never)), [400, "KY400"], "an argument it does not have");
    const missing = await post("nope", {}, tokenOf("ada"));
    assert.equal(missing.status, 404);
    const overloaded = (await (await post("echo", { x: 1 })).json()) as { message: string };
    assert.match(overloaded.message, /overloaded/);
  });

  test("a token that does not verify is 401, and so is one that has expired or has no exp", async () => {
    const exp = Math.floor(Date.now() / 1000) + 60;
    for (const token of [sign({ sub: "ada", exp }, "another secret, just as long as the first"), sign({ sub: "ada", exp: 1 }), sign({ sub: "ada" }), `${Buffer.from('{"alg":"none"}').toString("base64url")}.${Buffer.from(JSON.stringify({ sub: "ada", exp })).toString("base64url")}.`]) {
      const res = await post("whoami", {}, token);
      assert.equal(res.status, 401, token);
      assert.equal(((await res.json()) as { code: string }).code, "KY401");
    }
  });

  test("a live call delivers its result, then each change, as the caller", async () => {
    const ada = as("ada");
    const values: Todo[][] = [];
    await using live = await ada.my_todos.watch({}, { onValue: (v) => values.push(v) });
    assert.equal(live.status, "live");
    assert.deepEqual(
      live.data.map((t) => t.title),
      ["ship"],
    );
    const first = live.data[0];
    await ada.add_todo({ org: 1, title: "test" });
    await until("the added todo", () => live.data.length === 2);
    assert.deepEqual(
      live.data.map((t) => t.title),
      ["ship", "test"],
    );
    assert.equal(live.data[0], first, "an unchanged row is the same object");
    await db.unsafe("update todos set done = true where title = 'ship'");
    await until("the change", () => live.data[0]!.done);
    await as("bo").join_org({ org: 1 });
    await as("bo").add_todo({ org: 1, title: "bo's" });
    await sleep(200);
    assert.equal(live.data.length, 2, "another caller's row is not in it");
    assert.ok(values.length >= 2);
    await using count = await ada.todo_count.watch();
    assert.equal(count.data, "2");
    await ada.add_todo({ org: 1, title: "third" });
    await until("the count", () => count.data === "3");
  });

  test("a client that leaves ends its live call's query on the server", async () => {
    const subscriptions = async () => (JSON.parse((await db.unsafe("select kyber.server() as s"))[0]!.s as string) as { subscriptions: number }).subscriptions;
    const none = async (what: string) => {
      const deadline = Date.now() + 10_000;
      while ((await subscriptions()) > 0) {
        assert.ok(Date.now() < deadline, what);
        await sleep(50);
      }
    };
    await none("a live call closed in an earlier test outlived its client");
    const live = await as("ada").whoami.watch();
    assert.equal(await subscriptions(), 1);
    live.close();
    await none("the live query outlived its client");
  });

  test("a live call of a VOLATILE function is refused with 405", async () => {
    const res = await fetch(`${base}/rpc/join_org`, { method: "POST", headers: { accept: "text/event-stream", authorization: `Bearer ${tokenOf("ada")}` }, body: '{"org":2}' });
    assert.equal(res.status, 405);
  });

  test("a live call ends with the status its function raises once the caller loses access", async () => {
    const cy = as("cy");
    await cy.join_org({ org: 1 });
    const errors: ApiError[] = [];
    const live: Live<unknown> = await cy.org_todos.watch({ org: 1 }, { onError: (e) => errors.push(e) });
    assert.ok((live.data as unknown[]).length >= 3);
    await cy.leave_org({ org: 1 });
    await until("the error", () => errors.length === 1);
    assert.equal(errors[0]!.status, 403);
    assert.equal(live.status, "error");
  });

  test("a live stream ends when its token does, and the client reconnects with a fresh one", async () => {
    let tokens = 0;
    const api = connect<Api>(base, { token: () => (++tokens === 1 ? tokenOf("ada", 1) : tokenOf("ada")) });
    const statuses: string[] = [];
    await using live = await api.my_todos.watch({}, { onStatus: (s) => statuses.push(s) });
    await until("the reconnect", () => statuses.includes("connecting") && live.status === "live", 15_000);
    assert.ok(tokens >= 2);
    await as("ada").add_todo({ org: 1, title: "after the token" });
    await until("a change after it", () => live.data.some((t) => t.title === "after the token"));
  });

  test("an upload is kept under its uploader, and a function decides what its key may be used for", async () => {
    const ada = as("ada");
    const file = await ada.$upload(new Blob(["hello"], { type: "text/plain" }), "a.txt");
    assert.match(file.key, /^ada\/[0-9a-f-]{36}$/);
    assert.deepEqual({ size: file.size, type: file.type, name: file.name }, { size: 5, type: "text/plain", name: "a.txt" });
    const res = await fetch(`${base}${file.url}`);
    assert.equal(res.headers.get("content-type"), "text/plain");
    assert.equal(await res.text(), "hello");
    const todo = await ada.add_todo({ org: 1, title: "with a file", attachment: file.key });
    assert.equal(todo!.attachment, file.key);
    await assert.rejects(as("bo").add_todo({ org: 1, title: "not mine", attachment: file.key }), (e) => e instanceof ApiError && e.status === 403);
    await assert.rejects(connect<Api>(base).$upload(new Blob(["x"])), (e) => e instanceof ApiError && e.status === 401);
    await assert.rejects(ada.$upload(new Blob([new Uint8Array(2048)])), (e) => e instanceof ApiError && e.status === 413);
  });

  test("the server serves its functions' types, and reads them again on NOTIFY", async () => {
    const types = await (await fetch(`${base}/api.d.ts`)).text();
    assert.ok(types.includes("  /** The caller's todos. */\n  my_todos: { args: { }; result: { id: string; owner: string; org: number; title: string; done: boolean; attachment: string | null }[]; live: true };"), types);
    assert.ok(types.includes("org_todos: { args: { org: number }; result: { id: string | null; title: string | null; done: boolean | null }[]; live: true };"), types);
    assert.ok(types.includes("add_todo: { args: { org: number; title: string; attachment?: string }; result: { id: string; owner: string; org: number; title: string; done: boolean; attachment: string | null } | null; live: false };"), types);
    assert.ok(types.includes("titles: { args: { }; result: (string | null)[]; live: true };"), types);
    assert.ok(!types.includes("echo"), "an overloaded function is not served");
    await db.unsafe("create function api.hello() returns text language sql immutable return 'hi'; grant execute on function api.hello() to kyber_serve_user");
    await db.unsafe("notify kyber_serve, 'reload'");
    await until("the reload", () => server.catalog.functions.has("hello"));
    assert.equal(await (await post("hello", {}, tokenOf("ada"))).json(), "hi");
  });
});
