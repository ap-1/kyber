// The clock and random() read where the executor does not look: a PL/pgSQL simple expression, a literal the parser turns into a time, a SQL function's inlined body. Each is refused with its reason, since no commit could say when its result changes, and what only reads tables goes on. So is what says which session runs the query, which is the worker's and no client's. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, Reader, sameAsRun } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const name = "kyber_test_clock";

const pl = (f: string, body: string, volatility = "stable", returns = "timestamptz") => `create or replace function ${f}() returns ${returns} language plpgsql ${volatility} as $f$ ${body} $f$`;
const sql_ = (f: string, body: string, returns = "timestamptz") => `create or replace function ${f}() returns ${returns} language sql stable as $f$ ${body} $f$`;

/** A name, what the statement needs made first, the statement, and what the refusal says. */
const refused: [string, string[], string, RegExp, string[]?][] = [
  // As the review's probes ran them: in the statement itself.
  ["now()", [], "select id, now() t from z", /now\(\)/],
  ["CURRENT_TIMESTAMP", [], "select id, current_timestamp t from z", /clock/],
  ["CURRENT_DATE", [], "select id, current_date t from z", /clock/],
  ["LOCALTIME", [], "select id, localtime t from z", /clock/],
  ["statement_timestamp()", [], "select statement_timestamp() t from z", /statement_timestamp\(\)/],
  ["clock_timestamp()", [], "select clock_timestamp() t from z", /clock_timestamp\(\)/],
  ["transaction_timestamp()", [], "select transaction_timestamp() t from z", /transaction_timestamp\(\)/],
  ["timeofday()", [], "select timeofday() t from z", /timeofday\(\)/],
  ["age(ts), the clock in a built-in's SQL body", [], "select age(ts) t from z", /clock/],
  ["a window from now()", [], "select id from z where ts > now() - interval '1 day'", /now\(\)/],
  ["date_trunc of now()", [], "select date_trunc('day', now()) t from z", /now\(\)/],
  ["extract from now()", [], "select extract(epoch from now()) t from z", /now\(\)/],
  ["random()", [], "select random() t from z", /random\(\)/],
  ["gen_random_uuid()", [], "select gen_random_uuid() t from z", /gen_random_uuid\(\)/],
  ["pg_backend_pid()", [], "select pg_backend_pid() t from z", /pg_backend_pid\(\)/],
  ["txid_current()", [], "select txid_current() t from z", /txid_current\(\)/],
  ["pg_current_snapshot()", [], "select pg_current_snapshot() t from z", /pg_current_snapshot\(\)/],
  ["a view of now()", ["create or replace view vz as select id, now() t from z"], "select * from vz", /now\(\)/],
  ["a SQL function of now()", [sql_("fsql", "select now()")], "select fsql() t from z", /now\(\)/],
  // A PL/pgSQL simple expression, which PL/pgSQL evaluates with no executor.
  ["PL/pgSQL, stable, return now()", [pl("fpl", "begin return now(); end")], "select fpl() t from z", /calls now\(\).*in PL\/pgSQL function fpl\(\)/],
  ["PL/pgSQL, volatile, return now()", [pl("fplv", "begin return now(); end", "volatile")], "select fplv() t from z", /now\(\).*fplv\(\)/],
  ["PL/pgSQL, random()", [pl("fplr", "begin return floor(random() * 1000); end", "volatile", "int")], "select fplr() t from z", /random\(\).*fplr\(\)/],
  ["PL/pgSQL, an assignment", [pl("fpla", "declare v timestamptz; begin v := clock_timestamp(); return v; end")], "select fpla() t from z", /clock_timestamp\(\).*fpla\(\)/],
  ["PL/pgSQL, a condition", [pl("fplc", "begin if now() > '2000-01-01' then return null; end if; return null; end")], "select fplc() t from z", /now\(\).*fplc\(\)/],
  ["PL/pgSQL, CURRENT_TIMESTAMP", [pl("fpls", "begin return current_timestamp; end")], "select fpls() t from z", /clock.*fpls\(\)/],
  ["PL/pgSQL, CURRENT_DATE", [pl("fpld", "begin return current_date; end", "stable", "date")], "select fpld() t from z", /clock.*fpld\(\)/],
  ["PL/pgSQL, SELECT INTO", [pl("fplsi", "declare v timestamptz; begin select now() into v; return v; end")], "select fplsi() t from z", /now\(\)/],
  ["PL/pgSQL, EXECUTE", [pl("fple", "declare v timestamptz; begin execute 'select now()' into v; return v; end")], "select fple() t from z", /now\(\)/],
  ["PL/pgSQL calling PL/pgSQL", [pl("fin", "begin return now(); end"), pl("fout", "begin return fin(); end")], "select fout() t from z", /now\(\).*fin\(\)/],
  ["PL/pgSQL calling a SQL function that inlines", [sql_("fsi", "select now()"), pl("fplsql", "begin return fsi(); end")], "select fplsql() t from z", /now\(\)/],
  ["PL/pgSQL marked immutable, folded as it plans", [pl("fimm", "begin return now(); end", "immutable")], "select fimm() t from z", /now\(\)/],
  ["PL/pgSQL in a row-level security policy", [pl("fpol", "begin return now() > '2000-01-01'; end", "stable", "boolean"), "create table zp (id int primary key)", "insert into zp values (1)", "alter table zp enable row level security", "alter table zp force row level security", "create policy p on zp using (fpol())", "grant select on zp to kyberclock_r"], "select id from zp", /now\(\).*fpol\(\)/, ["kyberclock_r"]],
  // What says which session runs the query: a live query runs in the server's worker, on no client's connection, and reads null or the worker's own values there.
  ["inet_client_addr()", [], "select inet_client_addr()::text t from z", /inet_client_addr\(\), which describes the session/],
  ["inet_server_port()", [], "select inet_server_port() t from z", /inet_server_port\(\)/],
  ["pg_settings", [], "select setting t from pg_settings where name = 'work_mem'", /pg_show_all_settings\(\)/],
  ["current_setting() of the worker's own name", [], "select current_setting('application_name') t from z", /setting application_name, which the server's worker/],
  ["current_setting() of a setting the worker holds, in capitals", [], "select current_setting('Lock_Timeout', true) t from z", /setting Lock_Timeout/],
  ["current_setting() of a name the query computes", ["create table if not exists zn (id int primary key, n text not null)", "insert into zn values (1, 'app.x') on conflict do nothing"], "select current_setting(n, true) t from zn order by id", /name it computes/],
  ["PL/pgSQL, current_setting()", [pl("fset", "begin return current_setting('transaction_isolation'); end", "stable", "text")], "select fset() t from z", /setting transaction_isolation.*fset\(\)/],
  ["session_user", [], "select session_user::text t from z", /session_user\(\), which describes the session/],
  ["the session's cursors", [], "select count(*)::int4 t from pg_cursors", /pg_cursor\(\)/],
  ["the session's prepared statements", [], "select count(*)::int4 t from pg_prepared_statements", /pg_prepared_statement\(\)/],
  ["the session's channels", [], "select count(*)::int4 t from pg_listening_channels()", /pg_listening_channels\(\)/],
  ["current_setting() of role", [], "select current_setting('role') t from z", /setting role/],
  ["a row-level security policy on inet_client_addr()", ["create table if not exists zi (id int primary key)", "insert into zi values (1) on conflict do nothing", "alter table zi enable row level security", "alter table zi force row level security", "drop policy if exists p on zi", "create policy p on zi using (inet_client_addr() is null)", "grant select on zi to kyberclock_r"], "select id from zi", /inet_client_addr\(\)/, ["kyberclock_r"]],
  // Literals, which the parser has made a constant by the time anything plans them.
  ["'now'::timestamptz", [], "select 'now'::timestamptz t from z", /literal 'now'/],
  ["'today'::date", [], "select 'today'::date t from z", /literal 'today'/],
  ["'tomorrow'::timestamp", [], "select 'tomorrow'::timestamp t from z", /literal 'tomorrow'/],
  ["'yesterday' cast by name", [], "select date 'yesterday' t from z", /literal 'yesterday'/],
  ["'now'::time", [], "select 'now'::time t from z", /literal 'now'/],
  ["'NOW', in capitals", [], "select 'NOW'::timestamptz t from z", /literal 'NOW'/],
  ["'today 12:00'", [], "select 'today 12:00'::timestamptz t from z", /literal 'today 12:00'/],
  ["a literal coerced by what it is compared with", [], "select id from z where ts < 'now'", /literal 'now'/],
  ["a literal in a dollar quote", [], "select $x$now$x$::timestamptz t from z", /literal 'now'/],
  ["an array of them", [], "select '{now,today}'::timestamptz[] t from z", /literal/],
  ["a range to one", [], "select '[2000-01-01,now)'::tstzrange t from z", /literal/],
  ["a domain over a date", ["create domain dd as date"], "select 'today'::dd t from z", /literal 'today'/],
  ["in a subquery", [], "select (select 'now'::timestamptz) t from z", /literal 'now'/],
  ["a text literal cast at each run", [], "select 'now'::text::timestamptz t from z", /literal 'now'/],
  ["a composite's date", ["create type comp as (d date, n int)"], "select '(today,1)'::comp t from z", /literal/],
  ["date_in() by name", [], "select date_in('now'::cstring) t from z", /date_in\(\)/],
  ["a PL/pgSQL default that is only the word", [pl("fdflt", "declare v timestamptz := 'now'; begin return v; end")], "select fdflt() t from z", /literal 'now'.*fdflt\(\)/],
  ["a PL/pgSQL RETURN that is only the word", [pl("fret", "begin return 'now'; end")], "select fret() t from z", /literal 'now'.*fret\(\)/],
  ["a literal in PL/pgSQL", [pl("flit", "begin return 'now'::timestamptz; end")], "select flit() t from z", /literal 'now'.*flit\(\)/],
  ["a literal assigned in PL/pgSQL", [pl("flita", "declare v timestamptz; begin v := 'now'; return v; end")], "select flita() t from z", /literal 'now'/],
  ["a literal in a SQL function that inlines", [sql_("fsl", "select 'now'::timestamptz")], "select fsl() t from z", /fsl\(\).*literal 'now'/],
  ["a literal in a SQL function a SQL function calls", [sql_("fsl2", "select 'today'::date", "date"), sql_("fsl1", "select fsl2()", "date")], "select fsl1() t from z", /fsl2\(\).*literal 'today'/],
  ["a literal in a set-returning SQL function", ["create or replace function fsrf() returns setof timestamptz language sql stable as $f$ select 'now'::timestamptz $f$"], "select * from fsrf()", /literal 'now'/],
  // The word where no literal shows it: the cast stays in the plan, and reads its text as the time of each run.
  ["a function's result the planner folds to the word", [], "select upper('now')::timestamptz t from z", /text 'NOW'/],
  ["a name cast at each run", [], "select 'now'::name::timestamptz t from z", /text 'now'/],
  ["a JSON field of a constant", [], `select ('{"d":"now"}'::jsonb->>'d')::timestamptz t from z`, /text 'now'/],
  ["the word put together by an operator", [], "select ('n' || 'ow')::timestamptz t from z", /text 'now'/],
  ["what a subquery returns", [], "select (select 'now')::timestamptz t from z", /subquery returns.*text 'now'/],
  ["an array of texts cast at each run", [], "select '{today}'::text[]::date[] t from z", /text '\{today\}'/],
  ["one arm of a CASE", [], "select (case when id = 1 then 'tomorrow' else '2020-01-01' end)::date t from z", /text 'tomorrow'/],
  ["a COALESCE's fallback", [], "select coalesce(nullif(label, 'x'), 'yesterday')::date t from z", /text 'yesterday'/],
  ["a stable function given only constants", [], "select format('%s', 'now')::timestamptz t from z", /text 'now'/],
  ["an enum's label", ["create type whens as enum ('now', 'later')"], "select 'now'::whens::text::timestamptz t from z", /text 'now'/],
  // The transaction counter, which every transaction moves and no commit says of the row.
  ["age() of a row's xmin", [], "select id, age(xmin) a from z", /age\(\)/],
  ["mxid_age() of a row's xmax", [], "select id, mxid_age(xmax) a from z", /mxid_age\(\)/],
];

/** What must go on: the same shapes with no clock in them. */
const kept: [string, string[], string, string][] = [
  ["PL/pgSQL that only reads tables", [pl("fread", "declare v int; begin select count(*) into v from z; return v + 1; end", "stable", "int")], "select fread() t from z", "update z set n = n + 1 where id = 2"],
  ["PL/pgSQL with a simple expression and no clock", [pl("fsimple", "declare v int := 1; begin v := v + 41; return v * 1; end", "stable", "int")], "select fsimple() t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["PL/pgSQL with the clock in a branch not taken", [pl("fbranch", "begin if false then return now(); end if; return null; end")], "select fbranch() t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["the clock caught by PL/pgSQL's own handler, so nothing read it", [pl("fcatch", "begin return now(); exception when feature_not_supported then return null; end")], "select fcatch() t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a text column compared with 'now'", [], "select id from z where label = 'now'", "update z set label = 'now' where id = 2"],
  ["the text 'today' as a value", [], "select 'today' t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a time that is a date", [], "select id from z where ts > '2000-01-01'::timestamptz and id = 1", "update z set n = n + 1 where id = 1"],
  ["'epoch' and 'infinity', which do not move", [], "select 'epoch'::timestamptz e, 'infinity'::date i, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a PL/pgSQL expression that is a string and no date's word", [pl("flab", "declare v text := 'nowhere'; begin return v; end", "stable", "text")], "select flab() t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a word in a SQL function's text that is no date", [sql_("flabel", "select 'now open'", "text")], "select flabel() t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a view that stored 'now' as it was made, whose value does not move", ["create or replace view vfix as select id, n, 'now'::timestamptz t from z where id = 1"], "select n, t from vfix", "update z set n = n + 1 where id = 1"],
  ["a BEGIN ATOMIC body, parsed as it was made", ["create or replace function fatomic() returns timestamptz language sql stable begin atomic select 'now'::timestamptz; end"], "select fatomic() t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a text that is a date, cast at each run", [], "select '2020-01-01'::text::timestamptz t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a row's field named for a day, cast at each run", ["alter table z add column if not exists doc jsonb not null default '{\"today\": \"2020-01-01\"}'"], "select (doc->>'today')::date t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["a subquery's date cast at each run, with no word in the statement", [], "select (select '2020-01-01')::timestamptz t, n from z where id = 1 and label <> 'now open'", "update z set n = n + 1 where id = 1"],
  ["current_setting() of a placeholder setting", [], "select coalesce(current_setting('app.who', true), '') t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
  ["current_setting() of a setting the worker takes from its client", [], "select current_setting('search_path') t, n from z where id = 1", "update z set n = n + 1 where id = 1"],
];

describe("the clock where the executor does not look", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 4 });
  before(async () => {
    await dropWithWorker(admin, name);
    await admin.query(`create database ${name} template template0`);
    await admin.query("drop role if exists kyberclock_r");
    await admin.query("create role kyberclock_r");
    await sql.query("create extension kyber");
    await sql.query("create table z (id int primary key, ts timestamptz not null default '2020-01-01', n int not null default 0, label text not null default 'x')");
    await sql.query("insert into z (id) values (1), (2)");
    await sql.query("grant select on z to kyberclock_r");
  });
  after(async () => {
    try {
      await sql.end();
      await dropWithWorker(admin, name);
      await admin.query("drop role if exists kyberclock_r");
    } finally {
      await admin.end();
    }
  });

  for (const [title, setup, text, reason, role] of refused) {
    test(`refused: ${title}`, async () => {
      for (const s of setup) await sql.query(s);
      const on = role ? sql.as({ role: role[0]! }) : sql;
      await assert.rejects(on.watch(text), (e) => e instanceof LiveError && e.code === "0A000" && reason.test(e.message), text);
    });
  }

  for (const [title, setup, text, write] of kept) {
    test(`kept: ${title}`, async () => {
      for (const s of setup) await sql.query(s);
      const live = await sql.watch<Record<string, unknown>>(text);
      try {
        const fresh = async () => [...(await sql.query<Record<string, unknown>>(text))];
        await sql.query(write);
        await live.sync();
        if (!/fcatch|vfix|fatomic/.test(text)) assert.deepEqual(live.data, await fresh());
        else assert.equal(live.status, "live");
      } finally {
        await live.close();
      }
    });
  }

  test("a parameter that is a date's word is refused; one that is a date, and a text one, are not", async () => {
    for (const value of ["now", "today", " Tomorrow "]) await assert.rejects(sql.watch("select id from z where ts < $1", [value]), (e) => e instanceof LiveError && /parameter \$1/.test(e.message), value);
    await assert.rejects(sql.watch("select id from z where ts = any($1::timestamptz[])", ["{now}"]), (e) => e instanceof LiveError && /parameter \$1/.test(e.message));
    const date = await sql.watch("select id from z where ts < $1 order by id", ["2030-01-01"]);
    assert.equal(date.data.length, 2);
    await date.close();
    const word = await sql.watch("select id from z where label = $1 order by id", ["now"]);
    await sameAsRun(word.data, sql, "select id from z where label = $1 order by id", ["now"]);
    await word.close();
  });

  test("a text parameter the statement casts to a time at each run is refused when it is a date's word, under a custom plan and a generic one", async () => {
    const text = "select id from z where ts < $1::text::timestamptz order by id";
    // A custom plan folds the parameter to a constant, which the plan walk reads; a generic one keeps it, and its value is read as the run starts.
    await assert.rejects(sql.watch(text, ["now"]), (e) => e instanceof LiveError && /text 'now'/.test(e.message));
    const generic = sql.as({ settings: { plan_cache_mode: "force_generic_plan" } });
    for (const value of ["now", "Today", "tomorrow 12:00"]) await assert.rejects(generic.watch(text, [value]), (e) => e instanceof LiveError && /parameter \$1/.test(e.message), value);
    await assert.rejects(generic.watch("select id from z where ts < upper($1)::timestamptz order by id", ["now"]), (e) => e instanceof LiveError && /parameter \$1/.test(e.message));
    for (const on of [sql, generic]) {
      const date = await on.watch<{ id: number }>(text, ["2030-01-01"]);
      assert.equal(date.data.length, 2);
      await sql.query("update z set ts = '2040-01-01' where id = 2");
      await date.sync();
      assert.deepEqual(date.data, [{ id: 1 }]);
      await sql.query("update z set ts = '2020-01-01' where id = 2");
      await date.close();
    }
  });

  test("the clock in a branch a write leads to ends the query when it runs", async () => {
    await sql.query(pl("flater", "begin if (select n from z where id = 2) > 1000 then return now(); end if; return null; end"));
    const live = new Reader(await sql.watch<{ t: unknown }>("select flater() t, n from z where id = 2"));
    await live.next();
    await sql.query("update z set n = 2000 where id = 2");
    await assert.rejects(async () => { for (;;) await live.next(); }, (e) => e instanceof LiveError && /now\(\).*flater\(\)/.test((e as Error).message));
    await sql.query("update z set n = 0 where id = 2");
  });

  test("a function replaced to read the clock ends the query, with no write", async () => {
    await sql.query(pl("freplace", "begin return null; end"));
    const live = new Reader(await sql.watch<{ t: unknown }>("select freplace() t, n from z where id = 1"));
    await live.next();
    await sql.query(pl("freplace", "begin return now(); end"));
    await assert.rejects(async () => { for (;;) await live.next(); }, (e) => e instanceof LiveError && /now\(\).*freplace\(\)/.test((e as Error).message));
  });

  test("a second query of a function refused once is refused too: no plan of it is kept", async () => {
    await sql.query(pl("ftwice", "begin return now(); end"));
    for (const text of ["select ftwice() t from z", "select ftwice() t, n from z"]) await assert.rejects(sql.watch(text), (e) => e instanceof LiveError && /ftwice\(\)/.test((e as Error).message), text);
  });
});
