// Catalog changes under a live query inside the server, with no row written: each must leave the result equal to a fresh run of its statement once sync() says it caught up, and DDL nothing depends on must rerun nothing. Needs kyber preloaded.
import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { LiveError } from "../src/index.ts";
import { Postgres } from "./reference/index.ts";
import { dropWithWorker, liveSkip, onRing, Reader, sleep } from "./helpers.ts";

const url = process.env.KYBER_TEST_PG;
const skip = await liveSkip(url);
const name = "kyber_test_catalog";
// Roles are the cluster's: these names are this file's alone, and go with it.
const role = (s: string) => `kybercat_${s}`;
const R = role("r");

/** A table of three rows, whose `n` a test writes to make a query run again without changing its result. */
const table = (t: string) => `create table ${t} (id int primary key, owner int not null default 1, n int not null default 0); insert into ${t} (id) select generate_series(1, 3); grant select on ${t} to ${R}`;

type Case = {
  name: string;
  setup: string;
  text: string;
  params?: string[];
  settings?: Record<string, string>;
  /** Run by the superuser when not as this file's role. */
  superuser?: boolean;
  /** The table a write reaches the query through. */
  touch?: string;
  /** The first server_version_num that has what it changes. */
  since?: number;
  /** Each fresh run on a connection of its own: a session that ran the statement before keeps the plan PL/pgSQL made of a function's expression. */
  session?: boolean;
  change: string;
};

/** Runs several statements, split on the semicolons outside dollar quotes. */
const run = async (on: { query(text: string): PromiseLike<unknown> }, statements: string) => {
  for (const s of statements.split(/;\s*(?=(?:[^$]|\$(?!\$))*(?:\$\$(?:[^$]|\$(?!\$))*\$\$(?:[^$]|\$(?!\$))*)*$)/)) if (s.trim()) await on.query(s);
};

const fn = (f: string, body: string) => `create or replace function ${f}(int) returns boolean language plpgsql stable as $$ begin return ${body}; end $$`;
const sqlfn = (f: string, body: string) => `create or replace function ${f}(int) returns boolean language sql stable as $$ select ${body} $$`;
const list = (t: string, where = "") => `select id from ${t} ${where} order by id`;
/** A function whose body alone holds a type: in a variable it declares, or an expression of its own. */
const held = (f: string, declare: string, body: string) => `create function ${f}(i int) returns text language plpgsql stable as $$ ${declare ? `declare ${declare};` : ""} begin ${body}; end $$`;

const cases: Case[] = [
  // Functions: no relation's invalidation speaks for them.
  { name: "a PL/pgSQL function in the statement replaced", setup: `${table("f1")}; ${fn("f1v", "true")}`, text: list("f1", "where f1v(id)"), change: fn("f1v", "false") },
  { name: "an inlined SQL function replaced", setup: `${table("f2")}; ${sqlfn("f2v", "true")}`, text: list("f2", "where f2v(id)"), change: sqlfn("f2v", "false") },
  { name: "a function only a function's simple expression calls replaced", setup: `${table("f3")}; ${fn("f3i", "true")}; ${fn("f3o", "f3i($1)")}`, text: list("f3", "where f3o(id)"), change: fn("f3i", "false") },
  { name: "an immutable function folded into the plan replaced", setup: `${table("f4")}; create function f4c() returns int language plpgsql immutable as $$ begin return 1; end $$`, text: list("f4", "where id = f4c()"), change: `create or replace function f4c() returns int language plpgsql immutable as $$ begin return 2; end $$` },
  { name: "a function in a row-level security policy replaced", setup: `${table("f5")}; ${fn("f5v", "true")}; alter table f5 enable row level security; create policy p on f5 to ${R} using (f5v(id))`, text: list("f5"), change: fn("f5v", "false") },
  { name: "a function in a view's body replaced", setup: `${table("f6")}; ${fn("f6v", "true")}; create view f6w as select id from f6 where f6v(id); grant select on f6w to ${R}`, text: list("f6w"), touch: "f6", change: fn("f6v", "false") },
  { name: "a function dropped", setup: `${table("f7")}; ${fn("f7v", "true")}`, text: list("f7", "where f7v(id)"), change: `drop function f7v(int)` },
  { name: "an aggregate's transition function replaced", setup: `${table("f8")}; create function f8s(int, int) returns int language plpgsql immutable as $$ begin return coalesce($1, 0) + $2; end $$; create aggregate f8a(int) (sfunc = f8s, stype = int)`, text: `select f8a(id) as total from f8`, change: `create or replace function f8s(int, int) returns int language plpgsql immutable as $$ begin return coalesce($1, 0) + 10 * $2; end $$` },
  { name: "execute on a function revoked", setup: `${table("f9")}; ${fn("f9v", "true")}`, text: list("f9", "where f9v(id)"), change: `revoke execute on function f9v(int) from public` },
  { name: "a function made security definer", setup: `${table("f10")}; create function f10w() returns text language sql stable as $$ select current_user::text $$`, text: `select f10w() as who, id from f10 order by id`, change: `alter function f10w() security definer` },
  { name: "a new overload a fresh parse prefers", setup: `${table("f11")}; create function f11o(bigint) returns text language sql immutable as $$ select 'big' $$`, text: `select f11o(id) as which, id from f11 order by id`, change: `create function f11o(int) returns text language sql immutable as $$ select 'int' $$` },
  // What a parse chose, and what the plan cache keeps.
  { name: "a new operator a fresh parse prefers", setup: `${table("o1")}; create function o1f(bigint, int) returns text language sql immutable as $$ select 'big' $$; create function o1g(int, int) returns text language sql immutable as $$ select 'int' $$; create operator ### (function = o1f, leftarg = bigint, rightarg = int)`, text: `select id ### 1 as which, id from o1 order by id`, change: `create operator ### (function = o1g, leftarg = int, rightarg = int)` },
  { name: "a cast given another function", setup: `${table("c1")}; create type c1w as (x int); create function c1a(c1w) returns text language sql immutable as $$ select 'a' $$; create function c1b(c1w) returns text language sql immutable as $$ select 'b' $$; create cast (c1w as text) with function c1a(c1w)`, text: `select row(id)::c1w::text as v, id from c1 order by id`, change: `drop cast (c1w as text); create cast (c1w as text) with function c1b(c1w)` },
  { name: "an enum label renamed", setup: `${table("e1")}; create type e1m as enum ('ok', 'bad'); alter table e1 add column m e1m not null default 'ok'`, text: `select id, m from e1 order by id`, change: `alter type e1m rename value 'ok' to 'fine'` },
  { name: "a constraint added to a domain the statement coerces to", setup: `${table("d1")}; create domain d1d as int`, text: `select id::d1d as d from d1 order by id`, change: `alter domain d1d add constraint big check (value > 100)` },
  { name: "a constraint added to a domain a parameter has", setup: `${table("d2")}; create domain d2d as int`, text: `select id from d2 where $1::d2d is not null order by id`, params: ["5"], change: `alter domain d2d add constraint big check (value > 100)` },
  { name: "a text search configuration remapped", setup: `${table("t1")}; create text search configuration t1c (copy = simple)`, text: `select id, to_tsvector('t1c', 'the running dogs')::text as v from t1 order by id`, change: `alter text search configuration t1c alter mapping for asciiword with english_stem` },
  // Schemas and the search path.
  { name: "usage on a schema revoked", setup: `create schema n1; grant usage on schema n1 to ${R}; ${table("n1.t")}`, text: list("n1.t"), touch: "n1.t", change: `revoke usage on schema n1 from ${R}` },
  { name: "a new table earlier on the search path", setup: `create schema n2a; create schema n2b; grant usage on schema n2a, n2b to ${R}; ${table("n2b.t")}`, settings: { search_path: "n2a, n2b" }, text: list("t"), touch: "n2b.t", change: `create table n2a.t (id int primary key); insert into n2a.t values (40); grant select on n2a.t to ${R}` },
  { name: "a new view earlier on the search path than a view", setup: `create schema n3a; create schema n3b; grant usage on schema n3a, n3b to ${R}; ${table("n3b.t")}; create view n3b.v as select id from n3b.t; grant select on n3b.v to ${R}`, settings: { search_path: "n3a, n3b" }, text: list("v"), touch: "n3b.t", change: `create view n3a.v as select 40 as id; grant select on n3a.v to ${R}` },
  { name: "a table renamed into place earlier on the search path", setup: `create schema n4a; create schema n4b; grant usage on schema n4a, n4b to ${R}; ${table("n4b.t")}; create table n4a.other (id int primary key); insert into n4a.other values (40); grant select on n4a.other to ${R}`, settings: { search_path: "n4a, n4b" }, text: list("t"), touch: "n4b.t", change: `alter table n4a.other rename to t` },
  { name: "a schema on the search path renamed", setup: `create schema n5; grant usage on schema n5 to ${R}; ${table("n5.t")}`, settings: { search_path: "n5" }, text: list("t"), touch: "n5.t", change: `alter schema n5 rename to n5renamed` },
  // Roles.
  { name: "a role's membership revoked", setup: `${table("r1")}; grant ${role("g1")} to ${R}; grant select on r1 to ${role("g1")}; revoke select on r1 from ${R}`, text: list("r1"), change: `revoke ${role("g1")} from ${R}` },
  { name: "a membership revoked further up a chain", setup: `${table("r2")}; grant ${role("g2m")} to ${R}; grant ${role("g2")} to ${role("g2m")}; grant select on r2 to ${role("g2")}; revoke select on r2 from ${R}`, text: list("r2"), change: `revoke ${role("g2")} from ${role("g2m")}` },
  { name: "a membership a policy asks about granted", setup: `${table("r3")}; alter table r3 enable row level security; create policy p on r3 to ${R} using (pg_has_role(current_user, '${role("g3")}', 'member'))`, text: list("r3"), change: `grant ${role("g3")} to ${R}` },
  { name: "BYPASSRLS given", setup: `${table("r4")}; alter table r4 enable row level security; create policy p on r4 to ${R} using (false)`, text: list("r4"), change: `alter role ${R} bypassrls` },
  { name: "BYPASSRLS taken away", setup: `alter role ${R} bypassrls; ${table("r5")}; alter table r5 enable row level security; create policy p on r5 to ${R} using (false)`, text: list("r5"), change: `alter role ${R} nobypassrls` },
  { name: "SUPERUSER given", setup: `alter role ${R} nobypassrls; ${table("r6")}; alter table r6 enable row level security; create policy p on r6 to ${R} using (false)`, text: list("r6"), change: `alter role ${R} superuser` },
  { name: "BYPASSRLS given to a view's owner", setup: `alter role ${R} nosuperuser; ${table("r7")}; grant select on r7 to ${role("v7")}; alter table r7 enable row level security; create policy p on r7 to ${role("v7")} using (false); create view r7w as select id from r7; alter view r7w owner to ${role("v7")}; grant select on r7w to ${R}`, text: list("r7w"), touch: "r7", change: `alter role ${role("v7")} bypassrls` },
  { name: "the database's owner changed", setup: `${table("r8")}; alter database ${name} owner to ${R}; revoke select on r8 from ${R}; grant select on r8 to pg_database_owner`, text: list("r8"), change: `alter database ${name} owner to postgres` },
  // Relations, which decoding reaches through their own invalidation.
  { name: "select on a table revoked", setup: table("a1"), text: list("a1"), change: `revoke select on a1 from ${R}` },
  { name: "select on a column revoked", setup: `${table("a2")}; alter table a2 add column s int; revoke select on a2 from ${R}; grant select (id, s, n) on a2 to ${R}`, text: `select id, s from a2 order by id`, change: `revoke select (s) on a2 from ${R}` },
  { name: "row-level security enabled", setup: table("a3"), text: list("a3"), change: `alter table a3 enable row level security` },
  { name: "row-level security forced on the owner", setup: `${table("a4")}; alter table a4 owner to ${R}; alter table a4 enable row level security`, text: list("a4"), change: `alter table a4 force row level security` },
  { name: "row-level security disabled", setup: `${table("a5")}; alter table a5 enable row level security`, text: list("a5"), change: `alter table a5 disable row level security` },
  { name: "a policy created", setup: `${table("a6")}; alter table a6 enable row level security`, text: list("a6"), change: `create policy p on a6 to ${R} using (id < 3)` },
  { name: "a policy altered", setup: `${table("a7")}; alter table a7 enable row level security; create policy p on a7 to ${R} using (id < 3)`, text: list("a7"), change: `alter policy p on a7 using (id = 1)` },
  { name: "a policy dropped", setup: `${table("a8")}; alter table a8 enable row level security; create policy p on a8 to ${R} using (id < 3)`, text: list("a8"), change: `drop policy p on a8` },
  { name: "a view replaced", setup: `${table("a9")}; create view a9w as select id from a9; grant select on a9w to ${R}`, text: list("a9w"), touch: "a9", change: `create or replace view a9w as select id from a9 where id = 1` },
  { name: "a view made security invoker", setup: `${table("a10")}; alter table a10 enable row level security; create policy p on a10 to ${R} using (id = 1); create view a10w as select id from a10; grant select on a10w to ${R}`, text: list("a10w"), touch: "a10", since: 150000, change: `alter view a10w set (security_invoker = true)` },
  { name: "a partition attached", setup: `create table a11 (id int, n int not null default 0, primary key (id)) partition by range (id); create table a11a partition of a11 for values from (0) to (10); create table a11b (id int primary key, n int not null default 0); insert into a11a (id) values (1); insert into a11b (id) values (20); grant select on a11 to ${R}`, text: list("a11"), touch: "a11", change: `alter table a11 attach partition a11b for values from (10) to (30)` },
  { name: "a partition detached", setup: `create table a12 (id int, n int not null default 0, primary key (id)) partition by range (id); create table a12a partition of a12 for values from (0) to (10); create table a12b partition of a12 for values from (10) to (30); insert into a12 (id) values (1), (20); grant select on a12 to ${R}`, text: list("a12"), touch: "a12", change: `alter table a12 detach partition a12b` },
  { name: "a child inheriting added", setup: `${table("a13")}; create table a13c (id int not null, owner int not null default 1, n int not null default 0); insert into a13c (id) values (40); grant select on a13c to ${R}`, text: list("a13"), change: `alter table a13c inherit a13` },
  { name: "a child inheriting removed", setup: `${table("a14")}; create table a14c () inherits (a14); insert into a14c (id) values (40); grant select on a14c to ${R}`, text: list("a14"), change: `alter table a14c no inherit a14` },
  { name: "a table renamed", setup: table("a15"), text: list("a15"), change: `alter table a15 rename to a15renamed` },
  { name: "a table moved to another schema", setup: `create schema a16s; ${table("a16")}`, text: list("a16"), change: `alter table a16 set schema a16s` },
  { name: "a column added with a default", setup: table("a17"), text: `select * from a17 order by id`, change: `alter table a17 add column extra int default 7` },
  { name: "a column dropped", setup: `${table("a18")}; alter table a18 add column gone int`, text: `select * from a18 order by id`, change: `alter table a18 drop column gone` },
  // Composite types: a type's attributes are the columns of a relation of its own, which no plan depends on and no row is written to.
  { name: "a column's composite type given an attribute", setup: `${table("y1")}; create type y1t as (a int, b int); alter table y1 add column v y1t not null default row(1, 2)`, text: `select id, v from y1 order by id`, change: `alter type y1t add attribute z int` },
  { name: "a column's composite type losing an attribute", setup: `${table("y2")}; create type y2t as (a int, b int); alter table y2 add column v y2t not null default row(1, 2)`, text: `select id, v from y2 order by id`, change: `alter type y2t drop attribute b` },
  { name: "an attribute renamed under a function that reads its name", setup: `${table("y3")}; create type y3t as (a int, b int); alter table y3 add column v y3t not null default row(1, 2)`, text: `select id, to_jsonb(v)::text as j from y3 order by id`, change: `alter type y3t rename attribute a to first` },
  // No plan depends on a composite type's relation, so the plan cache keeps its parse of `(v).a` past the rename: only a fresh parse sees the attribute gone.
  { name: "a column's composite type renaming an attribute the statement selects", setup: `${table("y15")}; create type y15t as (a int, b int); alter table y15 add column v y15t not null default row(1, 2)`, text: `select id, (v).a as a from y15 order by id`, change: `alter type y15t rename attribute a to first` },
  // The parameter is inferred from the attribute it is compared with: a bigint before, an integer after, which 3000000000 is out of the range of. A parse that kept the old type still runs, and matches nothing.
  { name: "a composite type's attribute a parameter is inferred from changing its type", setup: `${table("y16")}; create type y16t as (a bigint, b int)`, text: `select id from y16 where (row(id, n)::y16t).a = $1 order by id`, params: ["3000000000"], change: `alter type y16t alter attribute a type int` },
  { name: "a parameter's composite type given an attribute", setup: `${table("y4")}; create type y4t as (a int, b int)`, text: `select id from y4 where $1::y4t is not null order by id`, params: ["(1,2)"], change: `alter type y4t add attribute z int` },
  { name: "a parameter's composite type, compared with a column, given an attribute", setup: `${table("y5")}; create type y5t as (a int, b int); alter table y5 add column v y5t not null default row(1, 2)`, text: `select id from y5 where v = $1::y5t order by id`, params: ["(1,2)"], change: `alter type y5t add attribute z int` },
  { name: "a composite type inside a column's composite type given an attribute", setup: `${table("y6")}; create type y6i as (a int, b int); create type y6t as (k int, i y6i); alter table y6 add column v y6t not null default row(1, row(2, 3))`, text: `select id, v from y6 order by id`, change: `alter type y6i add attribute z int` },
  { name: "the composite type of an array column's elements given an attribute", setup: `${table("y7")}; create type y7t as (a int, b int); alter table y7 add column v y7t[] not null default array[row(1, 2)::y7t]`, text: `select id, v from y7 order by id`, change: `alter type y7t add attribute z int` },
  { name: "a composite type under a column's domain given an attribute", setup: `${table("y8")}; create type y8t as (a int, b int); create domain y8d as y8t; alter table y8 add column v y8d not null default row(1, 2)`, text: `select id, v from y8 order by id`, change: `alter type y8t add attribute z int` },
  { name: "a composite type the statement only casts to given an attribute", setup: `${table("y9")}; create type y9t as (a int, b int)`, text: `select id, row(id, n)::y9t as v from y9 order by id`, change: `alter type y9t add attribute z int` },
  { name: "a column added to a table whose row type the statement casts to, and does not read", setup: `${table("y10")}; create table y10r (a int, b int)`, text: `select id, row(id, 0)::y10r as v from y10 order by id`, change: `alter table y10r add column z int` },
  // A type's name, its schema and whether it is there at all are in its own row, which the statement's text is parsed by.
  { name: "a composite type the statement names renamed", setup: `${table("y12")}; create type y12t as (a int, b int)`, text: `select id, row(id, n)::y12t as v from y12 order by id`, change: `alter type y12t rename to y12renamed` },
  { name: "an enum the statement casts to renamed", setup: `${table("y13")}; create type y13e as enum ('ok', 'bad')`, text: `select id, 'ok'::y13e as m from y13 order by id`, change: `alter type y13e rename to y13renamed` },
  { name: "a composite type the statement names moved to a schema off the search path", setup: `${table("y14")}; create schema y14s; create type y14t as (a int, b int)`, text: `select id, row(id, n)::y14t as v from y14 order by id`, change: `alter type y14t set schema y14s` },
  { name: "the composite type a function in FROM returns given an attribute", setup: `${table("y11")}; create type y11t as (a int, b int); create function y11f() returns setof y11t language plpgsql stable as $$ begin return query select id, 0 from y11; end $$`, text: `select a, b from y11f() order by a`, touch: "y11", change: `alter type y11t add attribute z int` },
  // A function's body can hold a type where no plan shows it, in a variable or an expression of its own: the type's change reaches every query.
  { name: "a composite type a PL/pgSQL expression builds given an attribute", setup: `${table("z1")}; create type z1t as (a int, b int); ${held("z1f", "", "return (row(i, 0)::z1t)::text")}`, text: `select id, z1f(id) as v from z1 order by id`, session: true, change: `alter type z1t add attribute z int` },
  { name: "a PL/pgSQL variable's composite type given an attribute", setup: `${table("z2")}; create type z2t as (a int, b int); ${held("z2f", "p z2t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z2f(id) as v from z2 order by id`, change: `alter type z2t add attribute z int` },
  { name: "a PL/pgSQL variable's composite type losing an attribute its body sets", setup: `${table("z3")}; create type z3t as (a int, b int); ${held("z3f", "p z3t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z3f(id) as v from z3 order by id`, change: `alter type z3t drop attribute b` },
  { name: "a PL/pgSQL variable's composite type renamed", setup: `${table("z4")}; create type z4t as (a int, b int); ${held("z4f", "p z4t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z4f(id) as v from z4 order by id`, change: `alter type z4t rename to z4renamed` },
  { name: "a PL/pgSQL variable's composite type dropped", setup: `${table("z5")}; create type z5t as (a int, b int); ${held("z5f", "p z5t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z5f(id) as v from z5 order by id`, change: `drop type z5t` },
  { name: "a PL/pgSQL variable's domain given a check", setup: `${table("z6")}; create domain z6d as int; ${held("z6f", "p z6d", "p := i; return p::text")}`, text: `select id, z6f(id) as v from z6 order by id`, change: `alter domain z6d add check (value > 5)` },
  { name: "a PL/pgSQL variable's domain dropped", setup: `${table("z7")}; create domain z7d as int; ${held("z7f", "p z7d", "p := i; return p::text")}`, text: `select id, z7f(id) as v from z7 order by id`, change: `drop domain z7d` },
  // A table's row type, which no statement of the function reads the table for.
  { name: "a PL/pgSQL variable's table given a column", setup: `${table("z8")}; create table z8t (a int, b int); ${held("z8f", "p z8t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z8f(id) as v from z8 order by id`, change: `alter table z8t add column z int` },
  { name: "a PL/pgSQL variable's table losing a column its body sets", setup: `${table("z9")}; create table z9t (a int, b int); ${held("z9f", "p z9t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z9f(id) as v from z9 order by id`, change: `alter table z9t drop column b` },
  { name: "a PL/pgSQL variable's table renamed", setup: `${table("z10")}; create table z10t (a int, b int); ${held("z10f", "p z10t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z10f(id) as v from z10 order by id`, change: `alter table z10t rename to z10renamed` },
  { name: "a PL/pgSQL variable's table dropped", setup: `${table("z11")}; create table z11t (a int, b int); ${held("z11f", "p z11t", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z11f(id) as v from z11 order by id`, change: `drop table z11t` },
  { name: "a PL/pgSQL %ROWTYPE variable's view replaced with one more column", setup: `${table("z12")}; create view z12v as select 1 as a, 2 as b; ${held("z12f", "p z12v%rowtype", "p.a := i; p.b := 0; return p::text")}`, text: `select id, z12f(id) as v from z12 order by id`, change: `create or replace view z12v as select 1 as a, 2 as b, 3 as z` },
  { name: "a PL/pgSQL expression's table given a column", setup: `${table("z13")}; create table z13t (a int, b int); ${held("z13f", "", "return (row(i, 0)::z13t)::text")}`, text: `select id, z13f(id) as v from z13 order by id`, session: true, change: `alter table z13t add column z int` },
  // Said to be IMMUTABLE and called on a constant, the function is run by the planner, and the plan holds what it returned in its place.
  { name: "a function the planner folded, its variable's table given a column", setup: `${table("z14")}; create table z14t (a int, b int); ${held("z14f", "p z14t", "p.a := i; p.b := 0; return p::text").replace(" stable ", " immutable ")}`, text: `select id, z14f(7) as v from z14 order by id`, change: `alter table z14t add column z int` },
];

describe("catalog changes under a live query", { skip }, () => {
  const db = url ? Object.assign(new URL(url), { pathname: `/${name}` }).href : "";
  const admin = new Postgres(url!, { max: 1 });
  const sql = new Postgres(db, { max: 6 });
  // A fresh run is parsed afresh: a statement the client prepared keeps what its first parse chose (an overload, a cast, a table on the search path), and fails once its columns change.
  const plain = new Postgres(db, { max: 2, prepare: false });
  const roles = ["r", "g1", "g2", "g2m", "g3", "v7", "app", "gone"].map(role);
  let version = 0;
  const server = async () => JSON.parse(((await sql.query<{ s: string }>("select kyber.server() as s")) as [{ s: string }])[0].s) as { reruns: number };
  // The database's worker holds a logical slot, which keeps DROP DATABASE out even WITH (FORCE).
  const drop = async () => {
    await admin.query(`select pg_terminate_backend(pid) from pg_stat_activity where datname = '${name}' and backend_type = 'kyber worker'`);
    for (let i = 0; i < 100 && (await admin.query(`select 1 from pg_replication_slots where database = '${name}' and active`)).length > 0; i++) await sleep(50);
    await dropWithWorker(admin, name);
    for (const r of roles) await admin.query(`drop role if exists ${r}`);
  };
  before(async () => {
    await drop();
    await admin.query(`create database ${name} template template0`);
    for (const r of roles) await admin.query(`create role ${r} login`);
    await sql.query("create extension kyber");
    version = (await sql.query<{ v: number }>("select current_setting('server_version_num')::int4 as v"))[0]!.v;
    await sql.query("create table keep (id int primary key)");
    // A worker that has read nothing yet: every case below finds it idle.
    await (await sql.watch("select id from keep order by id", [])).sync();
  });
  after(async () => {
    try {
      await sql.end();
      await plain.end();
      await drop();
    } finally {
      await admin.end();
    }
  });

  const fresh = async (c: Case) => {
    const on = c.session ? new Postgres(db, { max: 1, prepare: false }) : plain;
    try {
      return await on.transaction(async (tx) => {
        for (const [k, v] of Object.entries(c.settings ?? {})) await tx.query("select set_config($1, $2, true)", [k, v]);
        if (!c.superuser) await tx.query(`set local role ${R}`);
        return await tx.query<Record<string, unknown>>(c.text, c.params ?? []);
      });
    } catch (e) {
      return { failed: true, code: (e as { code?: string }).code };
    } finally {
      if (c.session) await on.end();
    }
  };

  for (const c of cases) {
    test(c.name, async (t) => {
      if (c.since && version < c.since) return t.skip(`needs server_version_num ${c.since}`);
      await run(sql, c.setup);
      const live = await sql.as({ ...(c.superuser ? {} : { role: R }), settings: c.settings ?? {} }).watch<Record<string, unknown>>(c.text, c.params ?? []);
      try {
        await live.sync();
        // Two runs more, so that the query runs on a plan kept across its reruns.
        const touch = c.touch ?? c.text.match(/from (\S+)/)![1];
        for (let i = 0; i < 2; i++) {
          await sql.query(`update ${touch} set n = n + 1 where id = 1`);
          await live.sync();
        }
        const before = await fresh(c);
        assert.ok(Array.isArray(before), `the statement must run before the change: ${JSON.stringify(before)}`);
        assert.deepEqual(live.data, before);
        await sql.transaction((tx) => run(tx, c.change));
        const after = await fresh(c);
        assert.notDeepEqual(after, before, "the change must change a fresh run, or this case proves nothing");
        if (Array.isArray(after)) {
          await live.sync();
          assert.deepEqual(live.data, after);
        } else await assert.rejects(live.sync(), (e) => e instanceof LiveError);
      } finally {
        await live.close();
      }
    });
  }

  test("a subscriber that can no longer subscribe as its role stops getting rows, and another that can keeps them", async () => {
    const app = new Postgres(Object.assign(new URL(db), { username: role("app") }).href, { max: 2 });
    try {
      await run(sql, `alter role ${R} nosuperuser nobypassrls; grant ${R} to ${role("app")}; ${table("s1")}`);
      const text = list("s1");
      const lost = new Reader(await app.as({ role: R }).watch<{ id: number }>(text, []));
      const kept = await sql.as({ role: R }).watch<{ id: number }>(text, []);
      await lost.next();
      await kept.sync();
      await sql.query(`revoke ${R} from ${role("app")}`);
      await assert.rejects(lost.next(), (e) => e instanceof LiveError && /permission to subscribe as role/.test(e.message));
      // The query goes on for the subscriber that may still have it.
      await sql.query(`insert into s1 (id) values (4)`);
      await kept.sync();
      assert.deepEqual(kept.data.map((r) => r.id), [1, 2, 3, 4]);
      assert.equal(lost.drain().length, 0);
      await kept.close();
    } finally {
      await app.end();
    }
  });

  test("a role dropped under the live query that runs as it ends it", async () => {
    await run(sql, `${table("g1")}; grant select on g1 to public`);
    const live = new Reader(await sql.as({ role: role("gone") }).watch<{ id: number }>(list("g1"), []));
    await live.next();
    await sql.query(`drop role ${role("gone")}`);
    await assert.rejects(live.next(), (e) => e instanceof LiveError);
    await admin.query(`create role ${role("gone")} login`);
  });

  test("with no write and no sync, a role changed from another database reaches the query within a bounded time", async () => {
    await run(sql, `alter role ${R} nosuperuser nobypassrls; ${table("b1")}; alter table b1 enable row level security; create policy p on b1 to ${R} using (false)`);
    const live = new Reader(await sql.as({ role: R }).watch<{ id: number }>(list("b1"), []));
    assert.deepEqual((await live.next()).value, []);
    await sleep(300); // an idle worker
    const started = Date.now();
    await admin.query(`alter role ${R} bypassrls`); // from the database `admin` is in
    assert.deepEqual((await live.next(2000)).value.map((r) => r.id), [1, 2, 3]);
    const took = Date.now() - started;
    assert.ok(took < 2000, `${took} ms`);
    await admin.query(`alter role ${R} nobypassrls`);
    assert.deepEqual((await live.next(2000)).value, []);
  });

  test("DDL no query depends on reruns nothing", async () => {
    await run(sql, `${table("q1")}; create index on q1 (owner)`);
    const live = await sql.watch<{ id: number }>(list("q1", "where owner = 1"), []);
    await live.sync();
    // The temporary schema of a connection's first temporary table is a schema like any other; later ones are not.
    await sql.transaction(async (tx) => tx.query("create temp table warm (id int) on commit drop"));
    await live.sync();
    const before = (await server()).reruns;
    const statements = [
      "create temp table q2t (id int primary key, t text) on commit drop",
      "create table q2 (id int primary key, t text); create index on q2 (t); analyze q2",
      "alter table q2 add column more int; comment on table q2 is 'q'",
      "create view q2v as select id from q2; drop view q2v",
      // A type made and dropped in one transaction was never in a result.
      "create type q2e as (a int); alter type q2e add attribute b int; alter type q2e rename attribute b to c; drop type q2e",
      "create domain q2d as int; alter domain q2d add check (value > 0); drop domain q2d",
      "drop table q2",
      "analyze q1",
      "vacuum q1",
      `alter default privileges grant select on tables to ${R}`,
    ];
    for (let round = 0; round < 3; round++)
      for (const s of statements) {
        if (s.startsWith("vacuum")) await sql.query(s);
        else await sql.transaction((tx) => run(tx, s));
      }
    await live.sync();
    await sleep(300);
    assert.equal((await server()).reruns - before, 0, "unrelated DDL ran the query again");
    await sql.query(`alter default privileges revoke select on tables from ${R}`);
    await live.close();
  });

  test("DDL that changes only how a table is stored or planned reruns none of its queries, and DDL on a unique index or on how its rows are logged does", async () => {
    await run(sql, `${table("q3")}; insert into q3 (id, owner) select g, g % 50 from generate_series(4, 5000) g; create index q3_owner on q3 (owner); analyze q3`);
    const text = list("q3", "where owner = 1");
    const live = await sql.watch<{ id: number }>(text, []);
    await live.sync();
    const rerunsSince = async (before: number) => {
      await live.sync();
      await sleep(300);
      return (await server()).reruns - before;
    };
    let before = (await server()).reruns;
    for (const s of [
      "alter table q3 set (fillfactor = 90, autovacuum_enabled = false)",
      "create index q3_n on q3 (n)",
      "alter index q3_n set (fillfactor = 80)",
      "create statistics q3_s on owner, n from q3",
      "drop index q3_n",
      // The index the query's plan and its probes read the table by.
      "drop index q3_owner",
      "alter table q3 reset (fillfactor, autovacuum_enabled)",
    ])
      await sql.transaction((tx) => run(tx, s));
    // Made valid in transactions of its own.
    await sql.query("create index concurrently q3_owner on q3 (owner)");
    // A transaction decoded as a stream reaches its queries as before: a stream can hand over a command's invalidations before all of its rows.
    const streamed = (await sql.query<{ s: string | null }>("select current_setting('debug_logical_replication_streaming', true) as s"))[0]!.s === "immediate";
    // On the commit ring, what the query's run read through an index it holds as WatchLocks on the index's pages, which go with the index: the drop of the one its plan read by runs it once, to take them on what it reads now.
    if (!streamed) assert.equal(await rerunsSince(before), (await onRing(sql)) ? 1 : 0, "storage parameters, statistics and indexes that are not unique ran the query again");
    // A probe made after its index was dropped and made again plans afresh.
    await sql.query("drop index q3_owner");
    await sql.query("update q3 set n = n + 1 where id = 51");
    await live.sync();
    assert.deepEqual(live.data, await sql.query(text));
    // A unique index can be what the delta path's proofs stand on, and the replica identity is how rows are found.
    for (const s of ["create unique index q3_u on q3 (owner, id)", "drop index q3_u", "alter table q3 set (user_catalog_table = true)", "alter table q3 reset (user_catalog_table)", "alter table q3 replica identity full"]) {
      before = (await server()).reruns;
      await sql.query(s);
      assert.ok((await rerunsSince(before)) >= 1, `${s} reaches the query`);
    }
    assert.deepEqual(live.data, await sql.query(text));
    // A kept group's fold reads its group by an index too: dropped, the fold's statement is planned again before it runs.
    await run(sql, "create table q3g (id int primary key, g int not null, v int not null); alter table q3g replica identity full; insert into q3g select i, i % 20, i from generate_series(1, 2000) i; create index q3g_g on q3g (g); analyze q3g");
    const grouped = "select g, sum(v) as s from q3g group by g order by g";
    const sums = await sql.watch<{ g: number; s: string }>(grouped, []);
    await sums.sync();
    await sql.query("update q3g set v = v + 1 where id = 1");
    await sums.sync();
    await sql.query("drop index q3g_g");
    // A group the fold has not read yet.
    await sql.query("update q3g set v = v + 1 where id = 2");
    await sums.sync();
    assert.deepEqual(sums.data, await sql.query(grouped), "a fold after its index was dropped");
    await sums.close();
    // A view's option is not storage: it says how the view's rows are kept from a function that could leak them, or whose rights it reads with.
    await sql.query("create view q3_v as select id from q3 where owner = 2");
    const viewed = await sql.watch<{ id: number }>("select id from q3_v order by id", []);
    await viewed.sync();
    before = (await server()).reruns;
    await sql.query("alter view q3_v set (security_barrier = true)");
    await viewed.sync();
    assert.ok((await rerunsSince(before)) >= 1, "a view's option reaches its query");
    await viewed.close();
    await live.close();
  });

  test("a function's message reruns the queries that can call it, and none whose statement calls only Postgres's own other functions", async () => {
    await run(sql, `${table("q4")}; alter table q4 add column c varchar not null default 'x'; ${fn("q4v", "true")}`);
    const as = sql.as({ role: R });
    const own = await as.watch<{ id: number }>(list("q4", "where owner = 1"), []);
    const upper = await as.watch<{ id: number; u: string }>("select id, upper(c) as u from q4 order by id", []);
    const hashed = await as.watch<{ id: number; h: string }>("select id, md5(c::text) as h from q4 order by id", []);
    // Its function's body can call any function.
    const calls = await as.watch<{ id: number }>(list("q4", "where q4v(id)"), []);
    const lives = [own, upper, hashed, calls];
    let keyed: { sync(): Promise<unknown>; close(): Promise<unknown> } | undefined;
    const reran = async (change: string, live: readonly { sync(): Promise<unknown> }[] = lives) => {
      for (const l of live) await l.sync();
      const before = (await server()).reruns;
      await sql.transaction((tx) => run(tx, change));
      for (const l of live) await l.sync();
      await sleep(300);
      return (await server()).reruns - before;
    };
    try {
      assert.equal(await reran("create function q4_noop() returns int language sql as 'select 1'"), 1, "a function made: the query whose function can call it");
      assert.equal(await reran("create or replace function q4_noop() returns int language sql as 'select 2'"), 1, "replaced");
      assert.equal(await reran("drop function q4_noop()"), 1, "dropped");
      // A function of a name the statement calls, which a fresh parse chooses over Postgres's own: varchar is upper(text)'s argument by a cast.
      assert.equal(await reran("create function upper(varchar) returns text language sql immutable as $$ select 'mine' $$"), 2, "a new overload: the query that calls upper, and the one whose function can call it");
      assert.deepEqual(upper.data.map((r) => r.u), ["mine", "mine", "mine"]);
      // A table keyed by a type of the database's own: each row's key is written by the type's own send function, though the statement does not name the key.
      await run(sql, "create type q4k as enum ('a', 'b'); create table q4e (k q4k primary key, owner int not null); insert into q4e values ('a', 1), ('b', 2)");
      keyed = await sql.watch<{ owner: number }>("select owner from q4e where owner = 1", []);
      assert.equal(await reran("create function q4_noop() returns int language sql as 'select 1'", [...lives, keyed]), 3, "a function made: the query keyed by its own type, the one that calls upper(varchar) now, and the one whose function can call any");
      await sql.query("revoke execute on function md5(text) from public");
      await assert.rejects(hashed.sync(), (e) => e instanceof LiveError && /permission denied for function md5/.test(e.message));
      assert.deepEqual(own.data, await sql.query(list("q4", "where owner = 1")));
    } finally {
      await sql.query("grant execute on function md5(text) to public");
      await sql.query("drop function if exists upper(varchar)");
      for (const l of [...lives, ...(keyed ? [keyed] : [])]) await l.close();
    }
  });

  test("a composite type's change reruns every query, whichever holds the type", async () => {
    await run(sql, `create type w1a as (a int, b int); create type w1b as (a int, b int); ${table("w1")}; alter table w1 add column va w1a not null default row(1, 2), add column vb w1b not null default row(3, 4)`);
    const a = await sql.watch<{ id: number; va: string }>("select id, va from w1 order by id", []);
    const b = await sql.watch<{ id: number; vb: string }>("select id, vb from w1 order by id", []);
    // Neither type is in this one's values, though both are in its table's rows.
    const neither = await sql.watch<{ id: number }>(list("w1"), []);
    try {
      for (const live of [a, b, neither]) await live.sync();
      const before = (await server()).reruns;
      await sql.query("alter type w1b add attribute z int");
      for (const live of [a, b, neither]) await live.sync();
      await sleep(300);
      assert.deepEqual(b.data.map((r) => r.vb), ["(3,4,)", "(3,4,)", "(3,4,)"]);
      assert.deepEqual(a.data.map((r) => r.va), ["(1,2)", "(1,2)", "(1,2)"]);
      // A function's body could hold the type in any of them, where no plan shows it.
      assert.ok((await server()).reruns - before >= 3, "each of the three ran again");
    } finally {
      for (const live of [a, b, neither]) await live.close();
    }
  });

  test("a table's row type changing reruns the queries that call a function with a body of its own, and no other", async () => {
    await run(sql, `${table("w2")}; create table w2t (a int, b int); ${held("w2f", "", "return i::text")}`);
    // Its function holds no table's row type, which only its body could say.
    const calls = await sql.watch<{ id: number; v: string }>("select id, w2f(id) as v from w2 order by id", []);
    const plain = await sql.watch<{ id: number }>(list("w2"), []);
    try {
      for (const live of [calls, plain]) await live.sync();
      const before = (await server()).reruns;
      await sql.query("alter table w2t add column z int");
      for (const live of [calls, plain]) await live.sync();
      await sleep(300);
      assert.equal((await server()).reruns - before, 1, "the one that calls a function, once");
      // The table's own row alone changes no row type.
      await sql.transaction((tx) => run(tx, "create index on w2t (a); truncate w2t; alter table w2t set (fillfactor = 90)"));
      for (const live of [calls, plain]) await live.sync();
      await sleep(300);
      assert.equal((await server()).reruns - before, 1, "an index, a TRUNCATE and a storage parameter ran neither");
    } finally {
      for (const live of [calls, plain]) await live.close();
    }
  });

  test("a query whose values hold more composite types than kyber watches is refused, with the reason", async () => {
    // One type whose 257 attributes are each of a composite type of its own.
    const n = 257;
    await sql.transaction(async (tx) => {
      for (let i = 0; i < n; i++) await tx.query(`create type many_${i} as (a int)`);
      await tx.query(`create type many as (${Array.from({ length: n }, (_, i) => `c${i} many_${i}`).join(", ")})`);
      await tx.query(`${table("many_t").split(";")[0]}`);
      await tx.query("alter table many_t add column v many");
    });
    await assert.rejects(sql.watch("select id, v from many_t order by id", []), (e) => e instanceof LiveError && /more than 256 composite types/.test(e.message));
    // A query that leaves the column out holds none of them.
    const live = await sql.watch<{ id: number }>("select id from many_t order by id", []);
    await live.close();
  });
});
