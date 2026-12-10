-- The roles requests run as: anon with no token, authenticated with one. The server's own role takes both.
create role anon nologin;
create role authenticated nologin;
grant anon, authenticated to current_user;

create schema api;   -- every function here is an endpoint
create schema auth;  -- helpers the endpoints call
grant usage on schema api, auth to anon, authenticated;
alter default privileges in schema api revoke execute on functions from public;

-- The caller: the token's sub, or null. Postgres inlines it, so a live query that calls it stays on the delta path.
create function auth.uid() returns text language sql stable
  return nullif(current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub';

create table todos (
  id bigint generated always as identity primary key,
  owner text not null default auth.uid(),
  org int not null,
  title text not null,
  done boolean not null default false,
  attachment text
);
create table members (org int, user_id text, primary key (org, user_id));
grant select, insert, update, delete on todos, members to authenticated;

-- A check any endpoint can call. Its errcode is the HTTP status: PT401 is 401, PT403 is 403.
create function auth.require_member(o int) returns boolean language plpgsql stable as $$
begin
  if auth.uid() is null then raise exception 'Sign in first' using errcode = 'PT401'; end if;
  if not exists (select from members m where m.org = o and m.user_id = auth.uid()) then
    raise exception 'Not a member of org %', o using errcode = 'PT403';
  end if;
  return true;
end $$;

-- The caller's todos. Live, and probed on the delta path: Postgres inlines the body and everything it calls.
create function api.my_todos() returns setof todos language sql stable
  begin atomic select * from todos where owner = auth.uid() order by id; end;

-- An org's todos, for its members. Live, and probed too: the PL/pgSQL check it calls runs in each caller's own probe, and a change to members reruns it.
create function api.org_todos(org int) returns table (id bigint, title text, done boolean, attachment text) language sql stable
  begin atomic
    select t.id, t.title, t.done, t.attachment from todos t
    where t.org = org_todos.org and auth.require_member(org_todos.org)
    order by t.id;
  end;

-- A file's key names its uploader, so a function can refuse someone else's.
create function api.add_todo(org int, title text, attachment text default null) returns todos language plpgsql as $$
declare r todos;
begin
  perform auth.require_member(org);
  if attachment is not null and split_part(attachment, '/', 1) <> auth.uid() then
    raise exception 'Not your file' using errcode = 'PT403';
  end if;
  insert into todos (org, title, attachment) values (add_todo.org, add_todo.title, add_todo.attachment) returning * into r;
  return r;
end $$;

create function api.join_org(org int) returns void language sql
  begin atomic insert into members values (org, auth.uid()) on conflict do nothing; end;

grant execute on all functions in schema api to authenticated;
