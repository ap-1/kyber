-- The corpus's probe: makes a statement live through kyber.subscribe on a connection of its own, as the
-- session's role and with its settings, writes to the tables its plan reads, and records what happened. It
-- commits on that connection, so the record outlives a rollback, and a crash.
create extension kyber;
create schema kyber_corpus;
create extension dblink schema kyber_corpus;
create table kyber_corpus.outcome (id bigserial primary key, file text, n int, kind text, detail text, ms int, deliveries int, wrote int, query text);
grant usage on schema kyber_corpus to public;

create function kyber_corpus.link() returns void language plpgsql security definer as $fn$
begin
  if pg_catalog.array_position(kyber_corpus.dblink_get_connections(), 'kc') is null or kyber_corpus.dblink_get_connections() is null then
    perform kyber_corpus.dblink_connect('kc', pg_catalog.format('host=/tmp port=%s dbname=%s user=postgres application_name=kyber_corpus', pg_catalog.current_setting('port'), pg_catalog.current_database()));
    perform kyber_corpus.dblink_exec('kc', $$set session_replication_role = replica; set lock_timeout = '1s'; set statement_timeout = '20s'; set search_path = pg_catalog; set datestyle = iso$$);
  end if;
end $fn$;

create function kyber_corpus.next(ch bigint, after bigint, wait_ms int, ep bigint, pos pg_lsn) returns table (seq bigint, sub bigint, body text) language sql security definer as $fn$
  select * from kyber_corpus.dblink('kc', pg_catalog.format('select seq, sub, body from kyber.next(%s, %s, %s, %s, %L::pg_lsn)', ch, after, wait_ms, ep, pos)) as t(seq bigint, sub bigint, body text)
$fn$;

create function kyber_corpus.probe(q text, file text, n int) returns void language plpgsql security definer as $fn$
declare
  ch bigint := (pg_catalog.date_part('epoch', pg_catalog.clock_timestamp()) * 1000000)::bigint * 1000 + n % 1000;
  sub_id bigint;
  ep bigint;
  after bigint := 0;
  settings text[];
  as_role text;
  began timestamptz := pg_catalog.clock_timestamp();
  kind text := 'first-timeout';
  detail text;
  deliveries int := 0;
  wrote int := 0;
  row_ record;
  plan json;
  rel oid;
  rels oid[] := '{}';
  cols text;
  pos pg_lsn;
  mark bigint;
  deadline timestamptz;
  caught boolean;
begin
  perform kyber_corpus.link();
  mark := (select m from kyber_corpus.dblink('kc', pg_catalog.format('insert into kyber_corpus.outcome (file, n, kind, query) values (%L, %s, %L, %L) returning id', file, n, 'running', q)) as t(m bigint));
  select pg_catalog.array_agg(x) into settings from (
    select pg_catalog.unnest(array[s.name, s.setting]) as x from pg_catalog.pg_settings s
    where s.source = 'session' and s.name not in ('role', 'session_authorization', 'client_encoding', 'application_name', 'lock_timeout', 'statement_timeout', 'idle_in_transaction_session_timeout')) y;
  settings := pg_catalog.array_cat(settings, array['lock_timeout', '2s']);
  as_role := pg_catalog.current_setting('role');
  if as_role = 'none' then as_role := pg_catalog.current_setting('session_authorization'); end if;

  -- The tables its plan reads, in this session, which sees what the file made.
  begin
    execute 'explain (verbose, format json) ' || q into plan;
    select pg_catalog.array_agg(distinct c.oid) into rels
    from pg_catalog.jsonb_path_query(plan::jsonb, '$.** ? (exists (@."Relation Name"))') as p(node)
    join pg_catalog.pg_namespace ns on ns.nspname = p.node->>'Schema'
    join pg_catalog.pg_class c on c.relname = p.node->>'Relation Name' and c.relnamespace = ns.oid
    where c.relkind = 'r' and c.relpersistence = 'p' and ns.nspname not in ('pg_catalog', 'pg_toast', 'kyber', 'kyber_corpus', 'information_schema');
  exception when others then
    rels := null;
  end;

  select t.id, t.epoch into sub_id, ep from kyber_corpus.dblink('kc', pg_catalog.format('select id, epoch from kyber.subscribe(%s, %L, null, %L::text[], %s)', ch, q, settings, pg_catalog.quote_literal(as_role) || '::regrole')) as t(id bigint, epoch bigint);

  deadline := pg_catalog.clock_timestamp() + interval '10 seconds';
  <<first>>
  while pg_catalog.clock_timestamp() < deadline loop
    for row_ in select * from kyber_corpus.next(ch, after, 250, ep, null) loop
      after := greatest(after, row_.seq);
      if row_.sub = 0 then
        kind := 'worker-lost';
        detail := row_.body;
        exit first;
      end if;
      if row_.sub <> sub_id then continue; end if;
      deliveries := deliveries + 1;
      if pg_catalog.left(row_.body, 9) = '{"error":' then
        detail := (row_.body::json)->>'error';
        kind := case when (row_.body::json)->>'code' = '0A000' or detail like 'A live query cannot%' or detail like 'The query %' then 'refused' else 'error' end;
      else
        kind := 'ok';
      end if;
      exit first;
    end loop;
  end loop;

  -- One statement the worker cannot finish in time holds every other behind it: it is reported, and cancelled.
  if kind = 'first-timeout' then
    perform * from kyber_corpus.dblink('kc', 'select pg_cancel_backend((kyber.server()::json->>''worker'')::int)::text') as t(x text);
  end if;

  if kind = 'ok' and rels is not null then
    foreach rel in array rels[1:3] loop
      select pg_catalog.string_agg(pg_catalog.quote_ident(a.attname), ', ' order by a.attnum) into cols
      from pg_catalog.pg_attribute a
      where a.attrelid = rel and a.attnum > 0 and not a.attisdropped and a.attgenerated = '' and a.attidentity <> 'a';
      if cols is null then continue; end if;
      begin
        perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update %s set (%s) = row(%s) where ctid = (select ctid from %s limit 1)', rel::regclass, cols, cols, rel::regclass));
        wrote := wrote + 1;
      exception when others then null;
      end;
      begin
        perform kyber_corpus.dblink_exec('kc', pg_catalog.format('with gone as (delete from %s where ctid = (select ctid from %s limit 1) returning %s) insert into %s (%s) select %s from gone', rel::regclass, rel::regclass, cols, rel::regclass, cols, cols));
        wrote := wrote + 1;
      exception when others then null;
      end;
    end loop;
    if wrote > 0 then
      pos := (select p from kyber_corpus.dblink('kc', 'select kyber.position()') as t(p pg_lsn));
      deadline := pg_catalog.clock_timestamp() + interval '10 seconds';
      caught := false;
      <<again>>
      while pg_catalog.clock_timestamp() < deadline loop
        for row_ in select * from kyber_corpus.next(ch, after, 500, ep, pos) loop
          after := greatest(after, row_.seq);
          if row_.sub = -1 then
            caught := (row_.body::json->>'processed')::pg_lsn >= pos;
          elsif row_.sub = 0 then
            kind := 'worker-lost';
            detail := row_.body;
            exit again;
          elsif row_.sub = sub_id then
            deliveries := deliveries + 1;
            if pg_catalog.left(row_.body, 9) = '{"error":' then
              kind := 'rerun-error';
              detail := (row_.body::json)->>'error';
              exit again;
            end if;
          end if;
        end loop;
        exit when caught;
      end loop;
      if kind = 'ok' and not caught then kind := 'stuck'; end if;
    end if;
  end if;
  perform * from kyber_corpus.dblink('kc', pg_catalog.format('select kyber.unsubscribe(%s)::text', sub_id)) as t(x text);
  perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update kyber_corpus.outcome set kind = %L, detail = %L, ms = %s, deliveries = %s, wrote = %s where id = %s', kind, detail, (pg_catalog.date_part('epoch', pg_catalog.clock_timestamp() - began) * 1000)::int, deliveries, wrote, mark));
exception when others then
  begin
    perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update kyber_corpus.outcome set kind = %L, detail = %L where id = %s', 'probe-error', sqlerrm, mark));
  exception when others then null;
  end;
end $fn$;
grant execute on function kyber_corpus.probe(text, text, int) to public;
