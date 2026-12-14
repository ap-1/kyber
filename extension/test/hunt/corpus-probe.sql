-- The corpus's probe: makes a statement live through kyber.subscribe on a connection of its own, as the
-- session's role and with its settings, writes to the tables its plan reads, and records what happened. It
-- commits on that connection, so the record outlives a rollback, and a crash.
create extension kyber;
create schema kyber_corpus;
create extension dblink schema kyber_corpus;
create table kyber_corpus.outcome (id bigserial primary key, file text, n int, kind text, detail text, ms int, deliveries int, wrote int, query text, compared text);
grant usage on schema kyber_corpus to public;

create function kyber_corpus.link() returns void language plpgsql security definer as $fn$
begin
  if pg_catalog.array_position(kyber_corpus.dblink_get_connections(), 'kc') is null or kyber_corpus.dblink_get_connections() is null then
    perform kyber_corpus.dblink_connect('kc', pg_catalog.format('host=/tmp port=%s dbname=%s user=postgres application_name=kyber_corpus', pg_catalog.current_setting('port'), pg_catalog.current_database()));
    perform kyber_corpus.dblink_exec('kc', $$set session_replication_role = replica; set lock_timeout = '1s'; set statement_timeout = '20s'; set search_path = pg_catalog; set datestyle = iso$$);
  end if;
end $fn$;

-- A table's name for kc, whose search_path is pg_catalog alone: regclass's text leaves out a schema the file's session searches.
create function kyber_corpus.qualified(rel oid) returns text language sql stable set search_path = pg_catalog as $fn$
  select format('%I.%I', n.nspname, c.relname) from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = rel
$fn$;

create function kyber_corpus.next(ch bigint, after bigint, wait_ms int, ep bigint, pos pg_lsn) returns table (seq bigint, sub bigint, body text) language sql security definer as $fn$
  select * from kyber_corpus.dblink('kc', pg_catalog.format('select seq, sub, body from kyber.next(%s, %s, %s, %s, %L::pg_lsn)', ch, after, wait_ms, ep, pos)) as t(seq bigint, sub bigint, body text)
$fn$;

-- With --compare, the oracle: the live result, rebuilt from its bodies, against a fresh run of the statement as the
-- same role with the same settings, on a connection of its own (kf) that sees only what is committed, as the worker does.
-- Each row as record_out writes it, the text Postgres's output functions give, so that values that are equal and not
-- identical (-0 and 0, 1.0 and 1) still differ. A step whose rows are not the same is written to `compared`.
create table kyber_corpus.compared (id bigserial primary key, outcome bigint, file text, n int, step text, verdict text, detail text, live text[], fresh text[], again text[], session text[], query text);
-- When a probe cancelled the worker (a first result past its wait): the rerun running then fails, whichever query it was for.
create table kyber_corpus.cancels (at timestamptz not null default clock_timestamp());
-- Each time a probe holds a row of a table changed, from before its first change to the row put back, with no end
-- while the row stays changed.
create table kyber_corpus.writes (id bigserial primary key, rel oid not null, file text not null, began timestamptz not null default clock_timestamp(), ended timestamptz);

create function kyber_corpus.link_fresh() returns void language plpgsql security definer as $fn$
begin
  if kyber_corpus.dblink_get_connections() is null or pg_catalog.array_position(kyber_corpus.dblink_get_connections(), 'kf') is null then
    perform kyber_corpus.dblink_connect('kf', pg_catalog.format('host=/tmp port=%s dbname=%s user=postgres application_name=kyber_corpus_fresh', pg_catalog.current_setting('port'), pg_catalog.current_database()));
    perform kyber_corpus.dblink_exec('kf', $$set lock_timeout = '2s'; set statement_timeout = '20s'$$);
  end if;
end $fn$;

-- A row of a body, as record_out would write the values the worker's output functions gave.
create function kyber_corpus.row_text(r json) returns text language sql immutable set search_path = pg_catalog as $fn$
  select '(' || coalesce(string_agg(case when v is null then '' when v = '' or v ~ '[",\\()[:space:]]' then '"' || replace(replace(v, '\', '\\'), '"', '""') || '"' else v end, ',' order by o), '') || ')'
  from json_array_elements_text(r) with ordinality as e(v, o)
$fn$;

-- The rows a body leaves, from the rows the bodies before it left: a whole result, or edits in order.
create function kyber_corpus.apply(live text[], body json) returns text[] language plpgsql immutable set search_path = pg_catalog as $fn$
declare
  e json;
  i int;
  moved text;
begin
  if body->'cols' is not null then
    return coalesce((select array_agg(kyber_corpus.row_text(r) order by o) from json_array_elements(body->'rows') with ordinality as x(r, o)), '{}');
  end if;
  for e in select * from json_array_elements(body->'edits') loop
    i := (e->>1)::int;
    if e->>0 = 'r' then
      live := live[1:i] || live[i + 2:];
    elsif e->>0 = 'a' then
      live := live[1:i] || kyber_corpus.row_text(e->2) || live[i + 1:];
    else
      moved := live[i + 1];
      live := live[1:i] || live[i + 2:];
      live := live[1:(e->>2)::int] || moved || live[(e->>2)::int + 1:];
    end if;
  end loop;
  return coalesce(live, '{}');
end $fn$;

-- The statement's rows now, as the role with the settings, run on kf: committed state only, like a rerun. A FOR loop's
-- query never plans in parallel, as a cursor's never does: wide reads the statement whole in one EXECUTE, whose plan may.
create function kyber_corpus.rows_of(q text, as_role text, settings text[], wide boolean default false) returns text[] language plpgsql as $fn$
declare
  r record;
  rows text[] := '{}';
  i int;
begin
  for i in 1 .. coalesce(pg_catalog.array_length(settings, 1), 0) / 2 loop
    begin
      perform pg_catalog.set_config(settings[2 * i - 1], settings[2 * i], true);
    exception when others then null;
    end;
  end loop;
  perform pg_catalog.set_config('role', as_role, true);
  if wide then
    execute 'select coalesce(pg_catalog.array_agg(kyber_corpus_wide::pg_catalog.text), ''{}'') from (' || q || ') as kyber_corpus_wide' into rows;
    return rows;
  end if;
  for r in execute q loop
    rows := pg_catalog.array_append(rows, r::pg_catalog.text);
  end loop;
  return rows;
end $fn$;
grant execute on function kyber_corpus.rows_of(text, text, text[], boolean) to public;

create function kyber_corpus.fresh(q text, as_role text, settings text[], wide boolean default false, out rows text[], out error text) language plpgsql security definer set search_path = pg_catalog as $fn$
begin
  perform kyber_corpus.link_fresh();
  rows := (select x from kyber_corpus.dblink('kf', format('select kyber_corpus.rows_of(%L, %L, %L, %L)', q, as_role, settings, wide)) as t(x text[]));
exception when others then
  rows := null;
  error := sqlerrm;
end $fn$;

-- Whether the statement, as the role with the settings, plans with a Gather, on kf.
create function kyber_corpus.plan_gathers(q text, as_role text, settings text[]) returns boolean language plpgsql as $fn$
declare
  i int;
  line text;
begin
  for i in 1 .. coalesce(pg_catalog.array_length(settings, 1), 0) / 2 loop
    begin
      perform pg_catalog.set_config(settings[2 * i - 1], settings[2 * i], true);
    exception when others then null;
    end;
  end loop;
  perform pg_catalog.set_config('role', as_role, true);
  for line in execute 'explain (costs off) ' || q loop
    if line like '%Gather%' then
      return true;
    end if;
  end loop;
  return false;
end $fn$;
grant execute on function kyber_corpus.plan_gathers(text, text, text[]) to public;

create function kyber_corpus.gathers(q text, as_role text, settings text[]) returns boolean language plpgsql security definer set search_path = pg_catalog as $fn$
begin
  perform kyber_corpus.link_fresh();
  return (select x from kyber_corpus.dblink('kf', format('select kyber_corpus.plan_gathers(%L, %L, %L)', q, as_role, settings)) as t(x boolean));
exception when others then
  return false;
end $fn$;

create function kyber_corpus.sorted(a text[]) returns text[] language sql immutable set search_path = pg_catalog as $fn$
  select coalesce(array_agg(x order by x collate "C"), '{}') from unnest(a) as x
$fn$;

-- One step of the oracle: a fresh run, then the live result once the worker has passed every commit before the fresh
-- run's end (kyber.position(), as sync() waits), against it. A difference is looked at again with a second fresh run:
-- one that differs from the first is a statement whose result moved on its own, not a miss.
create function kyber_corpus.check_step(ch bigint, sub_id bigint, ep bigint, after bigint, live text[], q text, as_role text, settings text[], step text, mark bigint, file text, n int, session text[],
  looks int default 0, out after_ bigint, out live_ text[], out verdict text, out detail text) language plpgsql security definer set search_path = pg_catalog as $fn$
declare
  f record;
  again text[];
  again_error text;
  wide text[];
  wide_error text;
  workers text := (select reset_val from pg_catalog.pg_settings where name = 'max_parallel_workers_per_gather');
  attempt int;
  variation text[];
  later text;
  later_detail text;
  first_live text[];
  pos pg_lsn;
  row_ record;
  caught boolean := false;
  deadline timestamptz;
  raced text;
begin
  after_ := after;
  live_ := live;
  select * into f from kyber_corpus.fresh(q, as_role, settings);
  pos := (select p from kyber_corpus.dblink('kc', 'select kyber.position()') as t(p pg_lsn));
  -- Long enough for a rerun that kyber.rerun_max_share holds back, after a slow one, on a loaded machine.
  deadline := clock_timestamp() + interval '30 seconds';
  <<waiting>>
  while clock_timestamp() < deadline loop
    for row_ in select * from kyber_corpus.dblink('kc', format('select seq, sub, body from kyber.next(%s, %s, %s, %s, %L::pg_lsn, %s)', ch, after_, 500, ep, pos, sub_id)) as t(seq bigint, sub bigint, body text) loop
      after_ := greatest(after_, row_.seq);
      if row_.sub = -1 then
        caught := (row_.body::json->>'processed')::pg_lsn >= pos;
      elsif row_.sub = 0 then
        -- A channel the worker took for a full table lost every subscription on it, and its client is told once: the
        -- live query is gone, and its rows would stay as they were while the position moves on.
        if row_.body::json->'expired' is not null then
          verdict := 'channel-lost';
          detail := row_.body;
          exit waiting;
        elsif row_.body::json->'waiting' is null then
          verdict := 'worker-lost';
          detail := row_.body;
          exit waiting;
        end if;
      elsif row_.sub = sub_id then
        if left(row_.body, 9) = '{"error":' then
          verdict := 'live-error';
          detail := row_.body::json->>'error';
          live_ := null;
          exit waiting;
        elsif row_.body::json->'warning' is null then
          live_ := kyber_corpus.apply(live_, row_.body::json);
          -- The worker numbers the bodies it queues for a subscription and says how many rows each leaves, as the
          -- driver checks: a body this probe missed shows as a gap, and one the worker never queued as a count the
          -- rows rebuilt do not reach.
          if row_.body::json->>'n' is not null and (row_.body::json->>'n')::bigint <> coalesce(nullif(current_setting('kyber_corpus.n', true), '')::bigint, 0) + 1 then
            verdict := 'gap';
            detail := format('body %s after body %s', row_.body::json->>'n', current_setting('kyber_corpus.n', true));
            exit waiting;
          elsif row_.body::json->>'digest' is not null and split_part(row_.body::json->>'digest', ':', 1)::int <> coalesce(array_length(live_, 1), 0) then
            verdict := 'digest';
            detail := format('body %s leaves %s rows rebuilt, %s at the worker', row_.body::json->>'n', coalesce(array_length(live_, 1), 0), split_part(row_.body::json->>'digest', ':', 1));
            exit waiting;
          end if;
          perform set_config('kyber_corpus.n', row_.body::json->>'n', false);
        end if;
      end if;
    end loop;
    exit when caught;
  end loop;
  if verdict is null and not caught then
    verdict := 'stuck';
    detail := format('waited for %s; the worker: %s', pos, (select x from kyber_corpus.dblink('kc', 'select kyber.server()') as t(x text)));
  elsif verdict = 'live-error' and detail like 'canceling statement due to user request%'
    and (select x from kyber_corpus.dblink('kc', 'select exists (select from kyber_corpus.cancels where at > clock_timestamp() - interval ''30 seconds'')') as t(x boolean)) then
    verdict := 'cancelled';
  elsif verdict = 'live-error' then
    -- Right if a fresh run fails too. One that does not is "raced" when another file's probe held a row of a table the
    -- plan reads changed while this probe ran: the changed row can make the statement raise, as a value doubled in a
    -- column with no unique index makes a scalar subquery return two rows, at a state no fresh run here looks at.
    if f.error is not null then
      verdict := 'both-error';
      detail := detail || ' | fresh: ' || f.error;
    else
      detail := detail || ' | fresh: ' || coalesce(array_length(f.rows, 1), 0) || ' rows';
      raced := (select x from kyber_corpus.dblink('kc', format('select string_agg(distinct w.file || '' changed '' || w.rel::regclass::text, '', '') from kyber_corpus.writes w where w.rel = any(%L::oid[]) and w.file <> %L and coalesce(w.ended, ''infinity'') > %L::timestamptz',
        coalesce(nullif(current_setting('kyber_corpus.rels', true), ''), '{}'), file, nullif(current_setting('kyber_corpus.began', true), ''))) as t(x text));
      if raced is not null then
        verdict := 'raced';
        detail := detail || ' | ' || raced;
      end if;
    end if;
  elsif verdict is null and f.error is not null then
    verdict := 'fresh-error';
    detail := f.error;
  elsif verdict is null and live_ = f.rows then
    verdict := case when step = 'first' and looks = 0 and session is distinct from f.rows then 'session' else 'same' end;
  elsif verdict is null then
    select * into again, again_error from kyber_corpus.fresh(q, as_role, settings);
    if again_error is not null or again is distinct from f.rows then
      verdict := 'unstable';
    elsif kyber_corpus.sorted(live_) = kyber_corpus.sorted(f.rows) then
      verdict := 'order';
    else
      verdict := 'differs';
    end if;
    detail := format('live %s rows, fresh %s', coalesce(array_length(live_, 1), 0), coalesce(array_length(f.rows, 1), 0));
  end if;
  -- The worker plans a run with no parallel workers and no index-only scan (observer.c), so a result that depends on
  -- its plan, as EXPLAIN's text and row_number() over () do, is the plan's when a fresh run planned that way agrees.
  -- A run alone may plan in parallel instead, as a client's query would with no index-only scan, under the server's
  -- max_parallel_workers_per_gather, which no session's setting changes (worker.c). Which of its workers' rows come first
  -- is a race no fresh run repeats on demand, so a result its plan decides is the plan's when the statement plans with a
  -- Gather as the worker would, and a serial run planned as the worker plans, one of up to twenty fresh runs in parallel
  -- with the server's workers or with four and no leader, or a serial run with hash aggregation, sorts, sequential scans
  -- or index scans off returns other rows than the first, or the live rows. A statement whose result every plan agrees
  -- on is judged as before.
  if verdict = 'differs' then
    select * into again, again_error from kyber_corpus.fresh(q, as_role, settings || array['max_parallel_workers_per_gather', '0', 'enable_indexonlyscan', 'off']);
    if again_error is null and again = live_ then
      verdict := 'plan';
    elsif kyber_corpus.gathers(q, as_role, settings || array['enable_indexonlyscan', 'off', 'max_parallel_workers_per_gather', workers]) then
      if again_error is null and again is distinct from f.rows then
        verdict := 'parallel';
      else
        -- The leader stays out, as a worker that started first would otherwise read every row itself: on a table of a
        -- few pages, workers that each take some of its blocks are what the race needs.
        for attempt in 1 .. 20 loop
          select * into wide, wide_error from kyber_corpus.fresh(q, as_role, settings || array['enable_indexonlyscan', 'off',
            'max_parallel_workers_per_gather', case when attempt % 2 = 1 then workers else '4' end, 'parallel_leader_participation', 'off'], true);
          if wide_error is null and (wide = live_ or wide is distinct from f.rows) then
            verdict := 'parallel';
            exit;
          end if;
        end loop;
        -- Tries in parallel can all lose the race the same way. A result serial plans disagree on, reading the rows in
        -- another order, as a LIMIT over ties does, depends on its plan all the same.
        if verdict = 'differs' then
          foreach variation slice 1 in array array[['enable_hashagg', 'off', 'enable_hashagg', 'off'], ['enable_sort', 'off', 'enable_sort', 'off'],
            ['enable_seqscan', 'off', 'enable_seqscan', 'off'], ['enable_indexscan', 'off', 'enable_bitmapscan', 'off']] loop
            select * into wide, wide_error from kyber_corpus.fresh(q, as_role, settings || array['max_parallel_workers_per_gather', '0'] || variation);
            if wide_error is null and wide is distinct from f.rows then
              verdict := 'parallel';
              exit;
            end if;
          end loop;
        end if;
      end if;
    end if;
  end if;
  -- Other files' probes write the same tables at once, so the live state at a position can fall between two of their
  -- commits where no fresh run looks. A difference is looked at again at later positions, up to three times, and so is
  -- a later look whose two fresh runs disagreed. One gone by then moved with their writes, and the last look's verdict
  -- stands for any other. The row kept is the first look's, its detail followed by each later look's.
  if (verdict = 'differs' or (verdict = 'unstable' and looks > 0)) and looks < 3 then
    first_live := live_;
    perform pg_sleep(0.2);
    select * into after_, live_, later, later_detail from kyber_corpus.check_step(ch, sub_id, ep, after_, live_, q, as_role, settings, step, mark, file, n, null, looks + 1);
    verdict := case when later in ('same', 'moved') then 'moved' else later end;
    detail := detail || '; then ' || later || coalesce(': ' || later_detail, '');
  end if;
  if verdict <> 'same' and looks = 0 then
    perform kyber_corpus.dblink_exec('kc', format('insert into kyber_corpus.compared (outcome, file, n, step, verdict, detail, live, fresh, again, session, query) values (%s, %L, %s, %L, %L, %L, %L, %L, %L, %L, %L)',
      mark, file, n, step, verdict, detail, coalesce(first_live, live_), f.rows, again, session, q));
  end if;
end $fn$;

-- The statement run in the session itself, as it reads there, rolled back: what the file's own session sees, which the
-- worker's run cannot (a temporary table, an open transaction's writes, a setting no subscription carries).
create function kyber_corpus.compare(q text, file text, n int) returns void language plpgsql as $fn$
declare
  r record;
  rows text[] := '{}';
begin
  begin
    for r in execute q loop
      rows := pg_catalog.array_append(rows, r::pg_catalog.text);
    end loop;
    raise exception using errcode = 'KC001';
  exception
    when sqlstate 'KC001' then null;
    when others then rows := null;
  end;
  -- apply() rebuilds the rows for each edit, so a large result costs its size times its edits: tenk1's, ten thousand
  -- rows updated by each write step, held one file's session for most of an hour. Past 2,000 rows it is probed alone.
  if coalesce(pg_catalog.array_length(rows, 1), 0) > 2000 then
    perform kyber_corpus.probe(q, file, n);
    return;
  end if;
  perform kyber_corpus.probe(q, file, n, true, rows);
end $fn$;
grant execute on function kyber_corpus.compare(text, text, int) to public;

create function kyber_corpus.probe(q text, file text, n int, compare boolean default false, session text[] default null) returns void language plpgsql security definer as $fn$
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
  first_body text;
  live text[];
  verdicts text[] := '{}';
  verdict_ text;
  detail_ text;
  at_ text;
  held text;
  changed text;
  allcols text;
  span bigint;
begin
  perform kyber_corpus.link();
  perform pg_catalog.set_config('kyber_corpus.began', began::text, false);
  mark := (select m from kyber_corpus.dblink('kc', pg_catalog.format('insert into kyber_corpus.outcome (file, n, kind, query) values (%L, %s, %L, %L) returning id', file, n, 'running', q)) as t(m bigint));
  select pg_catalog.array_agg(x) into settings from (
    select pg_catalog.unnest(array[s.name, s.setting]) as x from pg_catalog.pg_settings s
    where (s.source = 'session' or (compare and s.source = 'client')) and s.name not in ('role', 'session_authorization', 'client_encoding', 'application_name', 'lock_timeout', 'statement_timeout', 'idle_in_transaction_session_timeout')) y;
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
  perform pg_catalog.set_config('kyber_corpus.rels', coalesce(rels::text, '{}'), false);

  select t.id, t.epoch into sub_id, ep from kyber_corpus.dblink('kc', pg_catalog.format('select id, epoch from kyber.subscribe(%s, %L, null, %L::text[], %s)', ch, q, settings, pg_catalog.quote_literal(as_role) || '::regrole')) as t(id bigint, epoch bigint);

  deadline := pg_catalog.clock_timestamp() + interval '10 seconds';
  <<first>>
  while pg_catalog.clock_timestamp() < deadline loop
    for row_ in select * from kyber_corpus.next(ch, after, 250, ep, null) loop
      after := greatest(after, row_.seq);
      if row_.sub = 0 then
        kind := case when (row_.body::json)->'expired' is not null then 'channel-lost' else 'worker-lost' end;
        detail := row_.body;
        exit first;
      end if;
      -- A warning, such as a first run waiting for a lock an open transaction of the file holds, is not the first result.
      if row_.sub <> sub_id or (row_.body::json)->'warning' is not null then continue; end if;
      deliveries := deliveries + 1;
      first_body := row_.body;
      perform pg_catalog.set_config('kyber_corpus.n', coalesce((row_.body::json)->>'n', ''), false);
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
    perform kyber_corpus.dblink_exec('kc', 'insert into kyber_corpus.cancels default values');
    perform * from kyber_corpus.dblink('kc', 'select pg_cancel_backend((kyber.server()::json->>''worker'')::int)::text') as t(x text);
  end if;

  if compare and kind = 'ok' then
    select * into after, live, verdict_, detail_ from kyber_corpus.check_step(ch, sub_id, ep, after, kyber_corpus.apply('{}', first_body::json), q, as_role, settings, 'first', mark, file, n, session);
    verdicts := verdicts || ('first=' || verdict_);
    if verdict_ in ('stuck', 'worker-lost', 'channel-lost', 'cancelled', 'gap', 'digest', 'live-error', 'both-error', 'raced') then
      kind := case when verdict_ in ('live-error', 'both-error', 'raced') then 'rerun-error' else verdict_ end;
      detail := detail_;
    end if;
  end if;

  if kind = 'ok' and rels is not null then
    foreach rel in array rels[1:3] loop
      select pg_catalog.string_agg(pg_catalog.quote_ident(a.attname), ', ' order by a.attnum) into cols
      from pg_catalog.pg_attribute a
      where a.attrelid = rel and a.attnum > 0 and not a.attisdropped and a.attgenerated = '' and a.attidentity <> 'a';
      if cols is null then continue; end if;
      begin
        perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update %s set (%s) = row(%s) where ctid = (select ctid from %s limit 1)', kyber_corpus.qualified(rel), cols, cols, kyber_corpus.qualified(rel)));
        wrote := wrote + 1;
      exception when others then null;
      end;
      begin
        perform kyber_corpus.dblink_exec('kc', pg_catalog.format('with gone as (delete from %s where ctid = (select ctid from %s limit 1) returning %s) insert into %s (%s) select %s from gone', kyber_corpus.qualified(rel), kyber_corpus.qualified(rel), cols, kyber_corpus.qualified(rel), cols, cols));
        wrote := wrote + 1;
      exception when others then null;
      end;
    end loop;
    if wrote > 0 and compare then
      select * into after, live, verdict_, detail_ from kyber_corpus.check_step(ch, sub_id, ep, after, live, q, as_role, settings, 'rewrite', mark, file, n, null);
      verdicts := verdicts || ('rewrite=' || verdict_);
      if verdict_ in ('stuck', 'worker-lost', 'channel-lost', 'cancelled', 'gap', 'digest', 'live-error', 'both-error', 'raced') then
        kind := case when verdict_ in ('live-error', 'both-error', 'raced') then 'rerun-error' else verdict_ end;
        detail := detail_;
      end if;
    elsif wrote > 0 then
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
            kind := case when (row_.body::json)->'expired' is not null then 'channel-lost' else 'worker-lost' end;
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
  -- Changes that stay: one column of a row the table holds changed, the row deleted, then put back as it was. Each is
  -- a commit the result may or may not show, and the oracle says which.
  if compare and kind = 'ok' and rels is not null then
    foreach rel in array rels[1:2] loop
      exit when kind <> 'ok';
      at_ := (select x from kyber_corpus.dblink('kc', pg_catalog.format('select ctid::text from only %s limit 1', kyber_corpus.qualified(rel))) as t(x text));
      continue when at_ is null;
      held := (select x from kyber_corpus.dblink('kc', pg_catalog.format('select t::text from only %s t where ctid = %L', kyber_corpus.qualified(rel), at_)) as t(x text));
      span := (select x from kyber_corpus.dblink('kc', pg_catalog.format('insert into kyber_corpus.writes (rel, file) values (%s, %L) returning id', rel, file)) as t(x bigint));
      select pg_catalog.string_agg(pg_catalog.quote_ident(a.attname), ', ' order by a.attnum) into allcols
      from pg_catalog.pg_attribute a
      where a.attrelid = rel and a.attnum > 0 and not a.attisdropped and a.attgenerated = '';
      changed := null;
      for row_ in
        select a.attname, t.typcategory from pg_catalog.pg_attribute a join pg_catalog.pg_type t0 on t0.oid = a.atttypid join pg_catalog.pg_type t on t.oid = case when t0.typtype = 'd' then t0.typbasetype else t0.oid end
        where a.attrelid = rel and a.attnum > 0 and not a.attisdropped and a.attgenerated = '' and a.attidentity <> 'a' and t.typcategory in ('N', 'S', 'B', 'D')
        order by a.attnum
      loop
        begin
          changed := (select x from kyber_corpus.dblink('kc', pg_catalog.format('update only %s set %I = %s where ctid = %L and %I is not null returning ctid::text', kyber_corpus.qualified(rel), row_.attname,
            case row_.typcategory when 'N' then pg_catalog.format('%I + 1', row_.attname) when 'S' then pg_catalog.format('%I || ''x''', row_.attname) when 'B' then pg_catalog.format('not %I', row_.attname) else pg_catalog.format('%I + interval ''1 day''', row_.attname) end,
            at_, row_.attname)) as t(x text));
        exception when others then changed := null;
        end;
        exit when changed is not null;
      end loop;
      -- A check that raises (a fresh run past its timeout) is the probe's error, and the row still goes back: the
      -- change can make the file's next statement endless, as an edge that closes a cycle does a recursive query's.
      if changed is not null then
        at_ := changed;
        begin
          select * into after, live, verdict_, detail_ from kyber_corpus.check_step(ch, sub_id, ep, after, live, q, as_role, settings, 'update', mark, file, n, null);
          verdicts := verdicts || ('update=' || verdict_);
          if verdict_ in ('stuck', 'worker-lost', 'channel-lost', 'cancelled', 'gap', 'digest', 'live-error', 'both-error', 'raced') then
            kind := case when verdict_ in ('live-error', 'both-error', 'raced') then 'rerun-error' else verdict_ end;
            detail := detail_;
          end if;
        exception when others then
          kind := 'probe-error';
          detail := sqlerrm;
        end;
      end if;
      -- The row goes back as it was whatever the steps found, so that the file's later statements read what they would have.
      begin
        perform kyber_corpus.dblink_exec('kc', pg_catalog.format('delete from only %s where ctid = %L', kyber_corpus.qualified(rel), at_));
      exception when others then continue;
      end;
      if kind = 'ok' then
        begin
          select * into after, live, verdict_, detail_ from kyber_corpus.check_step(ch, sub_id, ep, after, live, q, as_role, settings, 'delete', mark, file, n, null);
          verdicts := verdicts || ('delete=' || verdict_);
          if verdict_ in ('stuck', 'worker-lost', 'channel-lost', 'cancelled', 'gap', 'digest', 'live-error', 'both-error', 'raced') then
            kind := case when verdict_ in ('live-error', 'both-error', 'raced') then 'rerun-error' else verdict_ end;
            detail := detail_;
          end if;
        exception when others then
          kind := 'probe-error';
          detail := sqlerrm;
        end;
      end if;
      begin
        perform kyber_corpus.dblink_exec('kc', pg_catalog.format('insert into %s (%s) overriding system value select %s from (select (%L::%s).*) h', kyber_corpus.qualified(rel), allcols, allcols, held, kyber_corpus.qualified(rel)));
      exception when others then
        verdicts := verdicts || 'restore-failed'::text;
        continue;
      end;
      perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update kyber_corpus.writes set ended = clock_timestamp() where id = %s', span));
      exit when kind <> 'ok';
      select * into after, live, verdict_, detail_ from kyber_corpus.check_step(ch, sub_id, ep, after, live, q, as_role, settings, 'insert', mark, file, n, null);
      verdicts := verdicts || ('insert=' || verdict_);
      if verdict_ in ('stuck', 'worker-lost', 'channel-lost', 'cancelled', 'gap', 'digest', 'live-error', 'both-error', 'raced') then
        kind := case when verdict_ in ('live-error', 'both-error', 'raced') then 'rerun-error' else verdict_ end;
        detail := detail_;
      end if;
    end loop;
  end if;
  perform * from kyber_corpus.dblink('kc', pg_catalog.format('select kyber.unsubscribe(%s)::text', sub_id)) as t(x text);
  perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update kyber_corpus.outcome set kind = %L, detail = %L, ms = %s, deliveries = %s, wrote = %s, compared = %L where id = %s', kind, detail, (pg_catalog.date_part('epoch', pg_catalog.clock_timestamp() - began) * 1000)::int, deliveries, wrote, pg_catalog.array_to_string(verdicts, ' '), mark));
exception when others then
  begin
    perform kyber_corpus.dblink_exec('kc', pg_catalog.format('update kyber_corpus.outcome set kind = %L, detail = %L where id = %s', 'probe-error', sqlerrm, mark));
  exception when others then null;
  end;
end $fn$;
grant execute on function kyber_corpus.probe(text, text, int, boolean, text[]) to public;
