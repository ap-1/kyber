-- What the observer refuses and runs, for each shape of query: through kyber.subscribe and kyber.next, as a client's are.
CREATE TABLE items (id int PRIMARY KEY, owner text NOT NULL, at timestamptz NOT NULL, title text);
CREATE INDEX ON items (owner, at);
INSERT INTO items SELECT g, 'u' || (g % 10), timestamptz '2026-01-01 00:00+00' + g * interval '1 hour', 't' || g FROM generate_series(1, 500) g;
CREATE TABLE notes (id int, body text);
CREATE UNLOGGED TABLE scratch (id int);
CREATE MATERIALIZED VIEW counts AS SELECT owner, count(*) FROM items GROUP BY owner;
ANALYZE items;
CREATE SEQUENCE channels;
-- Whether the worker reads the commit ring, a patched Postgres's, rather than decoding the WAL.
SELECT (kyber.core_info()::jsonb->>'core_hooks')::boolean AND coalesce(current_setting('kyber.core_mode', true), '') <> 'logical' AS ring \gset

-- A query made live on a channel of its own: its error, or how many rows its first result has. Given
-- a write, the write commits after that, and the outcome is the error, or how many edits the next
-- result has. The channel's nextval commits first: a worker starting waits for every transaction with
-- an xid to end, and kyber.subscribe waits for the worker. The subscription has to commit before the
-- worker can read it.
CREATE PROCEDURE live(q text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, write text DEFAULT NULL, INOUT outcome text DEFAULT NULL) LANGUAGE plpgsql AS $$
DECLARE
  channel bigint;
  s record;
  r record;
  seen bigint := 0;
BEGIN
  channel := nextval('channels');
  COMMIT;
  SELECT * INTO s FROM kyber.subscribe(channel, q, params, settings);
  COMMIT;
  FOR i IN 1..100 LOOP
    outcome := NULL;
    FOR r IN SELECT seq, sub, body::jsonb AS body FROM kyber.next(channel, seen, 200, s.epoch) LOOP
      seen := greatest(seen, r.seq);
      IF r.sub = s.id AND r.body ? 'error' THEN
        outcome := r.body->>'error';
      ELSIF r.sub = s.id AND r.body ? 'rows' AND write IS NULL THEN
        outcome := jsonb_array_length(r.body->'rows') || ' rows';
      ELSIF r.sub = s.id AND r.body ? 'rows' THEN
        EXECUTE write;
        COMMIT;
      ELSIF r.sub = s.id AND r.body ? 'edits' THEN
        outcome := jsonb_array_length(r.body->'edits') || ' edits';
      END IF;
    END LOOP;
    EXIT WHEN outcome IS NOT NULL;
  END LOOP;
  PERFORM kyber.unsubscribe(s.id);
END $$;

-- A range on an index, and the keys of the rows returned.
CALL live($$SELECT id FROM items WHERE owner = 'u3' AND at < '2026-01-05 00:00+00' ORDER BY at$$);
-- A sequential scan: the whole table.
CALL live($$SELECT count(*) FROM items$$);
-- A table without a replica identity: the whole table, even through an index.
CALL live($$SELECT * FROM notes$$);
-- Refused: the clock, a random value, a sequence, a catalog.
CALL live($$SELECT id FROM items WHERE at > now()$$);
CALL live($$SELECT id FROM items WHERE at > CURRENT_TIMESTAMP$$);
CALL live($$SELECT random()$$);
-- An unlogged table and a materialized view: refused by logical decoding, which reports none of their changes. The commit ring carries their rows, and a refresh's, so it runs them.
CALL live($$SELECT * FROM scratch$$) \gset
SELECT CASE WHEN :'ring' THEN :'outcome' = '0 rows' ELSE :'outcome' = 'The query reads public.scratch, an unlogged table, whose changes logical decoding does not report: select kyber.track(''public.scratch'') tracks it' END AS as_its_gear_says;
-- Tracked, it is read as any other table, and a write to it reaches the query.
SELECT kyber.track('scratch');
CALL live($$SELECT * FROM scratch$$, write => $$INSERT INTO scratch VALUES (1)$$);
CALL live($$SELECT * FROM counts$$) \gset
SELECT CASE WHEN :'ring' THEN :'outcome' = '10 rows' ELSE :'outcome' = 'The query reads public.counts, a materialized view, whose refreshes logical decoding does not report' END AS as_its_gear_says;
CALL live($$SELECT count(*) FROM pg_class$$);

-- A bitmap AND that stops at its first child, on the generic plan a rerun keeps: the children after it never computed their keys.
CREATE TABLE w (id int PRIMARY KEY, a int, c text);
CREATE INDEX ON w (a);
CREATE INDEX ON w (c);
INSERT INTO w SELECT g, g % 7, 'v' || (g % 5) FROM generate_series(1, 2000) g;
ANALYZE w;
CALL live('SELECT count(*) FROM w WHERE a = $1 AND c = $2', ARRAY['99999', 'v1'], ARRAY['plan_cache_mode', 'force_generic_plan', 'enable_indexscan', 'off', 'enable_seqscan', 'off'], $$INSERT INTO w VALUES (5000, 99999, 'v1')$$);

-- Keys on an enum and on an array, whose operator classes give pseudo-types.
CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
CREATE TABLE moods (id int PRIMARY KEY, m mood, tags text[]);
CREATE INDEX ON moods (m);
CREATE INDEX ON moods USING gin (tags);
INSERT INTO moods SELECT g, (ARRAY['sad','ok','happy'])[g % 3 + 1]::mood, ARRAY['t' || (g % 50)] FROM generate_series(1, 3000) g;
ANALYZE moods;
CALL live($$SELECT id FROM moods WHERE m = 'happy'$$, NULL, ARRAY['enable_seqscan', 'off']);
CALL live($$SELECT id FROM moods WHERE tags @> ARRAY['t7']$$, NULL, ARRAY['enable_seqscan', 'off']);

-- An array key the executor steps through, on an index that cannot search arrays: an empty or NULL
-- array leaves the scan key with no value, and any other only its last element, so the table is watched
-- whole: a row with the first element reaches the query.
CREATE TABLE hashed (id int PRIMARY KEY, c text);
CREATE INDEX ON hashed USING hash (c);
INSERT INTO hashed SELECT g, 'v' || g FROM generate_series(1, 2000) g;
ANALYZE hashed;
CALL live($$SELECT id FROM hashed WHERE c = ANY ('{}'::text[])$$, NULL, ARRAY['enable_seqscan', 'off', 'enable_indexscan', 'off']);
CALL live($$SELECT id FROM hashed WHERE c = ANY (NULL::text[])$$, NULL, ARRAY['enable_seqscan', 'off', 'enable_indexscan', 'off']);
CALL live($$SELECT id FROM hashed WHERE c = ANY ('{v1,v2}'::text[])$$, NULL, ARRAY['enable_seqscan', 'off', 'enable_indexscan', 'off'], $$INSERT INTO hashed VALUES (5001, 'v1')$$);

-- Refused: functions that read what the executor does not, which no commit reports. A large object's
-- reader, a table's size, its statistics; a function in PL/pgSQL is not one, its reads being observed.
SELECT lo_from_bytea(424242, 'x') > 0;
CALL live($$SELECT lo_get(424242)$$);
SELECT lo_unlink(424242);
CALL live($$SELECT pg_relation_size('items')$$);
CALL live($$SELECT pg_stat_get_live_tuples('items'::regclass)$$);
CREATE FUNCTION volatile_reader() RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM items WHERE owner = 'u1'); END $$;
CALL live($$SELECT volatile_reader()$$);

-- Refused: a sequence, a sample.
CREATE SEQUENCE seq;
CALL live($$SELECT last_value FROM seq$$);
CALL live($$SELECT count(*) FROM items TABLESAMPLE SYSTEM (50)$$);
