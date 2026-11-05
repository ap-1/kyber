-- What the observer records for each shape of query. Oids vary, so they are blanked.
CREATE TABLE items (id int PRIMARY KEY, owner text NOT NULL, at timestamptz NOT NULL, title text);
CREATE INDEX ON items (owner, at);
INSERT INTO items SELECT g, 'u' || (g % 10), timestamptz '2026-01-01 00:00+00' + g * interval '1 hour', 't' || g FROM generate_series(1, 500) g;
CREATE TABLE notes (id int, body text);
CREATE UNLOGGED TABLE scratch (id int);
CREATE MATERIALIZED VIEW counts AS SELECT owner, count(*) FROM items GROUP BY owner;
ANALYZE items;

CREATE FUNCTION captured(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
  PERFORM kyber.capture_begin();
  EXECUTE q;
  r := kyber.capture_end(NULL, NULL);
  RETURN regexp_replace(r, '"oid":[0-9]+', '"oid":_', 'g');
END $$;

-- A range on an index, and the keys of the rows returned.
SELECT captured($$SELECT id FROM items WHERE owner = 'u3' AND at < '2026-01-05' ORDER BY at$$);
-- A sequential scan: the whole table.
SELECT captured($$SELECT count(*) FROM items$$);
-- A table without a replica identity: the whole table, even through an index.
SELECT captured($$SELECT * FROM notes$$);
-- Refused: the clock, a random value, a sequence, an unlogged table, a materialized view, a catalog.
SELECT captured($$SELECT id FROM items WHERE at > now()$$);
SELECT captured($$SELECT id FROM items WHERE at > CURRENT_TIMESTAMP$$);
SELECT captured($$SELECT random()$$);
SELECT captured($$SELECT * FROM scratch$$);
SELECT captured($$SELECT * FROM counts$$);
SELECT captured($$SELECT count(*) FROM pg_class$$);
-- After a capture, an ordinary query records nothing.
SELECT count(*) FROM items WHERE owner = 'u1';
SELECT kyber.capture_end(NULL, NULL);

-- A bitmap AND that stops at its first child: the children after it never computed their keys.
CREATE TABLE w (id int PRIMARY KEY, a int, c text);
CREATE INDEX ON w (a);
CREATE INDEX ON w (c);
INSERT INTO w SELECT g, g % 7, 'v' || (g % 5) FROM generate_series(1, 2000) g;
ANALYZE w;
SET plan_cache_mode = force_generic_plan;
SET enable_indexscan = off;
SET enable_seqscan = off;
PREPARE wq(int, text) AS SELECT count(*) FROM w WHERE a = $1 AND c = $2;
CREATE FUNCTION captured_wq() RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
  PERFORM kyber.capture_begin();
  EXECUTE 'EXECUTE wq(99999, ''v1'')';
  r := kyber.capture_end(NULL, NULL);
  RETURN regexp_replace(r, '"oid":[0-9]+', '"oid":_', 'g');
END $$;
SELECT captured_wq();
RESET plan_cache_mode;
RESET enable_indexscan;
RESET enable_seqscan;

-- Keys on an enum and on an array, whose operator classes give pseudo-types.
CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
CREATE TABLE moods (id int PRIMARY KEY, m mood, tags text[]);
CREATE INDEX ON moods (m);
CREATE INDEX ON moods USING gin (tags);
INSERT INTO moods SELECT g, (ARRAY['sad','ok','happy'])[g % 3 + 1]::mood, ARRAY['t' || (g % 50)] FROM generate_series(1, 3000) g;
ANALYZE moods;
SET enable_seqscan = off;
SELECT captured($$SELECT id FROM moods WHERE m = 'happy'$$);
SELECT captured($$SELECT id FROM moods WHERE tags @> ARRAY['t7']$$);
RESET enable_seqscan;

-- An array key the executor steps through, on an index that cannot search arrays: an empty or NULL
-- array leaves the scan key with no value, and any other only its last element, so the table is watched whole.
CREATE TABLE hashed (id int PRIMARY KEY, c text);
CREATE INDEX ON hashed USING hash (c);
INSERT INTO hashed SELECT g, 'v' || g FROM generate_series(1, 2000) g;
ANALYZE hashed;
SET enable_seqscan = off;
SET enable_indexscan = off;
SELECT captured($$SELECT id FROM hashed WHERE c = ANY ('{}'::text[])$$);
SELECT captured($$SELECT id FROM hashed WHERE c = ANY (NULL::text[])$$);
SELECT captured($$SELECT id FROM hashed WHERE c = ANY ('{v1,v2}'::text[])$$);
RESET enable_indexscan;
RESET enable_seqscan;

-- A capture's memory follows the keys it keeps, not the rows returned: here one key, a hundred thousand times.
BEGIN;
SET LOCAL enable_seqscan = off;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_material = off;
SET LOCAL enable_memoize = off;
SELECT kyber.capture_begin();
SELECT count(*) FROM generate_series(1, 100000) g JOIN hashed h ON h.id = g * 0 + 1;
SELECT sum(total_bytes) < 1000000 AS bounded FROM pg_backend_memory_contexts WHERE name = 'kyber capture';
ROLLBACK;

-- Refused: functions that read what the executor does not, which no commit reports. A large object's
-- reader, a table's size, its statistics; a function in PL/pgSQL is not one, its reads being observed.
SELECT lo_from_bytea(424242, 'x') > 0;
SELECT captured($$SELECT lo_get(424242)$$);
SELECT lo_unlink(424242);
SELECT captured($$SELECT pg_relation_size('items')$$);
SELECT captured($$SELECT pg_stat_get_live_tuples('items'::regclass)$$);
CREATE FUNCTION volatile_reader() RETURNS bigint LANGUAGE plpgsql AS $$ BEGIN RETURN (SELECT count(*) FROM items WHERE owner = 'u1'); END $$;
SELECT captured($$SELECT volatile_reader()$$);

-- Refused: a sequence, a sample.
CREATE SEQUENCE seq;
SELECT captured($$SELECT last_value FROM seq$$);
SELECT captured($$SELECT count(*) FROM items TABLESAMPLE SYSTEM (50)$$);
-- No capture is active.
SELECT kyber.capture_end('s', '1');
