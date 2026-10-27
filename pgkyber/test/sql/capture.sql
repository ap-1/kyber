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
