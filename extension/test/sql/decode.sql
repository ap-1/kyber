-- Which committed transactions reach which live query, through the worker's decoding: each write is followed by the queries it reached, as the bodies kyber.next returns say.
-- A commit the delta path applies that leaves a result as it was sends no body, so every query here runs. The worker reads kyber.delta_path when it starts, so the one capture.sql started ends first.
DO $$ BEGIN
  EXECUTE format('ALTER DATABASE %I SET kyber.delta_path = off', current_database());
  PERFORM pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'kyber worker';
  FOR i IN 1..100 LOOP
    PERFORM pg_stat_clear_snapshot();
    EXIT WHEN NOT EXISTS (SELECT FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'kyber worker')
      AND NOT EXISTS (SELECT FROM pg_replication_slots WHERE database = current_database() AND active);
    PERFORM pg_sleep(0.05);
  END LOOP;
END $$;
-- Where the reading has got to, in settings: the helpers below write nothing while they wait, so that no transaction of theirs is open while the worker runs a query.
SELECT set_config('kyber_regress.after', '0', false), set_config('kyber_regress.epoch', '', false) \gset
CREATE TEMP TABLE watching (id bigint PRIMARY KEY, label text NOT NULL);
-- Whether the worker reads the commit ring, a patched Postgres's, rather than decoding the WAL.
SELECT (kyber.core_info()::jsonb->>'core_hooks')::boolean AND coalesce(current_setting('kyber.core_mode', true), '') <> 'logical' AS ring \gset

-- Makes a query live on channel 7 under a label, and reads its first result.
CREATE PROCEDURE watch(label text, q text, settings text[] DEFAULT NULL) LANGUAGE plpgsql AS $$
DECLARE
  s record;
  seen bigint;
  first boolean := false;
BEGIN
  SELECT * INTO s FROM kyber.subscribe(7, q, NULL, settings);
  INSERT INTO watching VALUES (s.id, label);
  IF current_setting('kyber_regress.epoch') = '' THEN
    PERFORM set_config('kyber_regress.epoch', s.epoch::text, false);
  END IF;
  COMMIT;
  seen := current_setting('kyber_regress.after')::bigint;
  FOR i IN 1..100 LOOP
    SELECT coalesce(max(n.seq), seen), coalesce(bool_or(n.sub = s.id), false) INTO seen, first FROM kyber.next(7, seen, 200, s.epoch) n WHERE n.sub > 0;
    EXIT WHEN first;
  END LOOP;
  PERFORM set_config('kyber_regress.after', seen::text, false);
  IF NOT first THEN
    RAISE EXCEPTION 'no first result for %', label;
  END IF;
END $$;

-- The labels of the queries reached since the last call, once the worker has passed every commit so far. kyber.next returns as soon as it has bodies: its last row says whether the worker had passed the position.
CREATE FUNCTION reached() RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  pos pg_lsn := kyber.position();
  seen bigint := current_setting('kyber_regress.after')::bigint;
  passed boolean := false;
  subs bigint[] := '{}';
  r record;
  labels text;
BEGIN
  FOR i IN 1..100 LOOP
    FOR r IN SELECT seq, sub, body::jsonb AS body FROM kyber.next(7, seen, 10000, current_setting('kyber_regress.epoch')::bigint, pos) LOOP
      IF r.sub > 0 THEN
        seen := greatest(seen, r.seq);
        subs := subs || r.sub;
      ELSIF r.sub = -1 AND (r.body->>'processed')::pg_lsn >= pos THEN
        passed := true;
      END IF;
    END LOOP;
    EXIT WHEN passed;
  END LOOP;
  PERFORM set_config('kyber_regress.after', seen::text, false);
  SELECT string_agg(DISTINCT w.label, ',' ORDER BY w.label) INTO labels FROM watching w WHERE w.id = ANY (subs);
  RETURN coalesce(labels, '-');
END $$;

CREATE FUNCTION forget(which text) RETURNS void LANGUAGE sql AS $$
  SELECT kyber.unsubscribe(id) FROM watching WHERE label = which;
  DELETE FROM watching WHERE label = which;
$$;

CREATE TABLE things (id int PRIMARY KEY, k int NOT NULL, v text);
CREATE INDEX ON things (k);
INSERT INTO things SELECT g, g % 10, 'v' FROM generate_series(1, 200) g;
ANALYZE things;

-- One query reads k = 3 by its index, the other the whole table.
CALL watch('range', 'SELECT count(*) FROM things WHERE k = 3', ARRAY['enable_seqscan', 'off', 'enable_bitmapscan', 'off']);
CALL watch('whole', 'SELECT count(*) FROM things');
SELECT reached();

INSERT INTO things VALUES (1001, 5, 'outside');
SELECT reached();                                     -- whole
INSERT INTO things VALUES (1002, 3, 'inside');
SELECT reached();                                     -- range, whole
UPDATE things SET v = 'w' WHERE id = 13;
SELECT reached();                                     -- a row range read: range, whole
UPDATE things SET k = 4 WHERE id = 23;
SELECT reached();                                     -- moves out of range: its key reaches range, and whole
BEGIN; INSERT INTO things VALUES (1003, 3, 'x'); ROLLBACK;
SELECT reached();                                     -- rolled back: nothing
SELECT forget('whole');
UPDATE things SET v = 'w' WHERE id = 14;
SELECT reached();                                     -- k = 4, outside range, and whole is gone: nothing

-- Values that a session's settings would print differently are compared in binary: a date read under DateStyle 'SQL, DMY' still matches the same date.
CREATE TABLE days (id int PRIMARY KEY, d date NOT NULL);
CREATE INDEX ON days (d);
INSERT INTO days SELECT g, date '2031-01-01' + g FROM generate_series(1, 500) g;
ANALYZE days;
CALL watch('day', $$SELECT count(*) FROM days WHERE d = '2031-03-10'$$, ARRAY['DateStyle', 'SQL, DMY', 'enable_seqscan', 'off', 'enable_bitmapscan', 'off']);
SELECT reached();
INSERT INTO days VALUES (9001, '2032-10-03');
SELECT reached();                                     -- 3 October: nothing
INSERT INTO days VALUES (9002, '2031-03-10');
SELECT reached();                                     -- 10 March, as read: day

-- Ranges on an enum, an array and a column retyped under the query.
CREATE TYPE dmood AS ENUM ('sad', 'ok', 'happy');
CREATE TABLE dmoods (id int PRIMARY KEY, m dmood, tags text[], code text);
CREATE INDEX ON dmoods (m);
CREATE INDEX ON dmoods USING gin (tags);
CREATE INDEX ON dmoods (code);
INSERT INTO dmoods SELECT g, (ARRAY['sad','ok','happy'])[g % 3 + 1]::dmood, ARRAY['t' || (g % 50)], 'c' || g FROM generate_series(1, 3000) g;
ANALYZE dmoods;
CALL watch('moods', $$SELECT (SELECT count(*) FROM dmoods WHERE m = 'happy'), (SELECT count(*) FROM dmoods WHERE tags @> ARRAY['t7']), (SELECT count(*) FROM dmoods WHERE code = 'c7')$$, ARRAY['enable_seqscan', 'off']);
SELECT reached();
UPDATE dmoods SET m = 'sad' WHERE id = 3001;
SELECT reached();                                     -- no such row: nothing
UPDATE dmoods SET m = 'happy' WHERE id = 1;
SELECT reached();                                     -- into the enum range: moods
UPDATE dmoods SET tags = ARRAY['t7', 'x'] WHERE id = 2;
SELECT reached();                                     -- into the array range: moods
ALTER TABLE dmoods ALTER code TYPE varchar;
SELECT reached();                                     -- DDL on a table it read: moods
BEGIN; ALTER TABLE dmoods ALTER code TYPE text; UPDATE dmoods SET code = 'c8' WHERE id = 9; COMMIT;
SELECT reached();                                     -- a change after the column changed type, in one transaction: a match, moods

-- A partition attached under a query of its parent: rows appear.
CREATE TABLE parent (id int, k int) PARTITION BY RANGE (id);
CREATE TABLE part1 PARTITION OF parent FOR VALUES FROM (0) TO (100);
CREATE TABLE part2 (id int, k int);
INSERT INTO part1 VALUES (1, 1);
INSERT INTO part2 VALUES (150, 1);
CALL watch('parent', 'SELECT count(*) FROM parent');
SELECT reached();
ALTER TABLE parent ATTACH PARTITION part2 FOR VALUES FROM (100) TO (200);
SELECT reached();                                     -- parent

-- A function replaced under a live query reaches it, with no table written. Every query runs again, and one whose result does not change sends nothing.
CREATE TABLE replaced (id int PRIMARY KEY);
INSERT INTO replaced VALUES (1);
CREATE FUNCTION replaced_f(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1; END';
CREATE FUNCTION replaced_h(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1; END';
CALL watch('replaced', 'SELECT replaced_f(id) FROM replaced');
SELECT reached();
CREATE OR REPLACE FUNCTION replaced_h(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1 + 1; END';
SELECT reached();                                     -- no query calls it: nothing
CREATE OR REPLACE FUNCTION replaced_f(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1 + 1; END';
SELECT reached();                                     -- replaced

-- Any role can write a logical decoding message with kyber's prefix, naming any role, and the plugin reads none: one that would drop a live query leaves it live, and one whose length runs past its end crashes nothing.
CREATE ROLE kyber_plain;
SELECT 'kyber_worker_' || oid AS slot FROM pg_database WHERE datname = current_database() \gset
SELECT id AS target FROM watching WHERE label = 'replaced' \gset
SET ROLE kyber_plain;
SELECT 'emitted' FROM pg_logical_emit_message(false, 'kyber', :'slot' || E'\n10\ndrop\n' || :'target' || E'\n');
SELECT 'emitted' FROM pg_logical_emit_message(true, 'kyber', :'slot' || E'\n10\ndrop\n' || :'target' || E'\n');
SELECT 'emitted' FROM pg_logical_emit_message(false, 'kyber', :'slot' || E'\n10\nset\n' || :'target' || E'\nR 1 K 1:23\nI 18446744073709551615\nx\n');
RESET ROLE;
DROP ROLE kyber_plain;
UPDATE replaced SET id = 2;
SELECT reached();                                     -- replaced, still live

-- A value of a domain is read as its base type while decoding: reading it runs no check, which in the worker would be any role's function run as a superuser.
CREATE FUNCTION checked_says(int[]) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN IF current_setting('application_name') = 'kyber worker' AND (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN RAISE EXCEPTION 'a domain check ran as a superuser in the worker'; END IF; RETURN true; END $$;
CREATE DOMAIN checked_ints AS int[] CHECK (checked_says(VALUE));
CREATE TABLE checked (id int PRIMARY KEY, a checked_ints);
CREATE INDEX ON checked USING gin (a);
INSERT INTO checked SELECT g, ARRAY[g]::checked_ints FROM generate_series(1, 2000) g;
ANALYZE checked;
CALL watch('checked', 'SELECT count(*) FROM checked WHERE a @> ARRAY[5]', ARRAY['enable_seqscan', 'off']);
SELECT reached();
INSERT INTO checked VALUES (9001, ARRAY[6]);
-- No 5: nothing. On the commit ring, the query runs: its filter weighs no array, whose operators look up the type cache, and an insert into a GIN index's pending list reaches every scan of the index.
SELECT reached() = CASE WHEN :'ring' THEN 'checked' ELSE '-' END AS as_its_gear_says;
INSERT INTO checked VALUES (9002, ARRAY[5]);
SELECT reached();                                     -- 5: checked

-- Every query here ran.
SELECT (kyber.server()::jsonb->>'deltas')::bigint AS deltas;

-- Its slot would keep the next run's DROP DATABASE out.
DO $$ BEGIN
  EXECUTE format('ALTER DATABASE %I RESET kyber.delta_path', current_database());
  PERFORM pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND backend_type = 'kyber worker';
  FOR i IN 1..100 LOOP
    EXIT WHEN NOT EXISTS (SELECT FROM pg_replication_slots WHERE database = current_database() AND active);
    PERFORM pg_sleep(0.05);
  END LOOP;
END $$;
