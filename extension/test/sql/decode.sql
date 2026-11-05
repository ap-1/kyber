-- The output plugin, through the SQL interface to a slot: which committed transactions reach a
-- read set. Each line is H <xid> <lsn> <subscriptions>; the xid and LSN vary, so they are blanked.
-- Slots made by this session name the plugin, which output_plugin_libraries must list where it exists.
DO $$ BEGIN
  IF EXISTS (SELECT FROM pg_settings WHERE name = 'output_plugin_libraries') THEN
    PERFORM set_config('output_plugin_libraries', 'pgoutput, test_decoding, kyber', false);
  END IF;
END $$;
CREATE TABLE things (id int PRIMARY KEY, k int NOT NULL, v text);
CREATE INDEX ON things (k);
INSERT INTO things SELECT g, g % 10, 'v' FROM generate_series(1, 200) g;
ANALYZE things;
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress', 'kyber');

-- Subscription 1 reads k = 3 by its index; subscription 2 reads the whole table.
BEGIN;
SET LOCAL enable_seqscan = off;
SET LOCAL enable_bitmapscan = off;
SELECT kyber.capture_begin();
SELECT count(*) FROM things WHERE k = 3;
SELECT (kyber.capture_end('kyber_regress', '1')::jsonb -> 'relations' -> 0) - 'oid';
COMMIT;
SELECT kyber.watch('kyber_regress', '2', 'R ' || 'things'::regclass::oid || E' C\n');

INSERT INTO things VALUES (1001, 5, 'outside');      -- reaches 2
INSERT INTO things VALUES (1002, 3, 'inside');       -- reaches 1 and 2
UPDATE things SET v = 'w' WHERE id = 13;              -- a row 1 read: 1 and 2
UPDATE things SET k = 4 WHERE id = 23;                -- moves out of 1's range: its key reaches 1 (and 2)
BEGIN; INSERT INTO things VALUES (1003, 3, 'x'); ROLLBACK;   -- rolled back: nothing
SELECT kyber.unwatch('kyber_regress', '2');
UPDATE things SET v = 'w' WHERE id = 14;              -- k = 4, outside 1: nothing

SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress', NULL, NULL);

-- Another role's read set is refused on this slot.
CREATE ROLE kyber_other;
GRANT USAGE ON SCHEMA kyber TO kyber_other;
SET ROLE kyber_other;
SELECT kyber.watch('kyber_regress', '3', E'A\n');
RESET ROLE;
SELECT data FROM pg_logical_slot_get_changes('kyber_regress', NULL, NULL);
SELECT pg_drop_replication_slot('kyber_regress');
REVOKE USAGE ON SCHEMA kyber FROM kyber_other;
DROP ROLE kyber_other;

-- Values that a session's settings would print differently travel in binary: a date captured
-- under DateStyle 'SQL, DMY' still matches the same date.
CREATE TABLE days (id int PRIMARY KEY, d date NOT NULL);
CREATE INDEX ON days (d);
INSERT INTO days SELECT g, date '2031-01-01' + g FROM generate_series(1, 500) g;
ANALYZE days;
CREATE TYPE dmood AS ENUM ('sad', 'ok', 'happy');
CREATE TABLE dmoods (id int PRIMARY KEY, m dmood, tags text[], code text);
CREATE INDEX ON dmoods (m);
CREATE INDEX ON dmoods USING gin (tags);
CREATE INDEX ON dmoods (code);
INSERT INTO dmoods SELECT g, (ARRAY['sad','ok','happy'])[g % 3 + 1]::dmood, ARRAY['t' || (g % 50)], 'c' || g FROM generate_series(1, 3000) g;
ANALYZE dmoods;
CREATE TABLE parent (id int, k int) PARTITION BY RANGE (id);
CREATE TABLE part1 PARTITION OF parent FOR VALUES FROM (0) TO (100);
CREATE TABLE part2 (id int, k int);
INSERT INTO part1 VALUES (1, 1);
INSERT INTO part2 VALUES (150, 1);
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress2', 'kyber');

BEGIN;
SET LOCAL DateStyle = 'SQL, DMY';
SET LOCAL enable_seqscan = off;
SET LOCAL enable_bitmapscan = off;
SELECT kyber.capture_begin();
SELECT count(*) FROM days WHERE d = '2031-03-10';
SELECT (kyber.capture_end('kyber_regress2', '10')::jsonb -> 'relations' -> 0) - 'oid';
COMMIT;
BEGIN;
SET LOCAL enable_seqscan = off;
SELECT kyber.capture_begin();
SELECT count(*) FROM dmoods WHERE m = 'happy';
SELECT count(*) FROM dmoods WHERE tags @> ARRAY['t7'];
SELECT count(*) FROM dmoods WHERE code = 'c7';
SELECT kyber.capture_end('kyber_regress2', '11')::jsonb -> 'refused';
COMMIT;
BEGIN;
SELECT kyber.capture_begin();
SELECT count(*) FROM parent;
SELECT kyber.capture_end('kyber_regress2', '12')::jsonb -> 'refused';
COMMIT;

INSERT INTO days VALUES (9001, '2032-10-03');            -- 3 October: nothing
INSERT INTO days VALUES (9002, '2031-03-10');            -- 10 March, as captured: 10
UPDATE dmoods SET m = 'sad' WHERE id = 3001;               -- no such row: nothing
UPDATE dmoods SET m = 'happy' WHERE id = 1;                -- into the enum range: 11
UPDATE dmoods SET tags = ARRAY['t7', 'x'] WHERE id = 2;    -- into the array range: 11
ALTER TABLE dmoods ALTER code TYPE int USING length(code); -- DDL on a table 11 read: 11
UPDATE dmoods SET code = 8 WHERE id = 9;                   -- the column changed type: a match, 11
ALTER TABLE parent ATTACH PARTITION part2 FOR VALUES FROM (100) TO (200);  -- rows appear in parent: 12

SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);

-- A commit in the WAL before a read set, which the read set's snapshot does not show, is reported
-- for it at once: here a snapshot written by hand that lists a committed transaction as running.
CREATE TABLE late (id int PRIMARY KEY);
SELECT pg_current_xact_id()::text AS before \gset
INSERT INTO late VALUES (1);
-- The insert's xid is before + 1: a snapshot whose xmax is that xid does not show it (13), one
-- whose xmin is past it does (14).
SELECT kyber.watch('kyber_regress2', '13', 'S ' || (:'before'::bigint + 1)::text || ' ' || (:'before'::bigint + 1)::text || E'\nR ' || 'late'::regclass::oid || E' C\n');
SELECT kyber.watch('kyber_regress2', '14', 'S ' || (:'before'::bigint + 2)::text || ' ' || (:'before'::bigint + 2)::text || E'\nR ' || 'late'::regclass::oid || E' C\n');
SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);
SELECT pg_drop_replication_slot('kyber_regress2');

-- Past logical_decoding_work_mem a transaction is streamed: its changes are matched as it writes,
-- and only its commit reports what they reached. An abort forgets it, a subtransaction's its own.
SET logical_decoding_work_mem = '64kB';
CREATE TABLE streamed (id int PRIMARY KEY, k int NOT NULL);
CREATE INDEX ON streamed (k);
INSERT INTO streamed SELECT g, g % 10 FROM generate_series(1, 200) g;
ANALYZE streamed;
CREATE TABLE streamed_other (id int PRIMARY KEY);
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_stream', 'kyber');
BEGIN;
SET LOCAL enable_seqscan = off;
SET LOCAL enable_bitmapscan = off;
SELECT kyber.capture_begin();
SELECT count(*) FROM streamed WHERE k = 3;
SELECT kyber.capture_end('kyber_stream', '1') IS NOT NULL;
COMMIT;
SELECT kyber.watch('kyber_stream', '2', 'R ' || 'streamed'::regclass::oid || E' C\n');

INSERT INTO streamed SELECT g, 3 FROM generate_series(1000, 6000) g;                     -- reaches 1 and 2
INSERT INTO streamed SELECT g, 4 FROM generate_series(10000, 15000) g;                   -- reaches 2
BEGIN; INSERT INTO streamed SELECT g, 3 FROM generate_series(20000, 25000) g; ROLLBACK;  -- rolled back: nothing
BEGIN;
INSERT INTO streamed_other VALUES (1);
SAVEPOINT a;
INSERT INTO streamed SELECT g, 3 FROM generate_series(30000, 35000) g;
ROLLBACK TO a;
INSERT INTO streamed VALUES (40000, 4);
COMMIT;                                                                                  -- its savepoint's rows are gone: reaches 2
BEGIN;
SAVEPOINT a;
SAVEPOINT b;
INSERT INTO streamed SELECT g, 3 FROM generate_series(50000, 55000) g;
RELEASE b;
ROLLBACK TO a;
INSERT INTO streamed_other VALUES (2);
COMMIT;                                                                                  -- a child of a rolled-back savepoint: nothing
BEGIN;
SAVEPOINT a;
INSERT INTO streamed SELECT g, 3 FROM generate_series(60000, 65000) g;
RELEASE a;
COMMIT;                                                                                  -- a released savepoint: reaches 1 and 2

SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_stream', NULL, NULL);

-- They were streamed: without that, every line above would be the same.
DO $$ BEGIN
  FOR i IN 1 .. 100 LOOP
    EXIT WHEN (SELECT stream_txns > 0 FROM pg_stat_replication_slots WHERE slot_name = 'kyber_stream');
    PERFORM pg_sleep(0.1);
    PERFORM pg_stat_clear_snapshot();
  END LOOP;
END $$;
SELECT stream_txns > 0 AS streamed FROM pg_stat_replication_slots WHERE slot_name = 'kyber_stream';
SELECT pg_drop_replication_slot('kyber_stream');
RESET logical_decoding_work_mem;
