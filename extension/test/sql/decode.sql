-- The output plugin, through the SQL interface to a slot: which committed transactions reach a
-- read set. Each line is H <xid> <lsn> <subscriptions>; the xid and LSN vary, so they are blanked.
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

-- A function replaced under a read set reaches it, with no table written. One the query does not call does not.
CREATE TABLE replaced (id int PRIMARY KEY, k int);
INSERT INTO replaced VALUES (1, 1);
CREATE FUNCTION replaced_f(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1; END';
CREATE FUNCTION replaced_g(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1; END';
CREATE FUNCTION replaced_h(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1; END';
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress_f', 'kyber');
BEGIN;
SELECT kyber.capture_begin();
SELECT replaced_f(id) FROM replaced;
SELECT kyber.capture_end('kyber_regress_f', '1')::jsonb -> 'refused';
COMMIT;
BEGIN;
SELECT kyber.capture_begin();
SELECT replaced_g(id) FROM replaced;
SELECT kyber.capture_end('kyber_regress_f', '2')::jsonb -> 'refused';
COMMIT;
CREATE OR REPLACE FUNCTION replaced_h(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1 + 1; END';  -- nothing
CREATE OR REPLACE FUNCTION replaced_f(int) RETURNS int LANGUAGE plpgsql STABLE AS 'BEGIN RETURN $1 + 1; END';  -- 1
SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress_f', NULL, NULL);
SELECT pg_drop_replication_slot('kyber_regress_f');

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

-- A snapshot with more transactions in progress than fit on a line of a thousand bytes: the one that
-- counts comes last, and is still read.
SELECT pg_current_xact_id()::text AS before \gset
INSERT INTO late VALUES (2);
SELECT kyber.watch('kyber_regress2', '15', 'S ' || (:'before'::bigint - 500)::text || ' ' || (:'before'::bigint + 2)::text || ' ' || (SELECT string_agg((:'before'::bigint - g)::text, ',') FROM generate_series(1, 400) g) || ',' || (:'before'::bigint + 1)::text || E'\nR ' || 'late'::regclass::oid || E' C\n');
SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);

-- Any role can write a logical decoding message with kyber's prefix, naming any role, and it is
-- ignored unless kyber wrote it: here one that would crash the server if it were read.
CREATE ROLE kyber_plain;
SELECT oid AS me FROM pg_roles WHERE rolname = current_user \gset
SET ROLE kyber_plain;
SELECT 'emitted' FROM pg_logical_emit_message(false, 'kyber', repeat('0', 64) || E'\nkyber_regress2\n' || :me || E'\nset\n20\nR 1 K 1:23\nI 18446744073709551615\nx\n');
RESET ROLE;
SELECT 'emitted' FROM pg_logical_emit_message(false, 'kyber', E'kyber_regress2\n' || :me || E'\nset\n20\nR 1 K 1:23\nI 18446744073709551615\nx\n');
SELECT data FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);
DROP ROLE kyber_plain;

-- kyber.watch() takes any text: a length past the end is reported, and the read set watches everything.
SELECT kyber.watch('kyber_regress2', '21', E'R 1 K 1:23\nI 18446744073709551615\nx\n');
SELECT kyber.watch('kyber_regress2', '22', E'R 1 C\nG\nT 1 23 65 0 23 v 18446744073709551615\nx\n');
SELECT kyber.watch('kyber_regress2', '23', E'R 1 C\nG\nT 1 23 65 0 23 z 1\nx\n');
SELECT data FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);
SELECT kyber.unwatch('kyber_regress2', '21');
SELECT kyber.unwatch('kyber_regress2', '22');
SELECT kyber.unwatch('kyber_regress2', '23');

-- A term that names a function which does not take the column and the value counts as a match, and
-- is not called: texteq on an int column read the int as a pointer. So does one that names a function
-- anyone could have written, or an array function on a value that is not an array.
CREATE TABLE named (id int PRIMARY KEY, k int NOT NULL);
CREATE FUNCTION named_says(int, int) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN RAISE WARNING 'a function named in a read set ran'; RETURN false; END $$;
SELECT kyber.watch('kyber_regress2', '30', 'R ' || 'named'::regclass::oid || E' K 1:23\nG\nT 2 23 ' || 'texteq'::regproc::oid || E' 100 25 v 2\n41\n');
SELECT kyber.watch('kyber_regress2', '31', 'R ' || 'named'::regclass::oid || E' K 1:23\nG\nT 2 23 ' || 'named_says'::regproc::oid || E' 0 23 v 8\n00000001\n');
SELECT kyber.watch('kyber_regress2', '32', 'R ' || 'named'::regclass::oid || E' K 1:23\nG\nT 2 23 ' || 'int4eq'::regproc::oid || E' 0 23 a 8\n00000001\n');
SELECT kyber.watch('kyber_regress2', '33', 'R ' || 'named'::regclass::oid || E' K 1:23\nG\nT 2 23 ' || 'int4eq'::regproc::oid || E' 0 23 v 8\n00000001\n');
INSERT INTO named VALUES (1, 2);  -- k = 2: 30, 31 and 32 count as matches, and 33 compares and does not
SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);
SELECT kyber.unwatch('kyber_regress2', g::text) FROM generate_series(30, 33) g;

-- A value of a domain is read as its base type: reading it does not run the domain's check, which
-- in the worker would be any role's function run as a superuser.
CREATE FUNCTION checked_says(int[]) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN IF current_setting('kyber_regress.decoding', true) = 'on' THEN RAISE WARNING 'a domain check ran while decoding'; END IF; RETURN true; END $$;
CREATE DOMAIN checked_ints AS int[] CHECK (checked_says(VALUE));
CREATE TYPE checked_row AS (a checked_ints);
CREATE TABLE checked (id int PRIMARY KEY, a checked_ints, r checked_row);
CREATE INDEX ON checked USING gin (a);
INSERT INTO checked SELECT g, ARRAY[g]::checked_ints FROM generate_series(1, 2000) g;
ANALYZE checked;
BEGIN;
SET LOCAL enable_seqscan = off;
SELECT kyber.capture_begin();
SELECT count(*) FROM checked WHERE a @> ARRAY[5];
SELECT kyber.capture_end('kyber_regress2', '40')::jsonb -> 'refused';
COMMIT;
SELECT kyber.watch('kyber_regress2', '41', 'R ' || 'checked'::regclass::oid || E' F\nG\nT 3 ' || 'checked_row'::regtype::oid || ' ' || 'record_eq'::regproc::oid || ' 0 ' || 'checked_row'::regtype::oid || ' v 0' || E'\n\n');
INSERT INTO checked VALUES (9001, ARRAY[6], NULL);   -- no 5: nothing for 40, whose term compares without the check
INSERT INTO checked VALUES (9002, ARRAY[5], ROW(ARRAY[1]));   -- 5: reaches 40; 41 counts as a match
SET kyber_regress.decoding = 'on';
SELECT regexp_replace(data, '^H [0-9]+ [0-9A-F]+/[0-9A-F]+ ', 'H ') FROM pg_logical_slot_get_changes('kyber_regress2', NULL, NULL);
RESET kyber_regress.decoding;
SELECT pg_drop_replication_slot('kyber_regress2');
