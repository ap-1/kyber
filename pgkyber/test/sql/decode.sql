-- The output plugin, through the SQL interface to a slot: which committed transactions reach a
-- read set. Each line is H <xid> <lsn> <subscriptions>; the xid and LSN vary, so they are blanked.
CREATE TABLE things (id int PRIMARY KEY, k int NOT NULL, v text);
CREATE INDEX ON things (k);
INSERT INTO things SELECT g, g % 10, 'v' FROM generate_series(1, 200) g;
ANALYZE things;
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress', 'pgkyber');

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
