-- Decoding that ends in an error takes the plugin's memory with it, and no shutdown callback runs. Another
-- plugin's decoding in the same session then runs invalidations, which reach the plugin's callback: it must
-- find nothing of the first left. A build with assertions or AddressSanitizer fails here without that; this
-- is a file of its own so that nothing else in the session reuses the freed memory first.
\set VERBOSITY terse
CREATE TABLE erring (id int PRIMARY KEY, t text);
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress_a', 'kyber');
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress_b', 'test_decoding');
-- No collation: comparing text raises an error inside the change callback.
SELECT kyber.watch('kyber_regress_a', '50', 'R ' || 'erring'::regclass::oid || E' F\nG\nT 2 25 ' || 'texteq'::regproc::oid || E' 0 25 v 2\n41\n');
INSERT INTO erring VALUES (1, 'a');
ALTER TABLE erring ADD COLUMN extra int;
SELECT count(*) FROM pg_logical_slot_peek_changes('kyber_regress_a', NULL, NULL);
SELECT count(*) > 0 AS decoded FROM pg_logical_slot_peek_changes('kyber_regress_b', NULL, NULL);
SELECT pg_drop_replication_slot('kyber_regress_a');
SELECT pg_drop_replication_slot('kyber_regress_b');
