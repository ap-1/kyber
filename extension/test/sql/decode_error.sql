-- Decoding that ends in an error takes the plugin's memory with it, and no shutdown callback runs. Another plugin's decoding in the same session then runs invalidations, which reach the plugin's callback: it must find nothing of the first left. A build with assertions or AddressSanitizer fails here without that; this is a file of its own so that nothing else in the session reuses the freed memory first.
\set VERBOSITY terse
-- A slot this session makes names the plugin, which output_plugin_libraries must list where it exists.
DO $$ BEGIN
  IF EXISTS (SELECT FROM pg_settings WHERE name = 'output_plugin_libraries') THEN
    PERFORM set_config('output_plugin_libraries', 'pgoutput, test_decoding, kyber', false);
  END IF;
END $$;
CREATE TABLE erring (id int PRIMARY KEY, t text);
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress_a', 'kyber');
-- Enough to decode that a timeout ends it partway, once the plugin has started.
INSERT INTO erring SELECT g, 'x' FROM generate_series(1, 1000000) g;
SELECT 'init' FROM pg_create_logical_replication_slot('kyber_regress_b', 'test_decoding');
ALTER TABLE erring ADD COLUMN extra int;
-- Whole in memory, as a stream would be through it far sooner than the timeout.
SET logical_decoding_work_mem = '4GB';
SET statement_timeout = '100ms';
SELECT count(*) FROM pg_logical_slot_peek_changes('kyber_regress_a', NULL, NULL);
RESET statement_timeout;
SELECT count(*) > 0 AS decoded FROM pg_logical_slot_peek_changes('kyber_regress_b', NULL, NULL);
SELECT pg_drop_replication_slot('kyber_regress_a');
SELECT pg_drop_replication_slot('kyber_regress_b');
