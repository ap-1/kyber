-- pgkyber 0.1.0
\echo Use "CREATE EXTENSION pgkyber" to load this file. \quit

CREATE FUNCTION kyber.capture_begin() RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_capture_begin_sql' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.capture_begin() IS 'Starts recording what this backend''s queries read, until capture_end';

CREATE FUNCTION kyber.capture_end(slot text, sub text) RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_capture_end_sql' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.capture_end(text, text) IS 'Stops recording, registers the read set on the slot for the subscription, and returns it as JSON';

CREATE FUNCTION kyber.capture_reset() RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_capture_reset_sql' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.watch(slot text, sub text, readset text) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_watch_sql' LANGUAGE C VOLATILE STRICT;
COMMENT ON FUNCTION kyber.watch(text, text, text) IS 'Registers a read set given as text on the slot for the subscription';

CREATE FUNCTION kyber.unwatch(slot text, sub text) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_unwatch_sql' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.version() RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_version' LANGUAGE C IMMUTABLE;
