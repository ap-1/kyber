-- kyber 0.1.0
\echo Use "CREATE EXTENSION kyber" to load this file. \quit

-- Any role a live query runs as calls these: the functions check what they must themselves.
GRANT USAGE ON SCHEMA kyber TO PUBLIC;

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

-- Live queries rerun inside the server, with kyber in shared_preload_libraries (worker.c). The
-- tables are the worker's and its clients': unlogged, since nothing in them outlives the worker,
-- and closed to everyone else (the functions reach them as their owner).
CREATE UNLOGGED TABLE kyber.requests (id bigint NOT NULL, channel bigint NOT NULL, role oid NOT NULL, query text, params text[], settings text[], op text NOT NULL, owner oid NOT NULL, max_rows integer, max_bytes integer);
CREATE UNLOGGED TABLE kyber.outbox (channel bigint NOT NULL, seq bigint NOT NULL, sub bigint NOT NULL, owner oid NOT NULL, body text NOT NULL, PRIMARY KEY (channel, seq));
REVOKE ALL ON kyber.requests, kyber.outbox FROM PUBLIC;

CREATE FUNCTION kyber.subscribe(channel bigint, query text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, as_role regrole DEFAULT NULL, OUT id bigint, OUT epoch bigint)
  AS 'MODULE_PATHNAME', 'kyber_subscribe' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.subscribe(bigint, text, text[], text[], regrole) IS 'Makes a query live inside the server, as the calling role or one it may SET ROLE to, with these settings (name, value, …); its results arrive through kyber.next(channel, …)';

CREATE FUNCTION kyber.unsubscribe(id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_unsubscribe' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.next(channel bigint, after bigint, wait_ms integer, epoch bigint, until_lsn pg_lsn DEFAULT NULL, OUT seq bigint, OUT sub bigint, OUT body text) RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_next' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.next(bigint, bigint, integer, bigint, pg_lsn) IS 'The results of this channel''s live queries after seq, waiting up to wait_ms for one, or until the worker has written every result of every commit before until_lsn; acknowledges everything up to after';

CREATE FUNCTION kyber.position() RETURNS pg_lsn
  AS 'MODULE_PATHNAME', 'kyber_position' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.position() IS 'A WAL position past the commit of every transaction visible now, flushed: a live query has caught up once it passes it';

CREATE FUNCTION kyber.server() RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_server' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.server() IS 'Whether live queries can rerun inside this server (kyber preloaded), and its worker';
