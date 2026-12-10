-- kyber 0.1.0. ASCII alone: a character another encoding lacks would keep the script from running in a database of that encoding.
\echo Use "CREATE EXTENSION kyber" to load this file. \quit

-- The schema is the extension's own, made here: a schema kyber made first, by any role, is refused
-- (schema "kyber" already exists), since its owner could drop any of these functions and put its own
-- in its place, run by whoever calls it. DROP EXTENSION drops it, and pg_dump leaves it to CREATE
-- EXTENSION. The control file names pg_catalog, where the script creates nothing, so that CREATE
-- EXTENSION does not make the schema before the script runs.
CREATE SCHEMA kyber;

-- Any role a live query runs as calls these: the functions check what they must themselves.
-- Every login role may start live queries. To let only some, revoke the functions from PUBLIC and
-- grant them to those roles: REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber FROM PUBLIC, then
-- GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA kyber TO app. kyber.subscribe is the one that starts a
-- live query; a role that loses it loses the live queries it started. pg_dump keeps the grants;
-- DROP EXTENSION and CREATE EXTENSION start them over, and so would an update script that drops
-- one of these functions: replace them in place (CREATE OR REPLACE), which keeps their grants.
-- kyber.rerun_timeout and kyber.rerun_max_share, set for a role by a superuser, bound what its
-- live queries cost others.
GRANT USAGE ON SCHEMA kyber TO PUBLIC;

CREATE FUNCTION kyber.version() RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_version' LANGUAGE C IMMUTABLE;

-- Live queries rerun inside the server (worker.c). Results and requests travel through shared
-- memory (delivery.c), so nothing here needs a table, and every function works on a hot standby.
CREATE FUNCTION kyber.subscribe(channel bigint, query text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, as_role regrole DEFAULT NULL, OUT id bigint, OUT epoch bigint, OUT lease bigint)
  AS 'MODULE_PATHNAME', 'kyber_subscribe' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.subscribe(bigint, text, text[], text[], regrole) IS 'Makes a query live inside the server, as the calling role or one it may SET ROLE to, with these settings (name, value, ...); its results arrive through kyber.next(channel, ...). Its lease is the channel''s: a client holding subscriptions of another lease has lost them, and makes them again. EXECUTE on it says who may start a live query: the calling role''s, not the one it runs as';

CREATE FUNCTION kyber.unsubscribe(id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_unsubscribe' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.next(channel bigint, after bigint, wait_ms integer, epoch bigint, until_lsn pg_lsn DEFAULT NULL, for_sub bigint DEFAULT NULL, OUT seq bigint, OUT sub bigint, OUT body text) RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_next' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.next(bigint, bigint, integer, bigint, pg_lsn, bigint) IS 'The results of this channel''s live queries after seq, waiting up to wait_ms for one, or until the worker has written every result of every commit before until_lsn, of every live query on the channel or, given for_sub, of that subscription''s; acknowledges everything up to after';

CREATE FUNCTION kyber.position() RETURNS pg_lsn
  AS 'MODULE_PATHNAME', 'kyber_position' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.position() IS 'A WAL position past the commit of every transaction visible now, flushed: a live query has caught up once it passes it';

CREATE FUNCTION kyber.log_standby_snapshot() RETURNS pg_lsn
  AS 'MODULE_PATHNAME', 'kyber_log_standby_snapshot' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.log_standby_snapshot() IS 'On a primary: logs its running transactions, which a logical slot being made on a standby waits for';

CREATE FUNCTION kyber.server() RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_server' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.server() IS 'Whether kyber is preloaded here, and its worker for this database';

-- Gear 2 core-hooks bridge (patched Postgres Commit-Time Ring + SSI WatchLocks)
CREATE FUNCTION kyber.core_info() RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_core_info' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.core_enable(enabled boolean DEFAULT true) RETURNS bigint
  AS 'MODULE_PATHNAME', 'kyber_core_enable' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.watch_exec(query_id bigint, sql text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, as_role regrole DEFAULT NULL) RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_watch_exec' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.watch_unregister(query_id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_watch_unregister' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.watch_clear() RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_watch_clear' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.ring_poll(after_pos bigint, wait_ms integer DEFAULT 5000,
    OUT next_pos bigint, OUT csn bigint, OUT xid bigint, OUT lsn pg_lsn,
    OUT flags integer, OUT hit_ids bigint[], OUT changed_rels oid[], OUT overrun boolean)
  RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_ring_poll' LANGUAGE C VOLATILE;

-- Template-Centric Parameter Inversion (SUBS ENR + Delta Join) and Z-Set Algebraic IVM
CREATE FUNCTION kyber.ivm_delta_join(delta_sql text, sub_ids bigint[], sub_params text[], delta_keys text[],
    OUT sub_id bigint, OUT row_json text)
  RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_ivm_delta_join' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.ivm_agg_register(view_id bigint, tbl regclass, agg_kind text, agg_col text DEFAULT NULL, group_col text DEFAULT NULL, where_sql text DEFAULT NULL) RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_ivm_agg_register' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.ivm_agg_sync(view_id bigint) RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_ivm_agg_sync' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.ivm_agg_unregister(view_id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_ivm_agg_unregister' LANGUAGE C VOLATILE STRICT;

-- General SQL-driven Z-Set IVM (single-table multi-agg/GROUP BY/DISTINCT/HAVING/ORDER BY/LIMIT/RLS + 2-table INNER JOIN ENR bilinear delta)
CREATE FUNCTION kyber.ivm_sql_register(view_id bigint, sql text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, as_role regrole DEFAULT NULL) RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_ivm_sql_register' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.ivm_sql_sync(view_id bigint) RETURNS text
  AS 'MODULE_PATHNAME', 'kyber_ivm_sql_sync' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.ivm_sql_unregister(view_id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_ivm_sql_unregister' LANGUAGE C VOLATILE STRICT;

-- Unified Gear 1 (LogicalFeed) bridge for kyber-proxy on vanilla Postgres 14-19
CREATE FUNCTION kyber.logical_init(slot_name text DEFAULT NULL) RETURNS pg_lsn
  AS 'MODULE_PATHNAME', 'kyber_logical_init' LANGUAGE C VOLATILE;

CREATE FUNCTION kyber.logical_set(query_id bigint, readset text) RETURNS bigint[]
  AS 'MODULE_PATHNAME', 'kyber_logical_set' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.logical_drop(query_id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_logical_drop' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.logical_poll(wait_ms integer DEFAULT 1000,
    OUT csn bigint, OUT xid bigint, OUT lsn pg_lsn,
    OUT flags integer, OUT hit_ids bigint[], OUT overrun boolean)
  RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_logical_poll' LANGUAGE C VOLATILE;

-- Coordinator, ring, IVM, and logical-bridge functions operate on shared server state or
-- replication slots, so only superusers (or roles explicitly granted EXECUTE) may call them.
REVOKE EXECUTE ON FUNCTION kyber.core_enable(boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.watch_exec(bigint, text, text[], text[], regrole) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.watch_unregister(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.watch_clear() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ring_poll(bigint, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_delta_join(text, bigint[], text[], text[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_agg_register(bigint, regclass, text, text, text, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_agg_sync(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_agg_unregister(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_sql_register(bigint, text, text[], text[], regrole) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_sql_sync(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_sql_unregister(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_init(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_set(bigint, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_drop(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_poll(integer) FROM PUBLIC;
