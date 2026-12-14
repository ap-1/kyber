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
-- memory (delivery.c), so these need no table, and each of them works on a hot standby.
CREATE FUNCTION kyber.subscribe(channel bigint, query text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, as_role regrole DEFAULT NULL, OUT id bigint, OUT epoch bigint, OUT lease bigint)
  AS 'MODULE_PATHNAME', 'kyber_subscribe' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.subscribe(bigint, text, text[], text[], regrole) IS 'Makes a query live inside the server, as the calling role or one it may SET ROLE to, with these settings (name, value, ...); its results arrive through kyber.next(channel, ...). Its lease is the channel''s: a client holding subscriptions of another lease has lost them, and makes them again. EXECUTE on it says who may start a live query: the calling role''s, not the one it runs as';

CREATE FUNCTION kyber.unsubscribe(id bigint) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_unsubscribe' LANGUAGE C VOLATILE STRICT;

CREATE FUNCTION kyber.feed(channel bigint, query text, params text[] DEFAULT NULL, settings text[] DEFAULT NULL, as_role regrole DEFAULT NULL, OUT id bigint, OUT epoch bigint, OUT lease bigint)
  AS 'MODULE_PATHNAME', 'kyber_feed' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.feed(bigint, text, text[], text[], regrole) IS 'Makes a query a live feed, as kyber.subscribe makes one live: its rows arrive keyed by its table''s replica identity, loaded as kyber.feed_read asks, and after that each key a commit changes within what is loaded arrives as its new row or its removal';

CREATE FUNCTION kyber.feed_read(id bigint, read bigint, max_rows integer DEFAULT NULL, until text DEFAULT NULL) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_feed_read' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.feed_read(bigint, bigint, integer, text) IS 'Loads a live feed''s next rows in its key''s order, at most max_rows of them and none past the key until: they arrive through kyber.next(), numbered read, where the feed''s changes and other reads fall in the order their snapshots were taken';

CREATE FUNCTION kyber.feed_mismatch(id bigint, chunk integer) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_feed_mismatch' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.feed_mismatch(bigint, integer) IS 'Says a live feed''s client held something other than a check of one chunk returned: the statement leaves the delta path while the server is up, and the feed ends';

CREATE FUNCTION kyber.next(channel bigint, after bigint, wait_ms integer, epoch bigint, until_lsn pg_lsn DEFAULT NULL, for_sub bigint DEFAULT NULL, OUT seq bigint, OUT sub bigint, OUT body text) RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_next' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.next(bigint, bigint, integer, bigint, pg_lsn, bigint) IS 'The results of this channel''s live queries after seq, waiting up to wait_ms for one, or until the worker has written every result of every commit before until_lsn, of every live query on the channel or, given for_sub, of that subscription''s (a negative for_sub names subscription -for_sub and also asks the channel''s waiting reader to return); acknowledges everything up to after. With no until_lsn, a negative for_sub, -1 - (serial << 1 | wake), adds the worker''s proof of the commits its results show, once it is newer than serial, after the rows, and with wake set returns for one';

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

-- Template-Centric Parameter Inversion (SUBS ENR + Delta Join)
CREATE FUNCTION kyber.ivm_delta_join(delta_sql text, sub_ids bigint[], sub_params text[], delta_keys text[],
    OUT sub_id bigint, OUT row_json text)
  RETURNS SETOF record
  AS 'MODULE_PATHNAME', 'kyber_ivm_delta_join' LANGUAGE C VOLATILE;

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

-- Coordinator, ring, fan-out, and logical-bridge functions operate on shared server state or
-- replication slots, so only superusers (or roles explicitly granted EXECUTE) may call them.
REVOKE EXECUTE ON FUNCTION kyber.core_enable(boolean) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.watch_exec(bigint, text, text[], text[], regrole) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.watch_unregister(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.watch_clear() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ring_poll(bigint, integer) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.ivm_delta_join(text, bigint[], text[], text[]) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_init(text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_set(bigint, text) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_drop(bigint) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION kyber.logical_poll(integer) FROM PUBLIC;

-- Loss windows (tick.c). A table's window is how long a crash may take back its acknowledged
-- commits: a transaction that writes only such tables commits without waiting for its flush, and
-- one background worker for the server flushes by the end of each window. kyber.loss_window is the
-- way to write this table: it checks that the role owns the table, and tells every backend.
-- pg_dump keeps the rows, naming each table. A dropped table's row goes with it (kyber_forget_dropped,
-- below), so that a table that takes its OID later does not take its window. A coalesced table's
-- INSERTs and DELETEs by key are held in shared memory and written by its database's sweeper once
-- per window (coalesce.c).
CREATE TABLE kyber.loss_windows (
  relid regclass PRIMARY KEY,
  -- As kyber.loss_window bounds it, for a restore's INSERT too (kyber.check_owner).
  loss_window interval NOT NULL CHECK (loss_window BETWEEN interval '1 millisecond' AND interval '1 minute'
    AND extract(day FROM loss_window) = 0 AND extract(month FROM loss_window) = 0 AND extract(year FROM loss_window) = 0),
  coalesced boolean NOT NULL DEFAULT false
);
SELECT pg_catalog.pg_extension_config_dump('kyber.loss_windows', '');
GRANT SELECT ON kyber.loss_windows TO PUBLIC;

CREATE FUNCTION kyber.loss_window(rel regclass, loss_window interval, coalesced boolean DEFAULT false) RETURNS interval
  AS 'MODULE_PATHNAME', 'kyber_set_loss_window' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.loss_window(regclass, interval, boolean) IS 'Declares how long a crash may take back this table''s acknowledged commits, from 1 ms to 1 minute; null or 0 ends it. Coalesced, its INSERTs and DELETEs by key are held and written once per window, the newest row per key. Its owner may. Needs kyber preloaded';

CREATE FUNCTION kyber.loss_window(rel regclass) RETURNS interval
  LANGUAGE sql STABLE
  RETURN coalesce((SELECT w.loss_window FROM kyber.loss_windows w WHERE w.relid = rel), interval '0');
COMMENT ON FUNCTION kyber.loss_window(regclass) IS 'How long a crash may take back this table''s acknowledged commits: 0 for none';

-- Expiry (sweep.c). A table's rows expire at the time in one timestamptz column: a sweeper for each
-- database deletes them, as the table's owner, once that time has passed. kyber.expiry is the way to
-- write this table: it checks that the role owns the table and that an index leads with the column.
-- The column goes by name, which pg_dump keeps where a column's number can change; ALTER TABLE
-- follows its rename, and refuses a change that would leave the table without it
-- (kyber_check_altered). pg_dump leaves out kyber.proxies's row, which the install makes.
CREATE TABLE kyber.expirations (
  relid regclass PRIMARY KEY,
  attname name NOT NULL
);
SELECT pg_catalog.pg_extension_config_dump('kyber.expirations', 'WHERE relid <> ''kyber.proxies''::pg_catalog.regclass');
GRANT SELECT ON kyber.expirations TO PUBLIC;

CREATE FUNCTION kyber.expiry(rel regclass, column_name name) RETURNS name
  AS 'MODULE_PATHNAME', 'kyber_set_expiry' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.expiry(regclass, name) IS 'Names the timestamptz column at whose time each row of this table is deleted; null ends it. Its owner may. Needs kyber preloaded, and an index that leads with the column';

CREATE FUNCTION kyber.expiry(rel regclass) RETURNS name
  LANGUAGE sql STABLE
  RETURN (SELECT e.attname FROM kyber.expirations e WHERE e.relid = rel);
COMMENT ON FUNCTION kyber.expiry(regclass) IS 'The column at whose time each row of this table is deleted: null for none';

-- Tracked unlogged tables (track.c). An unlogged table writes no WAL for its rows, so a live query
-- reads one only once kyber.track has given it kyber.capture(), triggers that copy each row a
-- transaction writes and hand them to the worker at its commit. pg_dump keeps the triggers, as it
-- keeps any table's.
CREATE FUNCTION kyber.capture() RETURNS trigger
  AS 'MODULE_PATHNAME', 'kyber_capture' LANGUAGE C;
COMMENT ON FUNCTION kyber.capture() IS 'The trigger kyber.track installs on an unlogged table: it copies each row a write leaves, for live queries';

CREATE FUNCTION kyber.track(rel regclass) RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_track' LANGUAGE C VOLATILE;
COMMENT ON FUNCTION kyber.track(regclass) IS 'Tracks an unlogged table, so that live queries read it: kyber.capture() as its triggers, enabled ALWAYS. Its owner may. Called again, it enables a trigger disabled since';

-- Connections as rows (sweep.c). A proxy is a process that serves clients: it opens a row here,
-- renews it within its lapse, and closes it as it ends; one that stops renewing lapses, and the
-- sweeper deletes it. A connection is one of its clients, and ends with it. A row that references
-- kyber.connections (id) ON DELETE CASCADE ends with its connection, and kyber.connection_id(), as
-- its column's default, names the connection whose token the session's setting kyber.connection
-- holds. A token is random, and only its SHA-256 is kept, which any role may read. pg_dump keeps
-- the rows, so that a restore can make the rows that reference them; a proxy restored after its
-- lapse is swept.
CREATE TABLE kyber.proxies (
  id uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  token_hash bytea NOT NULL UNIQUE,
  lapse interval NOT NULL,
  expires_at timestamptz NOT NULL,
  opened_at timestamptz NOT NULL DEFAULT pg_catalog.now()
);
CREATE INDEX proxies_expires_at ON kyber.proxies (expires_at);
CREATE TABLE kyber.connections (
  id uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  proxy_id uuid NOT NULL REFERENCES kyber.proxies (id) ON DELETE CASCADE,
  token_hash bytea NOT NULL UNIQUE,
  opened_at timestamptz NOT NULL DEFAULT pg_catalog.now()
);
CREATE INDEX connections_proxy_id ON kyber.connections (proxy_id);
SELECT pg_catalog.pg_extension_config_dump('kyber.proxies', '');
SELECT pg_catalog.pg_extension_config_dump('kyber.connections', '');
GRANT SELECT ON kyber.proxies, kyber.connections TO PUBLIC;
GRANT REFERENCES (id) ON kyber.proxies, kyber.connections TO PUBLIC;
-- Before the triggers below, so that installing kyber starts no sweeper.
INSERT INTO kyber.expirations (relid, attname) VALUES ('kyber.proxies', 'expires_at');

CREATE FUNCTION kyber.need_sweeper() RETURNS void
  AS 'MODULE_PATHNAME', 'kyber_need_sweeper' LANGUAGE C;
COMMENT ON FUNCTION kyber.need_sweeper() IS 'Refuses unless kyber is preloaded, which runs the sweepers: what kyber.open_proxy calls first';

CREATE FUNCTION kyber.open_proxy(lapse interval DEFAULT interval '30 seconds') RETURNS text
  LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
  AS $$
DECLARE
  token text := replace(gen_random_uuid()::text, '-', '') || replace(gen_random_uuid()::text, '-', '');
BEGIN
  PERFORM kyber.need_sweeper();
  IF lapse IS NULL OR lapse < interval '1 second' OR lapse > interval '1 day' THEN
    RAISE EXCEPTION 'a proxy''s lapse is from 1 second to 1 day' USING ERRCODE = 'invalid_parameter_value';
  END IF;
  INSERT INTO kyber.proxies (token_hash, lapse, expires_at) VALUES (sha256(convert_to(token, 'UTF8')), lapse, now() + lapse);
  RETURN token;
END
$$;
COMMENT ON FUNCTION kyber.open_proxy(interval) IS 'Opens a proxy, and returns its token: it lapses, and its connections end, unless kyber.renew_proxy renews it within the lapse. Needs kyber preloaded';

CREATE FUNCTION kyber.renew_proxy(token text) RETURNS boolean
  LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
  AS $$
WITH renewed AS (
  UPDATE kyber.proxies p SET expires_at = now() + p.lapse
  WHERE p.token_hash = sha256(convert_to(token, 'UTF8')) AND p.expires_at > now()
  RETURNING 1
)
SELECT count(*) > 0 FROM renewed
$$;
COMMENT ON FUNCTION kyber.renew_proxy(text) IS 'Moves a proxy''s lapse on from now: false where it has closed or lapsed, which is final';

CREATE FUNCTION kyber.close_proxy(token text) RETURNS boolean
  LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
  AS $$
WITH closed AS (DELETE FROM kyber.proxies p WHERE p.token_hash = sha256(convert_to(token, 'UTF8')) RETURNING 1)
SELECT count(*) > 0 FROM closed
$$;
COMMENT ON FUNCTION kyber.close_proxy(text) IS 'Closes a proxy, its connections, and every row that references them ON DELETE CASCADE';

CREATE FUNCTION kyber.open_connection(proxy_token text, OUT id uuid, OUT token text)
  LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
  AS $$
DECLARE
  proxy uuid;
BEGIN
  SELECT p.id INTO proxy FROM kyber.proxies p
  WHERE p.token_hash = sha256(convert_to(proxy_token, 'UTF8')) AND p.expires_at > now();
  IF proxy IS NULL THEN
    RAISE EXCEPTION 'kyber.open_connection: the proxy token names no open proxy'
      USING ERRCODE = 'invalid_parameter_value', DETAIL = 'It was closed, or it lapsed.', HINT = 'Open another with kyber.open_proxy().';
  END IF;
  token := replace(gen_random_uuid()::text, '-', '') || replace(gen_random_uuid()::text, '-', '');
  INSERT INTO kyber.connections AS c (proxy_id, token_hash) VALUES (proxy, sha256(convert_to(token, 'UTF8'))) RETURNING c.id INTO id;
END
$$;
COMMENT ON FUNCTION kyber.open_connection(text) IS 'Opens a connection under a proxy, which ends with it: its id, and the token a session sets kyber.connection to';

CREATE FUNCTION kyber.close_connection(token text) RETURNS boolean
  LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
  AS $$
WITH closed AS (DELETE FROM kyber.connections c WHERE c.token_hash = sha256(convert_to(token, 'UTF8')) RETURNING 1)
SELECT count(*) > 0 FROM closed
$$;
COMMENT ON FUNCTION kyber.close_connection(text) IS 'Closes a connection, and every row that references it ON DELETE CASCADE';

CREATE FUNCTION kyber.connection_id() RETURNS uuid
  AS 'MODULE_PATHNAME', 'kyber_connection_id' LANGUAGE C STABLE;
COMMENT ON FUNCTION kyber.connection_id() IS 'The connection whose token the setting kyber.connection holds: null where it is empty, an error where it names no open connection. As a column''s default, the connection that wrote the row';

-- A commit that adds a row to either table asks for its database's sweeper, which ends once it has
-- nothing to do. Without kyber preloaded, there is no sweeper to ask, and they do nothing.
CREATE FUNCTION kyber.sweep_wanted() RETURNS trigger
  AS 'MODULE_PATHNAME', 'kyber_sweep_wanted' LANGUAGE C;
CREATE TRIGGER sweep_wanted AFTER INSERT OR UPDATE ON kyber.expirations FOR EACH STATEMENT EXECUTE FUNCTION kyber.sweep_wanted();
CREATE TRIGGER sweep_wanted AFTER INSERT OR UPDATE ON kyber.proxies FOR EACH STATEMENT EXECUTE FUNCTION kyber.sweep_wanted();

CREATE FUNCTION kyber.forget_dropped() RETURNS event_trigger
  AS 'MODULE_PATHNAME', 'kyber_forget_dropped' LANGUAGE C;
CREATE EVENT TRIGGER kyber_forget_dropped ON sql_drop EXECUTE FUNCTION kyber.forget_dropped();

CREATE FUNCTION kyber.check_altered() RETURNS event_trigger
  AS 'MODULE_PATHNAME', 'kyber_check_altered' LANGUAGE C;
CREATE EVENT TRIGGER kyber_check_altered ON ddl_command_end WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION kyber.check_altered();

-- A restore writes the four tables pg_dump keeps with COPY, which needs INSERT: on a managed Postgres
-- the extension is a superuser's, and the role that dumps and restores the database is the app's. A
-- row goes in only from a role that could have made it: a table's expiry or loss window from the
-- table's owner, as kyber.expiry and kyber.loss_window check, and a proxy or a connection from the
-- database's owner. kyber's own functions write the tables as their owner. An OID no relation has
-- is refused too, since a table made later could take it.
CREATE FUNCTION kyber.check_owner() RETURNS trigger
  LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
  AS $$
DECLARE
  owner oid;
  name name;
BEGIN
  IF TG_TABLE_NAME IN ('expirations', 'loss_windows') THEN
    SELECT c.relowner, c.relname INTO owner, name FROM pg_class c WHERE c.oid = NEW.relid;
    IF owner IS NULL OR NOT pg_has_role(current_user, owner, 'USAGE') THEN
      RAISE EXCEPTION 'must be owner of table %', coalesce(name, NEW.relid::oid::text) USING ERRCODE = 'insufficient_privilege';
    END IF;
  ELSIF NOT pg_has_role(current_user, (SELECT d.datdba FROM pg_database d WHERE d.datname = current_database()), 'USAGE') THEN
    RAISE EXCEPTION 'must be owner of database %', current_database() USING ERRCODE = 'insufficient_privilege';
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER check_owner BEFORE INSERT ON kyber.expirations FOR EACH ROW EXECUTE FUNCTION kyber.check_owner();
CREATE TRIGGER check_owner BEFORE INSERT ON kyber.loss_windows FOR EACH ROW EXECUTE FUNCTION kyber.check_owner();
CREATE TRIGGER check_owner BEFORE INSERT ON kyber.proxies FOR EACH ROW EXECUTE FUNCTION kyber.check_owner();
CREATE TRIGGER check_owner BEFORE INSERT ON kyber.connections FOR EACH ROW EXECUTE FUNCTION kyber.check_owner();
-- Under session_replication_role = replica too, which a managed host may let the app's role set.
ALTER TABLE kyber.expirations ENABLE ALWAYS TRIGGER check_owner;
ALTER TABLE kyber.loss_windows ENABLE ALWAYS TRIGGER check_owner;
ALTER TABLE kyber.proxies ENABLE ALWAYS TRIGGER check_owner;
ALTER TABLE kyber.connections ENABLE ALWAYS TRIGGER check_owner;
GRANT INSERT ON kyber.expirations, kyber.loss_windows, kyber.proxies, kyber.connections TO PUBLIC;
