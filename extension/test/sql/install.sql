-- Schema kyber is the extension's own: CREATE EXTENSION makes it, refuses one another role made first, and DROP EXTENSION drops it.
SELECT n.nspname, d.deptype, n.nspowner = (SELECT extowner FROM pg_extension WHERE extname = 'kyber') AS owned_by_installer
FROM pg_depend d JOIN pg_namespace n ON n.oid = d.objid
WHERE d.classid = 'pg_namespace'::regclass AND d.refclassid = 'pg_extension'::regclass
  AND d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'kyber');
DROP EXTENSION kyber;
SELECT count(*) FROM pg_namespace WHERE nspname = 'kyber';
CREATE ROLE regress_kyber_squatter;
CREATE SCHEMA kyber AUTHORIZATION regress_kyber_squatter;
\set VERBOSITY terse
CREATE EXTENSION kyber;
\set VERBOSITY default
DROP SCHEMA kyber;
DROP ROLE regress_kyber_squatter;
CREATE EXTENSION kyber;
SELECT count(*) FROM pg_proc WHERE pronamespace = 'kyber'::regnamespace;
