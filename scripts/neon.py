#!/usr/bin/env python3
"""Kyber on Neon, on one Linux host with Docker: Neon's public storage and compute images, the
extension built against the Postgres fork they run, its regression suite on a Neon primary, its
install by a user's role through the trusted control file, and a live query on a Neon read
replica. Everything it makes is named kyber-neon-* and removed at the end.

    python3 scripts/neon.py            # from the repository's root

Neon's public images stop at Postgres 17.5 (tag 8464, also `latest`, of 2025-08-26), older than any
release Neon runs, so this checks what Neon's own changes to Postgres do to Kyber, not those releases.
"""
import json, os, secrets, subprocess, sys, threading, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# The tag 8464 of each, by digest, and the fork commit that compute image was built from.
NEON = "neondatabase/neon@sha256:7a4f124917bb929964b2d696d710f19584f80bb9bd51b2af4a6e2425434c761f"
COMPUTE = "neondatabase/compute-node-v17@sha256:13ab146d3e7bbabb25a8532f315ac443e7512351d1ede0bab586def5c70e26c3"
FORK = "1e01fcea2a6b38180021aa83e0051d95286d9096"
NET, P = "kyber-neon", "kyber-neon-"
PS_API = "http://127.0.0.1:9898"
PORT = "55433"


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def sh(*a, check=True, timeout=1800, **k):
    r = subprocess.run(a, capture_output=True, text=True, timeout=timeout, **k)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(a[:4])}…: exit {r.returncode}\n{r.stdout[-3000:]}\n{r.stderr[-3000:]}")
    return r


def http(method, path, body=None):
    req = urllib.request.Request(PS_API + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as f:
        raw = f.read()
    return json.loads(raw) if raw else None


def cleanup():
    names = sh("docker", "ps", "-a", "--format", "{{.Names}}", check=False).stdout.split()
    for n in names:
        if n.startswith(P):
            sh("docker", "rm", "-f", n, check=False)
    for v in sh("docker", "volume", "ls", "--format", "{{.Name}}", check=False).stdout.split():
        if v.startswith(P):
            sh("docker", "volume", "rm", v, check=False)
    sh("docker", "network", "rm", NET, check=False)


def storage():
    """A storage broker, one safekeeper and a pageserver, with the local filesystem for remote storage."""
    sh("docker", "network", "create", NET)
    for v in ("ps", "remote", "sk", "work", "kyber"):
        sh("docker", "volume", "create", P + v)
    conf = ("id=1234\nbroker_endpoint='http://kyber-neon-broker:50051'\npg_distrib_dir='/usr/local/'\n"
            "listen_pg_addr='0.0.0.0:6400'\nlisten_http_addr='0.0.0.0:9898'\nremote_storage={ local_path='/data/remote' }\n"
            "control_plane_api='http://0.0.0.0:6666'\ncontrol_plane_emergency_mode=true\nvirtual_file_io_mode=\"buffered\"\n")
    sh("docker", "run", "--rm", "--user", "root", "-v", P + "ps:/ps", "-v", P + "remote:/rem", "-v", P + "sk:/sk", "--entrypoint", "sh", NEON,
       "-c", f"printf %s \"$0\" > /ps/pageserver.toml; echo id=1234 > /ps/identity.toml; chown -R neon:neon /ps /rem /sk", conf)
    sh("docker", "run", "-d", "--name", P + "broker", "--network", NET, NEON, "storage_broker", "--listen-addr=0.0.0.0:50051")
    sh("docker", "run", "-d", "--name", P + "sk", "--network", NET, "-v", P + "sk:/data/sk", "--entrypoint", "safekeeper", NEON,
       "--listen-pg=kyber-neon-sk:5454", "--listen-http=0.0.0.0:7676", "--id=1", "--broker-endpoint=http://kyber-neon-broker:50051",
       "-D", "/data/sk", "--remote-storage={local_path='/data/sk/remote'}")
    sh("docker", "run", "-d", "--name", P + "ps", "--network", NET, "-p", "127.0.0.1:9898:9898",
       "-v", P + "ps:/data/.neon", "-v", P + "remote:/data/remote", NEON)
    tenant, timeline = secrets.token_hex(16), secrets.token_hex(16)
    for _ in range(120):
        try:
            http("PUT", f"/v1/tenant/{tenant}/location_config", {"mode": "AttachedSingle", "generation": 1, "tenant_conf": {}})
            break
        except Exception:
            time.sleep(1)
    for _ in range(60):
        try:
            http("POST", f"/v1/tenant/{tenant}/timeline/", {"new_timeline_id": timeline, "pg_version": 17})
            return tenant, timeline
        except Exception:
            time.sleep(1)
    raise RuntimeError("the pageserver made no timeline")


def build():
    """Kyber built inside the compute image against its fork's headers (the image ships none), and pg_regress beside it."""
    sh("docker", "run", "-d", "--name", P + "build", "--network", NET, "--user", "root", "-v", P + "kyber:/out",
       "-v", f"{ROOT}/extension:/src:ro", "--entrypoint", "sleep", COMPUTE, "infinity")
    script = f"""set -eu
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq --no-install-recommends build-essential flex bison pkg-config curl ca-certificates libreadline-dev zlib1g-dev \
  libssl-dev libossp-uuid-dev libicu-dev libxml2-dev libxslt1-dev liblz4-dev libzstd-dev > /dev/null
mkdir -p /pg && cd /pg
curl -sSfL https://codeload.github.com/neondatabase/postgres/tar.gz/{FORK} | tar xz --strip-components=1
./configure --prefix=/usr/local/pgsql --enable-debug --with-openssl --with-uuid=ossp --with-icu --with-libxml --with-libxslt \
  --with-lz4 --with-zstd > /dev/null
make -s -C src/backend generated-headers
make -s -C src/include install
mkdir -p /usr/local/include && cp -a /usr/local/pgsql/include/. /usr/local/include/
make -s -C src/test/regress pg_regress > /dev/null
rm -rf /k && cp -a /src /k && cd /k
make -s clean PG_CONFIG=/usr/local/bin/pg_config
make -s PG_CONFIG=/usr/local/bin/pg_config with_llvm=no
cp kyber.so kyber.control sql/kyber--*.sql /out/
"""
    r = sh("docker", "exec", P + "build", "bash", "-c", script, check=False)
    if r.returncode:
        raise RuntimeError(f"build failed\n{r.stdout[-4000:]}\n{r.stderr[-4000:]}")
    if "GetXLogInsertEndRecPtr" in sh("docker", "exec", P + "build", "nm", "-D", "--undefined-only", "/k/kyber.so").stdout:
        raise RuntimeError("kyber.so needs GetXLogInsertEndRecPtr, which Postgres 17.5 does not have")


SETTINGS = {
    "fsync": "off", "wal_level": "logical", "wal_log_hints": "on", "port": PORT, "shared_buffers": "128MB",
    "max_connections": "200", "max_worker_processes": "16", "listen_addresses": "0.0.0.0", "max_wal_senders": "10",
    "max_replication_slots": "10", "wal_sender_timeout": "5s", "wal_keep_size": "0", "password_encryption": "md5",
    "restart_after_crash": "off", "synchronous_standby_names": "walproposer", "shared_preload_libraries": "neon",
    "neon.safekeepers": "kyber-neon-sk:5454", "neon.pageserver_connstring": "host=kyber-neon-ps port=6400",
    "max_replication_write_lag": "500MB", "max_replication_flush_lag": "10GB",
}
TYPES = {"fsync": "bool", "wal_log_hints": "bool", "wal_level": "enum", "port": "integer", "max_connections": "integer",
         "max_worker_processes": "integer", "max_wal_senders": "integer", "max_replication_slots": "integer"}


def compute(name, tenant, timeline, mode="Primary", preload=True):
    """A compute under compute_ctl, as Neon runs one, with Kyber's files copied in and its control file marked trusted, as Neon marks those it carries."""
    sh("docker", "rm", "-f", P + name, check=False)
    st = dict(SETTINGS, **{"neon.tenant_id": tenant, "neon.timeline_id": timeline})
    if preload:
        st["shared_preload_libraries"] = "neon,kyber"
    if mode == "Replica":
        for k in ("synchronous_standby_names", "max_replication_write_lag", "max_replication_flush_lag"):
            st.pop(k)
        st.update({"hot_standby": "on", "hot_standby_feedback": "on", "recovery_prefetch": "off", "primary_slot_name": f"repl_{timeline}_",
                   "primary_conninfo": f"host=kyber-neon-sk port=5454 options='-c timeline_id={timeline} tenant_id={tenant}' application_name=replica replication=true"})
    spec = {"spec": {"format_version": 1.0, "timestamp": "2026-11-20T00:00:00.000Z", "operation_uuid": secrets.token_hex(8),
                     "suspend_timeout_seconds": -1, "delta_operations": [],
                     "cluster": {"cluster_id": "kyber", "name": "kyber", "state": "restarted", "databases": [],
                                 "roles": [{"name": "cloud_admin", "encrypted_password": "b093c0d3b281ba6da1eacc608620abd8", "options": None},
                                           # a user's role as Neon makes one: a member of neon_superuser, no superuser
                                           {"name": "kyber_app", "encrypted_password": "d8dcec2ff3679529c781bc326ab675f0", "options": None}],
                                 "settings": [{"name": k, "value": v, "vartype": TYPES.get(k, "string")} for k, v in st.items()]},
                     "tenant_id": tenant, "timeline_id": timeline, "mode": mode,
                     "pageserver_connstring": "host=kyber-neon-ps port=6400", "safekeeper_connstrings": ["kyber-neon-sk:5454"]},
            "compute_ctl_config": {"jwks": {"keys": []}}}
    sh("docker", "run", "--rm", "-i", "--user", "root", "-v", P + "work:/work", "--entrypoint", "sh", COMPUTE, "-c", f"cat > /work/{name}.json && chmod 644 /work/{name}.json",
       input=json.dumps(spec))
    inner = ("cp /kl/kyber.so /usr/local/lib/ && cp /kl/kyber.control /kl/kyber--*.sql /usr/local/share/extension/ && "
             "echo 'trusted = true' >> /usr/local/share/extension/kyber.control && "
             f"exec runuser -u postgres -- /usr/local/bin/compute_ctl --pgdata /var/db/postgres/compute -C postgresql://cloud_admin@localhost:{PORT}/postgres "
             f"-b /usr/local/bin/postgres --compute-id {name} --config /work/{name}.json --dev")
    sh("docker", "run", "-d", "--name", P + name, "--network", NET, "--user", "root", "-v", P + "work:/work:ro", "-v", P + "kyber:/kl:ro",
       "--shm-size=1g", "--entrypoint", "sh", COMPUTE, "-c", inner)
    # It answers over loopback, which asks for no password, before it has given its roles theirs: the regression suite comes over the network.
    for _ in range(600):
        if sql(name, "postgres", "select rolpassword is not null from pg_authid where rolname = 'cloud_admin'", check=False) == [["t"]]:
            return
        time.sleep(0.2)
    raise RuntimeError(f"{name} never answered:\n{sh('docker', 'logs', P + name, check=False).stderr[-3000:]}")


def psql(name, db, query, user="cloud_admin"):
    # Each role's password is its name.
    return subprocess.run(["docker", "exec", "-e", f"PGPASSWORD={user}", P + name, "psql", "-X", "-At", "-F", "\x1f", "-v", "ON_ERROR_STOP=1",
                           "-h", "localhost", "-p", PORT, "-U", user, "-d", db, "-c", query], capture_output=True, text=True, timeout=120)


def sql(name, db, query, check=True, user="cloud_admin"):
    """Rows from psql inside a compute, as lists of fields."""
    r = psql(name, db, query, user)
    if r.returncode:
        if check:
            raise RuntimeError(f"{name}: {query[:80]}: {r.stderr.strip()[-600:]}")
        return None
    return [line.split("\x1f") for line in r.stdout.splitlines()]


def refused(name, db, query, user, expect):
    """The error a statement must end with."""
    r = psql(name, db, query, user)
    if r.returncode == 0 or expect not in r.stderr:
        raise RuntimeError(f"{user}: {query[:80]}: expected {expect!r}, got {(r.stdout + r.stderr).strip()[-600:]!r}")


def trusted_install():
    """Created by a user's role, as Neon's trusted control file allows: its schema and functions are the superuser's, out of that role's reach, and a schema kyber the role made first is refused."""
    sql("primary", "postgres", "create database trusted owner kyber_app")
    sql("primary", "trusted", "create extension kyber", user="kyber_app")
    owner = sql("primary", "trusted", "select nspowner::regrole::text from pg_namespace where nspname = 'kyber'", user="kyber_app")
    if owner != [["cloud_admin"]]:
        raise RuntimeError(f"schema kyber belongs to {owner}")
    refused("primary", "trusted", "drop function kyber.version()", "kyber_app", "must be owner of function")
    sql("primary", "postgres", "create database squatted owner kyber_app")
    refused("primary", "squatted", "create schema kyber; create extension kyber", "kyber_app", 'schema "kyber" already exists')


def regress():
    """The extension's own regression suite against a Neon primary that preloads it."""
    regress_list = next(l.split("=", 1)[1].split() for l in open(f"{ROOT}/extension/Makefile") if l.startswith("REGRESS ="))
    r = sh("docker", "exec", "-e", "PGPASSWORD=cloud_admin", "-w", "/k", P + "build", "/pg/src/test/regress/pg_regress",
           "--inputdir=test", "--outputdir=test", "--load-extension=kyber", "--dbname=contrib_regression", "--bindir=/usr/local/bin",
           f"--host={P}primary", f"--port={PORT}", "--user=cloud_admin", *regress_list, check=False)
    log(r.stdout.strip()[-1500:])
    if r.returncode:
        diffs = sh("docker", "exec", P + "build", "sh", "-c", "head -c 6000 /k/test/regression.diffs", check=False).stdout
        raise RuntimeError(f"the regression suite failed on Neon\n{diffs}")


def replica_live(tenant, timeline):
    """A live query on a read replica that does not preload kyber: subscribed there, its result and an edit after a write on the primary."""
    sql("primary", "postgres", "create database live")
    sql("primary", "live", "create extension kyber; create table t(id int primary key, v int); insert into t values (1, 0)")
    compute("replica", tenant, timeline, mode="Replica", preload=False)
    # A replica's pg_control comes from the pageserver with initdb's wal_level until it replays a parameter change, which a primary logs as it starts.
    compute("primary", tenant, timeline)
    sql("primary", "live", "update t set v = 0 where id = 1")
    sub = None
    for _ in range(60):
        rows = sql("replica", "live", "select id, epoch from kyber.subscribe(9, 'select id, v from t where id = $1', array['1'])", check=False)
        if rows:
            sub, epoch = rows[0]
            break
        time.sleep(1)
    if sub is None:
        sql("replica", "live", "select kyber.subscribe(9, 'select 1')")
    stop = threading.Event()

    def primary_side():
        while not stop.is_set():
            sql("primary", "live", "select kyber.log_standby_snapshot()", check=False)
            time.sleep(0.5)
    threading.Thread(target=primary_side, daemon=True).start()
    after, first, edit, t0 = 0, None, None, time.time()
    try:
        while time.time() - t0 < 120 and edit is None:
            for seq, s, body in sql("replica", "live", f"select seq, sub, body from kyber.next(9, {after}, 1000, {epoch})"):
                after = max(after, int(seq))
                if s == sub and '"rows"' in body and first is None:
                    first = round(time.time() - t0, 2)
                    log("first result on the replica", first, "s:", body[:200])
                    sql("primary", "live", "update t set v = 1 where id = 1")
                elif s == sub and '"edits"' in body and first is not None:
                    edit = body
            if first is None and time.time() - t0 > 90:
                break
    finally:
        stop.set()
    if first is None or edit is None:
        server = sql("replica", "live", "select kyber.server()", check=False)
        raise RuntimeError(f"no {'first result' if first is None else 'edit'} on the replica in time; kyber.server(): {server}")
    log("edit on the replica:", edit[:200])


def main():
    cleanup()
    try:
        log("storage"); tenant, timeline = storage()
        log("build"); build()
        log("primary"); compute("primary", tenant, timeline)
        log("regression suite"); regress()
        log("created by a user's role"); trusted_install()
        log("replica"); replica_live(tenant, timeline)
        log("Kyber on Neon: passed")
    except Exception as e:
        log("FAILED:", e)
        for n in ("primary", "replica"):
            r = sh("docker", "logs", "--tail", "400", P + n, check=False)
            # compute_ctl's trace exporter has no collector to reach here, and says so every five seconds.
            lines = [l for l in (r.stdout + r.stderr).splitlines() if "BatchSpanProcessor" not in l]
            log(f"{n} log:\n" + "\n".join(lines[-40:]))
        return 1
    finally:
        cleanup()
    return 0


if __name__ == "__main__":
    sys.exit(main())
