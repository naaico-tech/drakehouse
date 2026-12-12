"""Quack server: attach the lake, require a token, start serving, then lock the configuration."""
import base64
import hashlib
import json
import os
import signal
import threading
import time
from datetime import datetime, timezone

import duckdb

env = os.environ
bucket = env["LAKE_BUCKET"]


def q(value: str) -> str:
    """Quote a value as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def conninfo_value(value: str) -> str:
    """Quote a value for a libpq connection string."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


# The tables and views a login may read, as the control plane's Browse lists them (control/app.py BROWSE).
LIST_TABLES = ("SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
               "WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition "
               "AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\\_toast%' "
               "AND has_table_privilege(c.oid, 'SELECT')")
unattached = {}  # connector name -> why attaching it failed at start
mounted = {}  # connector name -> {"fp": what it was attached with, "raw": its __pg catalog, "views": {(schema, table)}}


def read_connectors():
    """Every PostgreSQL source connector, read through ctl: a second DuckDB instance in this process, never
    served and never locked, so the served one needn't keep the control database attached."""
    ctl.execute(f"ATTACH {q(env['PG_DSN'])} AS limnos_control (TYPE postgres, READ_ONLY)")
    try:
        return ctl.execute(
            "SELECT * FROM postgres_query('limnos_control', 'SELECT name, enabled, options::text, "
            "convert_from(secret, ''UTF8''), tables::text FROM control.connectors "
            "WHERE type = ''postgres'' AND role = ''source'' ORDER BY name')").fetchall()
    except duckdb.Error:
        return []  # no control plane has created its tables yet
    finally:
        ctl.execute("DETACH limnos_control")


def note(name, state, error=None):
    cur.execute("INSERT OR REPLACE INTO connector_mounts VALUES (?, ?, ?, ?, now(), ?)",
                [name, state, len(mounted[name]["views"]) if name in mounted else 0,
                 mounted[name].get("at") if name in mounted else None, error])


def sync(name, picked, schema):
    """Make the catalog <name> hold a view per table its login reads now, or per picked table among those, in one
    transaction. Views can be made and dropped while serving, which is what lets a refresh run without a restart."""
    m = mounted[name]
    pg_sql = LIST_TABLES + (f" AND n.nspname = {q(schema)}" if schema else "")
    listed = set(cur.execute(f"SELECT * FROM postgres_query({q(m['raw'])}, {q(pg_sql)})").fetchall())
    want = listed if picked is None else listed & {tuple(t) for t in picked}
    if want == m["views"]:
        return
    cur.execute("BEGIN")
    try:
        for sch, table in m["views"] - want:
            cur.execute(f"DROP VIEW IF EXISTS {ident(name)}.{ident(sch)}.{ident(table)}")
        for sch, table in sorted(want - m["views"]):
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {ident(name)}.{ident(sch)}")
            pg_sql = f"SELECT * FROM {ident(sch)}.{ident(table)}"  # the gateway knows this form (oneTable)
            cur.execute(f"CREATE VIEW {ident(name)}.{ident(sch)}.{ident(table)} AS "
                        f"SELECT * FROM postgres_query({q(m['raw'])}, {q(pg_sql)})")
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise
    m["views"], m["at"] = want, datetime.now(timezone.utc)
    print(f"connector {name} mounted: {len(want)} tables", flush=True)


def refresh(starting=False):
    """Mount or refresh each enabled PostgreSQL source connector as a catalog of its name, holding a view per table
    its login reads (or per table picked in the panel). PostgreSQL itself is attached read-only as <name>__pg, and
    each view reads it through postgres_query: the PostgreSQL scanner's plans can't be serialized, so the gateway
    couldn't check them against grants, while postgres_query plans name the catalog and table they read.
    Attaching is refused once the configuration is locked, so a connector added later, or one whose connection
    changed, waits for a restart ("restart needed"); its tables, picked or new in PostgreSQL, refresh here every
    CONNECTOR_REFRESH_SECONDS. A disabled connector's views are dropped. Other connector types aren't mounted yet."""
    try:
        rows = read_connectors()
    except Exception as e:
        print(f"connectors not read: {type(e).__name__}: {str(e).splitlines()[0]}", flush=True)
        return
    seen = set()
    for name, enabled, options, sealed, tables in rows:
        seen.add(name)
        try:
            if not enabled:
                if name in mounted:
                    sync(name, [], None)
                note(name, "disabled")
                continue
            o = json.loads(options)
            secret = json.loads(box.decrypt(sealed.encode())) if sealed and box else {}
            parts = {"host": o["host"], "port": o["port"], "dbname": o["database"], "user": o["user"],
                     "password": secret.get("password", "")}
            fp = hashlib.sha256(json.dumps([parts, o.get("schema")]).encode()).hexdigest()
            if name not in mounted:
                if not starting:
                    note(name, "restart needed", f"attaching it failed at start: {unattached[name]}"
                         if name in unattached else "added or enabled after this Quack server started")
                    continue
                info = " ".join(f"{k}={conninfo_value(v)}" for k, v in parts.items() if v)
                schema = f", SCHEMA {q(o['schema'])}" if o.get("schema") else ""
                raw = name + "__pg"
                con.execute(f"ATTACH {q(info)} AS {ident(raw)} (TYPE postgres, READ_ONLY{schema})")
                con.execute(f"ATTACH ':memory:' AS {ident(name)}")
                mounted[name] = {"fp": fp, "raw": raw, "views": set(), "at": datetime.now(timezone.utc)}
            sync(name, json.loads(tables) if tables else None, o.get("schema"))
            if mounted[name]["fp"] != fp:
                note(name, "restart needed", "its connection changed: it still reads with the old one")
            else:
                note(name, "mounted")
        except Exception as e:  # the message names the host, never the password
            error = f"{type(e).__name__}: {str(e).splitlines()[0]}"
            print(f"connector {name} not mounted: {error}", flush=True)
            if starting and name not in mounted:
                unattached[name] = error
            note(name, "error", error)
    for name in [n for n in mounted if n not in seen]:  # deleted: drop its views, keep the attachment
        try:
            sync(name, [], None)
        except Exception as e:
            print(f"connector {name} not unmounted: {type(e).__name__}: {e}", flush=True)
    cur.execute("DELETE FROM connector_mounts WHERE name NOT IN (SELECT unnest(?::VARCHAR[]))", [sorted(seen)])


def cgroup(name):
    """A cgroup v2 limit of this container ("max" when unlimited), or "max" outside one.
    shortcut: cgroup v1 hosts read as unlimited, so DuckDB's own detection applies there; set MEMORY_LIMIT/THREADS."""
    try:
        return open(f"/sys/fs/cgroup/{name}").read().split()
    except OSError:
        return ["max"]


def default_memory_limit():
    """75% of the container's memory limit, leaving room for what memory_limit doesn't count (on Kubernetes,
    resources.limits.memory). None without a limit: DuckDB then takes 80% of the memory it sees."""
    cap = cgroup("memory.max")[0]
    return f"{int(cap) * 3 // 4 // 2**20}MiB" if cap.isdigit() else None


def default_threads():
    """The container's CPU limit (on Kubernetes, resources.limits.cpu), rounded down, at least 1. DuckDB 2.0
    reads the quota itself but rounds it up, running 2 threads on 1.5 CPUs. None without a limit."""
    quota, *period = cgroup("cpu.max")
    return max(1, int(quota) // int(period[0])) if quota.isdigit() else None


def on(name, default="true"):
    return env.get(name, default).lower() not in ("false", "0", "no", "off")


con = duckdb.connect()
memory_limit = env.get("MEMORY_LIMIT") or default_memory_limit()
if memory_limit:
    con.execute(f"SET memory_limit = {q(memory_limit)}")
threads = env.get("THREADS") or default_threads()
if threads:
    con.execute(f"SET threads = {int(threads)}")
con.execute("SET temp_directory = '/tmp/spill'")
if env.get("MAX_TEMP_DIRECTORY_SIZE"):
    con.execute(f"SET max_temp_directory_size = {q(env['MAX_TEMP_DIRECTORY_SIZE'])}")
# Lake data files are never rewritten in place, so cached S3 metadata and Parquet footers don't go stale. On
# since a bench pair (#22) ran 4 to 9% faster with them on TPC-H and the dashboard mix.
con.execute(f"SET GLOBAL enable_http_metadata_cache = {on('HTTP_METADATA_CACHE')}")
con.execute(f"SET GLOBAL parquet_metadata_cache = {on('PARQUET_METADATA_CACHE')}")
con.execute(f"SET GLOBAL enable_external_file_cache = {on('EXTERNAL_FILE_CACHE')}")
con.execute("LOAD quack; LOAD ducklake; LOAD httpfs; LOAD postgres")

con.execute(
    f"CREATE SECRET lake_s3 (TYPE s3, KEY_ID {q(env['S3_ACCESS_KEY'])}, SECRET {q(env['S3_SECRET_KEY'])}, "
    f"ENDPOINT {q(env['S3_ENDPOINT'])}, URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"
)
con.execute(f"ATTACH {q('ducklake:postgres:' + env['PG_DSN'])} AS lake (DATA_PATH {q(f's3://{bucket}/data/')})")

cur = con.cursor()  # this thread's own connection, for refreshes while Quack serves on others
ctl = duckdb.connect()
ctl.execute("LOAD postgres")
key = env.get("CONNECTOR_KEY", "")
box = None
if key:
    from cryptography.fernet import Fernet
    box = Fernet(base64.urlsafe_b64encode(hashlib.sha256(key.encode()).digest()))  # as the control plane keys it
# Each connector's state, for the admin panel's Catalog page.
con.execute("CREATE TABLE connector_mounts (name VARCHAR PRIMARY KEY, state VARCHAR, tables INTEGER, "
            "mounted_at TIMESTAMPTZ, checked_at TIMESTAMPTZ, error VARCHAR)")
refresh(starting=True)

# Only clients holding the service token may connect.
con.execute("CREATE TABLE tokens (t VARCHAR)")
con.execute("INSERT INTO tokens VALUES (?)", [env["QUACK_TOKEN"]])
con.execute(
    "CREATE MACRO check_token(sid, client_token, server_token) AS "
    "(EXISTS (SELECT 1 FROM tokens WHERE t = client_token))"
)
con.execute("SET GLOBAL quack_authentication_function = 'check_token'")
serve = f"{q(env.get('QUACK_LISTEN', 'quack:localhost'))}, token = {q(env['QUACK_TOKEN'])}"
if env.get("QUACK_TLS_CERT"):
    # Reachable from other containers over HTTPS. Without a certificate, Quack refuses a non-local address.
    serve += f", allow_other_hostname = true, ssl_cert_file = {q(env['QUACK_TLS_CERT'])}, ssl_key_file = {q(env['QUACK_TLS_KEY'])}"
con.execute(f"CALL quack_serve({serve})")

# The extensions installed at build time are the only ones it can ever load. Listing them is
# refused once file access is off, so they are recorded here for the admin panel's Settings page.
con.execute("CREATE TABLE extensions AS SELECT extension_name AS name, extension_version AS version, loaded "
            "FROM duckdb_extensions() WHERE installed")

# Lockdown. disabled_filesystems is left out on purpose: it also blocks the lake and spilling.
con.execute(f"SET allowed_directories = [{q(f's3://{bucket}/')}, '/tmp/spill/']")
con.execute("SET enable_external_access = false")
con.execute("SET autoinstall_known_extensions = false")
con.execute("SET autoload_known_extensions = false")
con.execute("SET allow_community_extensions = false")
con.execute("SET lock_configuration = true")

open("/tmp/ready", "w").close()
print("quack server ready", flush=True)
# On SIGTERM (a rolling restart, a scale-down), drain: the gateways take this server out of rotation
# once they see memory.main.draining (see probe in gateway/pool.go, which checks every 2 s), and it
# exits when no statement has run for SETTLE seconds, or after QUACK_DRAIN_SECONDS (keep it under the
# grace period before SIGKILL). As PID 1 in its container it would otherwise ignore SIGTERM.
stopping = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stopping.set())
every = int(env.get("CONNECTOR_REFRESH_SECONDS", "30"))
while not stopping.wait(every):
    refresh()

SETTLE = 5  # longer than a gateway's check, so no statement is still on its way here
deadline = time.monotonic() + int(env.get("QUACK_DRAIN_SECONDS", "25"))
cur.execute("CREATE TABLE draining AS SELECT now() AS since")
os.remove("/tmp/ready")
print("quack server draining", flush=True)
idle_since = time.monotonic()
while time.monotonic() < deadline:
    if cur.execute("SELECT count(*) FROM quack_active_connections() WHERE state = 'active'").fetchone()[0]:
        idle_since = time.monotonic()
    elif time.monotonic() - idle_since >= SETTLE:
        break
    time.sleep(0.2)
else:
    print("quack server stopping with statements still running", flush=True)
os._exit(0)
