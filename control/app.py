"""Control plane: admin panel, REST API, user and role store, and the run scheduler.

Every page answers JSON instead of HTML when the request sends `Accept: application/json`, and every
change is a POST with form fields, so the panel and the API are the same routes with the same checks.

Access to data: roles carry platform permissions and data grants (read or write, per lake schema or
table). Personal tokens let users connect SQL clients to the gateway, which reads the tokens, roles
and grants from these tables itself. Each project runs as its own service account, a user that
can't sign in, whose grants the worker checks before it starts a run.
"""
import base64
import functools
import hashlib
import hmac
import io
import json
import math
import os
import re
import secrets
import threading
import time
import traceback
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated
from urllib.parse import quote, urlsplit

import adbc_driver_flightsql.dbapi as flightsql
import psycopg
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from authlib.integrations.starlette_client import OAuth
from cryptography.fernet import Fernet, InvalidToken
from fastapi import Depends, FastAPI, Form, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse, RedirectResponse, Response, StreamingResponse
from fastapi.templating import Jinja2Templates
from psycopg import sql as pgsql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pyarrow import csv as pacsv
from pyarrow import fs as pafs
from starlette.concurrency import run_in_threadpool
from starlette.middleware.sessions import SessionMiddleware

import cron

env = os.environ
DSN = env["PG_DSN"]
COOKIE = "limnos_session"
SESSION_HOURS = 12
MUST_CHANGE = "Change your password first"
hasher = PasswordHasher()
DUMMY_HASH = hasher.hash(secrets.token_hex(16))  # verified against when a user is unknown, to keep timing even
templates = Jinja2Templates(directory=Path(__file__).with_name("templates"))

PERMISSIONS = {
    "view": "View runs, the lake and dashboards",
    "sql.run": "Run SQL",
    "runs.trigger": "Run and retry projects",
    "projects.manage": "Create projects and schedules",
    "connectors.manage": "Add and change connectors",
    "users.manage": "Manage users and roles",
    "audit.view": "View the audit log",
    "platform.admin": "Grant, remove or change platform admins",
}
# shortcut: dbt.manage became projects.manage; a control plane of the earlier version can still write the old
# name into a built-in role during a rolling upgrade, so both count. Drop after one release.
RENAMED = {"dbt.manage": "projects.manage"}


def perms_of(names):
    return {RENAMED.get(n, n) for n in names}


# Built-in roles, copied into control.roles at start-up. Roles only add access; there are no deny
# rules. Custom roles are made in the panel; only built-in Platform admin carries platform.admin.
ROLES = {
    "platform_admin": ("Platform admin", set(PERMISSIONS)),
    "security_admin": ("Security admin", {"users.manage", "audit.view", "view"}),
    "data_engineer": ("Data engineer", {"projects.manage", "runs.trigger", "sql.run", "view"}),
    "analyst": ("Analyst", {"sql.run", "view"}),
    "viewer": ("Viewer", {"view"}),
}

# Every control table. The control plane owns them; workers wait for them (see worker/worker.py).
SCHEMA = """
CREATE SCHEMA IF NOT EXISTS control;
CREATE TABLE IF NOT EXISTS control.projects (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name          text NOT NULL UNIQUE,
    git_url       text NOT NULL,
    git_ref       text NOT NULL DEFAULT 'main',
    -- becomes a schema name in the lake, so it must be a plain identifier
    target_schema text NOT NULL CHECK (target_schema ~ '^[a-z_][a-z0-9_]*$'),
    created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS control.runs (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id  bigint NOT NULL REFERENCES control.projects (id),
    status      text NOT NULL DEFAULT 'queued'
                CHECK (status IN ('queued', 'running', 'success', 'failed')),
    queued_at   timestamptz NOT NULL DEFAULT now(),
    started_at  timestamptz,
    finished_at timestamptz,
    worker      text,
    log         text,
    results     jsonb
);
CREATE INDEX IF NOT EXISTS runs_queued ON control.runs (queued_at, id) WHERE status = 'queued';
CREATE TABLE IF NOT EXISTS control.workers (
    worker     text PRIMARY KEY,
    versions   jsonb NOT NULL,  -- the DuckDB and dbt versions it runs, for the admin panel's Settings page
    started_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE control.runs
    ADD COLUMN IF NOT EXISTS artifact_prefix text,  -- s3://bucket/runs/<id>/
    ADD COLUMN IF NOT EXISTS artifacts text[],      -- the file names under it
    ADD COLUMN IF NOT EXISTS heartbeat_at timestamptz;  -- the running worker touches it every few seconds
CREATE INDEX IF NOT EXISTS runs_running ON control.runs (project_id) WHERE status = 'running';
-- What runs a project: a worker claims only the kinds it runs.
ALTER TABLE control.projects ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'dbt';
ALTER TABLE control.runs
    ADD COLUMN IF NOT EXISTS requested_by text,
    ADD COLUMN IF NOT EXISTS retry_of bigint REFERENCES control.runs (id);
CREATE TABLE IF NOT EXISTS control.users (
    id                   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    username             text NOT NULL UNIQUE CHECK (username ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    password_hash        text NOT NULL,
    must_change_password boolean NOT NULL DEFAULT true,
    disabled             boolean NOT NULL DEFAULT false,
    created_at           timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE control.users
    ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT 'person' CHECK (kind IN ('person', 'service'));
ALTER TABLE control.users ADD COLUMN IF NOT EXISTS oidc_subject text UNIQUE;  -- set for single sign-on accounts
CREATE TABLE IF NOT EXISTS control.roles (
    name        text PRIMARY KEY CHECK (name ~ '^[a-z][a-z0-9_]{0,62}$'),
    label       text NOT NULL,
    permissions text[] NOT NULL DEFAULT '{}',
    builtin     boolean NOT NULL DEFAULT false
);
CREATE TABLE IF NOT EXISTS control.user_roles (
    user_id bigint NOT NULL REFERENCES control.users (id) ON DELETE CASCADE,
    role    text NOT NULL REFERENCES control.roles (name) ON DELETE CASCADE,
    PRIMARY KEY (user_id, role)
);
CREATE TABLE IF NOT EXISTS control.data_grants (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    role        text NOT NULL REFERENCES control.roles (name) ON DELETE CASCADE,
    schema_name text NOT NULL,
    table_name  text,  -- NULL: the whole schema
    privilege   text NOT NULL CHECK (privilege IN ('read', 'write')),  -- write includes read
    UNIQUE NULLS NOT DISTINCT (role, schema_name, table_name, privilege)
);
CREATE TABLE IF NOT EXISTS control.api_tokens (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id    bigint NOT NULL REFERENCES control.users (id) ON DELETE CASCADE,
    name       text NOT NULL,
    token_hash bytea NOT NULL UNIQUE,  -- sha256 of the token; the token is shown once and never stored
    hint       text NOT NULL,          -- its first characters, to tell tokens apart
    created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE control.projects ADD COLUMN IF NOT EXISTS service_user_id bigint REFERENCES control.users (id);
-- Kept in the clear: verifying GitHub's HMAC signature needs the secret itself.
ALTER TABLE control.projects ADD COLUMN IF NOT EXISTS webhook_secret text;
CREATE TABLE IF NOT EXISTS control.webhook_deliveries (
    project_id  bigint NOT NULL REFERENCES control.projects (id),
    delivery    text NOT NULL,  -- the delivery's id, so a redelivered push queues no second run
    received_at timestamptz NOT NULL DEFAULT now(),
    run_id      bigint REFERENCES control.runs (id),
    PRIMARY KEY (project_id, delivery)
);
CREATE TABLE IF NOT EXISTS control.sessions (
    token_hash bytea PRIMARY KEY,  -- sha256 of the cookie value; the token itself is never stored
    user_id    bigint NOT NULL REFERENCES control.users (id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL
);
-- Set on the token the Queries page uses for one signed-in session; it goes when the session does.
ALTER TABLE control.api_tokens
    ADD COLUMN IF NOT EXISTS session_hash bytea REFERENCES control.sessions (token_hash) ON DELETE CASCADE,
    ADD COLUMN IF NOT EXISTS expires_at   timestamptz,  -- NULL: never; the gateway refuses the token after it
    ADD COLUMN IF NOT EXISTS last_used_at timestamptz;  -- written by each gateway, at most once a minute
CREATE TABLE IF NOT EXISTS control.audit_log (
    id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at     timestamptz NOT NULL DEFAULT now(),
    actor  text NOT NULL,
    action text NOT NULL,
    target text,
    detail jsonb
);
CREATE TABLE IF NOT EXISTS control.invites (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    token_hash bytea NOT NULL UNIQUE,  -- sha256 of the link's token; the link is shown once and never stored
    username   text NOT NULL CHECK (username ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
    roles      text[] NOT NULL DEFAULT '{}',
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    used_at    timestamptz,
    revoked_at timestamptz
);
-- Written by the gateways in batches: every statement they run or refuse. Pruned by the scheduler loop.
CREATE TABLE IF NOT EXISTS control.statement_log (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at          timestamptz NOT NULL,       -- when the gateway started on it
    user_id     bigint,                     -- NULL for the break-glass token; no foreign keys, so rows outlive
    username    text NOT NULL,              -- users and tokens
    token_id    bigint,
    sql         text NOT NULL,              -- its first 4,000 characters, bound parameters rendered in
    rows        bigint,                     -- returned or changed; NULL if it didn't run
    duration_ms double precision NOT NULL,
    refused     boolean NOT NULL,           -- by the gateway: no grant, the Quack lockdown, or no free query slot
    error       text                        -- why it was refused or failed
);
CREATE INDEX IF NOT EXISTS statement_log_at ON control.statement_log (at);
CREATE INDEX IF NOT EXISTS statement_log_user_at ON control.statement_log (user_id, at);
ALTER TABLE control.statement_log ADD COLUMN IF NOT EXISTS quack text;  -- the worker it ran on; NULL if none
-- Each gateway rewrites its own row every two seconds. stats has finished and failed (statements since it
-- started) and servers: each Quack server it attaches, with uri, up (in rotation), slots, running and figures.
-- queries has the statements it runs now, each with id, user_id (0: the break-glass token), username, sql,
-- quack (the server running it; empty while it waits for a slot), started_at, state and rows.
CREATE TABLE IF NOT EXISTS control.gateways (
    gateway    text PRIMARY KEY,  -- its host name
    started_at timestamptz NOT NULL,
    seen_at    timestamptz NOT NULL,
    stats      jsonb NOT NULL,
    queries    jsonb NOT NULL
);
-- Kills asked for on the Workers page. The gateway running the statement takes its rows and cancels it.
CREATE TABLE IF NOT EXISTS control.query_kills (
    gateway      text NOT NULL,
    query_id     text NOT NULL,
    requested_by text NOT NULL,
    at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (gateway, query_id)
);
-- Touched every few seconds while a worker waits for a run, so the panel can tell it is alive.
ALTER TABLE control.workers ADD COLUMN IF NOT EXISTS seen_at timestamptz;
CREATE TABLE IF NOT EXISTS control.schedules (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id  bigint NOT NULL REFERENCES control.projects (id),
    cron        text NOT NULL,
    next_run_at timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
-- External systems mounted as DuckDB catalogs named after them. The secret is a Fernet token (CONNECTOR_KEY)
-- of a JSON object; the control plane and the Quack servers (which mount them) read it, never the gateway.
CREATE TABLE IF NOT EXISTS control.connectors (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       text NOT NULL UNIQUE CHECK (name ~ '^[a-z_][a-z0-9_]{0,62}$'
                                           AND name NOT IN ('lake', 'system', 'temp', 'memory', 'main')),
    type       text NOT NULL,
    role       text NOT NULL CHECK (role IN ('source', 'destination')),
    options    jsonb NOT NULL DEFAULT '{}',
    secret     bytea,
    enabled    boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
-- The tables picked to mount, as [[schema, table], ...]; NULL mounts every table its login can read. The gateway
-- allows reads of only these. checked_at and check_error: when the panel last browsed it, and what went wrong.
ALTER TABLE control.connectors ADD COLUMN IF NOT EXISTS tables jsonb;
ALTER TABLE control.connectors ADD COLUMN IF NOT EXISTS checked_at timestamptz;
ALTER TABLE control.connectors ADD COLUMN IF NOT EXISTS check_error text;
-- Lets a role's users read a source connector's catalog (its picked tables) through the gateway.
CREATE TABLE IF NOT EXISTS control.connector_grants (
    role      text NOT NULL REFERENCES control.roles (name) ON DELETE CASCADE,
    connector text NOT NULL REFERENCES control.connectors (name) ON DELETE CASCADE,
    PRIMARY KEY (role, connector)
);
CREATE TABLE IF NOT EXISTS control.saved_queries (  -- the Queries page's saved statements, each user's own
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id    bigint NOT NULL REFERENCES control.users (id) ON DELETE CASCADE,
    name       text NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
    sql        text NOT NULL,
    saved_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (user_id, name)
);
"""
# Before custom roles, user_roles checked role names against a fixed list; it now refers to control.roles.
# dbt.manage became projects.manage when dbt became one kind of project.
MIGRATE = """
UPDATE control.roles SET permissions = array_replace(permissions, 'dbt.manage', 'projects.manage')
WHERE 'dbt.manage' = ANY (permissions);
ALTER TABLE control.user_roles DROP CONSTRAINT IF EXISTS user_roles_role_check;
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'user_roles_role_fkey') THEN
        ALTER TABLE control.user_roles ADD CONSTRAINT user_roles_role_fkey
            FOREIGN KEY (role) REFERENCES control.roles (name) ON DELETE CASCADE;
    END IF;
END $$;
"""

# What the gateway's own login may do: read tokens, users (not their password hashes), roles and grants,
# record when tokens were last used, write the statement log, report its own status and take the kills
# left for it. Nothing else, not even the lake's catalog.
GATEWAY_GRANTS = """
GRANT USAGE ON SCHEMA control TO {role};
GRANT SELECT (id, user_id, token_hash, expires_at, last_used_at) ON control.api_tokens TO {role};
GRANT SELECT (id, username, disabled, kind) ON control.users TO {role};  -- not password hashes
GRANT SELECT (user_id, role) ON control.user_roles TO {role};
GRANT SELECT (name, permissions) ON control.roles TO {role};
GRANT SELECT (role, schema_name, table_name, privilege) ON control.data_grants TO {role};
GRANT SELECT (role, connector) ON control.connector_grants TO {role};
GRANT SELECT (name, role, enabled, tables) ON control.connectors TO {role};  -- not their options or secrets
GRANT UPDATE (last_used_at) ON control.api_tokens TO {role};
GRANT INSERT ON control.statement_log TO {role};
GRANT INSERT, UPDATE ON control.gateways TO {role};
GRANT SELECT (gateway) ON control.gateways TO {role};  -- to find its own row
GRANT DELETE ON control.query_kills TO {role};
GRANT SELECT (gateway, query_id, requested_by) ON control.query_kills TO {role};
"""


def connect():
    return psycopg.connect(DSN, autocommit=True, row_factory=dict_row)


def lock(conn, name):
    """Take a transaction-scoped advisory lock shared with every control plane and worker."""
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", [name])


def audit(conn, actor, action, target, **detail):
    conn.execute("INSERT INTO control.audit_log (actor, action, target, detail) VALUES (%s, %s, %s, %s)",
                 [actor, action, target, Jsonb(detail) if detail else None])


def setup():
    with connect() as conn, conn.transaction():
        # Concurrent CREATE ... IF NOT EXISTS can still collide, so control planes take turns. Workers of
        # earlier versions take the same lock around their own copy of the queue tables.
        lock(conn, "limnos.control")
        conn.execute(SCHEMA)
        for key, (label, perms) in ROLES.items():
            conn.execute("INSERT INTO control.roles VALUES (%s, %s, %s, true) ON CONFLICT (name) DO UPDATE "
                         "SET label = EXCLUDED.label, permissions = EXCLUDED.permissions, builtin = true",
                         [key, label, sorted(perms)])
        conn.execute(MIGRATE)
        gateway_role(conn)
        for p in conn.execute("SELECT id, name FROM control.projects WHERE service_user_id IS NULL").fetchall():
            add_service_account(conn, "system", p["id"], p["name"])  # projects from before service accounts
        if conn.execute("SELECT 1 FROM control.users WHERE kind = 'person' LIMIT 1").fetchone():
            return
        name = env.get("CONTROL_ADMIN_USER") or "admin"
        password = env.get("CONTROL_ADMIN_PASSWORD") or secrets.token_urlsafe(12)
        uid = conn.execute("INSERT INTO control.users (username, password_hash) VALUES (%s, %s) RETURNING id",
                           [name, hasher.hash(password)]).fetchone()["id"]
        conn.execute("INSERT INTO control.user_roles VALUES (%s, 'platform_admin')", [uid])
        audit(conn, "system", "user.create", name, roles=["platform_admin"])
    if not env.get("CONTROL_ADMIN_PASSWORD"):
        print(f"First platform admin: {name}, one-time password: {password} (change it at first sign-in)", flush=True)


def gateway_role(conn):
    """Create or update the gateway's own database login: it reads tokens, users, roles and grants, records when
    tokens were last used, and writes the statement log, and nothing else. Skipped without GATEWAY_PG_USER."""
    user, password = env.get("GATEWAY_PG_USER"), env.get("GATEWAY_PG_PASSWORD")
    if not user:
        return
    if not password:
        raise SystemExit("GATEWAY_PG_PASSWORD must be set with GATEWAY_PG_USER")
    role = pgsql.Identifier(user)
    exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [user]).fetchone()
    can = conn.execute("SELECT rolsuper OR rolcreaterole AS ok FROM pg_roles WHERE rolname = current_user").fetchone()["ok"]
    if can:
        verb = "ALTER" if exists else "CREATE"
        conn.execute(pgsql.SQL(verb + " ROLE {} LOGIN NOINHERIT PASSWORD {}").format(role, pgsql.Literal(password)))
    elif not exists:
        raise SystemExit(f"Create the PostgreSQL role {user} (LOGIN, with GATEWAY_PG_PASSWORD) or give "
                         f"{env.get('PG_USER') or 'this login'} CREATEROLE; or leave GATEWAY_PG_USER empty")
    conn.execute(pgsql.SQL(GATEWAY_GRANTS).format(role=role))


def add_service_account(conn, actor, pid, project):
    """Create project pid's service account: a user that can't sign in or hold tokens, and has no roles yet."""
    name = f"dbt-project-{pid}"
    uid = conn.execute("INSERT INTO control.users (username, password_hash, must_change_password, kind) "
                       "VALUES (%s, '!', false, 'service') RETURNING id", [name]).fetchone()["id"]
    conn.execute("UPDATE control.projects SET service_user_id = %s WHERE id = %s", [uid, pid])
    audit(conn, actor, "service_account.create", name, project=project)
    return uid, name


STATEMENT_LOG_DAYS = int(env.get("STATEMENT_LOG_DAYS") or 30)


def scheduler():
    """Queue a run for every schedule that is due. Safe with several control planes: rows are locked."""
    prune_at = 0  # when the statement log is next pruned
    while True:
        try:
            with connect() as conn:
                while True:
                    with conn.transaction():
                        due = conn.execute("SELECT id, project_id, cron FROM control.schedules "
                                           "WHERE next_run_at <= now() FOR UPDATE SKIP LOCKED").fetchall()
                        for s in due:
                            conn.execute("INSERT INTO control.runs (project_id, requested_by) VALUES (%s, %s)",
                                         [s["project_id"], f"schedule {s['id']}"])
                            # A schedule missed while the control plane was down fires once, then moves on.
                            conn.execute("UPDATE control.schedules SET next_run_at = %s WHERE id = %s",
                                         [cron.next_after(s["cron"], datetime.now(timezone.utc)), s["id"]])
                    # Expired sessions go, and with them their Queries page tokens.
                    conn.execute("DELETE FROM control.sessions WHERE expires_at < now()")
                    if time.monotonic() >= prune_at:
                        conn.execute("DELETE FROM control.statement_log WHERE at < now() - make_interval(days => %s)",
                                     [STATEMENT_LOG_DAYS])
                        conn.execute("DELETE FROM control.gateways WHERE seen_at < now() - interval '1 day'")
                        conn.execute("DELETE FROM control.query_kills WHERE at < now() - interval '1 hour'")
                        prune_at = time.monotonic() + 3600
                    time.sleep(10)
        except Exception:
            traceback.print_exc()
            time.sleep(10)


MAINTENANCE_HOURS = float(env.get("LAKE_MAINTENANCE_HOURS") or 24)  # 0: never
SNAPSHOT_DAYS = int(env.get("LAKE_SNAPSHOT_DAYS") or 7)
# DuckLake maintenance, in order. Files expired snapshots or merges leave go only once a day old, so a reader
# still on an older snapshot, or a write still adding files, keeps them.
MAINTENANCE = [
    ("merge_adjacent_files", "CALL ducklake_merge_adjacent_files('lake')"),
    ("expire_snapshots", "CALL ducklake_expire_snapshots('lake', older_than => now() - INTERVAL '{days} days')"),
    ("cleanup_old_files", "CALL ducklake_cleanup_old_files('lake', older_than => now() - INTERVAL '1 day')"),
    ("delete_orphaned_files", "CALL ducklake_delete_orphaned_files('lake', older_than => now() - INTERVAL '1 day')"),
]
MAINTENANCE_DUE = """
SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM control.runs WHERE status = 'running')
  AND EXISTS (SELECT 1 FROM control.runs WHERE status = 'success' AND finished_at > coalesce(
      (SELECT max(at) FROM control.audit_log WHERE action = 'lake.maintenance'), '-infinity'))
  AND coalesce((SELECT max(at) FROM control.audit_log WHERE action = 'lake.maintenance'), '-infinity')
      < now() - make_interval(secs => %s)
"""


def maintain():
    """Compact the lake and drop what old snapshots hold, once a dbt run has written since the last time and none
    is running, at most every MAINTENANCE_HOURS. One control plane at a time; the audit log records each pass."""
    while True:
        time.sleep(60)
        try:
            with connect() as conn, conn.transaction():
                if not conn.execute("SELECT pg_try_advisory_xact_lock(hashtext('limnos.maintenance')) AS ok").fetchone()["ok"]:
                    continue
                if not conn.execute(MAINTENANCE_DUE, [MAINTENANCE_HOURS * 3600]).fetchone():
                    continue
                started, failed = time.monotonic(), {}
                for step, sql in MAINTENANCE:
                    try:
                        lake_query(sql.format(days=SNAPSHOT_DAYS))
                    except Exception as e:  # a write that raced a merge fails it; the next pass tries again
                        failed[step] = str(e)[:500]
                audit(conn, "system", "lake.maintenance", "lake",
                      seconds=round(time.monotonic() - started, 1), **({"failed": failed} if failed else {}))
        except Exception:
            traceback.print_exc()


@asynccontextmanager
async def lifespan(_):
    setup()
    threading.Thread(target=scheduler, daemon=True).start()
    if MAINTENANCE_HOURS > 0:
        threading.Thread(target=maintain, daemon=True).start()
    yield


app = FastAPI(title="Limnos control plane", lifespan=lifespan, docs_url=None, redoc_url=None)


# ---------- requests, responses and permissions ----------

def wants_json(request):
    return "application/json" in request.headers.get("accept", "")


@app.exception_handler(HTTPException)
def http_error(request: Request, exc: HTTPException):
    if wants_json(request):
        return JSONResponse({"detail": exc.detail}, exc.status_code)
    if exc.status_code == 401:
        return RedirectResponse("/login", 303)
    if exc.detail == MUST_CHANGE:
        return RedirectResponse("/password", 303)
    return templates.TemplateResponse(request, "error.html", {"error": exc.detail}, exc.status_code)


def page(request, template, user, **data):
    if wants_json(request):
        return JSONResponse(jsonable_encoder(data))
    return templates.TemplateResponse(request, template, {"me": user, "ROLES": ROLES, "PERMISSIONS": PERMISSIONS, **data})


def done(request, url, **data):
    """Answer a successful change: JSON for API clients, a redirect for the browser."""
    return JSONResponse(jsonable_encoder(data)) if wants_json(request) else RedirectResponse(url, 303)


def db():
    with connect() as conn:
        yield conn


DB = Annotated[psycopg.Connection, Depends(db)]


# Users with their roles and the permissions those roles carry. Append joins, WHERE and GROUP BY u.id.
USERS = ("SELECT u.id, u.username, u.kind, u.disabled, u.must_change_password, u.created_at, "
         "       (SELECT name FROM control.projects WHERE service_user_id = u.id) AS project, "
         "       (SELECT id FROM control.projects WHERE service_user_id = u.id) AS project_id, "
         "       coalesce(array_agg(DISTINCT ur.role) FILTER (WHERE ur.role IS NOT NULL), '{}') AS roles, "
         "       coalesce(array_agg(DISTINCT p.perm) FILTER (WHERE p.perm IS NOT NULL), '{}') AS permissions "
         "FROM control.users u LEFT JOIN control.user_roles ur ON ur.user_id = u.id "
         "LEFT JOIN control.roles r ON r.name = ur.role LEFT JOIN LATERAL unnest(r.permissions) p(perm) ON true ")


def session_user(request, conn):
    token = request.cookies.get(COOKIE)
    if not token:
        return None
    user = conn.execute(
        USERS + "JOIN control.sessions s ON s.user_id = u.id "
        "WHERE s.token_hash = %s AND s.expires_at > now() AND NOT u.disabled AND u.kind = 'person' GROUP BY u.id",
        [hashlib.sha256(token.encode()).digest()]).fetchone()
    if user:
        user["perms"] = perms_of(user["permissions"])
    return user


def token_user(request, conn):
    """The user of a personal or project service-account token sent as `Authorization: Bearer`, so CI can
    queue runs and wait for them. The database is read on every request, so revoking a token takes effect
    at once. Last use is recorded at most once a minute, as the gateway does."""
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        return None
    digest = sha(token.strip())
    user = conn.execute(
        USERS + "JOIN control.api_tokens t ON t.user_id = u.id "
        "WHERE t.token_hash = %s AND (t.expires_at IS NULL OR t.expires_at > now()) AND NOT u.disabled GROUP BY u.id",
        [digest]).fetchone()
    if user:
        user["perms"] = perms_of(user["permissions"])
        conn.execute("UPDATE control.api_tokens SET last_used_at = now() WHERE token_hash = %s "
                     "AND (last_used_at IS NULL OR last_used_at < now() - interval '1 minute')", [digest])
    return user


def need(*perms, token=False):
    """A dependency that returns the signed-in user, or refuses unless they hold one of perms. With token=True
    a token works too (see token_user); routes take one only if they say so, so a leaked SQL token can't
    manage users or projects."""
    def check(request: Request, conn: DB):
        user = session_user(request, conn) or (token_user(request, conn) if token else None)
        if user is None:
            raise HTTPException(401, "Sign in first")
        if perms == ("signed_in",):
            return user
        if user["must_change_password"]:
            raise HTTPException(403, MUST_CHANGE)
        if not user["perms"] & set(perms):
            raise HTTPException(403, f"You need the permission to {PERMISSIONS[perms[0]].lower()}")
        return user
    return Depends(check)


def own_project(user, pid):
    """A project service account's token reaches only its own project."""
    if user["kind"] == "service" and user["project_id"] != pid:
        raise HTTPException(403, "This token belongs to another project's service account")


def bad(message):
    raise HTTPException(400, message)


def check_password(password):
    if len(password) < 12:
        bad("Passwords need at least 12 characters")


def clean_username(username):
    username = username.strip().lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,62}", username):
        bad("Usernames use lowercase letters, digits, dots, dashes and underscores")
    return username


def sha(token):
    return hashlib.sha256(token.encode()).digest()


def safe_url(url):
    """The Git URL without any password in it, for showing on pages."""
    parts = urlsplit(url)
    return parts._replace(netloc=parts.netloc.rsplit("@", 1)[-1]).geturl() if "@" in parts.netloc else url


@app.get("/healthz")
def healthz():
    return {"ok": True}


# ---------- sign-in ----------

@app.get("/login")
def login_page(request: Request):
    return templates.TemplateResponse(request, "login.html", {"me": None})


@app.post("/login")
def login(request: Request, conn: DB, username: Annotated[str, Form()], password: Annotated[str, Form()]):
    user = conn.execute("SELECT id, password_hash, must_change_password FROM control.users "
                        "WHERE username = %s AND NOT disabled AND kind = 'person'", [username.strip().lower()]).fetchone()
    try:
        hasher.verify(user["password_hash"] if user else DUMMY_HASH, password)
        if not user:
            raise VerificationError()
    except (VerificationError, InvalidHashError):  # single sign-on accounts have no password hash
        if wants_json(request):
            raise HTTPException(401, "Wrong username or password")
        return templates.TemplateResponse(request, "login.html", {"me": None, "error": "Wrong username or password"}, 401)
    return start_session(request, conn, user["id"], user["must_change_password"])


def start_session(request, conn, uid, must_change):
    token = secrets.token_urlsafe(32)
    conn.execute("DELETE FROM control.sessions WHERE expires_at < now()")
    conn.execute(f"INSERT INTO control.sessions VALUES (%s, %s, now() + interval '{SESSION_HOURS} hours')",
                 [hashlib.sha256(token.encode()).digest(), uid])
    resp = done(request, "/password" if must_change else "/", must_change_password=must_change)
    resp.set_cookie(COOKIE, token, max_age=SESSION_HOURS * 3600, httponly=True, samesite="lax",
                    secure=request.url.scheme == "https")
    return resp


@app.post("/logout")
def logout(request: Request, conn: DB):
    if token := request.cookies.get(COOKIE):
        conn.execute("DELETE FROM control.sessions WHERE token_hash = %s", [hashlib.sha256(token.encode()).digest()])
    resp = done(request, "/login", ok=True)
    resp.delete_cookie(COOKIE)
    return resp


# ---------- single sign-on (OpenID Connect) ----------
# Off unless OIDC_ISSUER is set. People who sign in through it get an account of their own, keyed by the
# provider's subject, whose roles come from their groups claim at every sign-in (OIDC_ROLE_MAP). Local
# sign-in keeps working alongside it; SSO accounts have no password, so they can't use it.

OIDC_ISSUER = (env.get("OIDC_ISSUER") or "").rstrip("/")
OIDC_LABEL = env.get("OIDC_LABEL") or "single sign-on"
OIDC_GROUPS_CLAIM = env.get("OIDC_GROUPS_CLAIM") or "groups"


def parse_role_map(text):
    """OIDC_ROLE_MAP: comma-separated group=role pairs, such as `data-team=data_engineer,ops=platform_admin`."""
    mapping = {}
    for pair in filter(None, (p.strip() for p in (text or "").split(","))):
        group, sep, role = pair.partition("=")
        if not sep or not group.strip() or not role.strip():
            raise SystemExit(f"OIDC_ROLE_MAP: {pair!r} is not group=role")
        mapping.setdefault(group.strip(), set()).add(role.strip())
    return mapping


OIDC_ROLE_MAP = parse_role_map(env.get("OIDC_ROLE_MAP"))
oauth = OAuth()
if OIDC_ISSUER:
    oauth.register("sso", server_metadata_url=f"{OIDC_ISSUER}/.well-known/openid-configuration",
                   client_id=env["OIDC_CLIENT_ID"], client_secret=env["OIDC_CLIENT_SECRET"],
                   client_kwargs={"scope": env.get("OIDC_SCOPES") or "openid profile email"})
    # Holds the sign-in's state and nonce between the redirect and the callback, in a signed cookie. The key
    # comes from the client secret, so every control plane replica accepts it.
    app.add_middleware(SessionMiddleware, session_cookie="limnos_sso", max_age=600, same_site="lax",
                       secret_key=hmac.new(env["OIDC_CLIENT_SECRET"].encode(), b"limnos sso state",
                                           hashlib.sha256).hexdigest())
templates.env.globals["sso_label"] = OIDC_LABEL if OIDC_ISSUER else None


@app.get("/login/sso")
async def sso_login(request: Request):
    if not OIDC_ISSUER:
        raise HTTPException(404, "Single sign-on is not set up")
    return await oauth.sso.authorize_redirect(request, str(request.url_for("sso_callback")))


@app.get("/login/sso/callback")
async def sso_callback(request: Request):
    if not OIDC_ISSUER:
        raise HTTPException(404, "Single sign-on is not set up")
    try:
        token = await oauth.sso.authorize_access_token(request)
        claims = token.get("userinfo") or {}
        # Some providers send groups only from the userinfo endpoint, to keep ID tokens small.
        if OIDC_GROUPS_CLAIM not in claims and (await oauth.sso.load_server_metadata()).get("userinfo_endpoint"):
            info = await oauth.sso.userinfo(token=token)
            if info.get("sub") != claims.get("sub"):  # OIDC Core 5.3.2: else the answer isn't about this person
                raise ValueError("the userinfo endpoint answered for another subject")
            claims = {**info, **claims}
    except Exception as e:  # a wrong state or nonce, a refused code, a bad ID token signature or userinfo answer
        raise HTTPException(400, f"Single sign-on failed: {e}")
    return await run_in_threadpool(sso_sign_in, request, claims)


def sso_roles(conn, claims):
    """The roles claims' groups map to, among roles that exist."""
    groups = claims.get(OIDC_GROUPS_CLAIM) or []
    groups = [groups] if isinstance(groups, str) else groups
    wanted = set().union(*(OIDC_ROLE_MAP.get(str(g), set()) for g in groups))
    return sorted(r["name"] for r in conn.execute("SELECT name FROM control.roles WHERE name = ANY(%s)",
                                                  [sorted(wanted)]).fetchall())


def sso_sign_in(request, claims):
    if not claims.get("sub"):
        raise HTTPException(400, "Single sign-on failed: the provider sent no ID token subject")
    subject = f"{OIDC_ISSUER} {claims['sub']}"
    with connect() as conn, conn.transaction():
        lock(conn, "limnos.users")
        roles = sso_roles(conn, claims)
        user = conn.execute("SELECT u.id, u.username, u.disabled, coalesce(array_agg(r.role) FILTER "
                            "(WHERE r.role IS NOT NULL), '{}') AS roles FROM control.users u "
                            "LEFT JOIN control.user_roles r ON r.user_id = u.id WHERE u.oidc_subject = %s GROUP BY u.id",
                            [subject]).fetchone()
        if not roles:
            raise HTTPException(403, "Your groups at the identity provider give you no role here")
        if user is None:
            raw = claims.get("preferred_username") or (claims.get("email") or "").split("@")[0] or claims["sub"]
            username = re.sub(r"[^a-z0-9._-]", "-", str(raw).lower()).strip("-._")[:63] or "sso-user"
            if conn.execute("SELECT 1 FROM control.users WHERE username = %s", [username]).fetchone():
                raise HTTPException(409, f"The username {username} is taken by another account here")
            uid = conn.execute("INSERT INTO control.users (username, password_hash, must_change_password, oidc_subject) "
                               "VALUES (%s, '!', false, %s) RETURNING id", [username, subject]).fetchone()["id"]
            user = {"id": uid, "username": username, "disabled": False, "roles": []}
            audit(conn, "sso", "user.create", username, roles=roles, subject=claims["sub"])
        if user["disabled"]:
            raise HTTPException(403, "Your account here is disabled")
        if set(user["roles"]) != set(roles):
            if "platform_admin" in user["roles"] and "platform_admin" not in roles:
                keep_one_admin(conn, user["id"])
            conn.execute("DELETE FROM control.user_roles WHERE user_id = %s", [user["id"]])
            for r in roles:
                conn.execute("INSERT INTO control.user_roles VALUES (%s, %s)", [user["id"], r])
            audit(conn, "sso", "user.roles", user["username"], roles=roles, was=sorted(user["roles"]))
        audit(conn, user["username"], "user.sso_sign_in", user["username"])
        return start_session(request, conn, user["id"], must_change=False)


@app.get("/password")
def password_page(request: Request, user=need("signed_in")):
    return page(request, "password.html", user, must_change_password=user["must_change_password"])


@app.post("/password")
def change_password(request: Request, conn: DB, current: Annotated[str, Form()], new: Annotated[str, Form()],
                    user=need("signed_in")):
    row = conn.execute("SELECT password_hash FROM control.users WHERE id = %s", [user["id"]]).fetchone()
    try:
        hasher.verify(row["password_hash"], current)
    except (VerificationError, InvalidHashError):
        raise HTTPException(403, "The current password is wrong")
    check_password(new)
    if new == current:
        bad("Choose a different password")
    with conn.transaction():
        conn.execute("UPDATE control.users SET password_hash = %s, must_change_password = false WHERE id = %s",
                     [hasher.hash(new), user["id"]])
        audit(conn, user["username"], "user.password_change", user["username"])
    return done(request, "/", ok=True)


# ---------- overview ----------

def lake_query(sql):
    """Run a statement through the gateway, like any SQL client, and return its rows as dicts."""
    with flightsql.connect(env["GATEWAY_URI"], autocommit=True, db_kwargs={
            "adbc.flight.sql.authorization_header": f"Bearer {env['GATEWAY_TOKEN']}"}) as c, c.cursor() as cur:
        cur.execute(sql)
        return cur.fetch_arrow_table().to_pylist()


@functools.cache
def s3():
    """The object store holding the lake bucket. Plain HTTP, like the worker's and the Quack servers' S3 secret."""
    return pafs.S3FileSystem(access_key=env["S3_ACCESS_KEY"], secret_key=env["S3_SECRET_KEY"],
                             endpoint_override=env["S3_ENDPOINT"], scheme="http", region="us-east-1")


def lit(value):
    """Quote a value as a SQL string literal (the gateway has no bound parameters yet)."""
    return "'" + value.replace("'", "''") + "'"


@app.get("/")
def overview(request: Request, conn: DB, user=need("view")):
    started = time.monotonic()
    try:
        quack = {"ok": True, "version": lake_query("SELECT version() AS v")[0]["v"],
                 "ms": round((time.monotonic() - started) * 1000)}
    except Exception as e:
        quack = {"ok": False, "error": str(e).splitlines()[0]}
    latest = conn.execute(
        "SELECT * FROM (SELECT DISTINCT ON (r.project_id) r.id, r.status, r.queued_at, r.finished_at, "
        "                      p.id AS project_id, p.name AS project "
        "               FROM control.runs r JOIN control.projects p ON p.id = r.project_id "
        "               ORDER BY r.project_id, r.id DESC) x "
        "ORDER BY status <> 'failed', project").fetchall()
    failed = conn.execute("SELECT count(*) AS n FROM control.runs WHERE status = 'failed' "
                          "AND finished_at > now() - interval '1 day'").fetchone()["n"]
    # Queries in each of the last 24 hours, this one included, oldest first: the user's own, or with platform.admin
    # everyone's, as in history().
    ago = {r["h"]: r["n"] for r in conn.execute(
        "SELECT extract(epoch FROM date_trunc('hour', now()) - date_trunc('hour', at))::int / 3600 AS h, count(*) AS n "
        "FROM control.statement_log WHERE at >= date_trunc('hour', now()) - interval '23 hours' AND (user_id = %s OR %s) "
        "GROUP BY 1", [user["id"], "platform.admin" in user["perms"]]).fetchall()}
    attention = {
        "sources": conn.execute("SELECT id, name, check_error FROM control.connectors WHERE check_error IS NOT NULL "
                                "ORDER BY name").fetchall() if "connectors.manage" in user["perms"] else [],
        "tokens": conn.execute("SELECT name, expires_at FROM control.api_tokens WHERE user_id = %s AND session_hash IS NULL "
                               "AND expires_at > now() AND expires_at < now() + interval '7 days' ORDER BY expires_at",
                               [user["id"]]).fetchall()}
    recent = {
        "saved": conn.execute("SELECT id, name, saved_at FROM control.saved_queries WHERE user_id = %s "
                              "ORDER BY saved_at DESC LIMIT 5", [user["id"]]).fetchall(),
        "runs": conn.execute(RUNS + "WHERE r.requested_by = %s ORDER BY r.id DESC LIMIT 5", [user["username"]]).fetchall()}
    return page(request, "overview.html", user, quack=quack, latest=latest, failed_day=failed,
                queries_by_hour=[ago.get(h, 0) for h in range(23, -1, -1)], attention=attention, recent=recent,
                **fleet(conn, user))


# ---------- users, roles and the audit log ----------

def target_user(conn, uid):
    """Lock user changes for this transaction and load the user being changed."""
    lock(conn, "limnos.users")
    target = conn.execute(USERS + "WHERE u.id = %s GROUP BY u.id", [uid]).fetchone()
    if not target:
        raise HTTPException(404, "No such user")
    return target


def keep_one_admin(conn, uid):
    """Refuse a change that would leave no enabled platform admin besides user uid."""
    others = conn.execute("SELECT count(*) AS n FROM control.users u JOIN control.user_roles r ON r.user_id = u.id "
                          "WHERE r.role = 'platform_admin' AND NOT u.disabled AND u.id <> %s", [uid]).fetchone()["n"]
    if not others:
        raise HTTPException(409, "This is the last platform admin: add another one first")


def admin_guard(user, target, roles_after=None):
    """Only platform admins may change platform admins or the platform admin role."""
    involves_admin = "platform_admin" in target["roles"] or "platform_admin" in (roles_after or [])
    if involves_admin and "platform.admin" not in user["perms"]:
        raise HTTPException(403, "Only a platform admin can change platform admins")


def all_roles(conn):
    return conn.execute("SELECT name, label, permissions, builtin FROM control.roles ORDER BY NOT builtin, name").fetchall()


def clean_roles(conn, roles):
    unknown = set(roles) - {r["name"] for r in all_roles(conn)}
    if unknown:
        bad(f"Unknown role: {', '.join(sorted(unknown))}")
    return sorted(set(roles))


@app.get("/users")
def users(request: Request, conn: DB, user=need("users.manage")):
    return users_page(request, conn, user)


@app.get("/users/{uid:int}")
def user_detail(request: Request, conn: DB, uid: int, user=need("users.manage")):
    u = conn.execute(USERS + "WHERE u.id = %s GROUP BY u.id", [uid]).fetchone()
    if not u:
        raise HTTPException(404, "No such user")
    tokens = conn.execute("SELECT id, name, hint, created_at, expires_at, expires_at <= now() AS expired, last_used_at, "
                          "session_hash IS NOT NULL AS session FROM control.api_tokens WHERE user_id = %s "
                          "ORDER BY id DESC", [uid]).fetchall()
    events = conn.execute("SELECT at, actor, action, target, detail FROM control.audit_log "
                          "WHERE actor = %s OR target = %s ORDER BY id DESC LIMIT 50", [u["username"]] * 2).fetchall()
    return page(request, "user.html", user, person=u, roles=all_roles(conn), tokens=tokens, events=events)


def users_page(request, conn, user, invite=None):
    rows = conn.execute(USERS + "GROUP BY u.id ORDER BY u.kind, u.username").fetchall()
    invites = conn.execute("SELECT id, username, roles, created_by, created_at, expires_at, used_at, revoked_at, "
                           "       expires_at <= now() AS expired FROM control.invites ORDER BY id DESC LIMIT 50").fetchall()
    return page(request, "users.html", user, users=rows, roles=all_roles(conn), invites=invites, invite=invite)


@app.post("/users")
def create_user(request: Request, conn: DB, username: Annotated[str, Form()], password: Annotated[str, Form()],
                roles: Annotated[list[str], Form()] = [], user=need("users.manage")):
    username, roles = clean_username(username), clean_roles(conn, roles)
    check_password(password)
    if "platform_admin" in roles and "platform.admin" not in user["perms"]:
        raise HTTPException(403, "Only a platform admin can change platform admins")
    with conn.transaction():
        if conn.execute("SELECT 1 FROM control.users WHERE username = %s", [username]).fetchone():
            raise HTTPException(409, "That username is taken")
        uid = conn.execute("INSERT INTO control.users (username, password_hash) VALUES (%s, %s) RETURNING id",
                           [username, hasher.hash(password)]).fetchone()["id"]
        for r in roles:
            conn.execute("INSERT INTO control.user_roles VALUES (%s, %s)", [uid, r])
        audit(conn, user["username"], "user.create", username, roles=roles)
    return done(request, f"/users/{uid}", id=uid)


@app.post("/users/{uid}/roles")
def set_roles(request: Request, conn: DB, uid: int, roles: Annotated[list[str], Form()] = [],
              user=need("users.manage")):
    roles = clean_roles(conn, roles)
    with conn.transaction():
        target = target_user(conn, uid)
        admin_guard(user, target, roles)
        if "platform_admin" in target["roles"] and "platform_admin" not in roles and not target["disabled"]:
            keep_one_admin(conn, uid)
        conn.execute("DELETE FROM control.user_roles WHERE user_id = %s", [uid])
        for r in roles:
            conn.execute("INSERT INTO control.user_roles VALUES (%s, %s)", [uid, r])
        audit(conn, user["username"], "user.roles", target["username"], before=target["roles"], after=roles)
    return done(request, f"/users/{uid}", ok=True)


@app.post("/users/{uid}/{action}")
def change_user(request: Request, conn: DB, uid: int, action: str, user=need("users.manage")):
    if action not in ("disable", "enable", "delete"):
        raise HTTPException(404, "Not found")
    with conn.transaction():
        target = target_user(conn, uid)
        admin_guard(user, target)
        if action != "enable" and "platform_admin" in target["roles"] and not target["disabled"]:
            keep_one_admin(conn, uid)
        if action == "delete" and target["kind"] == "service":
            raise HTTPException(409, "A service account belongs to its project: disable it instead")
        if action == "delete":
            conn.execute("DELETE FROM control.users WHERE id = %s", [uid])
        else:
            conn.execute("UPDATE control.users SET disabled = %s WHERE id = %s", [action == "disable", uid])
            if action == "disable":
                conn.execute("DELETE FROM control.sessions WHERE user_id = %s", [uid])
        audit(conn, user["username"], f"user.{action}", target["username"])
    return done(request, "/users" if action == "delete" else f"/users/{uid}", ok=True)


# ---------- invite links ----------

INVITE_MAX_MINUTES = 7 * 24 * 60


@app.post("/invites")
def create_invite(request: Request, conn: DB, username: Annotated[str, Form()], roles: Annotated[list[str], Form()] = [],
                  expires_minutes: Annotated[int, Form()] = 3 * 24 * 60, user=need("users.manage")):
    """Make a one-time link with which a new user chooses their own password. The link is shown once."""
    username, roles = clean_username(username), clean_roles(conn, roles)
    if not 1 <= expires_minutes <= INVITE_MAX_MINUTES:
        bad("An invite link expires after 1 minute to 7 days")
    if "platform_admin" in roles and "platform.admin" not in user["perms"]:
        raise HTTPException(403, "Only a platform admin can change platform admins")
    token = secrets.token_urlsafe(32)
    with conn.transaction():
        if conn.execute("SELECT 1 FROM control.users WHERE username = %s", [username]).fetchone():
            raise HTTPException(409, "That username is taken")
        inv = conn.execute("INSERT INTO control.invites (token_hash, username, roles, created_by, expires_at) "
                           "VALUES (%s, %s, %s, %s, now() + make_interval(mins => %s)) RETURNING id, expires_at",
                           [sha(token), username, roles, user["username"], expires_minutes]).fetchone()
        audit(conn, user["username"], "invite.create", username, invite=inv["id"], roles=roles, minutes=expires_minutes)
    invite = {"id": inv["id"], "username": username, "expires_at": inv["expires_at"],
              "link": str(request.url_for("invite_page", token=token))}
    if wants_json(request):
        return JSONResponse(jsonable_encoder(invite))
    return users_page(request, conn, user, invite=invite)


@app.post("/invites/{iid}/revoke")
def revoke_invite(request: Request, conn: DB, iid: int, user=need("users.manage")):
    with conn.transaction():
        inv = conn.execute("UPDATE control.invites SET revoked_at = now() WHERE id = %s AND used_at IS NULL "
                           "AND revoked_at IS NULL RETURNING username", [iid]).fetchone()
        if not inv:
            raise HTTPException(404, "No such unused invite")
        audit(conn, user["username"], "invite.revoke", inv["username"], invite=iid)
    return done(request, "/users", ok=True)


def open_invite(conn, token):
    """The invite a link carries, locked for this transaction, or an error saying why it can't be used."""
    inv = conn.execute("SELECT id, username, roles, used_at, revoked_at, expires_at <= now() AS expired "
                       "FROM control.invites WHERE token_hash = %s FOR UPDATE", [sha(token)]).fetchone()
    if not inv:
        raise HTTPException(404, "This invite link is not valid")
    if inv["used_at"]:
        raise HTTPException(410, "This invite link has already been used")
    if inv["revoked_at"]:
        raise HTTPException(410, "This invite link was revoked")
    if inv["expired"]:
        raise HTTPException(410, "This invite link has expired: ask for a new one")
    return inv


@app.get("/invite/{token}")
def invite_page(request: Request, conn: DB, token: str):
    return page(request, "invite.html", None, username=open_invite(conn, token)["username"])


@app.post("/invite/{token}")
def accept_invite(request: Request, conn: DB, token: str, password: Annotated[str, Form()]):
    with conn.transaction():
        inv = open_invite(conn, token)
        check_password(password)
        lock(conn, "limnos.users")
        if conn.execute("SELECT 1 FROM control.users WHERE username = %s", [inv["username"]]).fetchone():
            raise HTTPException(409, "That username was taken after the invite was made: ask for a new one")
        uid = conn.execute("INSERT INTO control.users (username, password_hash, must_change_password) "
                           "VALUES (%s, %s, false) RETURNING id", [inv["username"], hasher.hash(password)]).fetchone()["id"]
        # Roles deleted since the invite was made are left out.
        roles = [r["role"] for r in conn.execute(
            "INSERT INTO control.user_roles SELECT %s, name FROM control.roles WHERE name = ANY(%s) RETURNING role",
            [uid, inv["roles"]]).fetchall()]
        conn.execute("UPDATE control.invites SET used_at = now() WHERE id = %s", [inv["id"]])
        audit(conn, inv["username"], "invite.accept", inv["username"], invite=inv["id"], roles=roles)
    return done(request, "/login", ok=True, username=inv["username"])


AUDIT_FILTERS = ("actor", "action", "target")


@app.get("/audit")
def audit_log(request: Request, conn: DB, user=need("audit.view")):
    """The latest 500 entries, filtered by who, what (an action or its kind, as "user") and target, each exactly."""
    f = {k: request.query_params.get(k, "").strip() for k in AUDIT_FILTERS}
    where = ["actor = %(actor)s"] * bool(f["actor"]) + ["target = %(target)s"] * bool(f["target"])
    if f["action"]:
        where.append("(action = %(action)s OR action LIKE %(kind)s)")
    rows = conn.execute("SELECT at, actor, action, target, detail FROM control.audit_log "
                        f"{'WHERE ' + ' AND '.join(where) if where else ''} ORDER BY id DESC LIMIT 500",
                        {**f, "kind": f["action"].replace("%", "").replace("_", r"\_") + ".%"}).fetchall()
    links = audit_links(conn, user)
    for r in rows:
        r["href"] = links(r["action"], r["target"])
    actions = [a["action"] for a in conn.execute("SELECT DISTINCT action FROM control.audit_log ORDER BY 1").fetchall()]
    return page(request, "audit.html", user, entries=rows, filters=f, actions=actions,
                kinds=sorted({a.split(".")[0] for a in actions}))


def audit_links(conn, user):
    """Where an entry's target has a page: users, roles and projects by name, for those who may open those pages."""
    pages = {}
    if "users.manage" in user["perms"]:
        pages["user"] = {r["username"]: f"/users/{r['id']}" for r in conn.execute("SELECT id, username FROM control.users")}
        pages["role"] = {r["name"]: f"/roles/{r['name']}" for r in conn.execute("SELECT name FROM control.roles")}
    if "view" in user["perms"]:
        pages["project"] = {r["name"]: f"/projects/{r['id']}" for r in conn.execute("SELECT id, name FROM control.projects")}
    kinds = {"user": "user", "invite": "user", "token": "user", "service_account": "user",
             "role": "role", "grant": "role", "project": "project", "run": "project", "schedule": "project"}
    return lambda action, target: pages.get(kinds.get(action.split(".")[0]), {}).get(target)


# ---------- projects, schedules and runs ----------

def project_or_404(conn, pid):
    p = conn.execute("SELECT id, name FROM control.projects WHERE id = %s", [pid]).fetchone()
    if not p:
        raise HTTPException(404, "No such project")
    return p


@app.get("/projects")
def projects(request: Request, conn: DB, user=need("view")):
    return projects_page(request, conn, user)


# Each create form has its own page, opened from its list's main action or the top bar's New menu; it posts to the
# same address as before, which answers as it always has.

@app.get("/projects/new")
def new_project(request: Request, user=need("projects.manage")):
    return page(request, "project_new.html", user)


@app.get("/schedules/new")
def new_schedule(request: Request, conn: DB, user=need("projects.manage")):
    return page(request, "schedule_new.html", user,
                projects=conn.execute("SELECT id, name FROM control.projects ORDER BY name").fetchall())


@app.get("/users/new")
def new_user(request: Request, conn: DB, user=need("users.manage")):
    return page(request, "user_new.html", user, roles=all_roles(conn))


@app.get("/roles/new")
def new_role(request: Request, user=need("users.manage")):
    return page(request, "role_new.html", user)


@app.get("/tokens/new")
def new_token(request: Request, user=need("sql.run")):
    return page(request, "token_new.html", user)


PROJECTS = ("SELECT p.id, p.name, p.kind, p.git_url, p.git_ref, p.target_schema, p.created_at, p.service_user_id, "
            "       u.username AS service_account, p.webhook_secret IS NOT NULL AS webhook, "
            "       (SELECT row_to_json(r) FROM (SELECT id, status, queued_at FROM control.runs "
            "        WHERE project_id = p.id ORDER BY id DESC LIMIT 1) r) AS last_run "
            "FROM control.projects p LEFT JOIN control.users u ON u.id = p.service_user_id ")


def projects_page(request, conn, user):
    rows = conn.execute(PROJECTS + "ORDER BY p.name").fetchall()
    for r in rows:
        r["git_url"] = safe_url(r["git_url"])
    schedules = conn.execute("SELECT s.id, s.project_id, p.name AS project, s.cron, s.next_run_at "
                             "FROM control.schedules s JOIN control.projects p ON p.id = s.project_id "
                             "ORDER BY p.name, s.id").fetchall()
    return page(request, "projects.html", user, projects=rows, schedules=schedules)


MATRIX_RUNS = 12


def run_matrix(runs):
    """Each model, seed, snapshot and test of the project by its last runs, oldest first, so one that fails now and
    then shows as a row with red in it. A cell is the node's status in that run, or None where the run didn't have it."""
    runs = runs[::-1]
    rows = {}
    for i, r in enumerate(runs):
        for x in r["results"] or []:
            rows.setdefault(x["unique_id"], [None] * len(runs))[i] = x["status"]
    kind = {"model": 0, "seed": 1, "snapshot": 2, "test": 3}
    order = sorted(rows, key=lambda uid: (kind.get(uid.split(".")[0], 4), uid.split(".")[-1]))
    return {"runs": [{"id": r["id"], "status": r["status"]} for r in runs],
            "rows": [{"uid": uid, "name": uid.split(".")[-1], "kind": uid.split(".")[0], "cells": rows[uid]} for uid in order]}


PROJECT_TABS = ("runs", "schedule", "lineage", "settings", "tokens")


@app.get("/projects/{pid:int}")
def project(request: Request, conn: DB, pid: int, tab: str = "runs", user=need("view", token=True)):
    own_project(user, pid)
    return project_page(request, conn, user, pid, tab)


def project_page(request, conn, user, pid, tab="runs", webhook=None, new_token=None):
    if tab not in PROJECT_TABS:
        raise HTTPException(404, "No such tab")
    if tab == "tokens" and "users.manage" not in user["perms"]:
        raise HTTPException(403, "CI tokens need the permission to manage users")
    p = conn.execute(PROJECTS + "WHERE p.id = %s", [pid]).fetchone()
    if not p:
        raise HTTPException(404, "No such project")
    p["git_url"] = safe_url(p["git_url"])
    data = {"tab": tab, "webhook": webhook, "new_token": new_token, "visible": sees_project(conn, user, p["target_schema"])}
    if tab == "runs":
        data["runs"] = conn.execute(RUNS + "WHERE r.project_id = %s ORDER BY r.id DESC LIMIT 50", [pid]).fetchall()
        data["matrix"] = run_matrix(conn.execute(
            "SELECT id, status, results FROM control.runs WHERE project_id = %s AND results IS NOT NULL "
            "ORDER BY id DESC LIMIT %s", [pid, MATRIX_RUNS]).fetchall())
    elif tab == "schedule":
        data["schedules"] = conn.execute("SELECT id, cron, next_run_at FROM control.schedules WHERE project_id = %s "
                                         "ORDER BY id", [pid]).fetchall()
    elif tab == "lineage" and data["visible"]:  # the manifest shows the project's SQL, as on a run page
        last = conn.execute("SELECT id, results, artifact_prefix FROM control.runs WHERE project_id = %s "
                            "AND 'manifest.json' = ANY(artifacts) ORDER BY id DESC LIMIT 1", [pid]).fetchone()
        data["lineage_run"], data["lineage"], data["lineage_error"] = last and last["id"], None, None
        if last:
            try:
                data["lineage"] = lineage(manifest_graph(last["artifact_prefix"]), last["results"])
            except (OSError, ValueError, KeyError) as e:
                data["lineage_error"] = str(e).splitlines()[0] if str(e) else type(e).__name__
    elif tab == "tokens":
        data["tokens"] = conn.execute("SELECT id, name, hint, created_at, expires_at, expires_at <= now() AS expired, "
                                      "last_used_at FROM control.api_tokens WHERE user_id = %s ORDER BY id DESC",
                                      [p["service_user_id"]]).fetchall()
    return page(request, "project.html", user, project=p, **data)


@app.post("/projects")
def create_project(request: Request, conn: DB, name: Annotated[str, Form()], git_url: Annotated[str, Form()],
                   target_schema: Annotated[str, Form()], git_ref: Annotated[str, Form()] = "main",
                   user=need("projects.manage")):
    name, git_url, git_ref, target_schema = name.strip(), git_url.strip(), git_ref.strip() or "main", target_schema.strip()
    if not name:
        bad("Give the project a name")
    # Network transports only: no local paths or git's command-running transports.
    if not re.match(r"(https?|git|ssh)://|[\w.-]+@[\w.-]+:", git_url):
        bad("The Git URL must start with https://, http://, git://, ssh:// or user@host:")
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", target_schema):
        bad("The target schema must be lowercase letters, digits and underscores")
    with conn.transaction():
        if conn.execute("SELECT 1 FROM control.projects WHERE name = %s", [name]).fetchone():
            raise HTTPException(409, "A project with that name exists")
        pid = conn.execute("INSERT INTO control.projects (name, git_url, git_ref, target_schema) "
                           "VALUES (%s, %s, %s, %s) RETURNING id", [name, git_url, git_ref, target_schema]).fetchone()["id"]
        audit(conn, user["username"], "project.create", name, git_url=safe_url(git_url), git_ref=git_ref,
              target_schema=target_schema)
        sid, sname = add_service_account(conn, user["username"], pid, name)
    return done(request, f"/projects/{pid}", id=pid, service_account={"id": sid, "username": sname})


@app.post("/projects/{pid}/run")
def run_now(request: Request, conn: DB, pid: int, user=need("runs.trigger", token=True)):
    own_project(user, pid)
    p = project_or_404(conn, pid)
    with conn.transaction():
        rid = conn.execute("INSERT INTO control.runs (project_id, requested_by) VALUES (%s, %s) RETURNING id",
                           [pid, user["username"]]).fetchone()["id"]
        audit(conn, user["username"], "run.queue", p["name"], run=rid)
    return done(request, f"/runs/{rid}", id=rid)


@app.post("/projects/{pid}/webhook-secret")
def new_webhook_secret(request: Request, conn: DB, pid: int, user=need("projects.manage")):
    """Make (or replace) the project's webhook secret. It is shown once; a new one replaces it."""
    p = project_or_404(conn, pid)
    secret = secrets.token_urlsafe(32)
    with conn.transaction():
        conn.execute("UPDATE control.projects SET webhook_secret = %s WHERE id = %s", [secret, pid])
        audit(conn, user["username"], "project.webhook_secret", p["name"])
    hook = {"project": p["name"], "url": str(request.url_for("webhook", pid=pid)), "secret": secret}
    if wants_json(request):
        return JSONResponse(hook)
    return project_page(request, conn, user, pid, "settings", webhook=hook)


WEBHOOK_MAX_BYTES = 25 * 1024 * 1024  # GitHub's own limit on a webhook payload


@app.post("/projects/{pid}/webhook")
async def webhook(request: Request, pid: int):
    """Queue a run when someone pushes to the project's branch. GitHub signs the body with the project's
    secret (X-Hub-Signature-256); GitLab sends the secret itself (X-Gitlab-Token). No session: the secret
    is the credential. Answers are always JSON, for the Git host's delivery log."""
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > WEBHOOK_MAX_BYTES:
            return JSONResponse({"detail": "The payload is too large"}, 413)
    return await run_in_threadpool(handle_push, request.headers, pid, bytes(body))


def handle_push(headers, pid, body):
    with connect() as conn:
        p = conn.execute("SELECT name, git_ref, webhook_secret FROM control.projects WHERE id = %s", [pid]).fetchone()
        secret = (p and p["webhook_secret"] or "").encode()
        if "x-gitlab-token" in headers:
            given, want = headers["x-gitlab-token"].encode(), secret
        else:
            given = headers.get("x-hub-signature-256", "").encode()
            want = b"sha256=" + hmac.new(secret, body, hashlib.sha256).hexdigest().encode()
        # An unknown project, one without a secret and a wrong signature all get the same answer.
        if not secret or not hmac.compare_digest(given, want):
            return JSONResponse({"detail": "Wrong or missing webhook signature"}, 401)
        event = headers.get("x-github-event") or headers.get("x-gitlab-event", "")
        if event == "ping":
            return JSONResponse({"queued": False, "detail": "pong"})
        if event not in ("push", "Push Hook"):
            return JSONResponse({"queued": False, "detail": f"Ignored: a {event or 'unnamed'} event, not a push"})
        try:
            push = json.loads(body)
            ref, commit = str(push["ref"]), str(push.get("after") or "")
        except (ValueError, TypeError, KeyError):
            return JSONResponse({"detail": "Send the push payload as application/json"}, 400)
        if ref not in (f"refs/heads/{p['git_ref']}", p["git_ref"]):
            return JSONResponse({"queued": False, "detail": f"Ignored: a push to {ref}, the project builds {p['git_ref']}"})
        if commit and not commit.strip("0"):
            return JSONResponse({"queued": False, "detail": "Ignored: the branch was deleted"})
        delivery = headers.get("x-github-delivery") or headers.get("x-gitlab-event-uuid") or commit
        if not delivery:
            return JSONResponse({"detail": "The push has no delivery id or commit"}, 400)
        with conn.transaction():
            if not conn.execute("INSERT INTO control.webhook_deliveries (project_id, delivery) VALUES (%s, %s) "
                                "ON CONFLICT DO NOTHING RETURNING 1", [pid, delivery]).fetchone():
                return JSONResponse({"queued": False, "detail": "Already received this delivery"})
            rid = conn.execute("INSERT INTO control.runs (project_id, requested_by) VALUES (%s, %s) RETURNING id",
                               [pid, f"push {commit[:12]}".strip()]).fetchone()["id"]
            conn.execute("UPDATE control.webhook_deliveries SET run_id = %s WHERE project_id = %s AND delivery = %s",
                         [rid, pid, delivery])
            audit(conn, "webhook", "run.queue", p["name"], run=rid, ref=ref, commit=commit, delivery=delivery)
        return JSONResponse({"queued": True, "id": rid}, 202)


@app.post("/schedules")
def create_schedule(request: Request, conn: DB, project_id: Annotated[int, Form()],
                    cron_expr: Annotated[str, Form(alias="cron")], user=need("projects.manage")):
    p = project_or_404(conn, project_id)
    cron_expr = " ".join(cron_expr.split())
    try:
        next_run = cron.next_after(cron_expr, datetime.now(timezone.utc))
    except ValueError as e:
        bad(f"Schedule: {e}")
    with conn.transaction():
        sid = conn.execute("INSERT INTO control.schedules (project_id, cron, next_run_at) VALUES (%s, %s, %s) "
                           "RETURNING id", [project_id, cron_expr, next_run]).fetchone()["id"]
        audit(conn, user["username"], "schedule.create", p["name"], schedule=sid, cron=cron_expr)
    return done(request, f"/projects/{project_id}?tab=schedule", id=sid, next_run_at=next_run)


@app.post("/schedules/{sid}/delete")
def delete_schedule(request: Request, conn: DB, sid: int, user=need("projects.manage")):
    with conn.transaction():
        s = conn.execute("DELETE FROM control.schedules s USING control.projects p WHERE s.id = %s "
                         "AND p.id = s.project_id RETURNING p.id, p.name, s.cron", [sid]).fetchone()
        if not s:
            raise HTTPException(404, "No such schedule")
        audit(conn, user["username"], "schedule.delete", s["name"], schedule=sid, cron=s["cron"])
    return done(request, f"/projects/{s['id']}?tab=schedule", ok=True)


# ---------- connectors ----------
# Each connector names an external system to mount as a DuckDB catalog of the same name: a source is
# mounted read-only, a destination writable. Its options end up in ATTACH statements and connection
# strings, so each is checked against a strict pattern here. Its secrets are encrypted with CONNECTOR_KEY
# and never shown again. The name and type are fixed once made: grants will refer to the name.
RESERVED_CATALOGS = ("lake", "system", "temp", "memory", "main")
HOST = r"[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?"
HOST_PORT = HOST + r"(:[0-9]{1,5})?"
PORT = r"[0-9]{1,5}"
WORD = r"[A-Za-z0-9_][A-Za-z0-9_.$-]{0,62}"  # a database, user, schema or warehouse name
URL = r"https?://" + HOST_PORT + r"(/[A-Za-z0-9._~/-]*)?"
BUCKET = r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]"
PREFIX = r"((?!\.\.?/)[A-Za-z0-9_=.-]+/)*"  # folders, each ending in /; no . or ..
REGION = r"[a-z0-9-]{1,32}"
SECRET_MAX = 4096


def _opt(label, pattern, default="", required=True):
    return {"label": label, "pattern": pattern, "default": default, "required": required}


def _s3(prefix=""):
    return {f"{prefix}endpoint": _opt("S3 endpoint (host:port; empty for AWS)", HOST_PORT, required=False),
            f"{prefix}region": _opt("S3 region", REGION, "us-east-1"),
            f"{prefix}url_style": _opt("S3 URL style", "path|vhost", "vhost"),
            f"{prefix}use_ssl": _opt("S3 over TLS", "true|false", "true")}


def _db(port):
    return {"host": _opt("Host", HOST), "port": _opt("Port", PORT, port), "database": _opt("Database", WORD),
            "user": _opt("User", WORD)}


CONNECTOR_TYPES = {
    "postgres": {"label": "PostgreSQL", "options": {**_db("5432"), "schema": _opt("Only this schema", WORD, required=False)},
                 "secrets": {"password": "Password"}},
    "mysql": {"label": "MySQL", "options": _db("3306"), "secrets": {"password": "Password"}},
    "iceberg": {"label": "Iceberg REST catalog",
                "options": {"endpoint": _opt("Catalog URL", URL), "warehouse": _opt("Warehouse", WORD), **_s3("s3_")},
                "secrets": {"token": "Catalog bearer token", "s3_key_id": "S3 access key", "s3_secret": "S3 secret key"}},
    "s3": {"label": "S3 files",
           "options": {"bucket": _opt("Bucket", BUCKET), "prefix": _opt("Folder", PREFIX, required=False), **_s3()},
           "secrets": {"key_id": "S3 access key", "secret": "S3 secret key"}},
}


def connector_box():
    """The cipher for connector secrets, keyed by CONNECTOR_KEY (any random string of 32 or more characters),
    or None when it is unset: connectors can then be saved only without secrets."""
    key = env.get("CONNECTOR_KEY", "")
    if key and len(key) < 32:
        raise SystemExit("CONNECTOR_KEY must be at least 32 characters")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(key.encode()).digest())) if key else None


CONNECTOR_BOX = connector_box()


async def form_fields(request: Request):
    """Every text field of a form, for routes whose fields depend on what was chosen (a connector's type)."""
    return {k: v for k, v in (await request.form()).items() if isinstance(v, str)}


Fields = Annotated[dict, Depends(form_fields)]


def connector_fields(fields, ctype):
    """A connector's options and the secrets given, from form fields named <type>.<key>, checked."""
    spec = CONNECTOR_TYPES[ctype]
    options = {}
    for key, o in spec["options"].items():
        value = fields.get(f"{ctype}.{key}", "").strip() or o["default"]
        if not value:
            if o["required"]:
                bad(f"{spec['label']}: {o['label']} is required")
            continue
        if not re.fullmatch(o["pattern"], value) or (o["pattern"] == PORT and not 0 < int(value) < 65536):
            bad(f"{spec['label']}: {o['label']} is not valid")
        options[key] = value
    given = {k: fields[f"{ctype}.{k}"] for k in spec["secrets"] if fields.get(f"{ctype}.{k}")}
    if any(len(v) > SECRET_MAX for v in given.values()):
        bad("A secret is too long")
    return options, given


def seal(secret):
    if CONNECTOR_BOX is None:
        bad("Set CONNECTOR_KEY on the control plane to store connector secrets")
    return CONNECTOR_BOX.encrypt(json.dumps(secret).encode())


def connector_or_404(conn, cid):
    c = conn.execute("SELECT id, name, type, role, options, enabled FROM control.connectors WHERE id = %s",
                     [cid]).fetchone()
    if not c:
        raise HTTPException(404, "No such connector")
    return c


@app.get("/connectors")
def connectors(request: Request, conn: DB, user=need("connectors.manage")):
    return connectors_page(request, conn, user)


@app.get("/connectors/new")
def new_connector(request: Request, user=need("connectors.manage")):
    return page(request, "connector_form.html", user, editing=None, types=CONNECTOR_TYPES, key_set=CONNECTOR_BOX is not None)


@app.get("/connectors/{cid}")
def connector(request: Request, conn: DB, cid: int, user=need("connectors.manage")):
    return page(request, "connector_form.html", user, editing=connector_or_404(conn, cid), types=CONNECTOR_TYPES,
                key_set=CONNECTOR_BOX is not None)


def connectors_page(request, conn, user):
    rows = conn.execute("SELECT id, name, type, role, options, tables, secret IS NOT NULL AS has_secret, enabled, created_at, "
                        "updated_at FROM control.connectors ORDER BY name").fetchall()
    return page(request, "connectors.html", user, connectors=rows, types=CONNECTOR_TYPES, key_set=CONNECTOR_BOX is not None)


@app.post("/connectors")
def create_connector(request: Request, conn: DB, fields: Fields, user=need("connectors.manage")):
    name, ctype, role = (fields.get(k, "").strip() for k in ("name", "type", "role"))
    # Not starting with _: DuckLake's own catalog database is attached as __ducklake_metadata_lake.
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name) or name in RESERVED_CATALOGS:
        bad("The name must be lowercase letters, digits and underscores, starting with a letter, and not "
            + ", ".join(RESERVED_CATALOGS))
    if ctype not in CONNECTOR_TYPES:
        bad("Choose a connector type: " + ", ".join(CONNECTOR_TYPES))
    if role not in ("source", "destination"):
        bad("Choose source or destination")
    options, given = connector_fields(fields, ctype)
    with conn.transaction():
        if conn.execute("SELECT 1 FROM control.connectors WHERE name = %s", [name]).fetchone():
            raise HTTPException(409, "A connector with that name exists")
        cid = conn.execute("INSERT INTO control.connectors (name, type, role, options, secret) "
                           "VALUES (%s, %s, %s, %s, %s) RETURNING id",
                           [name, ctype, role, Jsonb(options), seal(given) if given else None]).fetchone()["id"]
        audit(conn, user["username"], "connector.create", name, type=ctype, role=role, options=options,
              secrets=sorted(given))
    return done(request, "/connectors", id=cid)


@app.post("/connectors/{cid}")
def update_connector(request: Request, conn: DB, cid: int, fields: Fields, user=need("connectors.manage")):
    """Change a connector's role, options and enabled state. Secret fields left empty keep their stored value."""
    role = fields.get("role", "").strip()
    if role not in ("source", "destination"):
        bad("Choose source or destination")
    with conn.transaction():
        c = conn.execute("SELECT name, type, secret, enabled FROM control.connectors WHERE id = %s FOR UPDATE",
                         [cid]).fetchone()
        if not c:
            raise HTTPException(404, "No such connector")
        options, given = connector_fields(fields, c["type"])
        enabled = fields["enabled"] in ("true", "on") if "enabled" in fields else c["enabled"]
        secret = c["secret"]
        if given:
            old = {}
            if secret and CONNECTOR_BOX:
                try:
                    old = json.loads(CONNECTOR_BOX.decrypt(secret))
                except InvalidToken:
                    pass  # sealed under another CONNECTOR_KEY: what is given now replaces it
            secret = seal({**old, **given})
        conn.execute("UPDATE control.connectors SET role = %s, options = %s, secret = %s, enabled = %s, "
                     "updated_at = now() WHERE id = %s", [role, Jsonb(options), secret, enabled, cid])
        audit(conn, user["username"], "connector.update", c["name"], role=role, options=options, enabled=enabled,
              secrets=sorted(given))
    return done(request, "/connectors", ok=True)


# What a login may read, as the Quack servers mount it (quack/server.py LIST_TABLES), with what helps pick.
BROWSE = """
SELECT n.nspname AS schema, c.relname AS name,
       CASE c.relkind WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized view' WHEN 'f' THEN 'foreign table'
                      ELSE 'table' END AS kind,
       CASE WHEN c.relkind IN ('r', 'm') AND c.reltuples >= 0 THEN c.reltuples::bigint END AS rows,
       (SELECT string_agg(a.attname, ', ' ORDER BY a.attnum) FROM pg_attribute a
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped) AS columns
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition
  AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\\_toast%%'
  AND has_table_privilege(c.oid, 'SELECT') AND (%(schema)s::text IS NULL OR n.nspname = %(schema)s)
ORDER BY 1, 2 LIMIT %(limit)s
"""
BROWSE_LIMIT = 5000


def browse_source(c, secret):
    """List what a PostgreSQL connector's login can read, connecting from here with that login, read-only and
    briefly. The password never leaves the server; an error names the host at most."""
    o = c["options"]
    with psycopg.connect(host=o["host"], port=o["port"], dbname=o["database"], user=o["user"],
                         password=secret.get("password") or None, connect_timeout=5, autocommit=True,
                         options="-c default_transaction_read_only=on -c statement_timeout=15000",
                         application_name="limnos-browse", row_factory=dict_row) as pg:
        return pg.execute(BROWSE, {"schema": o.get("schema"), "limit": BROWSE_LIMIT + 1}).fetchall()


@app.get("/connectors/{cid}/tables")
def connector_tables(request: Request, conn: DB, cid: int, user=need("connectors.manage")):
    """Browse a PostgreSQL source and pick the tables to mount. Records when it was checked and what went wrong."""
    c = conn.execute("SELECT id, name, type, role, options, secret, tables FROM control.connectors WHERE id = %s",
                     [cid]).fetchone()
    if not c:
        raise HTTPException(404, "No such connector")
    if c["type"] != "postgres" or c["role"] != "source":
        bad("Only PostgreSQL sources can be browsed")
    tables, error = [], None
    try:
        secret = json.loads(CONNECTOR_BOX.decrypt(c["secret"])) if c["secret"] and CONNECTOR_BOX else {}
        tables = browse_source(c, secret)
    except InvalidToken:
        error = "Its secret was saved under another CONNECTOR_KEY: enter the password again"
    except psycopg.Error as e:
        error = (str(e).strip().splitlines() or [type(e).__name__])[0]
    conn.execute("UPDATE control.connectors SET checked_at = now(), check_error = %s WHERE id = %s", [error, cid])
    picked = {tuple(t) for t in c["tables"]} if c["tables"] is not None else None
    for t in tables:
        t["key"] = json.dumps([t["schema"], t["name"]])
        t["picked"] = picked is None or (t["schema"], t["name"]) in picked
    gone = sorted(picked - {(t["schema"], t["name"]) for t in tables}) if picked and not error else []
    return page(request, "connector_tables.html", user, connector={k: c[k] for k in ("id", "name", "options")},
                tables=tables[:BROWSE_LIMIT], more=len(tables) > BROWSE_LIMIT, all=picked is None, gone=gone,
                error=error)


@app.post("/connectors/{cid}/tables")
async def pick_tables(request: Request, cid: int, user=need("connectors.manage")):
    """Mount every table the login can read (mode=all), or only the tables ticked (each a JSON [schema, table])."""
    form = await request.form()
    if form.get("mode") == "all":
        tables = None
    else:
        tables = []
        for v in form.getlist("table"):
            try:
                t = json.loads(v)
            except (TypeError, ValueError):
                bad("A picked table is not valid")
            if not (isinstance(t, list) and len(t) == 2 and all(isinstance(x, str) and 0 < len(x) <= 63 for x in t)):
                bad("A picked table is not valid")
            tables.append(t)
        if len(tables) > BROWSE_LIMIT:
            bad(f"Pick at most {BROWSE_LIMIT} tables, or mount them all")
        tables = sorted(map(list, {tuple(t) for t in tables}))
    return await run_in_threadpool(save_tables, request, cid, tables, user)


def save_tables(request, cid, tables, user):
    with connect() as conn, conn.transaction():
        c = conn.execute("UPDATE control.connectors SET tables = %s, updated_at = now() WHERE id = %s "
                         "AND type = 'postgres' AND role = 'source' RETURNING name",
                         [None if tables is None else Jsonb(tables), cid]).fetchone()
        if not c:
            raise HTTPException(404, "No such PostgreSQL source")
        audit(conn, user["username"], "connector.tables", c["name"],
              tables="all" if tables is None else [".".join(t) for t in tables])
    return done(request, f"/connectors/{cid}/tables", ok=True)


@app.post("/connectors/{cid}/delete")
def delete_connector(request: Request, conn: DB, cid: int, user=need("connectors.manage")):
    with conn.transaction():
        c = conn.execute("DELETE FROM control.connectors WHERE id = %s RETURNING name", [cid]).fetchone()
        if not c:
            raise HTTPException(404, "No such connector")
        audit(conn, user["username"], "connector.delete", c["name"])
    return done(request, "/connectors", ok=True)


def sources_for(conn, user):
    """The data sources outside the lake, for finding what exists and whom to ask for access. Everyone sees each
    source's name, state and the roles that may read it; only those who may read it, or manage connectors, see its
    tables and columns. Where it connects to and how is never shown here."""
    sources = conn.execute(
        "SELECT c.id, c.name, c.type, c.enabled, c.tables IS NOT NULL AS picked, c.checked_at, c.check_error, c.updated_at, "
        "coalesce(array_agg(g.role ORDER BY g.role) FILTER (WHERE g.role IS NOT NULL), '{}') AS roles "
        "FROM control.connectors c LEFT JOIN control.connector_grants g ON g.connector = c.name "
        "WHERE c.role = 'source' GROUP BY c.id ORDER BY c.name").fetchall()
    readable = {r["connector"] for r in conn.execute(
        "SELECT DISTINCT g.connector FROM control.user_roles ur JOIN control.connector_grants g ON g.role = ur.role "
        "WHERE ur.user_id = %s", [user["id"]]).fetchall()}
    sees_all = bool(user["perms"] & {"connectors.manage", "platform.admin"})
    for s in sources:
        s["readable"] = sees_all or s["name"] in readable
    error, mounts, columns = None, {}, {}
    shown = [s["name"] for s in sources if s["readable"] and s["type"] == "postgres"]
    try:
        # shortcut: one Quack server answers for all; they refresh from the same rows, so differ for a moment at most.
        mounts = {m["name"]: m for m in lake_query("SELECT * FROM memory.main.connector_mounts")}
        if shown:
            for r in lake_query("SELECT database_name AS c, schema_name AS s, table_name AS t, column_name, data_type "
                                "FROM duckdb_columns() WHERE database_name IN (" + ", ".join(map(lit, shown)) + ") "
                                "ORDER BY 1, 2, 3, column_index"):
                columns.setdefault(r["c"], {}).setdefault((r["s"], r["t"]), []).append(r)
    except Exception as e:
        error = str(e).splitlines()[0]
    manage = "connectors.manage" in user["perms"]
    for s in sources:
        s["mount"] = mounts.get(s["name"])
        s["tables"] = [{"schema": k[0], "name": k[1], "columns": v} for k, v in columns.get(s["name"], {}).items()]
        if not manage:  # errors can name the host and login
            del s["checked_at"], s["check_error"]
            if s["mount"]:
                s["mount"] = {**s["mount"], "error": None}
    return {"sources": sources, "error": error if manage else error and "unavailable", "manage": manage}


RUNS = ("SELECT r.id, r.status, r.queued_at, r.started_at, r.finished_at, r.worker, r.requested_by, r.retry_of, "
        "       p.id AS project_id, p.name AS project FROM control.runs r JOIN control.projects p ON p.id = r.project_id ")


@app.get("/runs")
def runs(request: Request, conn: DB, user=need("view")):
    return page(request, "runs.html", user, runs=conn.execute(RUNS + "ORDER BY r.id DESC LIMIT 200").fetchall())


def sees_project(conn, user, schema):
    """Whether user may read a project's run logs and artifacts, which can show its data and SQL: they run
    projects, or one of their roles grants read on the project's whole target schema."""
    if user["perms"] & {"projects.manage", "runs.trigger"}:
        return True
    return conn.execute("SELECT 1 FROM control.user_roles ur JOIN control.data_grants g ON g.role = ur.role "
                        "WHERE ur.user_id = %s AND lower(g.schema_name) = %s AND g.table_name IS NULL",
                        [user["id"], schema]).fetchone() is not None


@app.get("/runs/{rid}")
def run(request: Request, conn: DB, rid: int, user=need("view", token=True)):
    row = conn.execute(RUNS.replace("r.retry_of,", "r.retry_of, r.log, r.results, r.artifacts, r.artifact_prefix, "
                                    "p.target_schema,") + "WHERE r.id = %s", [rid]).fetchone()
    if not row:
        raise HTTPException(404, "No such run")
    own_project(user, row["project_id"])
    row["visible"] = sees_project(conn, user, row["target_schema"])
    if not row["visible"]:
        row["log"] = row["artifacts"] = None
    graph, graph_error = None, None
    if "manifest.json" in (row["artifacts"] or []):  # the manifest shows the project's SQL, so only to those who see it
        try:
            graph = lineage(manifest_graph(row["artifact_prefix"]), row["results"])
        except (OSError, ValueError, KeyError) as e:
            graph_error = str(e).splitlines()[0] if str(e) else type(e).__name__
    del row["artifact_prefix"]
    return page(request, "run.html", user, run=row, timeline=timeline(row["results"]), lineage=graph,
                lineage_error=graph_error)


LINEAGE_KINDS = ("model", "seed", "snapshot", "source")
NODE_W, NODE_H, COL_GAP, ROW_GAP = 190, 30, 70, 12  # lineage boxes and the space between them, in pixels


@functools.lru_cache(maxsize=32)
def manifest_graph(prefix):
    """The run's models, seeds, snapshots and sources from its manifest.json, laid out left to right: each column one
    step further from the sources than the furthest thing it depends on. A run's artifacts never change, so it's cached."""
    with s3().open_input_stream(prefix.removeprefix("s3://") + "manifest.json") as f:
        manifest = json.loads(f.read())
    every = {**manifest["nodes"], **manifest.get("sources", {})}
    nodes = {uid: n for uid, n in every.items() if n.get("resource_type") in LINEAGE_KINDS}
    parents = {uid: [p for p in (n.get("depends_on") or {}).get("nodes", []) if p in nodes] for uid, n in nodes.items()}
    tested = {}  # node -> the tests on it, so a failed test can mark what it tests
    for uid, n in every.items():
        if n.get("resource_type") == "test":
            for p in (n.get("depends_on") or {}).get("nodes", []):
                tested.setdefault(p, []).append(uid)
    rank = {}

    def depth(uid, seen=()):
        if uid not in rank:
            rank[uid] = 1 + max((depth(p, seen + (uid,)) for p in parents[uid] if p not in seen), default=-1)
        return rank[uid]
    columns = {}
    for uid in sorted(nodes):
        columns.setdefault(depth(uid), []).append(uid)
    row = {}
    for c in sorted(columns):  # within a column, sit each node near the average row of what it depends on
        columns[c].sort(key=lambda u: (sum(row[p] for p in parents[u]) / len(parents[u]) if parents[u] else -1, u))
        row.update((u, i) for i, u in enumerate(columns[c]))
    at = {u: (rank[u] * (NODE_W + COL_GAP), row[u] * (NODE_H + ROW_GAP)) for u in nodes}
    boxes = []
    for uid, n in nodes.items():
        kind = n["resource_type"]
        name = f"{n['source_name']}.{n['name']}" if kind == "source" else n["name"]
        table = (n.get("config") or {}).get("materialized") != "ephemeral" and n.get("database") == "lake"  # views have pages too
        boxes.append({"uid": uid, "kind": kind, "x": at[uid][0], "y": at[uid][1], "tests": tested.get(uid, []),
                      "parents": parents[uid], "name": name,
                      "relation": f"{n['schema']}.{n.get('identifier') or n.get('alias') or n['name']}".lower()
                                  if n.get("database") == "lake" else None,  # what it builds in the lake, view or table
                      "label": name if len(name) <= 22 else name[:21] + "…",  # what fits in a box at 12px mono
                      "href": f"/data/lake/{quote(n['schema'], safe='')}/{quote(n.get('identifier') or n.get('alias') or n['name'], safe='')}"
                              if table else None})
    # shortcut: an edge that skips a column runs straight behind boxes in between; route around them if that misleads
    edges = [f"M{at[p][0] + NODE_W} {at[p][1] + NODE_H / 2} C{at[p][0] + NODE_W + COL_GAP / 2} {at[p][1] + NODE_H / 2} "
             f"{at[u][0] - COL_GAP / 2} {at[u][1] + NODE_H / 2} {at[u][0]} {at[u][1] + NODE_H / 2}"
             for u in nodes for p in parents[u]]
    return {"width": max(x for x, _ in at.values()) + NODE_W if at else 0,
            "height": max(y for _, y in at.values()) + NODE_H if at else 0, "boxes": boxes, "edges": edges}


def lineage(graph, results):
    """The cached layout, with each box coloured by how the node and its tests did in this run. None when empty."""
    if not graph["boxes"]:
        return None
    status = {r["unique_id"]: r["status"] for r in results or []}
    return {**graph, "boxes": [{**b, "status": status.get(b["uid"], b["kind"] if b["kind"] == "source" else "not run"),
                                "failed_tests": [t for t in b["tests"] if status.get(t) in ("fail", "error")]}
                               for b in graph["boxes"]]}


def timeline(results):
    """Each node's start and length as a share of the run, in start order, for the run page's timeline.
    None for runs whose results have no timings (from before the worker kept them, or ephemeral and skipped nodes)."""
    spans = []
    for r in results or []:
        try:
            start, end = (datetime.fromisoformat(r[k]) for k in ("started_at", "completed_at"))
        except (KeyError, TypeError, ValueError):
            continue
        spans.append((start, end, r))
    if not spans:
        return None
    first, last = min(s for s, _, _ in spans), max(e for _, e, _ in spans)
    total = max((last - first).total_seconds(), 1e-3)
    return {"seconds": total, "nodes": [
        {**r, "left": (s - first).total_seconds() / total * 100, "width": max((e - s).total_seconds() / total * 100, .3),
         "offset": (s - first).total_seconds()} for s, e, r in sorted(spans, key=lambda x: x[0])]}


@app.get("/runs/{rid}/artifacts/{name}")
def artifact(conn: DB, rid: int, name: str, user=need("view", token=True)):
    """Serve one of the run's files from object storage: manifest.json, run_results.json or run.log."""
    row = conn.execute("SELECT r.artifact_prefix, r.artifacts, r.project_id, p.target_schema FROM control.runs r "
                       "JOIN control.projects p ON p.id = r.project_id WHERE r.id = %s", [rid]).fetchone()
    if not row:
        raise HTTPException(404, "No such run")
    own_project(user, row["project_id"])
    if not sees_project(conn, user, row["target_schema"]):
        raise HTTPException(403, f"Run logs and artifacts need a read grant on the project's schema {row['target_schema']}")
    if name not in (row["artifacts"] or []):  # only names the worker recorded, so no other key can be asked for
        raise HTTPException(404, "No such artifact")
    try:
        stream = s3().open_input_stream(row["artifact_prefix"].removeprefix("s3://") + name)
    except OSError as e:
        raise HTTPException(502, f"Cannot read the artifact from object storage: {str(e).splitlines()[0]}")

    def chunks():
        with stream:
            while data := stream.read(1 << 20):
                yield data
    return StreamingResponse(chunks(), media_type="application/json" if name.endswith(".json") else "text/plain; charset=utf-8",
                             headers={"Content-Disposition": f'inline; filename="run-{rid}-{name}"',
                                      "X-Content-Type-Options": "nosniff"})


@app.post("/runs/{rid}/retry")
def retry(request: Request, conn: DB, rid: int, user=need("runs.trigger")):
    with conn.transaction():
        old = conn.execute(RUNS + "WHERE r.id = %s", [rid]).fetchone()
        if not old:
            raise HTTPException(404, "No such run")
        if old["status"] != "failed":
            bad("Only failed runs can be retried")
        new = conn.execute("INSERT INTO control.runs (project_id, requested_by, retry_of) VALUES (%s, %s, %s) "
                           "RETURNING id", [old["project_id"], user["username"], rid]).fetchone()["id"]
        audit(conn, user["username"], "run.retry", old["project"], run=new, retry_of=rid)
    return done(request, f"/runs/{new}", id=new)


# ---------- the lake, read through the gateway ----------

def lake_tables():
    return lake_query("SELECT schema_name, table_name, 'table' AS kind, estimated_size FROM duckdb_tables() "
                      "WHERE database_name = 'lake' UNION ALL "
                      "SELECT schema_name, view_name, 'view', NULL FROM duckdb_views() "
                      "WHERE database_name = 'lake' AND NOT internal ORDER BY 1, 2")


@app.get("/lake")
def lake():
    return RedirectResponse("/data/lake", 307)  # the Data page replaced Lake; old links and bookmarks still land


@app.get("/lake/{schema}/{table}")
def lake_table(schema: str, table: str):
    return RedirectResponse(f"/data/lake/{quote(schema, safe='')}/{quote(table, safe='')}?tab=history", 307)


@app.get("/catalog")
def catalog():
    return RedirectResponse("/data", 307)


# ---------- Data: the lake and the sources as one catalog → schema → table tree ----------

def lake_grants(conn, user):
    """What the user may read in the lake, as the coordinator decides it: None for everything (a platform admin skips
    grant checks there too), else (schema, table) pairs in lower case, with table None for a whole schema."""
    if "platform.admin" in user["perms"]:
        return None
    return {(r["s"], r["t"]) for r in conn.execute(
        "SELECT DISTINCT lower(g.schema_name) AS s, lower(g.table_name) AS t FROM control.user_roles ur "
        "JOIN control.data_grants g ON g.role = ur.role WHERE ur.user_id = %s", [user["id"]]).fetchall()}


def may_read(grants, schema, table):
    return grants is None or (schema.lower(), None) in grants or (schema.lower(), table.lower()) in grants


def explorer(conn, user):
    """The tree: every lake table and view by name, as the Lake page listed them; columns only of what the user may
    read; and the sources as sources_for() shows them. Also a flat list of every column shown, for ⌘K."""
    try:
        tables, lake_error = lake_tables(), None
    except Exception as e:
        tables, lake_error = [], str(e).splitlines()[0]
    grants, lake_columns = lake_grants(conn, user), {}
    for t in tables:
        t["readable"] = may_read(grants, t["schema_name"], t["table_name"])
    if any(t["readable"] for t in tables):
        try:
            # shortcut: reads every lake column and drops the unreadable ones here; filter in SQL if lakes grow large
            for c in lake_query("SELECT schema_name AS s, table_name AS t, column_name, data_type FROM duckdb_columns() "
                                "WHERE database_name = 'lake' ORDER BY 1, 2, column_index"):
                if may_read(grants, c["s"], c["t"]):
                    lake_columns.setdefault((c["s"], c["t"]), []).append(c)
        except Exception as e:
            lake_error = str(e).splitlines()[0]
    for t in tables:
        t["columns"] = lake_columns.get((t["schema_name"], t["table_name"]), [])
    found = sources_for(conn, user)
    schemas = {}
    for t in tables:
        schemas.setdefault(t["schema_name"], []).append(t)
    columns = [{"catalog": "lake", "schema": t["schema_name"], "table": t["table_name"], "column": c["column_name"],
                "type": c["data_type"]} for t in tables for c in t["columns"]]
    columns += [{"catalog": s["name"], "schema": t["schema"], "table": t["name"], "column": c["column_name"],
                 "type": c["data_type"]} for s in found["sources"] for t in s["tables"] for c in t["columns"]]
    return {"tables": tables, "schemas": schemas, "lake_error": lake_error, "columns": columns, **found}


@app.get("/data")
def data(request: Request, conn: DB, user=need("view")):
    return page(request, "data.html", user, current=None, **explorer(conn, user))


@app.get("/data/{catalog}")
def data_catalog(request: Request, conn: DB, catalog: str, user=need("view")):
    tree = explorer(conn, user)
    if catalog != "lake" and catalog not in {s["name"] for s in tree["sources"]}:
        raise HTTPException(404, "No such catalog")
    return page(request, "data.html", user, current=catalog, **tree)


TABLE_TABS = ("columns", "preview", "history", "permissions", "lineage")
PREVIEW_ROWS = 100


@app.get("/data/{catalog}/{schema}/{table}")
def data_table(request: Request, conn: DB, catalog: str, schema: str, table: str, user=need("view")):
    """One table or view, in tabs. Preview runs as the signed-in user, so it shows what their grants allow and no more;
    lineage comes from the manifest of the latest run that built it, for those who may see that run's artifacts."""
    tree = explorer(conn, user)
    source = None
    if catalog == "lake":
        found = next((t for t in tree["tables"] if (t["schema_name"], t["table_name"]) == (schema, table)), None)
        if not found:
            raise HTTPException(404, "No such table in the lake")
        kind, readable, columns = found["kind"], found["readable"], found["columns"]
    else:
        source = next((s for s in tree["sources"] if s["name"] == catalog), None)
        found = source and next((t for t in source["tables"] if (t["schema"], t["name"]) == (schema, table)), None)
        if not found:  # a source's tables show only to those who may read it, so unknown and unreadable look alike
            raise HTTPException(404, "No such table in this source, or you can't read it")
        kind, readable, columns = "table", True, found["columns"]
    tab = request.query_params.get("tab")
    tab = tab if tab in TABLE_TABS else "columns"
    out = {"catalog": catalog, "schema": schema, "table": table, "kind": kind, "readable": readable, "columns": columns,
           "tab": tab, "snapshots": [], "error": None, "preview": None, "preview_error": None, "lineage": None,
           "lineage_error": None}
    if catalog == "lake" and kind == "table":
        try:
            # A snapshot's changes name the table as schema.table when it is created and by its DuckLake
            # table id afterwards; the id comes from the catalog's metadata tables.
            out["snapshots"] = lake_query(f"""
                WITH t AS (
                    SELECT t.table_id::VARCHAR AS id
                    FROM __ducklake_metadata_lake.ducklake_table t
                    JOIN __ducklake_metadata_lake.ducklake_schema s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL
                    WHERE s.schema_name = {lit(schema)} AND t.table_name = {lit(table)} AND t.end_snapshot IS NULL)
                SELECT snapshot_id, snapshot_time, changes FROM lake.snapshots()
                WHERE list_has_any(flatten(map_values(changes)), [{lit(f'{schema}.{table}')}, (SELECT id FROM t)])
                ORDER BY snapshot_id DESC""")
        except Exception as e:
            out["error"] = str(e).splitlines()[0]
        for s in out["snapshots"]:
            s["changes"] = dict(s["changes"])
    if catalog == "lake":
        out["grants"] = conn.execute(
            "SELECT role, table_name, privilege FROM control.data_grants WHERE lower(schema_name) = lower(%s) "
            "AND (table_name IS NULL OR lower(table_name) = lower(%s)) ORDER BY role, table_name NULLS FIRST",
            [schema, table]).fetchall()
    else:
        out["grants"] = [{"role": r, "table_name": None, "privilege": "read"} for r in source["roles"]]
    if tab == "preview":
        if "sql.run" not in user["perms"]:
            out["preview_error"] = "Previewing runs SQL as you, which needs a role with Run SQL."
        else:
            name = ".".join('"' + p.replace('"', '""') + '"' for p in (catalog, schema, table))
            try:
                cols, rows, _ = run_query(session_token(conn, request, user), f"SELECT * FROM {name} LIMIT {PREVIEW_ROWS}")
                out["preview"] = {"columns": cols, "rows": rows}
            except Exception as e:
                out["preview_error"] = str(e).splitlines()[0]
    if tab == "lineage" and catalog == "lake":
        out["lineage"], out["lineage_error"] = table_lineage(conn, user, schema, table)
    return page(request, "data_table.html", user, **out, **{k: tree[k] for k in ("schemas", "sources", "manage")})


def table_lineage(conn, user, schema, table):
    """What the table is built from and what is built from it, from the manifest of the latest finished run, of any
    project whose run artifacts the user may see, that built it. (None, None) when no such run built it."""
    relation = f"{schema}.{table}".lower()
    for r in conn.execute("SELECT DISTINCT ON (r.project_id) r.id, r.project_id, r.artifact_prefix, r.finished_at, "
                          "p.name AS project, p.target_schema FROM control.runs r JOIN control.projects p ON p.id = r.project_id "
                          "WHERE r.status IN ('success', 'failed') AND 'manifest.json' = ANY (r.artifacts) "
                          "ORDER BY r.project_id, r.id DESC").fetchall():
        if user["kind"] == "service" and user["project_id"] != r["project_id"]:
            continue
        if not sees_project(conn, user, r["target_schema"]):
            continue
        try:
            graph = manifest_graph(r["artifact_prefix"])
        except (OSError, ValueError, KeyError) as e:
            return None, f"run #{r['id']}: " + (str(e).splitlines()[0] if str(e) else type(e).__name__)
        boxes = {b["uid"]: b for b in graph["boxes"]}
        me = next((b for b in graph["boxes"] if b["relation"] == relation), None)
        if me:
            return {"run": r["id"], "project": r["project"], "finished_at": r["finished_at"], "node": me["name"],
                    "upstream": [boxes[p] for p in me["parents"]],
                    "downstream": [b for b in graph["boxes"] if me["uid"] in b["parents"]]}, None
    return None, None


# ---------- the Queries page: SQL as the signed-in user ----------

QUERY_ROWS = 1000  # rows the page shows; the rest of a result is never fetched


def session_token(conn, request, user):
    """The signed-in session's own personal token for the gateway, so the user's grants apply exactly as for a
    SQL client and never the break-glass token. It is derived from the session cookie, so it is never stored,
    and its row is tied to the session: sign-out, expiry or disabling the user removes it."""
    cookie = request.cookies[COOKIE]
    token = "dh_" + base64.urlsafe_b64encode(
        hmac.new(cookie.encode(), b"limnos queries page", hashlib.sha256).digest()).decode().rstrip("=")
    name = "Queries page, signed-in session"
    with conn.transaction():
        if conn.execute("INSERT INTO control.api_tokens (user_id, name, token_hash, hint, session_hash, expires_at) "
                        "SELECT %s, %s, %s, %s, token_hash, expires_at FROM control.sessions WHERE token_hash = %s "
                        "ON CONFLICT (token_hash) DO NOTHING RETURNING id",
                        [user["id"], name, sha(token), token[:7], sha(cookie)]).fetchone():
            audit(conn, user["username"], "token.create", user["username"], name=name)
    return token


def shown(value):
    """A result value as the page and JSON can show it."""
    if value is None or isinstance(value, (bool, int, str)) or isinstance(value, float) and math.isfinite(value):
        return value
    return str(value)


def run_query(token, sql):
    """Run sql through the gateway with token. Returns (column names, up to QUERY_ROWS rows, whether there were more)."""
    with flightsql.connect(env["GATEWAY_URI"], autocommit=True, db_kwargs={
            "adbc.flight.sql.authorization_header": f"Bearer {token}"}) as c, c.cursor() as cur:
        cur.execute(sql)
        reader, rows = cur.fetch_record_batch(), []
        for batch in reader:
            rows.extend(zip(*(col.to_pylist() for col in batch.columns)))
            if len(rows) > QUERY_ROWS:
                break
        return reader.schema.names, [[shown(v) for v in r] for r in rows[:QUERY_ROWS]], len(rows) > QUERY_ROWS


HISTORY_ROWS = 100


OUTCOMES = {"ok": "NOT refused AND error IS NULL", "failed": "NOT refused AND error IS NOT NULL", "refused": "refused"}


def history(conn, user, by="", outcome="", worker=""):
    """The latest statements the gateways logged: the user's own, or with platform.admin everyone's, narrowed to
    one user (by), outcome or worker when given."""
    where, args = ["(user_id = %s OR %s)"], [user["id"], "platform.admin" in user["perms"]]
    if by:
        where.append("username = %s"), args.append(by)
    if outcome in OUTCOMES:
        where.append(OUTCOMES[outcome])
    if worker:
        where.append("quack = %s"), args.append(worker)
    return conn.execute("SELECT id, at, username, token_id, sql, rows, duration_ms, refused, error, quack "
                        f"FROM control.statement_log WHERE {' AND '.join(where)} ORDER BY at DESC, id DESC LIMIT %s",
                        args + [HISTORY_ROWS]).fetchall()


def browse(token):
    """The tables and columns the user may read, for the Queries page's side panel. SHOW ALL TABLES answers from the
    gateway's catalog of what the caller's grants allow, so this shows no more than any SQL client would see."""
    with flightsql.connect(env["GATEWAY_URI"], autocommit=True, db_kwargs={
            "adbc.flight.sql.authorization_header": f"Bearer {token}"}) as c, c.cursor() as cur:
        cur.execute("SHOW ALL TABLES")
        rows = cur.fetch_arrow_table().to_pylist()
    return [{"name": f"{t['database']}.{t['schema']}.{t['name']}", "columns": list(zip(t["column_names"], t["column_types"]))}
            for t in sorted(rows, key=lambda t: (t["database"], t["schema"], t["name"]))]


def queries_page(request, conn, user, sql="", result=None, error=None, notice=None):
    f = {k: request.query_params.get(k, "") for k in ("user", "outcome", "worker")}
    try:
        tables, tables_error = browse(session_token(conn, request, user)), None
    except Exception as e:
        tables, tables_error = [], str(e).splitlines()[0]
    saved = conn.execute("SELECT id, name, sql, saved_at FROM control.saved_queries WHERE user_id = %s ORDER BY name",
                         [user["id"]]).fetchall()
    return page(request, "queries.html", user, sql=sql, result=result, error=error, notice=notice, max_rows=QUERY_ROWS,
                tables=tables, tables_error=tables_error, saved=saved,
                history=history(conn, user, f["user"], f["outcome"], f["worker"]), filters=f,
                workers=[r["quack"] for r in conn.execute(
                    "SELECT DISTINCT quack FROM control.statement_log WHERE quack IS NOT NULL AND (user_id = %s OR %s) "
                    "AND at > now() - interval '1 day' ORDER BY 1", [user["id"], "platform.admin" in user["perms"]]).fetchall()],
                everyone="platform.admin" in user["perms"], keep_days=STATEMENT_LOG_DAYS)


@app.get("/queries")
def queries(request: Request, conn: DB, saved: int | None = None, sql: str = "", user=need("sql.run")):
    """With ?saved=<id>, one of the user's saved statements is put in the editor; with ?sql=, that text (not run)."""
    row = saved and conn.execute("SELECT sql FROM control.saved_queries WHERE id = %s AND user_id = %s",
                                 [saved, user["id"]]).fetchone()
    if saved and not row:
        raise HTTPException(404, "No such saved query")
    return queries_page(request, conn, user, sql=row["sql"] if row else sql[:10000])


@app.post("/queries")
def run_sql(request: Request, conn: DB, sql: Annotated[str, Form()], user=need("sql.run")):
    if not sql.strip():
        bad("Write a query to run")
    result = error = None
    try:
        columns, rows, truncated = run_query(session_token(conn, request, user), sql)
        result = {"columns": columns, "rows": rows, "truncated": truncated}
    except Exception as e:
        error = str(e).splitlines()[0]
    return queries_page(request, conn, user, sql=sql, result=result, error=error)


@app.post("/queries/run")
def run_sql_only(request: Request, conn: DB, sql: Annotated[str, Form()], user=need("sql.run")):
    """The Queries page's editor runs through here: the result alone, as JSON, without the rest of the page."""
    if not sql.strip():
        bad("Write a query to run")
    try:
        columns, rows, truncated = run_query(session_token(conn, request, user), sql)
        return JSONResponse(jsonable_encoder({"result": {"columns": columns, "rows": rows, "truncated": truncated}, "error": None}))
    except Exception as e:
        return JSONResponse({"result": None, "error": str(e).splitlines()[0]})


@app.post("/queries/cancel")
def cancel_sql(request: Request, conn: DB, sql: Annotated[str, Form()], user=need("sql.run")):
    """Cancel the user's own running statements with exactly this SQL, as Kill does on Compute. A coordinator reports
    what runs every two seconds, so for a moment after it starts a statement isn't found yet: the page asks again.
    shortcut: the same SQL running twice for the same user, from here and a client, is cancelled in both."""
    live = conn.execute("SELECT g.gateway, q->>'id' AS id FROM control.gateways g, jsonb_array_elements(g.queries) q "
                        "WHERE g.seen_at > now() - interval '10 seconds' AND (q->>'user_id')::bigint = %s AND q->>'sql' = %s",
                        [user["id"], sql[:4000]]).fetchall()
    if not live:
        raise HTTPException(404, "Not running, or not reported by its coordinator yet")
    for q in live:
        conn.execute("INSERT INTO control.query_kills (gateway, query_id, requested_by) VALUES (%s, %s, %s) "
                     "ON CONFLICT DO NOTHING", [q["gateway"], q["id"], user["username"]])
    audit(conn, user["username"], "query.kill", user["username"], sql=sql[:300])
    return JSONResponse({"cancelled": len(live)})


@app.get("/queries/{qid}")
def query_detail(request: Request, conn: DB, qid: int, user=need("sql.run")):
    """One statement from the log, whole: the user's own, or with platform.admin anyone's."""
    row = conn.execute("SELECT l.id, l.at, l.username, l.token_id, t.name AS token, l.sql, l.rows, l.duration_ms, l.refused, "
                       "l.error, l.quack FROM control.statement_log l LEFT JOIN control.api_tokens t ON t.id = l.token_id "
                       "WHERE l.id = %s AND (l.user_id = %s OR %s)",
                       [qid, user["id"], "platform.admin" in user["perms"]]).fetchone()
    if not row:
        raise HTTPException(404, "No such query in your history")
    return page(request, "query.html", user, query=row)


CODEMIRROR = (Path(__file__).with_name("templates") / "vendor" / "codemirror-5.65.21.js").read_bytes()


@app.get("/vendor/codemirror-5.65.21.js")
def codemirror():
    """The SQL editor's library, about 490 KB: served once and cached for good, as its name changes with its version,
    rather than inlined like DataTables into every Queries page."""
    return Response(CODEMIRROR, media_type="text/javascript; charset=utf-8",
                    headers={"Cache-Control": "public, max-age=31536000, immutable", "X-Content-Type-Options": "nosniff"})


@app.post("/queries/csv")
def download_csv(request: Request, conn: DB, sql: Annotated[str, Form()], user=need("sql.run")):
    """The whole result as CSV, streamed batch by batch, so it has no row limit and isn't held in memory."""
    if not sql.strip():
        bad("Write a query to run")
    c = flightsql.connect(env["GATEWAY_URI"], autocommit=True, db_kwargs={
        "adbc.flight.sql.authorization_header": f"Bearer {session_token(conn, request, user)}"})
    try:
        cur = c.cursor()
        cur.execute(sql)
        reader = cur.fetch_record_batch()
    except Exception as e:
        c.close()
        return queries_page(request, conn, user, sql=sql, error=str(e).splitlines()[0])

    def chunks():
        # cur has to stay referenced until this generator finishes. Starlette
        # iterates it only after the endpoint returns, and the connection tracks
        # cursors in a weak set, so an unreferenced cursor is collected and
        # Cursor.__del__ closes the Arrow reader before the first batch.
        buf = io.BytesIO()
        try:
            w = pacsv.CSVWriter(buf, reader.schema)  # writes the header now
            for batch in reader:
                w.write_batch(batch)
                yield buf.getvalue()
                buf.seek(0), buf.truncate()
            yield buf.getvalue()
        finally:
            try:
                cur.close()
            finally:
                c.close()
    return StreamingResponse(chunks(), media_type="text/csv; charset=utf-8",
                             headers={"Content-Disposition": 'attachment; filename="query.csv"'})


@app.post("/queries/saved")
def save_query(request: Request, conn: DB, sql: Annotated[str, Form()], name: Annotated[str, Form()],
               user=need("sql.run")):
    """Save the editor's statement under a name; the same name again replaces it."""
    name = name.strip()
    if not sql.strip() or not 1 <= len(name) <= 100:
        bad("Give the query and a name of 1 to 100 characters")
    conn.execute("INSERT INTO control.saved_queries (user_id, name, sql) VALUES (%s, %s, %s) ON CONFLICT (user_id, name) "
                 "DO UPDATE SET sql = excluded.sql, saved_at = now()", [user["id"], name, sql])
    return queries_page(request, conn, user, sql=sql, notice=f"Saved as “{name}”.")


@app.post("/queries/saved/{sid}/delete")
def delete_saved_query(request: Request, conn: DB, sid: int, user=need("sql.run")):
    if not conn.execute("DELETE FROM control.saved_queries WHERE id = %s AND user_id = %s RETURNING id",
                        [sid, user["id"]]).fetchone():
        raise HTTPException(404, "No such saved query")
    return done(request, "/queries", ok=True)


# ---------- workers: what runs SQL and dbt, live ----------

# dbt workers that reported in the last ten minutes, each with the run it is on. A worker touches its seen_at
# while it waits for a run and the run's heartbeat_at during one.
DBT_WORKERS = """
SELECT w.worker, w.versions, w.started_at, greatest(w.seen_at, r.heartbeat_at) AS seen_at,
       coalesce(greatest(w.seen_at, r.heartbeat_at) > now() - interval '1 minute', false) AS up,
       r.id AS run_id, extract(epoch FROM now() - r.started_at)::int AS run_seconds, r.project,
       (SELECT count(*) FROM control.runs d WHERE d.worker = w.worker AND d.finished_at > now() - interval '1 day') AS runs_day,
       (SELECT count(*) FROM control.runs d WHERE d.worker = w.worker AND d.finished_at > now() - interval '1 day'
                                              AND d.status = 'failed') AS failed_day
FROM control.workers w
LEFT JOIN LATERAL (SELECT r.id, r.started_at, r.heartbeat_at, p.name AS project
                   FROM control.runs r JOIN control.projects p ON p.id = r.project_id
                   WHERE r.worker = w.worker AND r.status = 'running' ORDER BY r.id DESC LIMIT 1) r ON true
WHERE greatest(w.seen_at, r.heartbeat_at, w.started_at) > now() - interval '10 minutes'
ORDER BY w.worker
"""


@app.get("/workers")
def workers(request: Request, conn: DB, refresh: int = 5, user=need("view")):
    return page(request, "workers.html", user, **fleet(conn, user), refresh=max(refresh, 0))


def fleet(conn, user):
    """The Quack servers, which run the statements, the gateways in front of them and the dbt workers, as each
    reported in the last ten minutes, and the statements running now: the user's own, or with platform.admin
    everyone's. A Quack server is known only through the gateways that attach it: each gateway attaches every
    server of its pool, so a server's load is the sum over them."""
    everyone, now = "platform.admin" in user["perms"], datetime.now(timezone.utc)
    gateways = conn.execute(
        "SELECT gateway, started_at, seen_at, stats, queries, seen_at > now() - interval '10 seconds' AS up "
        "FROM control.gateways WHERE seen_at > now() - interval '10 minutes' ORDER BY gateway").fetchall()
    queries, servers = [], {}
    for g in gateways:
        live = g.pop("queries") if g["up"] else g.pop("queries")[:0]  # a gateway that is gone runs nothing
        g["servers"] = g["stats"].get("servers") or []
        g["slots"] = sum(srv["slots"] for srv in g["servers"] if srv["up"])
        g["running"] = sum(q["state"] == "running" for q in live)
        g["queued"] = len(live) - g["running"]
        for srv in g["servers"]:
            s = servers.setdefault(srv["uri"], {"quack": srv["uri"], "gateways": [], "running": 0, "slots": 0,
                                                "up": False, "figures": {}})
            if not g["up"]:  # a gone gateway stays in the Gateways table for a while, but attaches nothing now
                continue
            s["gateways"].append(g["gateway"])
            s["running"] += sum(q["state"] == "running" and q["quack"] == srv["uri"] for q in live)
            if srv["up"]:
                s["up"], s["slots"] = True, s["slots"] + srv["slots"]
            # Its own figures, from a gateway that reached it, or else why one couldn't.
            if srv["figures"] and (srv["up"] or not s["figures"]):
                s["figures"] = srv["figures"]
        queries += [{**q, "gateway": g["gateway"],
                     "seconds": max(0, int((now - datetime.fromisoformat(q["started_at"])).total_seconds()))}
                    for q in live if everyone or q["user_id"] == user["id"]]
    runs = conn.execute("SELECT count(*) FILTER (WHERE status = 'running') AS running, "
                        "count(*) FILTER (WHERE status = 'queued') AS queued FROM control.runs "
                        "WHERE status IN ('queued', 'running')").fetchone()
    return {"quack_servers": sorted(servers.values(), key=lambda s: s["quack"]), "gateways": gateways,
            "queries": sorted(queries, key=lambda q: q["started_at"]), "everyone": everyone,
            "dbt_workers": conn.execute(DBT_WORKERS).fetchall(), "runs": runs}


@app.post("/workers/kill")
def kill_query(request: Request, conn: DB, gateway: Annotated[str, Form()], query: Annotated[str, Form()],
               user=need("sql.run")):
    """Ask the gateway running a statement to cancel it: your own, or with platform.admin anyone's. The gateway
    takes the request within a couple of seconds."""
    row = conn.execute("SELECT q FROM control.gateways g, jsonb_array_elements(g.queries) q "
                       "WHERE g.gateway = %s AND q->>'id' = %s", [gateway, query]).fetchone()
    # One answer whether it is gone or someone else's, so ids tell nothing.
    if not row or not ("platform.admin" in user["perms"] or row["q"]["user_id"] == user["id"]):
        raise HTTPException(404, "No such running query: it may have just finished")
    conn.execute("INSERT INTO control.query_kills (gateway, query_id, requested_by) VALUES (%s, %s, %s) "
                 "ON CONFLICT DO NOTHING", [gateway, query, user["username"]])
    audit(conn, user["username"], "query.kill", row["q"]["username"], gateway=gateway, sql=row["q"]["sql"][:300])
    return done(request, "/workers", killed=query)


# ---------- settings, read-only ----------

LOCKDOWN = ("allowed_directories", "enable_external_access", "autoinstall_known_extensions",
            "autoload_known_extensions", "allow_community_extensions", "lock_configuration")


@app.get("/settings")
def settings(request: Request, conn: DB, user=need("projects.manage", "users.manage")):
    """What the platform runs and how it is set up, read where it lives. Shows no secrets."""
    quack, errors = {}, []
    for key, sql in [("version", "SELECT version() AS v"),
                     ("extensions", "SELECT name, version, loaded FROM memory.main.extensions ORDER BY name"),
                     ("settings", "SELECT name, value FROM duckdb_settings() WHERE name IN "
                                  f"({', '.join(map(lit, LOCKDOWN))}) ORDER BY name")]:
        try:
            quack[key] = lake_query(sql)
        except Exception as e:
            errors.append(f"Quack server {key}: {str(e).splitlines()[0]}")
    workers = conn.execute("SELECT worker, versions, started_at FROM control.workers "
                           "ORDER BY started_at DESC LIMIT 10").fetchall()
    bucket = env["LAKE_BUCKET"]
    storage = {"Endpoint": env["S3_ENDPOINT"], "Bucket": bucket, "Region": "us-east-1", "TLS to object storage": "off",
               "Lake data": f"s3://{bucket}/data/", "Run artifacts": f"s3://{bucket}/runs/<run id>/",
               "Catalog backups": f"s3://{bucket}/backups/catalog/"}
    backup = {"schedule": env.get("BACKUP_SCHEDULE") or None, "last": None}
    try:  # a failed backup leaves no file, so this is the last one that succeeded
        files = s3().get_file_info(pafs.FileSelector(f"{bucket}/backups/catalog/", allow_not_found=True))
        last = max((f for f in files if f.type == pafs.FileType.File), key=lambda f: f.mtime, default=None)
        if last:
            backup["last"] = {"name": last.base_name, "bytes": last.size, "at": last.mtime}
    except OSError as e:
        errors.append(f"Catalog backups: {str(e).splitlines()[0]}")
    sso = OIDC_ISSUER and {"Issuer": OIDC_ISSUER, "Client ID": env["OIDC_CLIENT_ID"], "Groups claim": OIDC_GROUPS_CLAIM,
                           "Roles by group": {g: sorted(r) for g, r in sorted(OIDC_ROLE_MAP.items())}}
    return page(request, "settings.html", user, quack=quack, workers=workers, storage=storage, backup=backup, sso=sso,
                errors=errors)


# ---------- connect: client setup ----------

@app.get("/connect")
def connect_page(request: Request, user=need("sql.run")):
    """How to reach the gateway from a SQL client. The edge serves Flight SQL on the same host and port as this panel."""
    url = request.url
    return page(request, "connect.html", user, uri=f"grpc+tls://{url.netloc}", host=url.hostname,
                port=url.port or 443)


# ---------- personal tokens for SQL clients ----------

@app.get("/tokens")
def tokens(request: Request, conn: DB, user=need("sql.run", "users.manage")):
    return tokens_page(request, conn, user)


def tokens_page(request, conn, user, new_token=None):
    """Your own tokens; with users.manage, everyone's, so they can be revoked."""
    rows = conn.execute("SELECT t.id, t.name, t.hint, t.created_at, t.expires_at, t.expires_at <= now() AS expired, "
                        "       t.last_used_at, t.session_hash IS NOT NULL AS session, u.username "
                        "FROM control.api_tokens t "
                        "JOIN control.users u ON u.id = t.user_id WHERE u.id = %s OR %s "
                        "ORDER BY u.username, t.id", [user["id"], "users.manage" in user["perms"]]).fetchall()
    return page(request, "tokens.html", user, tokens=rows, new_token=new_token)


TOKEN_MAX_MINUTES = 366 * 24 * 60


@app.post("/tokens")
def create_token(request: Request, conn: DB, name: Annotated[str, Form()],
                 expires_minutes: Annotated[int | None, Form()] = None, user=need("sql.run")):
    """A personal token for SQL clients, shown once. It never expires unless given expires_minutes."""
    new = issue_token(conn, user["username"], user["id"], user["username"], name, expires_minutes)
    if wants_json(request):
        return JSONResponse(jsonable_encoder(new))
    return tokens_page(request, conn, user, new_token=new)


def issue_token(conn, actor, uid, username, name, expires_minutes):
    name = name.strip()
    if not name or len(name) > 100:
        bad("Give the token a name of up to 100 characters")
    if expires_minutes is not None and not 1 <= expires_minutes <= TOKEN_MAX_MINUTES:
        bad("A token expires after 1 minute to 366 days, or never")
    token = "dh_" + secrets.token_urlsafe(32)
    with conn.transaction():
        row = conn.execute("INSERT INTO control.api_tokens (user_id, name, token_hash, hint, expires_at) "
                           "VALUES (%s, %s, %s, %s, now() + make_interval(mins => %s)) RETURNING id, expires_at",
                           [uid, name, sha(token), token[:7], expires_minutes]).fetchone()
        audit(conn, actor, "token.create", username, token=row["id"], name=name,
              **({"minutes": expires_minutes} if expires_minutes else {}))
    return {"id": row["id"], "name": name, "token": token, "expires_at": row["expires_at"]}  # shown once, never stored


@app.post("/projects/{pid}/tokens")
def create_project_token(request: Request, conn: DB, pid: int, name: Annotated[str, Form()],
                         expires_minutes: Annotated[int | None, Form()] = None, user=need("users.manage")):
    """A token for the project's service account, for CI: it can do what the account's roles allow, on this
    project only in the control plane. Only those who manage users may make one, since they set its roles."""
    p = conn.execute("SELECT p.service_user_id, u.username FROM control.projects p "
                     "JOIN control.users u ON u.id = p.service_user_id WHERE p.id = %s", [pid]).fetchone()
    if not p:
        raise HTTPException(404, "No such project")
    new = issue_token(conn, user["username"], p["service_user_id"], p["username"], name, expires_minutes)
    if wants_json(request):
        return JSONResponse(jsonable_encoder({**new, "username": p["username"]}))
    return project_page(request, conn, user, pid, "tokens", new_token=new)


@app.post("/tokens/{tid}/revoke")
def revoke_token(request: Request, conn: DB, tid: int, user=need("sql.run", "users.manage")):
    with conn.transaction():
        t = conn.execute("DELETE FROM control.api_tokens t USING control.users u WHERE t.id = %s AND u.id = t.user_id "
                         "AND (u.id = %s OR %s) RETURNING t.name, t.session_hash, u.username",
                         [tid, user["id"], "users.manage" in user["perms"]]).fetchone()
        if not t:
            raise HTTPException(404, "No such token")
        if t["session_hash"]:  # a Queries page token comes back while its session lasts, so end the session
            conn.execute("DELETE FROM control.sessions WHERE token_hash = %s", [t["session_hash"]])
        audit(conn, user["username"], "token.revoke", t["username"], token=tid, name=t["name"])
    return done(request, "/tokens", ok=True)


# ---------- custom roles and data grants ----------

NAME = r"[A-Za-z_][A-Za-z0-9_]{0,62}"  # lake schema and table names that grants can name


def role_or_404(conn, name, custom=False):
    role = conn.execute("SELECT name, label, permissions, builtin FROM control.roles WHERE name = %s", [name]).fetchone()
    if not role:
        raise HTTPException(404, "No such role")
    if custom and role["builtin"]:
        raise HTTPException(409, "Built-in roles can't be changed, only given data grants")
    return role


def clean_permissions(perms):
    perms = perms_of(perms)  # the old names are accepted, and stored as the new ones
    unknown = set(perms) - set(PERMISSIONS)
    if unknown:
        bad(f"Unknown permission: {', '.join(sorted(unknown))}")
    if "platform.admin" in perms:  # keeps the last-platform-admin protection about one role
        raise HTTPException(403, "Only the built-in Platform admin role can manage platform admins")
    return sorted(set(perms))


@app.get("/roles")
def roles(request: Request, conn: DB, user=need("users.manage")):
    grants = conn.execute("SELECT id, role, schema_name, table_name, privilege FROM control.data_grants "
                          "ORDER BY role, schema_name, table_name NULLS FIRST, privilege").fetchall()
    sources = conn.execute("SELECT g.role, g.connector FROM control.connector_grants g ORDER BY 1, 2").fetchall()
    rows = all_roles(conn)
    for r in rows:
        r["grants"] = [g for g in grants if g["role"] == r["name"]]
        r["sources"] = [g["connector"] for g in sources if g["role"] == r["name"]]
    connectors = [c["name"] for c in conn.execute(
        "SELECT name FROM control.connectors WHERE role = 'source' ORDER BY name").fetchall()]
    return page(request, "roles.html", user, roles=rows, connectors=connectors)


@app.get("/roles/{name}")
def role(request: Request, conn: DB, name: str, user=need("users.manage")):
    r = role_or_404(conn, name)
    grants = conn.execute("SELECT id, schema_name, table_name, privilege FROM control.data_grants WHERE role = %s "
                          "ORDER BY schema_name, table_name NULLS FIRST, privilege", [name]).fetchall()
    sources = [g["connector"] for g in conn.execute(
        "SELECT connector FROM control.connector_grants WHERE role = %s ORDER BY 1", [name]).fetchall()]
    members = conn.execute("SELECT u.id, u.username, u.kind, u.disabled FROM control.user_roles ur "
                           "JOIN control.users u ON u.id = ur.user_id WHERE ur.role = %s ORDER BY u.username", [name]).fetchall()
    connectors = [c["name"] for c in conn.execute(
        "SELECT name FROM control.connectors WHERE role = 'source' ORDER BY name").fetchall()]
    reach, reach_error = role_reach(grants), None
    try:
        tables = lake_tables()
    except Exception as e:
        tables, reach_error = [], str(e).splitlines()[0]
    can = [{**t, "privilege": reach(t["schema_name"], t["table_name"])} for t in tables]
    return page(request, "role.html", user, role=r, grants=grants, sources=sources, members=members,
                connectors=connectors, reads=[t for t in can if t["privilege"]], reads_error=reach_error,
                unmatched=[g for g in grants if not any(t["privilege"] and grant_covers(g, t) for t in can)])


def grant_covers(g, t):
    """Whether a data grant reaches a lake table; the coordinator compares names in lower case."""
    return (g["schema_name"].lower() == t["schema_name"].lower()
            and (g["table_name"] is None or g["table_name"].lower() == t["table_name"].lower()))


def role_reach(grants):
    """For a lake table, what the role's grants allow on it: 'write' (read and write), 'read', or None."""
    def reach(schema, table):
        found = {g["privilege"] for g in grants if grant_covers(g, {"schema_name": schema, "table_name": table})}
        return "write" if "write" in found else "read" if found else None
    return reach


@app.post("/roles")
def create_role(request: Request, conn: DB, name: Annotated[str, Form()], label: Annotated[str, Form()],
                permissions: Annotated[list[str], Form()] = [], user=need("users.manage")):
    name, label, permissions = name.strip().lower(), label.strip(), clean_permissions(permissions)
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", name):
        bad("Role names use lowercase letters, digits and underscores, starting with a letter")
    if not label:
        bad("Give the role a label")
    with conn.transaction():
        if conn.execute("SELECT 1 FROM control.roles WHERE name = %s", [name]).fetchone():
            raise HTTPException(409, "A role with that name exists")
        conn.execute("INSERT INTO control.roles (name, label, permissions) VALUES (%s, %s, %s)", [name, label, permissions])
        audit(conn, user["username"], "role.create", name, label=label, permissions=permissions)
    return done(request, f"/roles/{name}", name=name)


@app.post("/roles/{name}/permissions")
def set_role_permissions(request: Request, conn: DB, name: str, permissions: Annotated[list[str], Form()] = [],
                         user=need("users.manage")):
    permissions = clean_permissions(permissions)
    with conn.transaction():
        role = role_or_404(conn, name, custom=True)
        conn.execute("UPDATE control.roles SET permissions = %s WHERE name = %s", [permissions, name])
        audit(conn, user["username"], "role.permissions", name, before=role["permissions"], after=permissions)
    return done(request, f"/roles/{name}", ok=True)


@app.post("/roles/{name}/delete")
def delete_role(request: Request, conn: DB, name: str, user=need("users.manage")):
    with conn.transaction():
        role_or_404(conn, name, custom=True)
        conn.execute("DELETE FROM control.roles WHERE name = %s", [name])  # its grants and memberships go with it
        audit(conn, user["username"], "role.delete", name)
    return done(request, "/roles", ok=True)


@app.post("/roles/{name}/grants")
def add_grant(request: Request, conn: DB, name: str, schema: Annotated[str, Form()],
              privilege: Annotated[str, Form()], table: Annotated[str, Form()] = "", user=need("users.manage")):
    schema, table = schema.strip(), table.strip() or None
    if not re.fullmatch(NAME, schema) or (table and not re.fullmatch(NAME, table)):
        bad("Schema and table names use letters, digits and underscores")
    if privilege not in ("read", "write"):
        bad("The privilege is read or write")
    with conn.transaction():
        role_or_404(conn, name)
        row = conn.execute("INSERT INTO control.data_grants (role, schema_name, table_name, privilege) "
                           "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING id",
                           [name, schema, table, privilege]).fetchone()
        if not row:
            raise HTTPException(409, "The role already has that grant")
        audit(conn, user["username"], "grant.add", name, schema=schema, table=table, privilege=privilege)
    return done(request, f"/roles/{name}", id=row["id"])


@app.post("/roles/{name}/connector-grants")
def add_connector_grant(request: Request, conn: DB, name: str, connector: Annotated[str, Form()],
                        user=need("users.manage")):
    with conn.transaction():
        role_or_404(conn, name)
        if not conn.execute("SELECT 1 FROM control.connectors WHERE name = %s AND role = 'source'", [connector]).fetchone():
            bad("Choose a source connector")
        if not conn.execute("INSERT INTO control.connector_grants (role, connector) VALUES (%s, %s) "
                            "ON CONFLICT DO NOTHING RETURNING role", [name, connector]).fetchone():
            raise HTTPException(409, "The role already reads that connector")
        audit(conn, user["username"], "grant.add", name, connector=connector, privilege="read")
    return done(request, f"/roles/{name}", ok=True)


@app.post("/roles/{name}/connector-grants/{connector}/delete")
def delete_connector_grant(request: Request, conn: DB, name: str, connector: str, user=need("users.manage")):
    with conn.transaction():
        if not conn.execute("DELETE FROM control.connector_grants WHERE role = %s AND connector = %s RETURNING role",
                            [name, connector]).fetchone():
            raise HTTPException(404, "No such grant")
        audit(conn, user["username"], "grant.remove", name, connector=connector, privilege="read")
    return done(request, f"/roles/{name}", ok=True)


@app.post("/grants/{gid}/delete")
def delete_grant(request: Request, conn: DB, gid: int, user=need("users.manage")):
    with conn.transaction():
        g = conn.execute("DELETE FROM control.data_grants WHERE id = %s RETURNING role, schema_name, table_name, privilege",
                         [gid]).fetchone()
        if not g:
            raise HTTPException(404, "No such grant")
        audit(conn, user["username"], "grant.remove", g["role"], schema=g["schema_name"], table=g["table_name"],
              privilege=g["privilege"])
    return done(request, f"/roles/{g['role']}", ok=True)
