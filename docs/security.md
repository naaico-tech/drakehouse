# Security and access control

People reach the lake through the gateway with personal tokens. What a token may read or write comes from its user's roles and their data grants, and the gateway checks every statement against them.

## Personal tokens

Each user creates their own token on the admin panel's **SQL tokens** page.

- A token is shown once, stored only as a SHA-256 hash, and can be revoked by its owner or by anyone who manages users.
- It can be given an expiry, from a minute to 366 days (`expires_minutes` in the API; the page offers 90 days by default), after which the gateway refuses it.
- The page shows when each token was last used: each gateway records that about once a minute, in one write for all tokens, not on every query.
- The Queries page's own token expires with the session.

The same tokens can trigger dbt runs from CI; see [Triggering runs from CI](admin-panel.md#triggering-runs-from-ci).

## Roles and data grants

A role combines platform permissions (such as *Run SQL*) with **data grants**: *read* or *write* (write includes read) on one lake schema, or on one table in it.

- Roles only add access; there are no deny rules.
- Built-in roles can be given data grants too. Custom roles carry any permission except *Grant, remove or change platform admins*, which stays with the built-in Platform admin role, so the last-platform-admin protection keeps working.
- A token works only if its user's roles include *Run SQL*. Platform admins aren't limited by grants.

## Connecting a client

The admin panel's **Connect** page shows the client setups for Python, dbt and JDBC tools, filled in with your deployment's address. To query the gateway from your own machine with Python (`pip install adbc-driver-flightsql pyarrow`), after `make ca`:

```python
import adbc_driver_flightsql.dbapi as flightsql

conn = flightsql.connect(
    "grpc+tls://localhost:8443",
    autocommit=True,
    db_kwargs={
        "adbc.flight.sql.authorization_header": "Bearer <your token from the SQL tokens page>",
        "adbc.flight.sql.client_option.tls_root_certs": open("deploy/compose/ca.pem").read(),
    },
)
cur = conn.cursor()
cur.execute("SELECT count(*) FROM lake.my_schema.my_table")
print(cur.fetchall())
```

**JDBC tools (DBeaver, DataGrip).** Use the Arrow Flight SQL JDBC driver (`org.apache.arrow:flight-sql-jdbc-driver`). Put your token in the `token` driver property, not in the URL, and give `tlsRootCerts` the full path of `deploy/compose/ca.pem` from `make ca` (the driver reads a relative path from the tool's own working directory):

```text
jdbc:arrow-flight-sql://localhost:8443/?useEncryption=true&tlsRootCerts=/path/to/limnos/deploy/compose/ca.pem
```

For a non-development deployment, replace `localhost:8443` with your gateway host and port, and point `tlsRootCerts` at your CA certificate (or omit it if using a public authority). For dbt, see [dbt from outside Limnos (prototype)](dbt.md#dbt-from-outside-limnos-prototype).

## How the gateway enforces grants

- **Token lookup.** The gateway reads tokens, users, roles and grants straight from the control plane's tables in the catalog database (`PG_DSN`), with a PostgreSQL login of its own, `limnos_gateway`. The control plane creates that role at start-up, or updates its password, and grants it only what the gateway needs: reading those tables (not users' password hashes), recording when tokens were last used, writing the statement log, and reporting its status and taking kills for the Workers page. It has no access to the lake's catalog or anything else. Compose takes its password from `GATEWAY_PG_PASSWORD` in `.env`; the Helm chart generates one. Creating the role needs a catalog login that may create roles; with one that can't, create `limnos_gateway` yourself with that password, and the control plane only grants it. The gateway does not call the control plane, so SQL clients keep working while the panel is down or being upgraded, and no internal API or service credential is needed between the two. A token's user and grants are cached for 30 seconds: a revoked token, a disabled user or a removed grant stops working within that time.
- **Plan-based checks.** Before running a statement, the gateway asks the Quack server to plan it, without running it, with `json_serialize_plan`. It then checks every table the plan reads or writes against the caller's grants. This catches tables reached through CTEs, joins, subqueries and views, because a view is expanded into its tables for whoever reads it. The plan and the statement run inside one transaction, so a view replaced in between can't change what runs. This applies to plain statements, prepared statements (each row of parameters) and updates. A Flight ticket or prepared-statement handle carries its SQL, which is checked again against whoever redeems it, so a made-up or replayed ticket gains nothing.
- **Catalog metadata shows only what you may read.** `SHOW TABLES`, `SHOW ALL TABLES`, `DESCRIBE`, `information_schema` and the `duckdb_tables()`, `duckdb_columns()`, `duckdb_schemas()` and `duckdb_views()` family work for everyone with *Run SQL*. A statement that reads only catalog metadata runs on a private, empty DuckDB in the gateway that holds just the lake schemas, tables and columns the caller may read, with no files, extensions or settings. So no query can show more than the grants. Views there show their columns but not their definitions. A statement that mixes metadata with table reads is refused. Flight SQL's own metadata calls (GetCatalogs, GetDbSchemas, GetTables and GetTableTypes, which BI tools and ADBC's `get_objects` and `get_table_schema` use to browse) answer from the same private catalog.
- **Fail closed.** Anything the check doesn't recognise is refused: statements that don't plan, more than one statement at a time, plan operators not on a known list, and table functions other than `range`, `generate_series`, `unnest` and the catalog functions above. The Quack server's own lockdown (no files, URLs, `ATTACH`, `INSTALL` or `SET`) still applies underneath.
- **Statement log.** Each gateway records every statement it runs or refuses: who sent it and with which token, its SQL (the first 4,000 characters, with bound parameters written in), the rows it returned or changed, how long it took, and whether it was refused and why. Queries only hand the entry to a buffer, and each gateway writes the buffer to `control.statement_log` every two seconds in one insert, so logging never slows a query. If the database can't be reached, those entries are dropped and the gateway logs how many. The Queries page shows the history: your own statements, or everyone's for a platform admin. The control plane deletes entries older than `STATEMENT_LOG_DAYS` (default 30; `control.statementLogDays` in the Helm chart) once an hour.

The plan checks themselves are unit-tested in `gateway/access_test.go` against real plans from an embedded DuckDB. `make control-smoke` checks them end to end; see [Testing](testing.md#control-plane-and-access-make-control-smoke).

### Current limits of the checks

- Tables must be named in full, as `lake.schema.table`.
- DuckLake's snapshot functions, such as `lake.snapshots()`, are refused for anyone checked, since they read the lake's history. So are `SET`, transactions sent as SQL and `EXPLAIN`.

## Break-glass token

`GATEWAY_ADMIN_TOKEN` (`ADMIN_TOKEN` in the gateway) still works and skips grant checks, though not the Quack lockdown. The control plane uses it for the overview and lake pages, which read catalog metadata. Keep it out of people's hands, and rotate it by changing the secret and restarting the gateway and control plane.

## dbt runs

dbt projects run as service accounts with short-lived run tokens, through the same gateway checks. See [dbt and workers](dbt.md#service-accounts-and-grants).

## Network isolation

The Quack servers accept only the gateway's service token and are locked down: no access to local files, URLs or extension installs, and only the lake's bucket allowed. On Kubernetes, network policies limit which pods may reach each other; see [Kubernetes](kubernetes.md#network-policies).

## Reporting a vulnerability

Report security problems privately, as [SECURITY.md](../SECURITY.md) describes.
