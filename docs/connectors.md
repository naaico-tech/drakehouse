# Connectors

A platform admin names the databases and buckets outside the lake on the admin panel's **Connectors** page. Each is mounted as a catalog of the same name.

## Types and roles

- Supported types: PostgreSQL, MySQL, an Iceberg REST catalog, or files in S3.
- Each is a *source* (read-only) or a *destination* (written by service accounts).
- Options are checked against strict patterns, and passwords and keys are encrypted in the catalog database with `CONNECTOR_KEY` and never shown again. Keep that key with your [backups](operations.md#backing-up-the-catalog).
- Give a source a read-only login.

Today only PostgreSQL sources are mounted. Other types and destinations are stored but not mounted yet, and workers with `DIRECT_ATTACH=true` don't see connectors.

## PostgreSQL sources

PostgreSQL sources are mounted read-only on every Quack server, and a role can be let read a source's catalog. Each table is a view that reads PostgreSQL through `postgres_query`, so the gateway can check every read against those grants. A connector's tables can be queried, joined with lake tables or copied into the lake:

```sql
CREATE TABLE lake.crm.customers AS SELECT * FROM pos.public.customers
```

or with a dbt model.

### Filter pushdown

DuckDB doesn't push filters down to PostgreSQL through these views, so on its own each read would fetch whole tables. Before a read runs, the gateway moves the simple conditions of the `WHERE` that filters a single connector table into the SQL sent to PostgreSQL, so only matching rows cross the network:

- comparisons of a column with a constant: integers, decimals, dates and timestamps with any comparison or `IN`, text with `=` or `IN`;
- `IS [NOT] NULL`;
- joined by `AND`.

The conditions also stay in DuckDB, and the rewritten statement is checked against the caller's grants like any other. Whatever the gateway can't move, such as an `OR`, a function or a join, runs in DuckDB as before.

## Discovery: the Tables and Catalog pages

A source's **Tables** page (for connector managers) lists what its login can read, with kinds, columns and row estimates, read from the control plane with that login (the password never reaches the browser). It lets you mount every table, including ones added later, or only those ticked. The pick is enforced: the gateway lets a role read only a ticked table's view, and refuses `postgres_query` with any other SQL, so an unticked table can't be read even with a grant on the connector.

The **Catalog** page lists every source for everyone with the View permission: its state on the Quack servers and the roles that may read it, so people know whom to ask. Only those who may read a source, or manage connectors, see its tables and columns; where and as whom it connects is never shown there.

There's no scanning the network for databases, on purpose: a connector names one database an admin chose.

## When changes take effect

Each Quack server re-reads the connectors every `CONNECTOR_REFRESH_SECONDS` (30). Ticked tables, tables added to PostgreSQL and disabled connectors take effect without a restart, and at the gateway within its 30-second grant cache.

Attaching a database is refused once a server has locked its configuration, so a newly added connector, or one whose host, database, login or password changed, needs the Quack servers restarted. The Catalog page says so (`restart needed`).
