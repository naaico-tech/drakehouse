# dbt and workers

Limnos runs dbt projects on its own workers, scheduled from the admin panel, or from your laptop or CI through the `dbt-limnos` adapter. Either way, dbt's SQL goes through the gateway and is checked against a token's grants.

## The dbt worker

The worker (`worker/`) runs dbt-core with dbt-duckdb and `dbt-limnos`. It takes its runs from a queue in the `control` schema of the catalog database, which the control plane creates:

- `control.projects` holds each project's kind (`dbt`), Git URL, ref and target schema;
- `control.runs` holds each run's status, log and per-model results.

To run a project, insert a row into `control.runs` (the admin panel and its [CI routes](admin-panel.md#triggering-runs-from-ci) do this for you). A worker claims it, fetches the project at its ref, runs `dbt build` through the gateway as the project's service account and records the outcome.

- Workers can run side by side without taking the same run, and a project runs one run at a time: its next run waits until the current one ends.
- A waiting worker touches its row in `control.workers` every 15 seconds, which is how the panel's Workers page knows it is up.
- A stopped worker (SIGTERM) finishes its current run first.
- The worker is optional: without one, everything else works and runs stay queued until a worker starts (see [Docker Compose](compose.md#what-runs) and [Kubernetes](kubernetes.md#what-runs)).

`make worker-smoke` tests it; see [Testing](testing.md#dbt-workers-make-worker-smoke).

## Service accounts and grants

**dbt projects run as service accounts.** Each project gets its own service account (`dbt-project-<id>`), a user that can't sign in. It holds only the CI tokens made for it (see [Triggering runs from CI](admin-panel.md#triggering-runs-from-ci)) and the workers' run tokens. Give it a role with *Run SQL* and *write* grants on the schemas the project builds.

**Runs go through the gateway by default.** The worker runs dbt with the `limnos` adapter against the gateway (`GATEWAY_URI`), not against the lake. So every statement of the run, hooks, macros and `run_query` included, is checked against the service account's grants and logged under its name, like any SQL client's, and the models are spread over the Quack servers. A hook that writes a schema the account has no grant on is refused, and the run fails with the gateway's refusal in its log. This is the default because a project's Git repository then can't reach any further into the lake than its service account's grants allow, whoever can push to it.

A run now also needs the gateway and a Quack server, which restart in a rolling upgrade: models that fail because they can't be reached run again with `dbt retry`, after 15, 30 and 60 seconds (`RETRY_PAUSES`), and the run's results combine the attempts.

### The run token

- The worker makes it when it claims the run: a new random token for the project's service account, stored as a hash in `control.api_tokens` like a CI token and named `worker run <id>`, so it shows on the SQL tokens page while the run goes and revoking it there stops the run's SQL. It is never the gateway's admin token.
- It expires two minutes after it is made. The run's heartbeat pushes that out every 15 seconds, so a worker that dies takes its token with it within two minutes, as it does its run. The worker deletes the token once dbt ends, and the gateway may honour it for its 30-second cache time after that.
- dbt gets it as `DBT_ENV_SECRET_LIMNOS_TOKEN`. dbt masks such variables in its output and lets only `profiles.yml` read them, so a project's macros can't print it. The worker logs commands, not the environment, and the token is in neither the run's log nor its artifacts.
- dbt sees only `DBT_*` variables, `PATH`, `HOME`, the proxy settings and `GATEWAY_URI` from the worker's environment. It gets no PostgreSQL, catalog or bucket credentials. The adapter refuses Python models and dbt-duckdb plugins, the only ways a project could run Python in the worker.

The worker itself still holds the catalog login (for the run queue and the run tokens) and the bucket keys (to upload artifacts to `runs/<id>/`), so it can't drop them yet; dbt just never sees them. A worker database login limited to the control tables, and bucket keys limited to `runs/`, would take them away.

### The grant pre-check

Before `dbt build`, the worker runs `dbt ls` to list every model, seed and snapshot the project will create, and starts the run only if the service account may write each one and, through the gateway, has *Run SQL*. Otherwise the run fails with the missing grants in its log. On the gateway path this check is no longer what enforces the grants; the gateway is. It stays because it fails a run before any of its models are written and names every missing grant at once, rather than one model at a time halfway through.

### Direct attach

Direct attach is an option per worker. A worker with `DIRECT_ATTACH=true` (Compose: `WORKER_DIRECT_ATTACH=true` in `.env`; Helm: `worker.directAttach: true`) attaches the lake itself with its own catalog and bucket credentials, as workers did before. Python models and dbt-duckdb plugins work only there.

dbt projects are then trusted code: the `dbt ls` check covers the tables dbt says it builds, but SQL in hooks, `run-operation` macros, or any other SQL the project issues runs with the worker's full access to the lake. Only run projects from repositories you trust on such a worker. The switch is per worker, not per project: every project a direct-attach worker claims runs that way, so mixing the two means separate deployments, and today either kind may claim any project.

Upgrading from a version whose workers attached the lake directly: give each project's service account a role with *Run SQL* (or set the workers to direct attach), or its runs fail with a message saying so.

## dbt from outside Limnos (prototype)

`dbt-limnos/` is a dbt adapter for running a dbt project from a laptop or a CI runner through the gateway, instead of on Limnos's own workers. dbt-duckdb generates the SQL, as on the workers, and the adapter sends each statement over Flight SQL (ADBC) with a token. So the gateway checks every statement against the token's grants and logs it, like any SQL client. Use a personal token, or a project's CI token whose service account has a role with *Run SQL* and *write* on the target schema. The gateway accepts CI tokens as well as personal ones.

```bash
pip install ./dbt-limnos
```

```yaml
# profiles.yml
shop:
  target: lake
  outputs:
    lake:
      type: limnos
      uri: grpc+tls://lake.example.com:443
      token: "{{ env_var('LIMNOS_TOKEN') }}"
      tls_root_certs: ca.pem   # only for a private CA, such as the development stack's
      pool: bi                 # optional, on Helm: run on another pool's gateways (see Pools)
      database: lake
      schema: shop
      threads: 4
```

`pool` picks a [pool](kubernetes.md#pools). `make dbt-gateway-smoke` tests the adapter from a network that reaches only the edge; see [Testing](testing.md#dbt-through-the-gateway).

### What works through the gateway

Seeds, views, tables (including with an enforced contract), ephemeral models, incremental models with the `delete+insert` (the default), `append` and `merge` strategies, snapshots, data tests, hooks the grants allow, `dbt show` and `dbt docs generate`.

### Limits

- **One statement at a time.** The gateway refuses scripts, so the adapter splits dbt's scripts into statements (with DuckDB's parser) and sends them one by one. dbt's `BEGIN`, `COMMIT` and `ROLLBACK` go through: each model runs in one transaction, on one Quack server (see [below](#one-run-over-several-quack-servers)).
- **Seeds are inserted with bound parameters**, 1,000 rows per statement, because dbt-duckdb's usual `COPY` reads a file that is on the client, not the server. The gateway writes each value into the SQL as a literal, so large seeds are slow. Keep big data out of seeds.
- **Staging tables are real tables.** Incremental models and snapshots stage rows in a table beside the model, named `<model>__dbt_tmp…`, instead of a temporary table, which would live in one gateway query slot only. dbt drops it afterwards. A run that dies midway leaves it behind.
- **Refused:** Python models, models with a `database` other than the lake (a table in one Quack server's own database is invisible to the others), projects that turn off dbt's query comment or drop its `node_id`, dbt-duckdb plugins and `external` materializations (they need a local DuckDB), and anything the gateway refuses for every checked token, such as `ANALYZE`, `SET`, `EXPLAIN`, `COPY`, `ATTACH` and DuckLake's snapshot functions. Statements must name tables in full, which dbt always does.
- **Query slots.** Each dbt thread holds a gateway connection, and a gateway runs `MAX_CONCURRENT_QUERIES` statements at once (default 4) and queues the rest for up to `QUEUE_TIMEOUT`. Keep `threads` at or below that.
- **No cancellation.** Stopping dbt doesn't cancel a statement already sent.

## Partitioning and sort order

DuckLake keeps min and max statistics for every file's columns, and a filtered query skips files whose range can't match. That only helps when a file holds a narrow range of the filter column. Data loaded in arrival order or in no particular order spreads every value across every file, so a filtered query reads the whole table. For a large model (millions of rows) that dashboards filter on, set dbt-duckdb's `partitioned_by` and `sorted_by`, on the workers and with `dbt-limnos` alike:

```sql
{{ config(materialized='table', partitioned_by='year(ordered_at)', sorted_by='ordered_at') }}
```

- `partitioned_by` writes a separate set of files per partition value, here per year, so a query filtering on the date reads only the matching years' files. Keep partitions coarse, such as a year or a month, or a column with few values: each partition of each write gets its own files, and many small files read more slowly than a few large ones.
- `sorted_by` orders the rows within each file written, so a filter on that column reads only the matching row groups. Use the column most filters name, often the date, or the key a lookup uses. Sorting holds a write's rows in memory, beyond what DuckDB's `memory_limit` accounts for: a sorted rebuild of TPC-H SF 1's `lineitem` (6 million rows) ran a Quack server out of a 4 GB cap at `memory_limit` 2 GB, while it loaded within 1.4 GB at 1 GB, and partitioning alone stayed within 2 GB. Give servers that build large sorted models headroom over `memory_limit`, or build them in smaller incremental batches.
- Both apply to `table` and `incremental` models only (a model is a view unless configured otherwise) and stay set on the table, so later inserts follow them. DuckLake sorts each write on its own, not the table as a whole, so each incremental batch is sorted within its own files.
- The adapter sets no defaults: which column a model is filtered on is the project's choice, and partitioning a small model only adds files.

The worker smoke test builds such a model through the gateway. `python3 bench/bench.py tpch-load --layout sorted` rebuilds TPC-H's `lineitem` and `orders` on the server partitioned by year and sorted by date, to compare against the default load (see [bench/README.md](../bench/README.md)). On TPC-H SF 1 (one Quack server, `memory_limit` 1 GB, 5 runs per query), it moved the sum of medians from 2.54 s to 2.35 s:

- Queries filtering on a date range got faster: Q6 -71%, Q14 -74%, Q15 -67%, Q12 -44%, Q3 -42%. The dashboard mix's recent-orders queries halved, from about 20 ms to 10 ms at p50.
- Queries that read whole tables by order key got slower: Q18 +90%, Q17 +48%, Q13 +23%, and the dashboard's order lookup by key +13% at one session. Generated order keeps each order's line items together; sorting by date scatters them.

So sort by the column the model's heaviest filters name, and leave models read mostly by key or in full as they are.

## One run over several Quack servers

A gateway with several Quack servers (`QUACK_URIS`) spreads one dbt run's models over them.

**Pinning.** dbt opens a transaction per model, and its query comment names the model (`"node_id": "model.shop.orders"`). dbt leaves the comment off `BEGIN`, `COMMIT` and seed inserts, so the adapter adds it. The adapter also sends a session id per dbt connection (the `x-limnos-session` header). A `BEGIN` with that header *pins* the model to a server: the gateway picks the server with the fewest pinned models, then the most free slots, among those that answer, run the gateway's DuckDB version and have the lake attached. It then holds that query slot and its Quack session until `COMMIT` or `ROLLBACK`. The model's statements run there, inside its transaction, each still checked against the token's grants. Statements outside a model, such as dbt's metadata queries, go to any server.

**Slots.** A server takes at most one fewer pinned models and long statements together than it has slots (`MAX_CONCURRENT_QUERIES`), so other clients' short statements always find a slot. A `BEGIN` that finds every server at that cap waits up to `QUEUE_TIMEOUT` like any statement, then fails the model. So keep dbt's `threads` at or below `(MAX_CONCURRENT_QUERIES - 1) × servers`, or raise `QUEUE_TIMEOUT`.

**Consistency.** Each model reads the lake as of its own `BEGIN`, so it sees every model that committed before it, on any server.

**Failures.** When a server dies mid-model, the statement fails, dbt rolls back and marks the model as an error, and the models after it are skipped. A statement already running on the server can hang until the connection times out or the server restarts (22 seconds in the Compose test; on Kubernetes, where a deleted pod's name stops resolving, 60 to 80 seconds). `dbt retry` reruns them; the gateway takes the dead server out of rotation within seconds. Only a failure before `BEGIN` is retried by the gateway itself, on another server. A pin that waits 10 minutes for its next statement, as when the client died, is rolled back. A server that is [draining](gateway.md#quack-restarts-and-draining) waits for a pinned model only while one of its statements runs.

**Several gateways.** With several gateway replicas, the edge sends all of a session's calls to one gateway (Caddy's `lb_policy header X-Limnos-Session`), since only that gateway holds its pins; calls without the header still go to any replica. When the gateways change (one stops, or the pool is scaled), the edge sends some sessions to another gateway, which has none of their pins. The adapter marks each statement it sends inside an open transaction (`/* limnos: in transaction */`), and a gateway refuses a marked statement it holds no pin for, so a model fails whole, for `dbt retry`, instead of running its remaining statements one transaction each.

**Observing it.** The gateway logs each pin (`pin open: model.shop.orders on quack:quack-1:9494, session <id>`, and `pin close` with how long it was held). Its metrics show `limnos_gateway_models_pinned{server}` (now) and `limnos_gateway_models_total{server}`.

`make dbt-distributed-test` and `make kind-distributed-test` test it; see [Testing](testing.md#distributed-dbt).
