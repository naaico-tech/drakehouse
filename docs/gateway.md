# The gateway and Quack servers

The gateway (`gateway/`, Go) is the coordinator every SQL client connects through, over Arrow Flight SQL. It checks each statement against the caller's grants (see [Security and access control](security.md)) and runs it on one of its Quack servers: stock DuckDB 2.0 processes that attach the lake and accept only the gateway's service token.

## Routing and query slots

The Quack client-server protocol refuses bound query parameters on a connected session. The gateway works around that by writing each bound value into the SQL as a typed literal.

It attaches every Quack server in `QUACK_URIS` (comma-separated) and sends each statement to the one with the most free query slots, then the least memory used by running statements (which also counts other gateways' statements; DuckDB's caches don't count), so load spreads and a busy server gets new work last. A statement over lake tables another statement read recently goes back to that server while at least half its slots are free, so the tables' files are likely still in its file cache.

- Each server gets `MAX_CONCURRENT_QUERIES` slots (default 4); the rest queue, and a query that waits longer than `QUEUE_TIMEOUT` (default `30s`) fails with `RESOURCE_EXHAUSTED`.
- A statement whose last run held its slot for `LONG_QUERY` (default `1s`) or longer counts as long. Long statements and pinned dbt models together take at most one fewer slots than a server has, so short statements, such as dashboards', always find one instead of queueing behind big scans. A statement seen for the first time counts as short; `LONG_QUERY=0` treats every statement alike.
- A server the gateway can't reach leaves rotation, statements go to the others, and the gateway checks it every two seconds until it answers again. Statements fail with `UNAVAILABLE` only while no server answers.

One statement still runs on one server: more servers add room for more statements at once, not speed for a single one. A dbt run, though, can spread its models over several servers; see [One run over several Quack servers](dbt.md#one-run-over-several-quack-servers).

### Sizing `MAX_CONCURRENT_QUERIES`

Statements running at once on a server share its `memory_limit`, and one that needs more than its share spills or fails. A server can run up to `MAX_CONCURRENT_QUERIES × gateways` statements at once. So pick the memory one typical heavy statement needs, and keep `MAX_CONCURRENT_QUERIES × gateways × that` at or under `memory_limit`. For example, with a 3 GiB limit, two gateways and statements needing about 384 MiB each: 3 GiB ÷ 2 ÷ 384 MiB = 4 (the default).

The Workers page shows each server's memory in use and spilled to disk. Much spilling means fewer slots or more memory. Lowering it makes more statements queue (and fail after `QUEUE_TIMEOUT`) rather than spill. Raising it suits many small statements, such as dashboards.

## Quack server settings

Each Quack server runs DuckDB with a locked-down configuration: no access to local files, URLs or extension installs, and only the lake's bucket allowed. It sizes itself to its container at startup, before it locks its configuration. These environment variables change that:

- `MEMORY_LIMIT`: DuckDB's `memory_limit`. Default: 75% of the container's memory limit, which leaves room for memory DuckDB doesn't count, or, with no limit, DuckDB's own 80% of the machine. Compose sets it to `QUACK_MEMORY_LIMIT` (256MB, under the servers' `mem_limit` of `QUACK_MEM_CAP`, 1g), small enough that the smoke test's sort spills.
- `THREADS`: DuckDB's `threads`. Default: the container's CPU limit rounded down, at least 1, or every core with no limit. (DuckDB 2.0 reads the CPU limit itself but rounds it up, so 1.5 CPUs would get 2 threads.) Both defaults read cgroup v2. On a cgroup v1 host DuckDB's own detection applies, so set them there.
- `MAX_TEMP_DIRECTORY_SIZE`: the most a server spills to `/tmp/spill`, for example `9GiB`. Default: 90% of the free disk.
- `EXTERNAL_FILE_CACHE`: `true` by default, `false` to turn it off. It caches the bytes read from lake files, within `memory_limit`, so repeated reads skip S3.
- `HTTP_METADATA_CACHE`, `PARQUET_METADATA_CACHE`: `true` by default, `false` to turn one off. They cache S3 object metadata and Parquet footers; with them on, the bench ran 4 to 9% faster on TPC-H and the dashboard mix. Lake files are never rewritten in place, so nothing cached goes stale.

On Kubernetes the chart sets these from each pool's resources; see [Kubernetes](kubernetes.md#what-runs).

## Result cache

A client can let the gateway answer a read from a stored result by sending the header `x-limnos-cache` with the age it accepts, such as `60s` (at most 24 hours). With ADBC, set the option `adbc.flight.sql.rpc.call_header.x-limnos-cache` to `60s`. Statements without the header behave as before.

- The gateway still checks the caller's grants every time.
- It reuses a result only for the same statement text at the same lake snapshot, so new data in the lake is never hidden. The age limits what a snapshot doesn't: values from `now()`, `random()` and the like.
- Only statements that read lake tables alone are cached, not connector tables or catalog metadata, and only results up to `RESULT_CACHE_MB / 64` (1 MiB by default).
- Results are kept in each gateway's memory, `RESULT_CACHE_MB` in all (default `64`, `0` turns it off), or in Redis, shared by every gateway, when `REDIS_URL` is set (`gateway.redisSecret` in the Helm chart). An unreachable Redis only costs misses.
- `limnos_gateway_result_cache_total` counts hits, misses, results stored, results too big to keep and Redis errors.

## Connector filter pushdown

Before a read of a PostgreSQL connector table runs, the gateway moves the simple conditions of its `WHERE` into the SQL sent to PostgreSQL. See [Connectors](connectors.md#filter-pushdown).

## Live statements and kills

The Workers page has no connection to the gateways: they meet in the catalog database, like everything else. Every two seconds each gateway writes its status and the statements it is running to its own row in `control.gateways`, and takes the kills the panel left for it in `control.query_kills`. So the page and a kill lag by up to two seconds, and a statement shorter than that may never show as running. A killed statement is cancelled on its Quack server, its client gets an `ABORTED` error naming who killed it, and the statement log records the same.

The Quack server's figures are read through a free query slot every ten seconds; while every slot is busy the last ones stand. Statements aren't measured one by one: memory is the Quack server's total.

## Metrics

Each gateway serves Prometheus metrics on port 9090 at `/metrics` (on Kubernetes through the `<release>-gateway-pods` headless Service):

| Metric | Type | Labels | What it shows |
|---|---|---|---|
| `limnos_gateway_calls_total` | counter | `method`, `code` | Flight SQL calls by method and gRPC status code |
| `limnos_gateway_refusals_total` | counter | `reason` | Calls refused by reason (`busy`, `denied`, `unauthenticated`) |
| `limnos_gateway_result_cache_total` | counter | `outcome` | Result cache outcomes (`hit`, `miss`, `stored`, `too_big`, `error`) for statements sent with `x-limnos-cache` |
| `limnos_gateway_queue_wait_seconds` | histogram | — | Time queries waited for a query slot, including those refused as `busy` |
| `limnos_gateway_stage_seconds` | histogram | `stage` | Time spent in each stage of a statement (`session`, `check`, `first_result`, `statement`) |
| `limnos_gateway_queries_waiting` | gauge | — | Queries waiting for a query slot now |
| `limnos_gateway_query_slots` | gauge | `state` | Query slots on Quack servers in rotation (`total`, `free`) |
| `limnos_gateway_quack_up` | gauge | `server` | Whether each Quack server is in rotation (`1`) or can't be reached (`0`) |
| `limnos_gateway_quack_running` | gauge | `server` | Statements running on each Quack server's slots now |
| `limnos_gateway_quack_memory_bytes` | gauge | `server` | Memory DuckDB uses on each Quack server, at its last check |
| `limnos_gateway_quack_working_bytes` | gauge | `server` | Memory running statements use on each Quack server, without DuckDB's file and metadata caches |
| `limnos_gateway_quack_spill_bytes` | gauge | `server` | Temporary storage (spill) DuckDB uses on each Quack server |
| `limnos_gateway_quack_threads` | gauge | `server` | DuckDB's `threads` setting on each Quack server |
| `limnos_gateway_models_pinned` | gauge | `server` | dbt models pinned to each Quack server now (see [dbt](dbt.md#one-run-over-several-quack-servers)) |
| `limnos_gateway_models_total` | counter | `server` | dbt models pinned to each Quack server since the gateway started |

The histograms also export `_bucket` (with `le`), `_sum` and `_count`.

## Quack restarts and draining

A gateway reconnects to a Quack server by itself after the server restarts: each statement's first round trip checks the connection, and if the server no longer knows it, the gateway opens a new one and goes on. While a server can't be reached, it is out of rotation and statements go to the pool's other servers, so clients don't see the restart.

A Quack server asked to stop (SIGTERM, as when Kubernetes deletes or drains its pod, or `docker compose stop`) drains first: the gateways take it out of rotation at their next check, within 2 seconds, and send new statements to the pool's other servers, while it finishes the ones it runs and exits once none has run for 5 seconds. It waits at most `quack.terminationGracePeriodSeconds` (60) less 5 seconds on Kubernetes, 25 seconds on Compose (`QUACK_DRAIN_SECONDS`); a statement still running then fails. `make drain-test`, run in CI, stops `quack-1` while statements run on both servers and checks that none fails.

A dbt model pinned to a stopping server (see [dbt](dbt.md#one-run-over-several-quack-servers)) is only waited for while one of its statements runs, so a model whose next statement comes after the server exits still fails.

Only while none of the pool's servers can be reached do statements fail with `UNAVAILABLE` and the gateway's `/ready` on port 9090 answers 503, so the edge sends calls to other gateways.
