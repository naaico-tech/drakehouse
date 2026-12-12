# Quack benchmark

A small harness for measuring how Quack servers behave: a fixed suite (TPC-H and a dashboard mix) that later changes are compared against, plus concurrency probes: heavy reads on one and on two replicas, concurrent DuckLake writes, and how many sessions one server holds. It runs on the Compose stack plus [`compose.bench.yml`](compose.bench.yml), under its own Compose project (`limnos-bench` by default), so it does not touch a `make up` stack.

[`bench.py`](bench.py) starts only the Quack servers and their dependencies, not the gateway or the dbt worker. It starts each client ([`client.py`](client.py)) in its own container from the Quack image and prints the results as Markdown tables. `read`, `tpch` and `dashboard` also write them as JSON (see [Results](#results)). Each client connects to one replica over TLS, as the gateway does, so client CPU and memory stay out of the server's caps. Each client session is its own DuckDB instance (about 10 MB) holding one Quack connection, because cursors on one instance share a single Quack connection.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `QUACK_CPUS` | `3` | CPU quota per Quack replica. Two replicas with a quota model two servers of that size. |
| `QUACK_MEMORY_LIMIT` | `256MB` | DuckDB `memory_limit` per replica. Set it explicitly for a run, for example `768MB`. |
| `QUACK_MEM_CAP` | `1g` | Container memory cap per replica. Keep it above `QUACK_MEMORY_LIMIT`, and keep the replicas' total inside what Docker has free. |
| `BENCH_CLIENT_MEM` | `2g` | Memory cap for each client container. |
| `COMPOSE_PROJECT_NAME` | `limnos-bench` | Compose project to run under. |

Credentials come from `deploy/compose/.env`, which `up` writes with random secrets if it is missing, as `make up` does. Clients take the server's address, token and CA file from the replica they connect to.

## Run it

Run these from the repository root. Start the stack and load the synthetic table (20 million rows is about 375 MB of Parquet):

```bash
export QUACK_CPUS=3 QUACK_MEMORY_LIMIT=768MB QUACK_MEM_CAP=1g
```

```bash
python3 bench/bench.py up --replicas 1
```

```bash
python3 bench/bench.py load --rows 20000000
```

```bash
python3 bench/bench.py info
```

Heavy reads at 1, 4, 16 and 64 parallel sessions, each level running for at least 60 seconds. `--query cpu` (the default) is CPU-bound and light on memory. `--query spill` groups into 200,000 groups, and concurrent runs outgrow `memory_limit` and spill to disk. With `--replicas 2`, sessions are split evenly between the replicas, which all attach the same lake:

```bash
python3 bench/bench.py read --replicas 1
```

```bash
python3 bench/bench.py up --replicas 2 && python3 bench/bench.py read --replicas 2
```

Two concurrent writers, inserting and then updating, first into different tables and then into the same table. With two replicas each writer gets its own server. Failed commits are retried up to `--retries` times:

```bash
python3 bench/bench.py write --replicas 2
```

Open sessions on one server in steps of `--step`, up to `--max`, running a trivial query on all of them after each step. It stops at the first error. At about 10 MB per session, the client cap `BENCH_CLIENT_MEM` may set the ceiling before the server does:

```bash
python3 bench/bench.py sessions --step 32 --max 128
```

## The suite

TPC-H and the dashboard mix are the fixed suite: run them before and after a change, with the same settings, and compare the JSON.

Load TPC-H into `lake.tpch` at scale factor `--sf` (default 1, about 6 million `lineitem` rows). The Quack servers can't install extensions, so the client generates the data with DuckDB's `tpch` extension (downloaded into the client container) and pushes each table through the server in one statement:

```bash
python3 bench/bench.py tpch-load --sf 1
```

`--layout sorted` then rebuilds `lineitem` and `orders` on the server, partitioned by year of their date (`l_shipdate`, `o_orderdate`) and sorted by it, as dbt builds a model with `partitioned_by` and `sorted_by`, to measure what that layout changes. The default, `plain`, keeps them in generated order. At SF 1 the server needs more memory than the defaults give it: the load ran a server with `QUACK_MEM_CAP=1g` out of memory, and the sorted rebuild needs headroom over `memory_limit` (see [Partitioning and sort order](../docs/dbt.md#partitioning-and-sort-order)). `QUACK_MEM_CAP=4g QUACK_MEMORY_LIMIT=1GB` loads both layouts.

Run the 22 TPC-H queries on one session, one warm-up and then `--runs` timed runs each (default 20), reporting the median and p95 per query. With fewer than 20 runs it reports the slowest run (`max`) instead of p95:

```bash
python3 bench/bench.py tpch --runs 20
```

The dashboard mix needs the TPC-H tables. At each level of `--levels` (default 1, 8 and 32) that many sessions run short, selective queries for `--duration` seconds (default 30): point lookups of an order and a customer, one customer's orders by status, and small group-bys over the last one to four weeks of orders, with random keys and windows. It reports p50, p95 and p99 latency, throughput, and how long sessions took to open. This is the workload where per-query overhead (session setup, planning) dominates:

```bash
python3 bench/bench.py dashboard --levels 1,8,32
```

Each client container drives at most `--per-client` sessions (default 8), so one Python process's GIL doesn't cap throughput. Each client starts its clock once all its sessions are open: opening a session takes seconds, longer when many open at once.

## Results

`read`, `tpch` and `dashboard` write one JSON file per run to `bench/results/<mode>-<UTC time>.json` (gitignored), or to `--out`. Each holds:

| Field | Meaning |
|---|---|
| `mode`, `timestamp` | What ran, and when (UTC). |
| `commit`, `dirty` | `HEAD` (or `GITHUB_SHA`), and whether the checkout had uncommitted changes. |
| `server` | What replica 1 reports it runs with: `version`, `threads`, `memory_limit`, every setting whose name contains `cache`, and the number of replicas running. |
| `requested` | What the run asked for: `replicas`, `quack_cpus`, `quack_memory_limit`, `quack_mem_cap`, `client_mem`, and the CPUs Docker has. |
| `params` | The mode's options, such as `runs` or `duration`. |
| `results` | `tpch`: per query, `median_s`, `p95_s` (or `max_s` under 20 runs), `warmup_s` and every timed run. `dashboard` and `read`: per level, query and error counts, `p50_s`, `p95_s`, `p99_s`, `per_second`; `dashboard` adds the same per query kind (`by_query`) and session open times. |

The [Bench workflow](../.github/workflows/bench.yml) runs a small version nightly and on demand (TPC-H SF 0.1, dashboard at 1 and 8 sessions, on a shared runner) and uploads the JSON as the artifact `bench-<commit>`. Shared runners are noisy: compare runs against each other, not against numbers from another machine.

## Baseline

The Phase 0 baseline, recorded before the Quack servers were sized to their containers. It is the [Bench workflow](../.github/workflows/bench.yml) run on `master` at `812551f` ([run 48643195036](https://github.com/naaico-tech/limnos/actions/runs/48643195036), artifact `bench-812551ff349fc58b82b88c6552ea922771dd2c06`), on a shared `ubuntu-24.04` runner. Its server reported DuckDB v2.0.1, 2 threads, `memory_limit` 953.6 MiB and one replica, with the external file cache on and the HTTP and Parquet metadata caches off. Clients connect to the Quack server directly, so these numbers leave out the gateway.

TPC-H at SF 0.1, 20 timed runs per query after one warm-up:

| Measure | Value |
|---|---|
| Sum of the 22 query medians | 0.371 s |
| Fastest query | Q6, 8 ms median |
| Slowest queries | Q21 28 ms, Q9 27 ms, Q8 26 ms (medians) |
| p95 | within 1 to 4 ms of the median for every query |

Dashboard mix, 20 seconds per level:

| Sessions | Queries | Errors | p50 | p95 | p99 | Queries per second |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 3,443 | 0 | 5.4 ms | 9.2 ms | 11.3 ms | 172 |
| 8 | 4,167 | 0 | 37.2 ms | 61.4 ms | 71.2 ms | 208 |

From 1 to 8 sessions, throughput rises 21% while p50 grows about 7 times: one 2-CPU server is close to saturated at 8 sessions.

What it can't show:

- Gateway costs. [`docs/perf/phase0-profile.md`](../docs/perf/phase0-profile.md) measured about 25 ms of gateway overhead per short checked read (grant-check plan, `BEGIN` and `COMMIT` round trips) on a laptop. Watch `limnos_gateway_stage_seconds` for that.
- Scan speed. At SF 0.1 every TPC-H query takes 8 to 28 ms, so the suite mostly measures fixed per-query costs. Changes to memory and caching need a larger scale factor to show.
- One run's noise. Compare against several nightly runs, not this one alone.

### Compared with other systems

No other system has run this suite, and published benchmarks don't match it: audited TPC-H results start at SF 100 on large clusters, and ClickBench uses another dataset. The rows below other than Limnos's are typical small-query latencies as commonly reported, not measurements, and only show which class of system Limnos sits in.

| System | Typical small query | Why |
|---|---|---|
| DuckDB in-process | low single-digit ms at SF 0.1 | no network, no catalog database |
| **Limnos, Quack direct (above)** | **5 ms dashboard p50, 8 to 28 ms TPC-H** | TLS round trip, DuckLake catalog lookups in PostgreSQL, Parquet through S3 (cached) |
| Limnos through the gateway | about 25 ms more (laptop profile) | grant-check plan, transaction round trips |
| ClickHouse | single-digit ms | single-node execution, no scheduling step |
| Trino | about 100 ms and up | the coordinator plans and schedules tasks across workers |
| Spark SQL | hundreds of ms to seconds | job and stage scheduling |
| Snowflake, BigQuery | about 100 ms to over a second (less from their result caches) | compilation and cloud-service overhead |

- Short queries: each Limnos query runs on one server with no distribution step, so it avoids the start-up cost of distributed engines. Most of its 8 to 28 ms is overhead, not query work, and through the gateway the overhead is larger than the query.
- Large scans: distributed engines split one query across many machines; a Limnos query uses one server's threads. The gap shows only at scale factors well above 0.1.
- Concurrency: distributed warehouses add nodes or clusters as users grow. Limnos adds Quack replicas, but each query still runs on one server.

## Stop

Stop the stack and delete its volumes:

```bash
python3 bench/bench.py down
```

## Notes

- Replicas on one Docker host share its CPUs. Without a `QUACK_CPUS` quota, two replicas measure contention on one machine, not scale-out.
- Apart from the [baseline](#baseline), measured numbers are not kept in the repository.
- Clients set `ca_cert_file` with `SET GLOBAL`, as the gateway does. A session-level `SET` reaches only the first HTTP connection, so an upload past one row group or a large result fails TLS verification.
- `read` reports `median_s` interpolated, as it did before the suite was added; `p95_s` and `p99_s` are nearest-rank.
