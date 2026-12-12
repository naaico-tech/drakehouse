# Phase 0 profile: where the time goes in one statement

Measured on 2026-12-10, at commit `9552e34`, to decide which Phase 2 and Phase 3 optimisations come first. It covers one short query and one heavy query, plus a one-million-row result for transfer cost. Nothing in the product was changed. The scripts are [`profile.py`](profile.py) and [`count_pg.py`](count_pg.py).

## The three findings that matter

1. **For a short read, the gateway's checked-read protocol costs about as much as the query.** A checked point lookup takes about 58 ms through the Quack connection. About 25 ms of that (43 %) is session setup (BEGIN 4 ms, COMMIT 7–9 ms) and the grant-check `json_serialize_plan` (14 ms, a second full bind). The query itself takes 33 ms. The floor is set by Quack round trips (`SELECT 1` takes 4–5 ms), not by PostgreSQL: the whole statement costs 7–8 catalog queries and 2–3 ms of PostgreSQL time, and the grant-check plan adds none, because it runs in the same transaction and DuckLake snapshot as the query. CONNECT and DISCONNECT are local (0.2 ms each), so a checked read makes four server round trips, not six. **Phase 2 should first cut round trips and the second bind**: fold BEGIN into the next statement, cache the grant decision per login, statement text and snapshot, or check the plan the query itself is bound with. Faster catalog lookups would gain little.
2. **Repeated reads already skip S3, as long as the table fits in `memory_limit`.** DuckDB's external file cache (on by default) served every repeated run with 0 GETs and 0 HEADs, and its contents are shared by every session on the server. A cold heavy run made 329 GETs for 351 MiB and took 7.1 s, against 2.1–3.5 s warm. But the cache lives in the buffer pool. At the shipped default `memory_limit` of 256MB (Compose and Helm), the same 375 MB table was read from S3 again on **every** run (276–341 GETs, 284–355 MiB per run). After the heavy query, even the short query had to fetch from S3 again. **Size `memory_limit` to the hot data, or evaluate `external_file_cache_spill`, before building a Parquet metadata or file cache.** The cold penalty measured here is small only because the S3 server is a local container.
3. **`threads` matches the CPU quota in Compose. Helm sets no quota, and whether that hurts is not yet measured.** Measured: DuckDB reads the cgroup's `cpu.max` and rounds up, so `QUACK_CPUS=3` gives 3 threads, 1.5 gives 2 and 2.5 gives 3. With no quota it uses every core (8 here). The Helm chart requests 250m CPU and sets no CPU limit, so each Quack pod should start one thread per node core (this was read from the chart, not run). That is not harmful by itself: with no limit, a pod can burst onto idle cores, and the heavy query does use its cores (warm CPU time was 2.6–2.7× wall time at 3 threads), so a single thread would be wrong too. Whether more threads than requested CPUs hurt depends on how contended the node is. **Measure heavy queries on a contended node with and without a CPU limit, or set an explicit CPU limit so `threads` follows it.** For the heavy query, gateway overhead is under 3 % (90 ms of 3.7 s), so CPU sizing is what moves its latency.

## Setup

| | |
|---|---|
| Host | Apple M1 Pro, Docker Desktop 28.5.1, 8 CPUs and 7.7 GiB for the Docker VM |
| Stack | `bench/bench.py up --replicas 1` with `COMPOSE_PROJECT_NAME=limnos-profile`, `QUACK_CPUS=3`, `QUACK_MEMORY_LIMIT=768MB`, `QUACK_MEM_CAP=1g`. DuckDB v2.0.1 on the Quack server and in the clients, PostgreSQL 17.12, RustFS for S3, all on one Docker network |
| Data | `bench/bench.py load --rows 20000000`: `lake.main.bench_events`, 20 M rows in **one** 375 MB Parquet file |
| Client | A container from the Quack image, connected over TLS to the replica the way the gateway is (`SET GLOBAL ca_cert_file`, `ATTACH ... (TOKEN ...)`, then CONNECT per statement) |
| Noise | The Docker VM ran 37 containers from other projects, including another bench stack. Their load came in bursts, so warm heavy-query times varied about 2× between runs. Every number below is from two full runs (run 2 is the quieter one), medians over the warm runs. Because of this, the doc is a profile of where the time goes, not a performance baseline. The baseline comes from the benchmark suite in #20, run on master |

Queries:

- **short**: `SELECT id, k, v, s FROM lake.main.bench_events WHERE id = 1234567` (one row).
- **heavy**: bench/client.py's `cpu` query: an md5 per row over 20 M rows into 5000 groups, top 10.
- **transfer**: `SELECT id, v, s FROM lake.main.bench_events LIMIT 1000000`, a million rows back to the client.

## Breakdown per query

Stages of one checked (non-admin) read, as `gateway/main.go` `session` and `gateway/access.go` `allow` run it. The milliseconds are client-side medians from run 2 (29 warm runs of short, 6 of heavy), with run 1 in brackets. Execution plan and scan cannot be timed separately through Quack, because the server's profiling settings are locked. They are split using the planner timings of an unlocked DuckDB of the same version (see Planning cost).

### short

| Stage | ms | How it was measured |
|---|---|---|
| Session setup: CONNECT, BEGIN TRANSACTION, COMMIT, DISCONNECT | 11.0 [13.7] | 0.15 + 3.96 + 6.58 + 0.23 [0.22 + 4.21 + 9.01 + 0.23] |
| Grant-check plan: `json_serialize_plan`, 3.9 KB of JSON back | 14.2 [14.5] | timed round trip |
| Execution plan: bind and optimize, inside the query | ~10–32 | about 10 derived (grant-check plan minus one round trip). 15–32 on the unlocked instance (warm planner + optimizer, on a noisier host) |
| Scan and execute | ~14–19 | query (33.1 [43.9]) minus one round trip, minus 10–15 of planning. The server's EXPLAIN ANALYZE total, warm, was 28–32 ms [57–64] including planning, which leaves no room for the top of the unlocked range (32 ms of planning) on the server |
| Result transfer (1 row) and round trip | ~4 | `SELECT 1` on the same connection: 4.0 [5.0] |
| **Total checked read** | **58.3 [72.1]** | gateway overhead (setup + grant check) is 43 % [39 %] |

### heavy

| Stage | ms | How it was measured |
|---|---|---|
| Session setup | 38.2 [24.4] | 0.72 + 5.75 + 31.07 + 0.63. COMMIT after the heavy query took 20–38 ms, against 7–9 ms after the short one |
| Grant-check plan: 7.2 KB of JSON | 51.9 [29.8] | timed round trip |
| Execution plan | ~40 | unlocked instance, warm minimum: planner 15 + optimizer 26 (noisy, up to 450 + 55) |
| Scan and aggregate | ~3,596 [~6,777] | query (3,647 [6,823]) minus planning and one round trip. The server's EXPLAIN ANALYZE, warm: 2,130–3,510 [5,660–10,020] |
| Result transfer (10 rows) and round trip | ~11 [6] | `SELECT 1` on the same connection |
| **Total checked read** | **3,737 [6,877]** | gateway overhead is 2.4 % [0.8 %] |
| Cold first run (the server's first read of the file) | 7,050 [9,260] on the server | 329 GETs, 351 MiB from S3 |

### transfer (1 M rows, 3 columns)

| Stage | ms (median, min–max of 5) |
|---|---|
| Server execution: the same query wrapped in `count(*)`, `sum`, so one row comes back | 353 (281–932) |
| Through Quack into a table in the client's DuckDB (no Python objects) | 736 (632–1,051), so about 380 ms of shipping |
| Through Quack with Python `fetchall` | 1,942 (1,052–9,046) |
| Python `fetchall` of the same million rows from a local table (the harness's own cost) | 438 (311–679) |
| Checked-read round trips: query step | 2,442 [6,357]. Setup and grant check 34 ms |

Quack sends results in pages (`quack_cache_max_rows = 100000`), so a million rows take about ten fetches. The gateway's Go driver and its Arrow Flight conversion were not measured.

## Raw numbers

### 1. Round trips through one Quack connection (ms, medians)

| Step | short r1 | short r2 | heavy r1 | heavy r2 | transfer r1 | transfer r2 |
|---|---|---|---|---|---|---|
| CONNECT | 0.22 | 0.15 | 0.48 | 0.72 | 1.07 | 1.08 |
| BEGIN TRANSACTION | 4.21 | 3.96 | 3.98 | 5.75 | 19.30 | 2.94 |
| `json_serialize_plan` | 14.52 | 14.24 | 29.79 | 51.86 | 83.59 | 15.68 |
| query | 43.92 | 33.11 | 6,823 | 3,647 | 6,357 | 2,442 |
| COMMIT | 9.01 | 6.58 | 19.56 | 31.07 | 87.88 | 13.92 |
| `SELECT 1` (baseline round trip) | 4.96 | 4.04 | 6.27 | 10.80 | 52.43 | 5.66 |
| DISCONNECT | 0.23 | 0.23 | 0.37 | 0.63 | 0.63 | 0.22 |
| plan JSON size | 3,904 B | | 7,240 B | | 2,632 B | |

The client's first ATTACH to the server (TLS handshake and token check) took 1.0–3.6 s. The gateway pays this once per pool slot, not per statement.

### 2. Planning cost

`json_serialize_plan` medians (5 runs): 14 ms (short), 30–52 ms (heavy), 16–84 ms (transfer) through Quack; 11, 24–27 and 22–27 ms in the unlocked instance.

Detailed profiling in an unlocked DuckDB (3 threads, `--cpus 3`, `memory_limit` 768MB, attached straight to the lake), runs 1 (cold), 2 and 3:

| Query | run | planner (bind) ms | optimizer ms | physical plan ms | query total ms | CPU ms | read ops | bytes read |
|---|---|---|---|---|---|---|---|---|
| short | 1 | 207 | 45 | 0.03 | 459 | 379 | 3 | 2.3 MiB |
| short | 2 | 30 | 2.1 | 0.04 | 96 | 116 | 0 | 0 |
| short | 3 | 14 | 1.6 | 0.03 | 94 | 129 | 0 | 0 |
| heavy | 1 | 15 | 26 | 0.3 | 12,685 | 27,412 | 329 | 351 MiB |
| heavy | 2 | 456 | 55 | 13 | 5,773 | 15,059 | 0 | 0 |
| heavy | 3 | 72 | 30 | 12 | 6,787 | 18,462 | 0 | 0 |
| transfer | 1 | 45 | 512 | 1.6 | 5,820 | 7,219 | 0 | 0 |
| transfer | 2 | 353 | 149 | 5.8 | 1,987 | 1,653 | 0 | 0 |
| transfer | 3 | 10 | 14 | 0.1 | 1,784 | 2,035 | 0 | 0 |

The planner and optimizer outliers (several hundred ms) came with bursts of load from other containers. The quiet values are 10–30 ms for binding and 2–30 ms for optimizing. The first statement in a fresh instance spends about 200 ms binding, while it loads the DuckLake catalog. Planning is a small share of the heavy query and about a third of the short one, and the grant check pays it twice.

**DuckLake catalog queries in PostgreSQL**, counted from the statement log (`log_min_duration_statement = 0`) between marker statements. The marker connection and the server's 30-second connector refresh are left out:

| Scope | PostgreSQL statements | ms in PostgreSQL |
|---|---|---|
| One full checked read: BEGIN, plan, query, COMMIT (short / heavy / transfer) | 8 / 8 / 7 | 1.8–3.4 / 5.4–6.8 / 2.9–5.2 |
| One `EXPLAIN ANALYZE` alone, warm | 8 / 8 / 7 | 1.5–2.5 / 1.8–12 / 1.5–13.5 |
| The first statement after the server starts | 10–11 | 4–38 |
| A fresh instance: ATTACH, then its first short query | 16, then 26 | 91, then 72 |

The 7–8 statements all run on one pooled connection, in one `REPEATABLE READ` transaction: a pool check (`SELECT 1`), BEGIN, the snapshot lookup (`ducklake_snapshot`), then either the column-statistics lookup that prunes files for the filter (short) or the data-file list (heavy, transfer), then the read of the table's inlined data, COMMIT, a pool check and `DISCARD ALL`. A checked read costs the same as the query alone, so the grant-check plan reuses the transaction's snapshot and adds no catalog queries.

### 3. S3 reads

The server's EXPLAIN ANALYZE (HTTPFS HTTP Stats), runs 1, 2 and 3 in one session, right after a server restart. Run 1 is cold:

| `memory_limit` | Query | GETs | HEADs | bytes in | server total ms |
|---|---|---|---|---|---|
| 768MB | short | 3 / 0 / 0 | 0 | 2.2 MiB / 0 / 0 | 346 / 57 / 64 (r1), 204 / 28 / 32 (r2) |
| 768MB | heavy | 329 / 0 / 0 | 0 | 351 MiB / 0 / 0 | 9,260 / 10,020 / 5,660 (r1), 7,050 / 3,510 / 2,130 (r2) |
| 768MB | transfer (after heavy) | 0 / 0 / 0 | 0 | 0 | 3,440 / 4,290 / 730 (r1), 670 / 351 / 306 (r2) |
| 256MB (default) | heavy | 329 / 341 / 276 | 0 | 355 / 355 / 284 MiB | 5,250 / 4,490 / 3,620 |
| 256MB (default) | short (after heavy) | 2 / 0 / 0 | 0 | 2.0 MiB / 0 / 0 | 64 / 23 / 19 |

Relevant server settings: `enable_external_file_cache = true`, `external_file_cache_spill = false`, `validate_external_file_cache = VALIDATE_ALL` (no HEADs were seen anyway), `parquet_metadata_cache = false`, `enable_http_metadata_cache = false`, `http_keep_alive = true`. Repeated reads stayed at 0 GETs across sessions (new CONNECTs), so the cache belongs to the server process, not the session.

### 4. `threads` against the CPU quota

| Where | cgroup `cpu.max` | `os.cpu_count()` | DuckDB `threads` |
|---|---|---|---|
| Quack container, `QUACK_CPUS=3` | `300000 100000` | 8 | 3 |
| Same image, `--cpus 1.5` / `2.5` / `3` / `4` | quota | 8 | 2 / 3 / 3 / 4 |
| Same image, no quota | `max` | 8 | 8 |
| Helm chart (`deploy/helm/limnos/values.yaml`): request 250m, no CPU limit | `max` (expected) | node cores | node cores (expected, not run) |

## How it was run

```bash
export COMPOSE_PROJECT_NAME=limnos-profile QUACK_CPUS=3 QUACK_MEMORY_LIMIT=768MB QUACK_MEM_CAP=1g
python3 bench/bench.py up --replicas 1 && python3 bench/bench.py load --rows 20000000
```

PostgreSQL statement log, reloaded without a restart:

```bash
docker exec limnos-profile-postgres-1 sh -c 'psql -U "$POSTGRES_USER" -d ducklake -c "ALTER SYSTEM SET log_min_duration_statement = 0" -c "ALTER SYSTEM SET log_line_prefix = '"'"'%m [%p] '"'"'" -c "SELECT pg_reload_conf()"'
```

Restart the server for a cold file cache, then run `profile.py quack` in a container from the Quack image, on the stack's network, with `--add-host quack-0:<replica IP>`, `--volumes-from` the replica (for `/tls/ca.pem`), this folder mounted, and the replica's `QUACK_URI`, `QUACK_CA_FILE`, `QUACK_TOKEN`, `PG_DSN`, `S3_*` and `LAKE_BUCKET` in its environment. `profile.py direct 3` runs the same way with `--cpus 3`. Then:

```bash
docker logs --since <start> limnos-profile-postgres-1 2>&1 | python3 docs/perf/count_pg.py
```

## Not covered

- The gateway itself: Flight SQL handling, its PostgreSQL grant lookups, and the Go driver's result conversion to Arrow. The other session's gateway stage metrics should cover these.
- Remote S3. With RustFS on the same machine, a cold read costs seconds. Over a real network it would cost far more, which makes finding 2 more important, not less.
- Concurrency. Each statement here ran alone.
- `bench/client.py` sets `ca_cert_file` per session. With that, any result over 100,000 rows fails with a TLS verification error on the second page, and the client's Quack connection stays broken afterwards. The gateway sets it with `SET GLOBAL` and is not affected. `bench/` was left alone, as agreed; the bench-suite session has a note about it.
