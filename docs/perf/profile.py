"""Phase 0 profile of one Limnos statement. See phase0-profile.md for how it was run.

Runs in a client container from the Quack image, next to a bench stack (bench/bench.py up + load):

  quack   - through a Quack connection, as the gateway does: EXPLAIN ANALYZE on the server three runs in a
            row (total time and HTTP stats, the first run cold), then the round trips of a checked read
            (CONNECT, BEGIN TRANSACTION, json_serialize_plan, the query, COMMIT, DISCONNECT).
  direct  - an unlocked DuckDB attached straight to the lake (same version and extensions as the server),
            with detailed profiling: planner and optimizer time against execution, and read operations
            and bytes, cold and repeated.

Between steps it writes a marker statement into the PostgreSQL log, so the catalog queries each step
sends can be counted from `docker logs` (see count_pg.py). Prints one JSON object.
"""
import json
import os
import re
import statistics
import sys
import time

import duckdb

TABLE = "lake.main.bench_events"
QUERIES = {
    "short": f"SELECT id, k, v, s FROM {TABLE} WHERE id = 1234567",
    "heavy": f"SELECT s, count(*) AS n, sum(v * w) AS sv, max(md5(id::VARCHAR || s)) AS mx "
             f"FROM {TABLE} GROUP BY s ORDER BY sv DESC LIMIT 10",  # bench/client.py's cpu query
    "transfer": f"SELECT id, v, s FROM {TABLE} LIMIT 1000000",  # one million rows back to the client
}
RUNS = {"short": 30, "heavy": 7, "transfer": 3}
env = os.environ


def q(v):
    return "'" + v.replace("'", "''") + "'"


marker_con = None


def mark(label):
    """Leave a line in the PostgreSQL log that count_pg.py splits on."""
    global marker_con
    if marker_con is None:
        marker_con = duckdb.connect()
        marker_con.execute("LOAD postgres")
        marker_con.execute(f"ATTACH {q(env['PG_DSN'])} AS pg (TYPE postgres)")
    marker_con.execute(f"CALL postgres_execute('pg', {q(f'SELECT 1 /* MARK {label} */')})")


def timed(con, sql, fetch=False):
    t0 = time.perf_counter()
    try:
        r = con.execute(sql)
        rows = r.fetchall() if fetch else None
    except Exception as e:
        raise RuntimeError(f"{sql[:80]}: {e}") from None
    return (time.perf_counter() - t0) * 1000, rows


def http_stats(text):
    def num(label):
        m = re.search(label + r":\s*([\d.]+)\s*(\w+)?", text)
        if not m:
            return None
        n, unit = float(m.group(1)), (m.group(2) or "")
        return n * {"bytes": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3}.get(unit, 1)
    total = re.search(r"Total Time:\s*([\d.]+)s", text)
    return dict(total_ms=round(float(total.group(1)) * 1000, 1) if total else None,
                http_in_bytes=num(r"\bin"), gets=num("#GET"), heads=num("#HEAD"))


def quack(_):
    con = duckdb.connect(config={"threads": 1})
    con.execute(f"SET GLOBAL ca_cert_file = {q(env['QUACK_CA_FILE'])}")
    t_attach, _ = timed(con, f"ATTACH {q(env['QUACK_URI'])} AS s (TOKEN {q(env['QUACK_TOKEN'])})")
    out = {"attach_ms": round(t_attach, 1)}

    # EXPLAIN ANALYZE first, so its first run is the server's first read of the file (cold).
    out["explain_analyze"] = {}
    for name, sql in QUERIES.items():
        timed(con, "CONNECT s")
        runs = []
        for i in range(3):
            mark(f"explain {name} {i}")
            ms, rows = timed(con, "EXPLAIN ANALYZE " + sql, fetch=True)
            runs.append(dict(http_stats("\n".join(str(c) for r in rows for c in r)), wall_ms=round(ms, 1)))
        mark(f"explain {name} end")
        timed(con, "DISCONNECT")
        out["explain_analyze"][name] = runs

    # Round trips of a checked read, as gateway/main.go session runs them.
    out["round_trips"] = {}
    for name, sql in QUERIES.items():
        steps = {k: [] for k in ("connect", "begin", "plan", "query", "commit", "select1", "disconnect")}
        plan_bytes = rows_back = 0
        for i in range(RUNS[name]):
            if i == 1:
                mark(f"checked {name}")
            for step, stmt, fetch in (("connect", "CONNECT s", False), ("begin", "BEGIN TRANSACTION", False),
                                      ("plan", f"SELECT json_serialize_plan({q(sql)})::VARCHAR", True),
                                      ("query", sql, True), ("commit", "COMMIT", False),
                                      ("select1", "SELECT 1", True), ("disconnect", "DISCONNECT", False)):
                ms, rows = timed(con, stmt, fetch)
                steps[step].append(ms)
                if step == "plan":
                    plan_bytes = len(rows[0][0])
                if step == "query":
                    rows_back = len(rows)
            if i == 1:
                mark(f"checked {name} end")
        out["round_trips"][name] = dict(
            runs=RUNS[name], plan_json_bytes=plan_bytes, rows=rows_back,
            median_ms={k: round(statistics.median(v[1:] or v), 2) for k, v in steps.items()},  # run 1 warms up
            first_ms={k: round(v[0], 2) for k, v in steps.items()})
    return out


def profile(con, sql):
    con.execute("PRAGMA enable_profiling = 'json'")
    con.execute("PRAGMA profiling_mode = 'detailed'")
    con.execute("SET profiling_output = '/tmp/profile.json'")
    t0 = time.perf_counter()
    con.execute(sql).fetchall()
    wall = (time.perf_counter() - t0) * 1000
    con.execute("PRAGMA disable_profiling")
    with open("/tmp/profile.json") as f:
        p = json.load(f)
    def ms(seconds):
        return round(seconds * 1000, 2)

    planner, physical, query = p["planner"]["total_time"], p["physical_planner"]["total_time"], p["query"]["total_time"]
    optimizer = sum(v for v in p["optimizer"].values() if isinstance(v, (int, float)))
    return dict(wall_ms=round(wall, 1), binding_ms=ms(p["planner"]["binding_time"]), planner_ms=ms(planner),
                optimizer_ms=ms(optimizer), physical_planner_ms=ms(physical), query_total_ms=ms(query),
                cpu_ms=ms(p["query"]["cpu_time"]), blocked_thread_ms=ms(p["system"]["blocked_thread_time"]),
                read_ops=p["io"]["total_read_operations"], bytes_read=p["io"]["total_bytes_read"],
                read_time_ms=ms(p["io"]["total_read_time"]),
                row_groups=f'{p["query"]["total_row_groups_scanned"]}/{p["query"]["total_row_groups_to_scan"]}')


def direct(args):
    threads = int(args[0]) if args else 3
    con = duckdb.connect(config={"threads": threads, "memory_limit": "768MB"})
    con.execute("LOAD ducklake; LOAD httpfs; LOAD postgres")
    con.execute(f"CREATE SECRET lake_s3 (TYPE s3, KEY_ID {q(env['S3_ACCESS_KEY'])}, "
                f"SECRET {q(env['S3_SECRET_KEY'])}, ENDPOINT {q(env['S3_ENDPOINT'])}, URL_STYLE 'path', "
                f"USE_SSL false, REGION 'us-east-1')")
    mark("direct attach")
    t_attach, _ = timed(con, f"ATTACH {q('ducklake:postgres:' + env['PG_DSN'])} AS lake "
                             f"(DATA_PATH {q('s3://' + env['LAKE_BUCKET'] + '/data/')})")
    mark("direct attach end")
    out = {"threads": threads, "attach_ms": round(t_attach, 1), "queries": {}}
    for name, sql in QUERIES.items():
        runs = []
        for i in range(3):
            mark(f"direct {name} {i}")
            runs.append(profile(con, sql))
        mark(f"direct {name} end")
        plan = [timed(con, f"SELECT json_serialize_plan({q(sql)})::VARCHAR", fetch=True)[0] for _ in range(5)]
        out["queries"][name] = dict(runs=runs, json_serialize_plan_ms=round(statistics.median(plan), 2))
    return out


if __name__ == "__main__":
    print(json.dumps({"quack": quack, "direct": direct}[sys.argv[1]](sys.argv[2:])))
