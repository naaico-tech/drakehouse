"""Benchmark client. bench.py runs it in its own container, connected to one Quack replica the way the
gateway connects (QUACK_URI, QUACK_CA_FILE). Each mode prints one JSON object on stdout.
Every session is its own client DuckDB instance holding one Quack connection.
"""
import argparse
import json
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import duckdb

TOKEN = os.environ["QUACK_TOKEN"]
URI = os.environ.get("QUACK_URI", "quack:localhost")
CA = os.environ.get("QUACK_CA_FILE")  # set when the server speaks TLS
TABLE = "lake.main.bench_events"
QUERIES = {
    # CPU-bound: an md5 per row into 5000 groups. Little memory, so it measures cores.
    "cpu": f"SELECT s, count(*) AS n, sum(v * w) AS sv, max(md5(id::VARCHAR || s)) AS mx "
           f"FROM {TABLE} GROUP BY s ORDER BY sv DESC LIMIT 10",
    # Memory-bound: 200000 groups. Concurrent runs outgrow memory_limit and spill to temp_directory.
    "spill": f"SELECT k % 200000 AS g, count(*) AS n, sum(v) AS sv, avg(w) AS aw, max(s) AS ms "
             f"FROM {TABLE} GROUP BY g ORDER BY sv DESC LIMIT 10",
}


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def set_ca(con):
    # GLOBAL, as the gateway sets it: a session-level setting reaches only the first HTTP connection, and a
    # transfer that opens more (an upload past one row group, a large result) fails TLS verification.
    con.execute(f"SET GLOBAL ca_cert_file = {quote(CA)}")


def session():
    con = duckdb.connect(config={"threads": 1})  # the client only receives results
    if CA:
        set_ca(con)
    con.execute(f"ATTACH {quote(URI)} AS s (TOKEN {quote(TOKEN)})")
    con.execute("CONNECT s")
    return con


def first_line(e):
    return str(e).strip().splitlines()[0][:200]


def info(_):
    con = session()
    threads, mem, version = con.execute(
        "SELECT current_setting('threads'), current_setting('memory_limit'), version()").fetchone()
    rows = con.execute(f"SELECT count(*) FROM {TABLE}").fetchone()[0]
    files, size = con.execute(
        "SELECT count(*), sum(data_file_size_bytes) FROM ducklake_list_files('lake', 'bench_events')").fetchone()
    return dict(threads=threads, memory_limit=mem, version=version, rows=rows, files=files, bytes=int(size))


def server(_):
    """What the server runs with, as it reports it: the results JSON records this, not the requested settings."""
    con = session()
    version, threads, mem = con.execute(
        "SELECT version(), current_setting('threads'), current_setting('memory_limit')").fetchone()
    caches = dict(con.execute("SELECT name, value FROM duckdb_settings() WHERE name LIKE '%cache%' ORDER BY name")
                  .fetchall())
    return dict(version=version, threads=threads, memory_limit=mem, caches=caches)


def sql(args):
    session().execute(args.sql)
    return {"ok": True}


def wait_until(t):
    time.sleep(max(0.0, t - time.time()))


def timed_loop(args, pick, schema=None):
    """Each session runs pick()'s (name, sql) from start_at (or once all are open, if later) until duration has
    passed, or until its first error.
    Returns raw timings as (start, seconds, error, name)."""
    def connect(_):
        t0 = time.time()
        con = session()
        if schema:
            con.execute(f"USE {schema}")
        return con, time.time() - t0

    with ThreadPoolExecutor(max_workers=16) as pool:  # connect before the clock starts
        cons, connect_s = zip(*pool.map(connect, range(args.sessions)))
    late_s = max(0.0, time.time() - args.start_at)  # > 0: the sessions took longer to open than bench.py allowed
    begin = args.start_at + late_s  # so every session gets the full duration
    out, lock = [], threading.Lock()

    def worker(con):
        wait_until(begin)
        while True:
            name, stmt = pick()
            t0 = time.time()
            try:
                con.execute(stmt).fetchall()
                err = None
            except Exception as e:
                err = first_line(e)
            t1 = time.time()
            with lock:
                out.append((t0, t1 - t0, err, name))
            if err or t1 >= begin + args.duration:
                return

    threads = [threading.Thread(target=worker, args=(c,)) for c in cons]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return {"queries": out, "connect_s": connect_s, "late_s": late_s}


def read(args):
    return timed_loop(args, lambda: (args.query, QUERIES[args.query]))


def tpch_local(path=":memory:", **config):
    """An unlocked client DuckDB with the tpch extension (downloaded here: the Quack image doesn't carry it)."""
    loc = duckdb.connect(path, config=config)
    loc.execute("SET enable_progress_bar = false; INSTALL tpch; LOAD tpch")
    return loc


# --layout sorted: the large tables' DuckLake partitioning and sort order, as a dbt model would set them with
# partitioned_by and sorted_by (see docs/dbt.md).
SORTED = {"lineitem": ("year(l_shipdate)", "l_shipdate"), "orders": ("year(o_orderdate)", "o_orderdate")}


def tpch_load(args):
    """Generate TPC-H locally, then push each table into the lake through the Quack server."""
    loc = tpch_local("/tmp/tpch.duckdb")  # on disk: SF 1 doesn't fit the client's memory cap
    t0 = time.time()
    loc.execute(f"CALL dbgen(sf = {args.sf})")
    times = {"dbgen": round(time.time() - t0, 1)}
    if CA:
        set_ca(loc)
    loc.execute(f"ATTACH {quote(URI)} AS s (TOKEN {quote(TOKEN)})")
    loc.execute("CREATE SCHEMA IF NOT EXISTS s.lake.tpch")
    for (t,) in loc.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = 'tpch'").fetchall():
        t0 = time.time()
        loc.execute(f"CREATE OR REPLACE TABLE s.lake.tpch.{t} AS SELECT * FROM tpch.main.{t}")
        times[t] = round(time.time() - t0, 1)
    if args.layout == "sorted":
        # Rebuilt on the server, as dbt-duckdb builds a model with partitioned_by and sorted_by.
        con = session()
        for t, (part, sort) in SORTED.items():
            t0 = time.time()
            con.execute(f"CREATE OR REPLACE TABLE lake.tpch.{t}__sorted AS SELECT * FROM lake.tpch.{t} LIMIT 0")
            con.execute(f"ALTER TABLE lake.tpch.{t}__sorted SET PARTITIONED BY ({part})")
            con.execute(f"ALTER TABLE lake.tpch.{t}__sorted SET SORTED BY ({sort})")
            con.execute(f"INSERT INTO lake.tpch.{t}__sorted SELECT * FROM lake.tpch.{t}")
            con.execute(f"DROP TABLE lake.tpch.{t}")
            con.execute(f"ALTER TABLE lake.tpch.{t}__sorted RENAME TO {t}")
            times[f"{t}_sorted"] = round(time.time() - t0, 1)
    return times


def tpch(args):
    """Run the 22 TPC-H queries in order, args.runs times each after one warm-up run."""
    queries = tpch_local().execute("SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr").fetchall()
    con = session()
    con.execute("USE lake.tpch")
    out = {}
    for nr, stmt in queries:
        times = []
        for _ in range(args.runs + 1):
            t0 = time.time()
            try:
                con.execute(stmt).fetchall()
            except Exception as e:
                out[nr] = {"error": first_line(e)}
                break
            times.append(time.time() - t0)
        else:
            out[nr] = {"warmup": times[0], "times": times[1:]}
    return out


# Short, selective queries a dashboard sends: point lookups and small group-bys over the last weeks of orders.
# TPC-H order dates run to 1998-08-02. Keys and windows are drawn at random per query.
DASHBOARD = {
    "order_by_key": lambda n: f"SELECT * FROM orders WHERE o_orderkey = "
                            f"{random.randrange(n['orders'] // 8) * 32 + random.randint(1, 8)}",  # keys 1-8 of every 32
    "customer_by_key": lambda n: f"SELECT * FROM customer WHERE c_custkey = {random.randrange(1, n['customer'])}",
    "customer_orders": lambda n: f"SELECT o_orderstatus, count(*), sum(o_totalprice) FROM orders "
                                 f"WHERE o_custkey = {random.randrange(1, n['customer'])} GROUP BY o_orderstatus",
    "recent_by_priority": lambda n: f"SELECT o_orderpriority, count(*), sum(o_totalprice) FROM orders "
                                    f"WHERE o_orderdate >= DATE '1998-08-02' - INTERVAL {random.randrange(7, 31)} DAY "
                                    f"GROUP BY o_orderpriority ORDER BY o_orderpriority",
    "recent_daily": lambda n: f"SELECT o_orderdate, count(*), sum(o_totalprice) FROM orders "
                              f"WHERE o_orderdate >= DATE '1998-08-02' - INTERVAL {random.randrange(7, 31)} DAY "
                              f"GROUP BY o_orderdate ORDER BY o_orderdate",
}


def dashboard(args):
    con = session()
    n = dict(zip(("orders", "customer"), con.execute(
        "SELECT (SELECT count(*) FROM lake.tpch.orders), (SELECT count(*) FROM lake.tpch.customer)").fetchone()))
    names = sorted(DASHBOARD)

    def pick():
        name = random.choice(names)
        return name, DASHBOARD[name](n)
    return timed_loop(args, pick, schema="lake.tpch")


def write(args):
    """Commit args.commits statements to one table, retrying failed commits up to args.retries times."""
    con = session()
    wait_until(args.start_at)
    commits, attempts, errors, failed, latencies = 0, 0, {}, 0, []
    for i in range(args.commits):
        if args.op == "insert":
            stmt = (f"INSERT INTO lake.main.{args.table} "
                    f"SELECT {args.writer} AS writer, {i} AS batch, range AS id, random() AS v FROM range(10000)")
        else:  # every writer updates the same rows, so same-table updates must collide
            stmt = f"UPDATE lake.main.{args.table} SET v = v + 1 WHERE id % 10 = {i % 10}"
        t0 = time.time()
        for _ in range(args.retries + 1):
            attempts += 1
            try:
                con.execute(stmt)
                commits += 1
                break
            except Exception as e:
                msg = first_line(e)
                errors[msg] = errors.get(msg, 0) + 1
        else:
            failed += 1
        latencies.append(time.time() - t0)
    return dict(commits=commits, attempts=attempts, failed=failed, errors=errors, latencies=latencies)


def sessions(args):
    """Open sessions in steps and run a trivial query on all of them at once after each step."""
    held, steps = [], []
    pool = ThreadPoolExecutor(max_workers=64)
    while len(held) < args.max:
        t0 = time.time()
        opened = list(pool.map(lambda _: attempt(session), range(min(args.step, args.max - len(held)))))
        held += [c for c in opened if not isinstance(c, str)]
        open_errors = [c for c in opened if isinstance(c, str)]
        results = list(pool.map(lambda c: attempt(lambda: c.execute("SELECT 42").fetchone()), held))
        query_errors = [r for r in results if isinstance(r, str)]
        steps.append(dict(sessions=len(held), open_errors=len(open_errors), query_errors=len(query_errors),
                          seconds=round(time.time() - t0, 2), first_error=(open_errors + query_errors or [None])[0],
                          client_rss_mb=rss_mb()))
        if open_errors or query_errors:
            break
    return {"steps": steps}


def attempt(fn):
    """Return fn()'s result, or the first line of its error as a string."""
    try:
        return fn()
    except Exception as e:
        return first_line(e)


def rss_mb():
    with open("/proc/self/status") as f:
        return next(int(line.split()[1]) // 1024 for line in f if line.startswith("VmRSS"))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["info", "server", "sql", "read", "write", "sessions", "tpch_load", "tpch", "dashboard"])
    p.add_argument("--sf", type=float, default=1)
    p.add_argument("--layout", choices=["plain", "sorted"], default="plain")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--sql")
    p.add_argument("--query", choices=list(QUERIES), default="cpu")
    p.add_argument("--sessions", type=int, default=1)
    p.add_argument("--duration", type=float, default=60)
    p.add_argument("--start-at", type=float, default=0)
    p.add_argument("--table")
    p.add_argument("--op", choices=["insert", "update"], default="insert")
    p.add_argument("--writer", type=int, default=1)
    p.add_argument("--commits", type=int, default=20)
    p.add_argument("--retries", type=int, default=10)
    p.add_argument("--step", type=int, default=64)
    p.add_argument("--max", type=int, default=1024)
    a = p.parse_args()
    print(json.dumps(globals()[a.mode](a)))
