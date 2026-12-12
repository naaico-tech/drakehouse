"""Client half of `make drain-test` (deploy/compose/drain-test.sh), run in the gateway-smoke image.

Starts slow statements on every slot of both Quack servers, prints "running" (the script then stops
quack-1), and keeps running short statements until the slow ones end. The exit code is the number
of statements that failed: none should, as quack-1 finishes what it runs and the gateway sends the
rest to quack-0.
"""
import os
import threading
import time

import adbc_driver_flightsql.dbapi as flightsql
from adbc_driver_flightsql import DatabaseOptions

SLOTS = 8  # MAX_CONCURRENT_QUERIES (4) on each of the two Quack servers
auth = {DatabaseOptions.AUTHORIZATION_HEADER.value: f"Bearer {os.environ['GATEWAY_ADMIN_TOKEN']}"}


def query(sql):
    with flightsql.connect(os.environ.get("GATEWAY_URI", "grpc://gateway:31337"), db_kwargs=auth) as c, c.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


failed = []


def run(sql):
    try:
        query(sql)
    except Exception as e:  # counted, not raised: every failure is the test's result
        failed.append(f"{sql[:40]}: {str(e).splitlines()[0][:200]}")


def together(sql):
    threads = [threading.Thread(target=run, args=(sql,)) for _ in range(SLOTS)]
    for th in threads:
        th.start()
    return threads


# Sized to take about 20 s with every slot busy, timed the same way.
t = time.monotonic()
for th in together("SELECT max(hash(i)) FROM range(100000000) t(i)"):
    th.join()
rows = int(100_000_000 * 20 / (time.monotonic() - t))
started = time.monotonic()
threads = together(f"SELECT max(hash(i)) FROM range({rows}) t(i)")
time.sleep(2)
if not all(th.is_alive() for th in threads) or failed:
    raise SystemExit(f"the slow statements ended within 2 s, before quack-1 was stopped: {failed}")
print("running", flush=True)
short = 0
while any(th.is_alive() for th in threads):
    run("SELECT 42")
    short += 1
    time.sleep(0.5)
print(f"{SLOTS} slow statements of {rows} rows ({time.monotonic() - started:.0f} s) and {short} short ones; "
      f"{len(failed)} failed", flush=True)
for f in failed:
    print("FAIL ", f, flush=True)
raise SystemExit(len(failed))
