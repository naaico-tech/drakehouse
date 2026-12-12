"""Count the PostgreSQL statements between profile.py's markers, read from `docker logs` of the
postgres container on stdin (log_min_duration_statement = 0, log_line_prefix = '%m [%p] ').
Left out: the marker connection's own statements, and the Quack server's 30-second connector refresh."""
import re
import sys
from collections import Counter, defaultdict

line_re = re.compile(r"^\S+ \S+ UTC \[(\d+)\] LOG:  duration: ([\d.]+) ms  (?:statement|execute [^:]*): (.*)")
raw = sys.stdin.readlines()
lines = [m.groups() for m in map(line_re.match, raw) if m]
# The refresh's own connection: its control.connectors query is logged as a parse line or an ERROR.
refresh_pids = set(re.findall(r"\[(\d+)\] [A-Z]+: .*control\.connectors", "".join(raw)))
sections, current, marker_pids = defaultdict(list), None, set()
for pid, ms, sql in lines:
    ms = float(ms)
    mk = re.search(r"/\* MARK (.*) \*/", sql)
    if mk:
        current = mk.group(1)
        marker_pids.add(pid)
        continue
    if current and not current.endswith(" end") and pid not in marker_pids | refresh_pids:
        sections[current].append((ms, sql))

for name, stmts in sections.items():
    kinds = Counter(re.sub(r"\s+", " ", s)[:90] for _, s in stmts)
    print(f"## {name}: {len(stmts)} statements, {sum(ms for ms, _ in stmts):.1f} ms in PostgreSQL")
    for k, n in kinds.most_common(15):
        print(f"  {n:4d}  {k}")
