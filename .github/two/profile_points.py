"""profile_points.py after=RED: where the time of a question goes. 300,000 points, the newest 10,000 are asked for."""
import json, subprocess, time
from series import FIRST, PROGRAMS, SECOND, Server, rows

POINTS, ASKED = 300_000, 10_000
LOW = FIRST + (POINTS - ASKED) * SECOND
WHERE = f"FROM people WHERE metric = 'people_visible' AND tags.instance_id = 'one' AND timestamp >= {LOW}"
QUESTIONS = {
    "rows": f"SELECT timestamp AS ts, value AS people, tags {WHERE} ORDER BY timestamp DESC LIMIT 12000",
    "rows, few": f"SELECT timestamp AS ts, value AS people, tags {WHERE} ORDER BY timestamp DESC LIMIT 10",
    "rows, no tag": f"SELECT value AS n FROM people WHERE timestamp >= {LOW}",
    "count": f"SELECT COUNT(*) AS n {WHERE}",
    "average": f"SELECT AVG(value) AS n FROM people WHERE timestamp >= {LOW}",
}


def ask(server, sql):
    began = time.time()
    status, text = server.send("/query", {"query": sql})
    if status != 200:
        raise SystemExit(f"{status} {sql}: {text[:500]}")
    return (time.time() - began) * 1000


for name, red in PROGRAMS.items():
    server = Server(red, name)
    server.must("SET CONFIG runtime.result_cache.enabled = false")
    server.must("CREATE TIMESERIES people")
    for first in range(0, POINTS, 2000):
        server.must(rows(range(first, first + 2000), 10))
    for state in ("as written", "saved", "opened again"):
        if state == "saved":
            assert server.send("/checkpoint", {})[0] == 200
        if state == "opened again":
            server.stop()
            server.start()
        for question, sql in QUESTIONS.items():
            times = [ask(server, sql) for _ in range(4)]
            print("TIME", name, state, question, [round(t, 1) for t in times], flush=True)
            if question in ("rows, few", "average"):
                data = f"{name}.data"
                perf = subprocess.Popen(["sudo", "perf", "record", "-q", "-F", "999", "-g", "--call-graph", "dwarf,16384", "-p", str(server.process.pid), "-o", data, "--", "sleep", "4"], stderr=subprocess.DEVNULL)
                end = time.time() + 4
                while time.time() < end:
                    ask(server, sql)
                perf.wait()
                for options in (["--no-children", "-g", "none"], ["--children", "-g", "none"]):
                    out = subprocess.run(["sudo", "perf", "report", "--stdio", "-i", data, "--percent-limit", "1.2", *options], capture_output=True, text=True).stdout
                    print("PROFILE", name, state, question, options[0])
                    print("\n".join(line[:210] for line in out.splitlines() if line.strip() and not line.startswith("#"))[:9000], flush=True)
    server.stop()
print("END")
