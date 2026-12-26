"""outside.py before=RED after=RED: what a point outside the asked range costs. 10 sets of tags, the newest 10,000 points are asked for,
with 100,000 and with 500,000 points in the table: the difference is 400,000 points outside. In memory and after a restart."""
import json, os, subprocess, time
from series import FIRST, PROGRAMS, SECOND, Server, rows

ASKED = 10_000
WHERE = "FROM people WHERE metric = 'people_visible' AND tags.instance_id = 'one' AND timestamp >= "
QUESTIONS = {
    "newest rows with tags": "SELECT timestamp AS ts, value AS people, tags " + WHERE + "{low} ORDER BY timestamp DESC LIMIT 12000",
    "count": "SELECT COUNT(*) AS n " + WHERE + "{low}",
    "average": "SELECT AVG(value) AS n FROM people WHERE timestamp >= {low}",
}


def whole(value):
    """A number over 2^53 comes as {"$int": "..."}."""
    return int(next(iter(value.values()))) if isinstance(value, dict) else int(value)


def ask(server, sql):
    began = time.time()
    status, text = server.send("/query", {"query": sql})
    took = (time.time() - began) * 1000
    if status != 200:
        raise SystemExit(f"{status} {sql}: {text[:500]}")
    records = json.loads(text)["result"]["records"]
    return took, [r.get("values", r) for r in records]


def main():
    for name, red in PROGRAMS.items():
        print("PROGRAM", name, subprocess.run([red, "--version"], capture_output=True, text=True).stdout.strip(), flush=True)
    found, answers = {}, {}
    for turn, (name, red) in enumerate(list(PROGRAMS.items()) + list(PROGRAMS.items())[::-1]):
        server = Server(red, name)
        server.must("SET CONFIG runtime.result_cache.enabled = false")
        server.must("CREATE TIMESERIES people")
        have = 0
        for points in (100_000, 500_000):
            for first in range(have, points, 2000):
                server.must(rows(range(first, first + 2000), 10))
            have = points
            for state in ("as written", "after a restart"):
                if state == "after a restart":
                    status, text = server.send("/checkpoint", {})
                    assert status == 200, text
                    server.stop()
                    server.start()
                server.must("SET CONFIG runtime.result_cache.enabled = false")
                def cpu():
                    fields = open(f"/proc/{server.process.pid}/stat").read().rsplit(")", 1)[1].split()
                    return sum(map(int, fields[11:13])) / os.sysconf("SC_CLK_TCK")
                for question, sql in QUESTIONS.items():
                    sql = sql.replace("{low}", str(FIRST + (points - ASKED) * SECOND))
                    times = []
                    before = cpu()
                    for _ in range(4):
                        took, records = ask(server, sql)
                        times.append(took)
                    mem = next(line for line in open(f"/proc/{server.process.pid}/status") if line.startswith("VmHWM:")).strip()
                    disk = sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(server.folder) for f in fs)
                    print("RESOURCE", name, question, points, state, round((cpu()-before)/4,3), "cpu-s", mem, disk, "disk bytes")
                    if question.startswith("newest"):
                        good = [whole(r["ts"]) for r in records] == [FIRST + i * SECOND for i in range(points - 1, points - ASKED - 1, -1)]
                    else:
                        good = len(records) == 1 and answers.setdefault((question, points), records) == records
                    if not good:
                        raise SystemExit(f"WRONG {name} {question} {len(records)} {records[:2]}")
                    found.setdefault((question, state, points, name), []).append(min(times[1:]))
        server.stop()
    print("question | state | program | ms with 100,000 points | ms with 500,000 points | microseconds for a point outside")
    for question in QUESTIONS:
        for state in ("as written", "after a restart"):
            for name in PROGRAMS:
                small, large = (min(found[question, state, points, name]) for points in (100_000, 500_000))
                print(f"{question} | {state} | {name} | {small:.0f} | {large:.0f} | {(large - small) / 400:.2f}", flush=True)
    print("END")


main()
