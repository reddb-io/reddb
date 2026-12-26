"""blocks.py before=RED after=RED: the newest points and a small range of a time series with 100,000 and with 500,000 points.
States: as written, after a save, after a restart, and after 5,000 more points and one more save. The first question is shown by itself."""
import json, subprocess, time
from series import FIRST, PROGRAMS, SECOND, Server, rows, whole

QUESTIONS = {
    "newest 50": ("SELECT timestamp AS ts, value AS n FROM people ORDER BY timestamp DESC LIMIT 50", 50),
    "newest 50 of one tag, 8th page": ("SELECT timestamp AS ts, value AS n FROM people WHERE tags.session_id = 'cam-3-3' ORDER BY timestamp DESC LIMIT 50 OFFSET 350", 50),
    "newest 1,000 of a range": ("SELECT timestamp AS ts, value AS n, tags FROM people WHERE metric = 'people_visible' AND timestamp >= {low} ORDER BY timestamp DESC LIMIT 1000", 1000),
    "average of 1,000": ("SELECT AVG(value) AS n FROM people WHERE timestamp >= {low}", 1),
    "count of 1,000 in the middle": ("SELECT COUNT(*) AS n FROM people WHERE timestamp >= {mid} AND timestamp < {midend}", 1),
}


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
    found, first, saves, answers = {}, {}, {}, {}
    for name, red in list(PROGRAMS.items()) + list(PROGRAMS.items())[::-1]:
        server = Server(red, name)
        server.must("CREATE TIMESERIES people")
        have = 0

        def add(to):
            for start in range(have, to, 1000):
                server.must(rows(range(start, start + 1000), 10))
            return to

        def save(state):
            began = time.time()
            status, text = server.send("/checkpoint", {})
            assert status == 200, text
            saves.setdefault((state, points, name), []).append((time.time() - began) * 1000)

        for points in (100_000, 500_000):
            have = add(points)
            for state in ("as written", "saved", "opened again", "5,000 more, saved"):
                if state == "saved":
                    save(state)
                if state == "opened again":
                    server.stop()
                    server.start()
                if state.startswith("5,000"):
                    have = add(points + 5000)
                    save(state)
                for number, (question, (sql, want)) in enumerate(QUESTIONS.items()):
                    middle = FIRST + have // 2 * SECOND
                    sql = sql.replace("{low}", str(FIRST + (have - 1000) * SECOND)).replace("{midend}", str(middle + 1000 * SECOND)).replace("{mid}", str(middle))
                    times = []
                    for turn in range(5):
                        took, records = ask(server, sql)
                        times.append(took)
                    if len(records) != want or answers.setdefault((question, have), records) != records:
                        raise SystemExit(f"WRONG {name} {state} {question} {len(records)} {records[:2]}")
                    if question == "newest 50" and [whole(r["ts"]) for r in records] != [FIRST + i * SECOND for i in range(have - 1, have - 51, -1)]:
                        raise SystemExit(f"WRONG {name} {state} {records[:3]}")
                    if number == 0:
                        first.setdefault((state, points, name), []).append(times[0])
                    found.setdefault((question, state, points, name), []).append(min(times[1:]))
        server.stop()
    states = ("as written", "saved", "opened again", "5,000 more, saved")
    show = lambda values: " / ".join(f"{v:.1f}" for v in values)
    print("question | state | points | " + " | ".join(f"{name} ms" for name in PROGRAMS))
    for question in QUESTIONS:
        for state in states:
            for points in (100_000, 500_000):
                print(f"{question} | {state} | {points} | " + " | ".join(show(found[question, state, points, name]) for name in PROGRAMS), flush=True)
    for what, table in (("FIRST question", first), ("SAVE", saves)):
        for (state, points, name), values in sorted(table.items()):
            print(what, "|", state, "|", points, "|", name, "|", show(values))
    print("END")


main()
