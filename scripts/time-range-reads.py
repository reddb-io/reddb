"""B-931: how long a range read takes after changes, kills and starts, version by version on one machine.

time-range-reads.py name=program [name=program ...]
"""
import importlib.util, json, pathlib, subprocess, sys, threading, time, collections

spec = importlib.util.spec_from_file_location("crash", pathlib.Path(__file__).with_name("check-crash-safety.py"))
crash = importlib.util.module_from_spec(spec)
sys.modules["crash"] = crash
spec.loader.exec_module(crash)
must = crash.must
Options = collections.namedtuple("Options", "binary env preload")
ROWS = 14_000
READS = {
    "v, 40 of 1000": ("SELECT id FROM item WHERE v >= $1 AND v < $2", [480, 520]),
    "v, 500 of 1000": ("SELECT id FROM item WHERE v >= $1 AND v < $2", [250, 750]),
    "owner": ("SELECT id FROM item WHERE owner = $1", [7]),
    "one id": ("SELECT id FROM item WHERE id = $1", [5000]),
    "whole table": ("SELECT id, v FROM item", None),
}


def stacks(server):
    done = subprocess.run(["sudo", "-n", "timeout", "60", "gdb", "-p", str(server.process.pid), "-batch", "-nx",
                           "-ex", "set pagination off", "-ex", "thread apply all -q bt 45"],
                          capture_output=True, text=True, errors="replace")
    threads = done.stdout.split("\nThread ")
    # Only threads that execute a statement.
    return "\n".join(t[:7000] for t in threads if "execute" in t or "scan" in t or "lookup" in t)[:24000] or done.stdout[-3000:] + done.stderr[-1500:]


def measure(server, line, label, out, sampled):
    row = {}
    for name, (sql, params) in READS.items():
        best = []
        for attempt in range(2):
            began, timer = time.monotonic(), None
            if name == "v, 500 of 1000" and sampled is not None and len(sampled) < 3:
                def sample():
                    sampled.append(stacks(server))
                timer = threading.Timer(1.0, sample)
                timer.start()
            answer = line.run(sql, params, params is not None)
            best.append(time.monotonic() - began)
            if timer:
                timer.cancel()
            if answer.error:
                raise RuntimeError(answer.error)
        row[name] = (len(answer.rows), round(min(best) * 1000, 1))
    out.append(row)
    print(label, " | ".join(f"{name}: {n} rows {ms} ms" for name, (n, ms) in row.items()), flush=True)
    return row


def one(name, binary, role, kill, work, sampled):
    folder = work / f"{name}-{role}-{'kill' if kill else 'stay'}"
    folder.mkdir(parents=True)
    server = crash.Server(Options(str(pathlib.Path(binary).resolve()), [], None), folder / "db", folder, "server",
                          ("--role", "primary") if role == "primary" else ())
    out = []
    try:
        server.launch()
        line = server.wait_ready()
        for sql in crash.SCHEMA:
            if " item" in sql:
                must(line, sql)
        for low in range(0, ROWS, 500):
            must(line, "INSERT INTO item (id, owner, ver, v, note, chk) VALUES " + ", ".join(
                f"({i}, {i % 48}, 0, {i * 7 % 1000}, 'n{i}/xxxxxxxxxxxxxxxxxxxxxxxx', 0)" for i in range(low, low + 500)))
        for step in range(9):
            if step:
                # Every row gets a new version, in statements of 100 rows. v stays in its range.
                for low in range(0, ROWS, 100):
                    must(line, f"UPDATE item SET ver = {step}, v = (id * 7 + {step * 13}) % 1000 WHERE id >= {low} AND id < {low + 100}")
            if kill and step:
                line.close()
                server.end()
                server.launch()
                line = server.wait_ready()
            row = measure(server, line, f"{name:8} {role:8} {'killed' if kill else 'stays '} changed {step}x:", out, sampled)
            if row["v, 500 of 1000"][1] > 25_000:
                print("slow enough, stopping here", flush=True)
                break
        line.close()
    except (RuntimeError, crash.Lost) as error:
        print(f"{name} {role}: stopped: {str(error)[-600:]}", flush=True)
    finally:
        server.end()
    return out


if __name__ == "__main__":
    work = pathlib.Path("out").resolve()
    found = {}
    for role, kill in (("primary", True), ("primary", False), ("single", True)):
        for pair in sys.argv[1:]:
            name, binary = pair.split("=", 1)
            sampled = [] if role == "primary" and name != "v1.62.26" else None
            found[f"{name} {role} {kill}"] = one(name, binary, role, kill, work, sampled)
            for text in sampled or ():
                print(f"---- stacks of {name} during a slow read\n{text}\n----", flush=True)
    (work / "times.json").write_text(json.dumps(found, indent=1))
