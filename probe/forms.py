"""forms.py CLIENT DIR TURNS NAME=PROGRAM...   One-row statements by the key, with the values in the text and as parameters.
Linux; loopback, made-up data, 16 tables of 5,000 rows, no login. Client on CPU 0, server on 1-3."""
import json, os, shutil, statistics, subprocess, sys, time, urllib.request
client, W, turns = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
programs = [a.split("=", 1) for a in sys.argv[4:]]
P, T, SECONDS = 17300, 16, 5
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}


def cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def ask(sql):
    body = json.dumps({"query": sql}).encode()
    r = urllib.request.Request(f"http://127.0.0.1:{P}/query", body, {"content-type": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=60).read())


def start(path, *extra):
    shutil.rmtree(W, True)
    os.makedirs(W)
    p = subprocess.Popen(["taskset", "-c", "1-3", os.path.abspath(path), "server", "--no-auth", "--path", W + "/a.rdb",
                          "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}",
                          "--pg-bind", f"127.0.0.1:{P+3}", *extra],
                         env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}, stdout=open(W + "/log", "ab"), stderr=subprocess.STDOUT)
    for _ in range(600):
        if p.poll() is not None:
            raise SystemExit("ended " + open(W + "/log").read()[-900:])
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read()
            break
        except OSError:
            time.sleep(.1)
    for t in range(T):
        ask(f"CREATE TABLE t{t} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL)")
        for a in range(0, 5000, 500):
            ask(f"INSERT INTO t{t} (id, grp, amount) VALUES " + ",".join(f"({i},{i%100},0)" for i in range(a, a + 500)))
    return p


KINDS = [("pg", "values", P + 3), ("pg", "text", P + 3), ("http", "values", P), ("http", "text", P), ("redwire", "values", P + 2), ("redwire", "text", P + 2)]
got = {}
for turn in range(turns):
    for server, extra in (("single", []), ("primary", ["--role", "primary"])):
        for name, path in programs[::1 if turn % 2 == 0 else -1]:
            p, new = start(path, *extra), 1_000_000
            try:
                for op in ("update", "insert", "read"):
                    for kind, form, port in KINDS:
                        for clients in ((48,) if op == "read" else (48, 6, 1)):
                            c = subprocess.Popen(["taskset", "-c", "0", client, kind, form, f"127.0.0.1:{port}", op, str(clients), str(SECONDS), str(new)], stdout=subprocess.PIPE, text=True)
                            if c.stdout.readline() != "ON\n":
                                raise SystemExit(f"client {name} {kind} {form} {op} " + open(W + "/log").read()[-900:])
                            a = cpu(p.pid)
                            c.stdout.readline()
                            used = (cpu(p.pid) - a) / SECONDS
                            r = json.loads(c.stdout.read())
                            if c.wait():
                                raise SystemExit("the client failed")
                            new = r["next"]
                            row = (r["per_s"], used / r["per_s"] * 1e6, r["p50"], r["p99"], r["max"])
                            print("RAW", turn, server, op, kind, form, clients, name, *(f"{x:.2f}" for x in row), flush=True)
                            got.setdefault((server, op, kind, form, clients), {}).setdefault(name, []).append(row)
            finally:
                p.kill()
                p.wait()
names = [n for n, _ in programs]
print("\n| server | statement | client | clients | " + " | ".join(f"{n} per s, CPU us, p50/p99 ms" for n in names) + " |\n" + "|---" * (4 + len(names)) + "|")
for (server, op, kind, form, clients), by in got.items():
    cells = []
    for n in names:
        rate, us, p50, p99, _ = (statistics.median(x) for x in zip(*by[n]))
        cells.append(f"{rate:.0f}, {us:.0f}, {p50:.2f}/{p99:.1f}")
    print(f"| {server} | {op} | {kind} {form} | {clients} | " + " | ".join(cells) + " |")
print("END")
