"""Compare two builds of `red`, in pairs, with pgbench."""
import json, os, random, re, shutil, socket, statistics, subprocess, sys, tempfile, time, urllib.request

# "again" is `main` once more: it shows how far two equal builds are apart.
BUILDS = {"main": sys.argv[1], "branch": sys.argv[2], "again": sys.argv[1]}
PAIRS, ROWS = int(sys.argv[3]), 20000
PGBENCH = sys.argv[4]
SCRIPTS = {
    "select": f"\set id random(1, {ROWS})\nSELECT id, n, name FROM items WHERE id = :id;\n",
    "update": f"\set id random(1, {ROWS})\n\set v random(1, 1000)\nUPDATE items SET n = :v WHERE id = :id;\n",
    "insert": "\set id random(1, 9000000000000)\nINSERT INTO fresh (id, n, name) VALUES (:id, 1, 'x');\n",
}
COUNT = {"select": 60000, "update": 80000, "insert": 40000}
CELLS = [("update", "extended", 4), ("update", "prepared", 4)]


def free():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def run(binary, scripts):
    speed = {}
    folder = tempfile.mkdtemp(dir="/dev/shm")
    ports = {name: free() for name in ("http", "grpc", "wire", "pg")}
    binds = sum(([f"--{name}-bind", f"127.0.0.1:{port}"] for name, port in ports.items()), [])
    log = open(folder + "/log", "wb")
    server = subprocess.Popen([binary, "server", "--path", folder + "/data.rdb", *binds], stdout=log, stderr=log)

    def post(path, body):
        request = urllib.request.Request(
            f"http://127.0.0.1:{ports['http']}{path}", json.dumps(body).encode(), {"content-type": "application/json"}
        )
        return urllib.request.urlopen(request, timeout=60).read()

    def sql(text):
        return post("/query", {"query": text})

    try:
        for _ in range(200):
            try:
                sql("SELECT 1 AS x")
                break
            except OSError:
                time.sleep(0.1)
        for table in ("items", "fresh"):
            sql(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, n BIGINT, name TEXT)")
        for start in range(1, ROWS, 1000):
            sql("INSERT INTO items (id, n, name) VALUES " + ", ".join(f"({i}, {i}, 'name {i}')" for i in range(start, start + 1000)))
        for kind, mode, clients in CELLS:
            post("/checkpoint", {})
            command = [PGBENCH, "-n", "-M", mode, "-c", str(clients), "-j", str(min(clients, 2)), "-t", str(COUNT[kind] // clients)]
            command += ["-f", scripts[kind], "-h", "127.0.0.1", "-p", str(ports["pg"]), "-U", "t", "t"]
            done = subprocess.run(command, capture_output=True, text=True, env={**os.environ, "PGSSLMODE": "disable"})
            tps = re.search(r"tps = ([0-9.]+)", done.stdout)
            failed = re.search(r"number of failed transactions: ([0-9]+)", done.stdout)
            if done.returncode or not tps or (failed and failed[1] != "0"):
                raise SystemExit(f"{kind} {mode} {clients}: {done.stdout}\n{done.stderr[-2000:]}")
            speed[kind, mode, clients] = float(tps[1])
    except Exception:
        print(open(folder + "/log", errors="replace").read()[-3000:])
        raise
    finally:
        server.kill()
        server.wait()
        shutil.rmtree(folder, ignore_errors=True)
    return speed


files = tempfile.mkdtemp()
scripts = {}
for kind, text in SCRIPTS.items():
    scripts[kind] = f"{files}/{kind}.sql"
    open(scripts[kind], "w").write(text)
found = {cell: {name: [] for name in BUILDS} for cell in CELLS}
for pair in range(PAIRS):
    names = list(BUILDS)
    order = names[pair % 3:] + names[:pair % 3]
    order = order if pair % 2 == 0 else order[::-1]
    for name in order:
        for cell, tps in run(BUILDS[name], scripts).items():
            found[cell][name].append(tps)
    print("pair", pair + 1, "done", flush=True)
print("statement mode clients build | median tps | median ratio to main | 95% interval of that median | each round")
for cell, builds in found.items():
    for name in ("branch", "again"):
        ratios = [b / a for a, b in zip(builds["main"], builds[name])]
        draws = sorted(statistics.median(random.choices(ratios, k=len(ratios))) for _ in range(10000))
        print(
            *cell, name, "|", round(statistics.median(builds["main"])), round(statistics.median(builds[name])), "|",
            f"{statistics.median(ratios):.3f} | {draws[250]:.3f} to {draws[9750]:.3f} |", " ".join(f"{r:.3f}" for r in ratios),
        )
