"""Compare two builds of `red`, in pairs, with pgbench."""
import json, os, random, re, shutil, socket, statistics, subprocess, sys, tempfile, time, urllib.request

# "again" is `main` once more: it shows how far two equal builds are apart.
BUILDS = {"main": sys.argv[1], "branch": sys.argv[2], "again": sys.argv[1]}
PAIRS, ROWS = int(sys.argv[3]), 20000
PGBENCH = sys.argv[4]
SCRIPTS = {
    # One row by its key, a value that depends on the row, and a removal.
    "update": f"\\set id random(1, {ROWS})\n\\set v random(1, 1000)\nUPDATE items SET n = :v WHERE id = :id;\n",
    "update-more": f"\\set id random(1, {ROWS})\nUPDATE items SET n = n + 1 WHERE id = :id AND n >= 0;\n",
    "delete": "\\set i :i + 1\nDELETE FROM gone WHERE id = :i;\n",
}
COUNT = {"update": 30000, "update-more": 30000, "delete": 20000}
WRITES = "--timed-writes" in sys.argv[5:]
TIMED = "--timed-update" in sys.argv[5:]
CELLS = [("update-more", "simple", 1)] if TIMED else [
    (kind, mode, 1) for kind in SCRIPTS for mode in ("simple", "prepared")
]


if WRITES:
    del BUILDS["again"]
    CELLS = [(kind, mode, 1) for kind in ("update", "delete") for mode in ("simple", "prepared")]


def processor_seconds(pid):
    fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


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
        for table in ("items", "gone"):
            sql(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, n BIGINT, name TEXT)")
        def fill(table):
            for start in range(1, ROWS, 1000):
                sql(f"INSERT INTO {table} (id, n, name) VALUES " + ", ".join(f"({i}, {i}, 'name {i}')" for i in range(start, start + 1000)))
        fill("items")
        for kind, mode, clients in CELLS:
            # Each DELETE must find a row. Measure complete batches and omit
            # refill and checkpoint time from both CPU and wall time.
            total = cpu = elapsed = 0
            timed = (TIMED or WRITES) and kind != "delete"
            while True:
                if kind == "delete":
                    fill("gone")
                post("/checkpoint", {})
                duration = ["-T", "60", "--random-seed=131"] if timed else ["-t", str(COUNT[kind] // clients)]
                command = [PGBENCH, "-n", "-M", mode, "-c", str(clients), "-j", str(min(clients, 2)), *duration]
                command += ["-f", scripts[kind], "-h", "127.0.0.1", "-p", str(ports["pg"]), "-U", "t", "-D", "i=0", "t"]
                before = processor_seconds(server.pid)
                done = subprocess.run(command, capture_output=True, text=True, env={**os.environ, "PGSSLMODE": "disable"})
                used = processor_seconds(server.pid) - before
                tps = re.search(r"tps = ([0-9.]+)", done.stdout)
                failed = re.search(r"number of failed transactions: ([0-9]+)", done.stdout)
                if done.returncode or not tps or (failed and failed[1] != "0"):
                    raise SystemExit(f"{kind} {mode} {clients}: {done.stdout}\n{done.stderr[-2000:]}")
                processed = re.search(r"number of transactions actually processed:\s*(\d+)", done.stdout)
                if not processed or int(processed[1]) <= 0 or (not timed and int(processed[1]) != COUNT[kind]):
                    raise SystemExit(done.stdout)
                total += int(processed[1])
                elapsed += int(processed[1]) / float(tps[1])
                cpu += used
                if kind == "delete":
                    assert b'"n":0' in sql("SELECT COUNT(*) AS n FROM gone").replace(b" ", b"")
                if not WRITES or timed or elapsed >= 60:
                    break
            speed[kind, mode, clients] = 1e6 * cpu / total, total / elapsed
            if TIMED or WRITES:
                print(os.path.basename(binary), kind, mode, total, "transactions", cpu, "CPU seconds", elapsed, "seconds", flush=True)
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
    if WRITES:
        order = names if pair % 2 == 0 else names[::-1]
    for name in order:
        for cell, numbers in run(BUILDS[name], scripts).items():
            found[cell][name].append(numbers)
    print("pair", pair + 1, "done", flush=True)
random.seed(131)
print("statement mode clients build | main, build | median ratio to main | 95% interval of that median | each round")
for part, title in enumerate(("processor microseconds per statement", "statements per second")):
    print("##", title)
    for cell, builds in found.items():
        first = [numbers[part] for numbers in builds["main"]]
        for name in list(BUILDS)[1:]:
            other = [numbers[part] for numbers in builds[name]]
            ratios = [b / a for a, b in zip(first, other)]
            draws = sorted(statistics.median(random.choices(ratios, k=len(ratios))) for _ in range(10000))
            print(
                *cell, name, "|", round(statistics.median(first), 1), round(statistics.median(other), 1), "|",
                f"{statistics.median(ratios):.3f} | {draws[250]:.3f} to {draws[9750]:.3f} |", " ".join(f"{r:.3f}" for r in ratios),
            )
