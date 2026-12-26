"""Which functions of two builds take the processor time of one kind of statement."""
import json, os, re, shutil, socket, subprocess, sys, tempfile, time, urllib.request

PGBENCH, PERF = sys.argv[3], sys.argv[4]
STATEMENT = "\\set id random(1, 20000)\nUPDATE items SET n = n + 1 WHERE id = :id AND n >= 0;\n"
COUNT = 60000


def free():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def profile(binary):
    folder = tempfile.mkdtemp(dir="/dev/shm")
    ports = {name: free() for name in ("http", "grpc", "wire", "pg")}
    binds = sum(([f"--{name}-bind", f"127.0.0.1:{port}"] for name, port in ports.items()), [])
    server = subprocess.Popen([binary, "server", "--path", folder + "/data.rdb", *binds], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def sql(text):
        request = urllib.request.Request(
            f"http://127.0.0.1:{ports['http']}/query", json.dumps({"query": text}).encode(), {"content-type": "application/json"}
        )
        return urllib.request.urlopen(request, timeout=60).read()

    try:
        for _ in range(200):
            try:
                sql("SELECT 1 AS x")
                break
            except OSError:
                time.sleep(0.1)
        sql("CREATE TABLE items (id BIGINT PRIMARY KEY, n BIGINT, name TEXT)")
        for start in range(1, 20000, 1000):
            sql("INSERT INTO items (id, n, name) VALUES " + ", ".join(f"({i}, {i}, 'name {i}')" for i in range(start, start + 1000)))
        script = folder + "/s.sql"
        open(script, "w").write(STATEMENT)
        bench = [PGBENCH, "-n", "-M", "simple", "-c", "1", "-t", str(COUNT), "-f", script, "-h", "127.0.0.1", "-p", str(ports["pg"]), "-U", "t", "t"]
        recorder = subprocess.Popen(["sudo", PERF, "record", "-q", "-F", "1999", "-p", str(server.pid), "-o", folder + "/perf"])
        subprocess.run(bench, check=True, capture_output=True, env={**os.environ, "PGSSLMODE": "disable"})
        subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"], check=False)
        recorder.wait()
        report = subprocess.run(
            ["sudo", PERF, "report", "-i", folder + "/perf", "--stdio", "--no-children", "-n", "-s", "symbol"], capture_output=True, text=True
        ).stdout
    finally:
        server.kill()
        server.wait()
        subprocess.run(["sudo", "rm", "-rf", folder])
    found = {}
    for line in report.splitlines():
        match = re.match(r"\s*[0-9.]+%\s+(\d+)\s+\[(.)\]\s+(.*\S)", line)
        if match:
            name = re.sub(r"::h[0-9a-f]{16}$", "", match[3])
            found[name] = found.get(name, 0) + int(match[1])
    return found


first, second = profile(sys.argv[1]), profile(sys.argv[2])
print("samples", sum(first.values()), sum(second.values()))
names = sorted(set(first) | set(second), key=lambda name: first.get(name, 0) - second.get(name, 0))
for name in names[:45] + names[-15:]:
    print(first.get(name, 0), second.get(name, 0), name[:160])
