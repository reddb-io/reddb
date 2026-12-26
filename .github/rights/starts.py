"""starts.py CLIENT WRITER name=RED ...: how long each program takes to start with the same log of 400 MB, on 1, 2 and 4 cores.

WRITER fills the log and is killed. Each program starts with a copy of that folder and must show the same rows. Made-up data."""
import json, os, re, secrets, shutil, signal, subprocess, sys, time, urllib.request

CLIENT, WRITER = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PROGRAMS = [a.split("=", 1) for a in sys.argv[3:]]
PORT, FILLED, WORK = 16100, os.path.abspath("filled"), os.path.abspath("work")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | {"RUST_LOG": "info"}
NOTE = secrets.token_hex(100)


class Container:
    """A server in a container, with the few calls of a process that are used here."""

    def __init__(self, memory, cores, command, folder, log):
        subprocess.run(["docker", "rm", "-f", "small"], capture_output=True)
        subprocess.run(["docker", "run", "-d", "--name", "small", "--network", "host", "--memory", memory, "--memory-swap", memory, "--cpuset-cpus", cores, "--user", f"{os.getuid()}:{os.getgid()}",
                        "-e", "RUST_LOG=info", "-v", f"{folder}:{folder}", "-v", f"{command[0]}:/red:ro", "-w", folder, "ubuntu:24.04", "/red", *command[1:]], check=True, stdout=subprocess.DEVNULL)
        self.log, self.pid = folder + "/log", int(self.state("{{.State.Pid}}"))

    def state(self, form):
        return subprocess.run(["docker", "inspect", "-f", form, "small"], capture_output=True, text=True, check=True).stdout.strip()

    def poll(self):
        running, code, killed = self.state("{{.State.Running}} {{.State.ExitCode}} {{.State.OOMKilled}}").split()
        return None if running == "true" else f"{code}, ended by the memory limit: {killed}"

    def read_log(self):
        out = subprocess.run(["docker", "logs", "small"], capture_output=True)
        open(self.log, "wb").write(out.stdout + out.stderr)

    def send_signal(self, _):
        self.kill()

    def kill(self):
        self.read_log()
        subprocess.run(["docker", "kill", "small"], capture_output=True)

    def wait(self):
        subprocess.run(["docker", "wait", "small"], capture_output=True)

CASES = {
    "16 tables, UPDATE": dict(tables=16, rows=12_500, kind="100,0"),
    "16 tables, INSERT": dict(tables=16, rows=12_500, kind="0,100"),
    # A million rows. The server in the container takes its limits from what the container has.
    "container of 1 GB, rows of 20 bytes": dict(tables=4, rows=1_000, small=True, start_box="1g"),
    "container of 512 MB, rows of 20 bytes": dict(tables=4, rows=1_000, small=True, start_box="512m"),
}

if os.environ.get("BOXES"):
    CASES = ({"16 tables, UPDATE": CASES["16 tables, UPDATE"]} if os.environ.get("PLAIN") else {}) | {f"container of {box}, rows of 20 bytes": dict(tables=4, rows=1_000, small=True, start_box=box) for box in os.environ["BOXES"].split()}


def http(path, body=None):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=600) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql):
    found = http("/query", {"query": sql})
    if not found.get("ok", True):
        raise SystemExit(f"FAILED {sql[:80]}: {str(found)[:400]}")
    return [r["values"] for r in found["result"]["records"]]


def start(red, folder, cores, table, memory, box=None):
    log = open(folder + "/log", "ab")
    began = time.time()
    command = ([os.path.abspath(red), "server", f"--path={folder}/a.rdb", "--no-auth", "--http-handler-timeout-ms=600000", "--http-bind", f"127.0.0.1:{PORT}",
                                "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"])
    process = Container(box, cores, command, folder, log) if box else subprocess.Popen(["taskset", "-c", cores] + command, env=ENV | ({"REDDB_MEMORY_BUDGET": str(memory * 1024 * 1024)} if memory else {}), stdout=log, stderr=log, cwd=folder)
    while time.time() - began < 300 and process.poll() is None:
        try:
            http("/health/live")
            if table:
                ask("SELECT id FROM t0 WHERE id = 1")
            return process, time.time() - began
        except (OSError, SystemExit):
            time.sleep(.05)
    if box:
        process.read_log()
    print(f"NO START after {time.time() - began:.1f} s, code {process.poll()} " + open(folder + "/log", errors="replace").read()[-1500:], flush=True)
    process.kill()
    process.wait()
    return None, time.time() - began


def log_mb(folder):
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, files in os.walk(folder) for f in files if "wal" in f.lower() or "wal" in d.lower()) / 1e6


def insert(name, first, rows):
    return f"INSERT INTO {name} (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 100}, 0, '{i:010}{NOTE[10:]}')" for i in range(first, first + rows))


def client(seconds, first, c):
    out = subprocess.run([CLIENT, f"127.0.0.1:{PORT + 2}", c["kind"], "8", "2", str(seconds), str(c["rows"]), str(first), str(c["tables"])], env=dict(ENV, TOKEN="", FORM="$1", TENTHS=os.path.abspath("tenths.txt")), capture_output=True, text=True).stdout.splitlines()
    return json.loads(out[-1])["all"]


def fill_small(c):
    """Rows of about 20 bytes, many in one statement, until the log is long enough."""
    from concurrent.futures import ThreadPoolExecutor
    first = c["rows"] + 1
    with ThreadPoolExecutor(4) as pool:
        for _ in range(4000):
            if log_mb(FILLED) >= c.get("log", 400) or first >= 250_000:
                break
            list(pool.map(ask, [f"INSERT INTO t{n} (id, amount, grp) VALUES " + ",".join(f"({i}, {i % 1000}, 7)" for i in range(first, first + 5000)) for n in range(c["tables"])]))
            first += 5000
    return (first - c["rows"] - 1) * c["tables"]


def content(c):
    return [tuple(str(v) for v in ask(f"SELECT COUNT(*) AS n, SUM(id) AS i, SUM(amount) AS a, MAX(id) AS m FROM t{n}")[0].values()) for n in range(c["tables"])]


subprocess.run(["docker", "pull", "-q", "ubuntu:24.04"], check=True)
found = {}
for case, c in CASES.items():
    shutil.rmtree(FILLED, True)
    os.makedirs(FILLED)
    memory = c.get("memory")
    process, _ = start(WRITER, FILLED, "0-3", False, memory)
    if process is None:
        continue
    for n in range(c["tables"]):
        ask(f"CREATE TABLE t{n} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL" + (")" if c.get("small") else ", note TEXT NOT NULL)"))
        for first in range(1, c["rows"] + 1, 500):
            count = min(500, c["rows"] + 1 - first)
            ask(f"INSERT INTO t{n} (id, grp, amount) VALUES " + ",".join(f"({i}, 7, 0)" for i in range(first, first + count)) if c.get("small") else insert(f"t{n}", first, count))
    http("/checkpoint", {})
    done, most = 0, 0
    if c.get("small"):
        done = fill_small(c)
    for _ in range(0 if c.get("small") else 100):
        now = log_mb(FILLED)
        if now >= c.get("log", 240 if memory else 400):
            break
        done += client(3, c["rows"] + 1 + done, c)
    process.send_signal(signal.SIGKILL)
    process.wait()
    print(f"CASE {case}: log {log_mb(FILLED):.0f} MB, file {os.path.getsize(FILLED + '/a.rdb') / 1e6:.0f} MB, {done} statements", flush=True)
    want = None
    for turn, (name, red) in enumerate(PROGRAMS + PROGRAMS[::-1]):
        for cores in c.get("cores", ("0", "0-3")):
            shutil.rmtree(WORK, True)
            shutil.copytree(FILLED, WORK)
            open(WORK + "/log", "w").close()
            subprocess.run("sync", check=True)
            process, took = start(red, WORK, cores, True, memory, c.get("start_box"))
            if process is None:
                found.setdefault((case, cores, name), []).append("does not start")
                print(f"  {case} cores {cores} {name} DOES NOT START", flush=True)
                continue
            status = open(f"/proc/{process.pid}/status").read()
            if c.get("start_box"):
                process.read_log()
            said = re.sub(r"\x1b\[[0-9;]*m", "", open(WORK + "/log", errors="replace").read())
            saves = sum(int(ms) for ms in re.findall(r"held_ms=(\d+)", said)) / 1000
            early = said.count("mid-replay incremental checkpoint evicted")
            peak = int(re.search(r"VmHWM:\s+(\d+)", status)[1]) / 1024
            ticks = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
            cpu = (int(ticks[11]) + int(ticks[12])) / os.sysconf("SC_CLK_TCK")
            try:
                have = content(c)
            except OSError as error:
                print(f"  {case} cores {cores} {name} started after {took:.2f} s with {peak:.0f} MB and DIES WHILE IT ANSWERS: {error}, {process.poll()}", flush=True)
                process.kill()
                process.wait()
                continue
            want = want or have
            process.send_signal(signal.SIGKILL)
            process.wait()
            if have != want:
                raise SystemExit(f"FAILED {name} on {cores} shows other rows: {have} instead of {want}")
            found.setdefault((case, cores, name), []).append((round(took, 2), round(cpu, 1), round(peak), round(saves, 1), early))
            print(f"  {case:36} cores {cores:4} {name:5} start {took:6.2f} s  processor {cpu:6.1f} s  most memory {peak:6.0f} MB  in saves {saves:5.1f} s, {early} inside the reading", flush=True)
print("SUMMARY (start s, processor s, most memory MB, s in saves, saves inside the reading)")
for (case, cores, name), all_ in found.items():
    print(f"{case:36} cores {cores:4} {name:5} {all_}")
print("END")
