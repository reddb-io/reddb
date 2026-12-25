"""loaders.py CLIENT name=RED ...: four loaders with 20,000 rows in each INSERT, faster than a copy of their table.

"beside": one-row INSERTs into another table at the same time; how long one of them waits, and the rate until all is saved.
"2 GB": the server in a container with 2 GB; does it live, and how much memory does it use.
"full disk": a file system of 2 GB fills up; every statement must get an answer, and no confirmed row may be missing.
Loopback, made-up data, 3 cores for the server."""
import json, os, re, secrets, shutil, signal, subprocess, sys, threading, time, urllib.error, urllib.request

CLIENT = os.path.abspath(sys.argv[1])
PROGRAMS = [a.split("=", 1) for a in sys.argv[2:]]
PORT, WORK, DISK = 16100, os.path.abspath("work"), os.path.abspath("disk")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
SET = {"REDDB_HTTP_HANDLER_TIMEOUT_MS": "600000", "RUST_LOG": "info,reddb_server::storage::unified::store::impl_pages=debug,reddb::checkpoint=debug"}
ENV.update(SET)
NOTE = secrets.token_hex(100)
IMAGE = "ubuntu:24.04"


def sh(*args, check=True):
    done = subprocess.run(args, capture_output=True, text=True)
    if check and done.returncode:
        raise SystemExit(f"FAILED {args}: {done.stdout} {done.stderr}")
    return done.stdout.strip()


def http(path, body=None, wait=300):
    request = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=wait) as answer:
        text = answer.read().decode()
    return json.loads(text) if text.startswith("{") else text


def ask(sql, wait=300):
    found = http("/query", {"query": sql}, wait)
    if not found.get("ok", True):
        raise RuntimeError(str(found)[:300])
    return [r["values"] for r in found["result"]["records"]]


class Server:
    def __init__(self, red, folder, container=False):
        self.folder, self.name = folder, "red" if container else None
        args = ["server", f"--path={folder}/a.rdb", "--no-auth", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT + 1}", "--wire-bind", f"127.0.0.1:{PORT + 2}"]
        self.log = open(WORK + "/log", "ab")
        if container:
            sh("docker", "rm", "-f", self.name, check=False)
            command = ["docker", "run", "--name", self.name, "--memory", "2g", "--memory-swap", "2g", "--cpuset-cpus", "0-2", "--network", "host", "--user", f"{os.getuid()}:{os.getgid()}",
                       "-v", f"{os.getcwd()}:{os.getcwd()}", "-w", folder, *[x for k, v in SET.items() for x in ("-e", f"{k}={v}")], IMAGE, os.path.abspath(red), *args]
        else:
            command = ["taskset", "-c", "0-2", os.path.abspath(red), *args]
        self.process = subprocess.Popen(command, env=ENV, stdout=self.log, stderr=self.log, cwd=folder)
        for _ in range(3000):
            if self.process.poll() is not None:
                break
            try:
                http("/health/live", wait=5)
                return
            except (OSError, urllib.error.URLError):
                time.sleep(.1)
        raise SystemExit("does not start " + open(WORK + "/log", errors="replace").read()[-1500:])

    def alive(self):
        return self.process.poll() is None

    def memory(self):
        if self.name:
            where = sh("docker", "inspect", "-f", "{{.Id}}", self.name)
            for path in (f"/sys/fs/cgroup/system.slice/docker-{where}.scope/", f"/sys/fs/cgroup/docker/{where}/"):
                if os.path.exists(path + "memory.peak"):
                    kinds = dict(l.split() for l in open(path + "memory.stat"))
                    return dict(peak_mb=round(int(open(path + "memory.peak").read()) / 1e6), anon_mb=round(int(kinds["anon"]) / 1e6), oom=open(path + "memory.events").read().split())
            return "no group"
        for line in open(f"/proc/{self.server_pid()}/status"):
            if line.startswith("VmHWM"):
                return dict(peak_mb=round(int(line.split()[1]) / 1e3))

    def server_pid(self):
        return self.process.pid

    def kill(self):
        if self.name:
            sh("docker", "kill", self.name, check=False)
        else:
            self.process.send_signal(signal.SIGKILL)
        self.process.wait()

    def oom(self):
        return sh("docker", "inspect", "-f", "{{.State.OOMKilled}} {{.State.ExitCode}}", self.name, check=False) if self.name else None


def lines():
    return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(WORK + "/log", errors="replace")]


def saves():
    held = [int(m.group(1)) for l in lines() if (m := re.search(r"checkpoint held writers held_ms=(\d+)", l))]
    waits = [m.groups() for l in lines() if (m := re.search(r"copy_waits=(\d+) copy_wait_ms_max=(\d+) copy_wait_ms_total=(\d+)", l))]
    return dict(saves=len(held), held_ms=sum(held), longest_hold_ms=max(held, default=0), waits=waits[-1] if waits else None)


def insert(name, first, rows):
    return f"INSERT INTO {name} (id, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 100}, 0, '{i:010}{NOTE[10:]}')" for i in range(first, first + rows))


def table(name, rows):
    ask(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)")
    for first in range(1, rows + 1, 500):
        ask(insert(name, first, 500))


class Loaders:
    """Four clients. After an error a loader sends the next rows, and stops after `errors_max` of them."""

    def __init__(self, seconds, errors_max):
        self.began, self.lock, self.next, self.confirmed, self.waits, self.errors = time.time(), threading.Lock(), 1, 0, [], []
        self.seconds, self.errors_max = seconds, errors_max
        self.threads = [threading.Thread(target=self.run) for _ in range(4)]
        [t.start() for t in self.threads]

    def run(self):
        while time.time() - self.began < self.seconds and len(self.errors) < self.errors_max:
            with self.lock:
                first, self.next = self.next, self.next + 20_000
            text, sent = insert("big", first, 20_000), time.time()
            try:
                ask(text)
                with self.lock:
                    self.confirmed += 20_000
            except Exception as error:
                body = error.read().decode()[:300] if isinstance(error, urllib.error.HTTPError) else ""
                self.errors.append(f"{round(time.time() - self.began, 1)} s: {str(error)[:200]} {body}")
                time.sleep(.2)
            self.waits.append(time.time() - sent)

    def end(self):
        [t.join() for t in self.threads]
        self.waits.sort()
        return dict(rows=self.confirmed, seconds=round(time.time() - self.began, 1), per_s=round(self.confirmed / (time.time() - self.began)), median_s=round(self.waits[len(self.waits) // 2], 2),
                    longest_s=round(self.waits[-1], 2), errors=len(self.errors), first_errors=self.errors[:2])


def beside(red, seconds, container):
    server = Server(red, WORK, container)
    table("big", 0)
    table("t0", 1_000)
    http("/checkpoint", {})
    print("   ", *(l.strip()[:200] for l in lines() if "budget resolved" in l), flush=True)
    loaders = Loaders(seconds, 20)
    small = None
    if not container:
        out = subprocess.run(["taskset", "-c", "3", CLIENT, f"127.0.0.1:{PORT + 2}", "0,100", "8", "2", str(seconds - 5), "1000", "1001", "1"], env=dict(ENV, TOKEN="", FORM="$1"), capture_output=True, text=True).stdout.splitlines()
        counts = [int(l) for l in out if l.strip().isdigit()]
        done = json.loads(out[-1])
        small = dict(per_s=round((counts[-1] - counts[0]) / (seconds - 5)), rows=done["all"], **{k: done[k] if isinstance(done[k], (int, float)) else max(done[k]) for k in ("p99_us", "p999_us", "longest_us", "random_us")})
        print("  SECONDS", [b - a for a, b in zip(counts, counts[1:])], flush=True)
    result = loaders.end()
    if server.alive():
        saved = time.time()
        try:
            http("/checkpoint", {})
        except Exception as error:
            result["checkpoint"] = str(error)[:200]
        result["checkpoint_s"] = round(time.time() - saved, 1)
        result["until_saved_per_s"] = round(result["rows"] / (time.time() - loaders.began))
    result.update(one_row=small, alive=server.alive(), saves=saves())
    if server.alive():
        result["memory"] = server.memory()
        server.kill()
    else:
        result["ended"] = server.oom()
    began = time.time()
    server = Server(red, WORK, container)
    have = int(ask("SELECT COUNT(*) AS n FROM big")[0]["n"])
    result.update(start_s=round(time.time() - began, 1), confirmed_rows_missing=max(0, result["rows"] - have))
    if small:
        result["one_row_missing"] = max(0, 1_000 + small["rows"] - int(ask("SELECT COUNT(*) AS n FROM t0")[0]["n"]))
    server.kill()
    return result


def full(red):
    sh("sudo", "umount", DISK, check=False)
    sh("rm", "-f", "disk.img")
    sh("truncate", "-s", "2G", "disk.img")
    sh("mkfs.ext4", "-q", "-m", "0", "disk.img")
    os.makedirs(DISK, exist_ok=True)
    sh("sudo", "mount", "-o", "loop", "disk.img", DISK)
    sh("sudo", "chown", f"{os.getuid()}:{os.getgid()}", DISK)
    server = Server(red, DISK)
    table("big", 0)
    result = Loaders(240, 12).end()
    result["free_mb"] = round(shutil.disk_usage(DISK).free / 1e6)
    began = time.time()
    try:
        result["reads"] = ask("SELECT COUNT(*) AS n FROM big", 60)[0]["n"]
    except Exception as error:
        result["reads"] = str(error)[:200]
    result.update(read_s=round(time.time() - began, 1), alive=server.alive(), saves=saves())
    if server.alive():
        server.kill()
    sh("truncate", "-s", "6G", "disk.img")
    loop = sh("findmnt", "-n", "-o", "SOURCE", DISK)
    sh("sudo", "losetup", "-c", loop)
    sh("sudo", "resize2fs", loop)
    began = time.time()
    server = Server(red, DISK)
    have = int(ask("SELECT COUNT(*) AS n FROM big")[0]["n"])
    result.update(start_s=round(time.time() - began, 1), confirmed_rows_missing=max(0, result["rows"] - have))
    server.kill()
    sh("sudo", "umount", DISK)
    return result


CASES = {"beside": lambda red: beside(red, 60, False), "2 GB": lambda red: beside(red, 60, True), "full disk": full}
found = {}
os.makedirs("whole", exist_ok=True)
sh("docker", "pull", "-q", IMAGE)
for turn, (name, red) in enumerate(PROGRAMS + PROGRAMS[::-1]):
    for number, (case, run) in enumerate(CASES.items()):
        shutil.rmtree(WORK, True)
        os.makedirs(WORK)
        try:
            result = run(red)
        except (SystemExit, Exception) as error:
            result = dict(failed=f"{type(error).__name__} {str(error)[:1200]}")
            sh("docker", "rm", "-f", "red", check=False)
            sh("pkill", "-9", "-f", "a.rdb", check=False)
            time.sleep(2)
        found.setdefault((case, name), []).append(result)
        print("CASE", turn, name, "|", case, json.dumps(result), flush=True)
        shutil.copy(WORK + "/log", f"whole/{turn}-{name}-loaders-{number}.log")
print("SUMMARY")
for key in dict.fromkeys(k for k, _ in found):
    for name, _ in PROGRAMS:
        for result in found[key, name]:
            print(f"{key:10} {name:7} {json.dumps(result)}", flush=True)
print("END", flush=True)
