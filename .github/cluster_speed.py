"""cluster_speed.py writes <red-a> <red-b> <order> <seconds> | copy <red> <rows>
Three servers of a cluster on this machine, made-up data."""
import http.client, json, multiprocessing, os, pathlib, re, shutil, socket, statistics, subprocess, sys, tempfile, time


class Cluster:
    def __init__(self, red, ranges="6"):
        self.red, self.ranges, self.root = red, ranges, pathlib.Path(tempfile.mkdtemp(dir="."))
        held = [socket.create_server(("127.0.0.1", 0)) for _ in range(12)]
        ports = [s.getsockname()[1] for s in held]
        for s in held:
            s.close()
        self.ports = [ports[n * 4:n * 4 + 4] for n in range(3)]
        self.peers = ",".join(f"node-{n + 1}=grpc=http://127.0.0.1:{p[1]};http=http://127.0.0.1:{p[0]};redwire=127.0.0.1:{p[2]}" for n, p in enumerate(self.ports))
        self.run = [None] * 3
        for n in range(3):
            self.start(n)
        end = time.monotonic() + 60
        while not sql(self.ports[0][0], "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)")[0]:
            assert time.monotonic() < end, self.log(0)[-3000:]
            time.sleep(0.5)

    def start(self, n):
        home = self.root / f"node-{n + 1}"
        home.mkdir(exist_ok=True)
        p = self.ports[n]
        env = {"PATH": os.environ["PATH"], "HOME": str(home), "RUST_LOG": "info", "REDDB_TOPOLOGY": "cluster", "REDDB_CLUSTER_ID": "speed", "REDDB_CLUSTER_REPLICATION_FACTOR": "3",
               "REDDB_CLUSTER_COMMIT_POLICY": "quorum", "REDDB_CLUSTER_RANGES_PER_COLLECTION": self.ranges, "REDDB_CLUSTER_PEERS": self.peers, "REDDB_NODE_ID": f"node-{n + 1}",
               "REDDB_SUPERVISOR_SHARED_SECRET": "0123456789abcdef" * 4, "RED_BACKUP_ON_SHUTDOWN": "0", "REDDB_AUTH": "false", "REDDB_REQUIRE_AUTH": "false", "REDDB_VAULT": "false", "REDDB_BOOTSTRAP_PRESET": "simple"}
        argv = [self.red, "server", "--role", "cluster-member", "--path", str(home.resolve() / "data.rdb"), "--no-auth"]
        for flag, port in zip(("--http-bind", "--grpc-bind", "--wire-bind", "--pg-bind"), p):
            argv += [flag, f"127.0.0.1:{port}"]
        with open(home / "server.log", "ab") as log:
            self.run[n] = subprocess.Popen(argv, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)

    def log(self, n):
        return re.sub(r"\x1b\[[0-9;]*m", "", (self.root / f"node-{n + 1}" / "server.log").read_text("utf8", "replace"))

    def kill(self, n):
        self.run[n].kill()
        self.run[n].wait()

    def close(self):
        for n in range(3):
            self.kill(n)
        shutil.rmtree(self.root, ignore_errors=True)


def ask(link, text):
    link.request("POST", "/query", json.dumps({"query": text}), {"content-type": "application/json"})
    answer = link.getresponse()
    body = answer.read()
    return answer.status == 200 and b'"ok":false' not in body, body


def sql(port, text, timeout=60):
    try:
        link = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
        return ask(link, text)
    except (OSError, http.client.HTTPException) as problem:
        return False, repr(problem).encode()


def client(who, port, begin, seconds, out):
    link, times, bad, at = http.client.HTTPConnection("127.0.0.1", port, timeout=30), [], 0, who * 10_000_000
    link.connect()
    link.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    time.sleep(max(0, begin - time.time()))
    while time.time() < begin + seconds:
        at += 1
        t = time.perf_counter()
        good, body = ask(link, f"INSERT INTO t (id, v) VALUES ({at}, 'a value of about forty characters, no more')")
        times.append(time.perf_counter() - t)
        if not good:
            bad += 1
            if bad == 1:
                print("  refused", body[:200], flush=True)
    out.put((len(times) - bad, bad, times))


def writes(reds, order, seconds):
    rates = {name: [] for name in reds}
    for name in order:
        c = Cluster(reds[name])
        try:
            time.sleep(5)
            out, begin = multiprocessing.Queue(), time.time() + 2
            work = [multiprocessing.Process(target=client, args=(k + 1, c.ports[k % 3][0], begin, seconds, out)) for k in range(8)]
            for p in work:
                p.start()
            got = [out.get() for _ in work]
            for p in work:
                p.join()
            times = sorted(t for g in got for t in g[2])
            rate = sum(g[0] for g in got) / seconds
            rates[name].append(rate)
            print(f"RUN {name}: {rate:.0f} INSERTs per second, refused {sum(g[1] for g in got)}, p50 {times[len(times) // 2] * 1000:.2f} ms, p99 {times[len(times) * 99 // 100] * 1000:.2f} ms", flush=True)
        finally:
            c.close()
    middle = {name: statistics.median(r) for name, r in rates.items()}
    a, b = reds
    print("RUN median", {k: round(v) for k, v in middle.items()}, f"{b} against {a}: {(middle[b] / middle[a] - 1) * 100:+.1f}%", flush=True)


def copy(red, rows):
    c = Cluster(red, "1")
    try:
        t = time.monotonic()
        for first in range(1, rows + 1, 5000):
            text = ",".join(f"({k}, 'a value of about forty characters, no more')" for k in range(first, min(first + 5000, rows + 1)))
            good, body = sql(c.ports[0][0], "INSERT INTO t (id, v) VALUES " + text)
            assert good, body[:400]
        size = {n + 1: sum(f.stat().st_size for f in (c.root / f"node-{n + 1}").rglob("*") if f.is_file()) >> 20 for n in range(3)}
        print(f"RUN {rows} rows written in {time.monotonic() - t:.1f} s, MiB per server {size}", flush=True)
        # One of them owns the only range: a stop of the owner makes a copy take over.
        for who in range(3):
            c.kill(who)
            other = (who + 1) % 3
            t, tries = time.monotonic(), 0
            while not sql(c.ports[other][0], f"INSERT INTO t (id, v) VALUES ({rows * 2 + who * 1000 + tries}, 'later')")[0]:
                tries += 1
                assert time.monotonic() - t < 90
            took = time.monotonic() - t
            before = [len(c.log(n)) for n in range(3)]
            t = time.monotonic()
            c.start(who)
            found = ""
            while not found and time.monotonic() - t < (600 if took > 1 else 60):
                time.sleep(0.25)
                for n in range(3):
                    for line in c.log(n)[before[n]:].splitlines():
                        if "self-healing" in line or "mirror resumed" in line or "reset range rows" in line:
                            if "self-healing" in line:
                                found = line
                            print("  LOG", n + 1, line[:330], flush=True)
                    before[n] = len(c.log(n))
            print(f"RUN node-{who + 1} stopped: next write after {took:.1f} s (owner before: {took > 1}), equal {time.monotonic() - t:.1f} s after its start: {bool(found)}", flush=True)
            time.sleep(5)
    finally:
        c.close()


if __name__ == "__main__":
    if sys.argv[1] == "writes":
        writes({"main": sys.argv[2], "change": sys.argv[3]}, [{"a": "main", "b": "change"}[x] for x in sys.argv[4]], int(sys.argv[5]))
    else:
        copy(sys.argv[2], int(sys.argv[3]))
