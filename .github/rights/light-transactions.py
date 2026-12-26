"""light-transactions.py main=RED list=RED: how many small transactions does a server with two replicas commit (B-1208)?
The programs in this order, then once more in the opposite order.

One table of 100,000 rows, saved. Two replicas follow. CLIENTS (8) clients, each with one connection on the PostgreSQL
port, repeat for SECONDS (60) s: BEGIN, two UPDATEs of one row by its key, COMMIT. Every client has its own rows, so none
waits for a row of another. A short warm-up of 5 s comes first, because the records that wait for the replicas must pile
up (up to about 2,000): that is what is measured.
Checked: SUM(n) is twice the number of confirmed COMMITs, on the primary, on both replicas after they caught up, and on
the primary after kill -9 and a new start. A turn with WRONG or without both replicas counts for nothing.
Deciding numbers: commits_per_s and commit_p99_ms. About 7 minutes with two programs; it stops itself at 14.
Made-up data on loopback, no login. The primary has the cores CORES (0-2), replicas and clients have the rest."""
import hashlib, http.client, json, os, shutil, socket, struct, subprocess, sys, threading, time

PROGRAMS = [a.split("=", 1) for a in sys.argv[1:]]
assert len(PROGRAMS) >= 2 and PROGRAMS[0][0] == "main", "use: main=RED list=RED"
CLIENTS, SECONDS, WARM = int(os.environ.get("CLIENTS", "8")), float(os.environ.get("SECONDS", "60")), 5.0
CORES = os.environ.get("CORES", "0-2")
REST = os.environ.get("REST", f"3-{os.cpu_count() - 1}")
assert "REST" in os.environ or os.cpu_count() >= 5, "the primary needs three cores and the others at least two"
ROWS, WORK, LIMIT, PORT = 100_000, os.path.abspath("work-light"), 14 * 60, 16300
NAMES = ("primary", "replica1", "replica2")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
BEGAN = time.time()
os.sched_setaffinity(0, {c for part in REST.split(",") for c in range(int(part.split("-")[0]), int(part.split("-")[-1]) + 1)})


def ports(name):
    """HTTP, gRPC, RedWire, PostgreSQL"""
    first = PORT + 10 * NAMES.index(name)
    return first, first + 1, first + 2, first + 3


def ask(name, sql, path="/query"):
    wire = http.client.HTTPConnection("127.0.0.1", ports(name)[0], timeout=120)
    try:
        wire.request("POST", path, json.dumps({"query": sql} if sql else {}), {"content-type": "application/json"})
        answer = wire.getresponse()
        text = answer.read()
    finally:
        wire.close()
    if answer.status != 200:
        raise RuntimeError(f"{name}: {answer.status} {(sql or path)[:80]}: {text[:300]}")
    return json.loads(text)


def number(name, sql):
    return int(ask(name, sql)["result"]["records"][0]["values"]["n"])


def start(red, name):
    web, grpc, wire, pg = ports(name)
    folder = f"{WORK}/{name}"
    os.makedirs(folder, exist_ok=True)
    role = ["--role", "primary"] if name == "primary" else ["--role", "replica", "--primary-addr", f"http://127.0.0.1:{ports('primary')[1]}"]
    log = open(f"{folder}/log", "ab")
    process = subprocess.Popen(["taskset", "-c", CORES if name == "primary" else REST, os.path.abspath(red), "server",
                                f"--path={folder}/a.rdb", "--no-auth", *role, "--http-bind", f"127.0.0.1:{web}",
                                "--grpc-bind", f"127.0.0.1:{grpc}", "--wire-bind", f"127.0.0.1:{wire}",
                                "--pg-bind", f"127.0.0.1:{pg}"], env=ENV, stdout=log, stderr=log, cwd=folder)
    began = time.time()
    while time.time() - began < 60:
        if process.poll() is not None:
            break
        try:
            ask(name, "SELECT 1 AS n")
            return process
        except (OSError, RuntimeError):
            time.sleep(.05)
    process.kill()
    raise SystemExit(f"{name} does not start: " + open(f"{folder}/log", errors="replace").read()[-1500:])


class Pg:
    """The PostgreSQL protocol with one simple query at a time."""

    def __init__(self):
        self.wire = socket.create_connection(("127.0.0.1", ports("primary")[3]), 30)
        self.wire.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.read = self.wire.makefile("rb")
        body = struct.pack("!I", 196608) + b"user\0reddb\0database\0reddb\0\0"
        self.wire.sendall(struct.pack("!I", len(body) + 4) + body)
        self.until_ready("the login")

    def until_ready(self, sql):
        error, done = None, None
        while True:
            head = self.read.read(5)
            if len(head) < 5:
                raise RuntimeError(f"the server closed the connection at {sql}")
            body = self.read.read(struct.unpack("!I", head[1:])[0] - 4)
            if head[:1] == b"E":
                error = body.replace(b"\0", b" ").decode(errors="replace")
            elif head[:1] == b"C":
                done = body.rstrip(b"\0").decode()
            elif head[:1] == b"R" and body != b"\0\0\0\0":
                raise RuntimeError("the server asks for a password")
            elif head[:1] == b"Z":
                if error:
                    raise RuntimeError(f"{sql}: {error[:300]}")
                return done

    def query(self, sql):
        text = sql.encode() + b"\0"
        self.wire.sendall(b"Q" + struct.pack("!I", len(text) + 4) + text)
        return self.until_ready(sql)


def used_cpu(process):
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def share(values, part):
    return round(values[min(len(values) - 1, int(len(values) * part))] * 1000, 2)


def load(primary):
    """Returns the numbers of the measured time and all confirmed COMMITs."""
    zero, confirmed, commits, whole, failed = time.time(), [0] * CLIENTS, [], [], []
    stop = zero + WARM + SECONDS
    guard = threading.Lock()

    def client(lane):
        mine, all_mine, count = [], [], 0
        try:
            wire, step = Pg(), lane * 7919
            while time.time() < stop:
                step += 7919
                first = (step % (ROWS // CLIENTS // 2)) * CLIENTS + lane
                second = first + ROWS // 2
                began = time.time()
                wire.query("BEGIN")
                for key in (first, second):
                    done = wire.query(f"UPDATE accounts SET n = n + 1 WHERE id = {key}")
                    if done != "UPDATE 1":
                        raise RuntimeError(f"id {key}: {done}")
                sent = time.time()
                wire.query("COMMIT")
                end = time.time()
                count += 1
                if began >= zero + WARM and end <= stop:
                    mine.append(end - sent)
                    all_mine.append(end - began)
        except Exception as error:
            failed.append(f"client {lane}: {str(error)[:300]}")
        with guard:
            confirmed[lane] = count
            commits.extend(mine)
            whole.extend(all_mine)

    clients = [threading.Thread(target=client, args=(lane,)) for lane in range(CLIENTS)]
    for thread in clients:
        thread.start()
    time.sleep(max(0, zero + WARM - time.time()))
    cpu = used_cpu(primary)
    time.sleep(max(0, stop - time.time()))
    cpu = used_cpu(primary) - cpu
    for thread in clients:
        thread.join()
    if failed:
        raise RuntimeError("; ".join(failed[:2]))
    commits.sort()
    whole.sort()
    return dict(commits_per_s=round(len(commits) / SECONDS), commit_median_ms=share(commits, .5), commit_p99_ms=share(commits, .99),
                commit_longest_ms=share(commits, 1), transaction_median_ms=share(whole, .5), transaction_p99_ms=share(whole, .99),
                primary_cpu_us_per_transaction=round(cpu / max(1, len(commits)) * 1e6)), sum(confirmed)


def caught_up(name, expected, limit):
    """Seconds until the replica has everything, and what it has at the end."""
    began, seen = time.time(), None
    while time.time() - began < limit:
        try:
            seen = number(name, "SELECT COUNT(*) AS n FROM accounts"), number(name, "SELECT SUM(n) AS n FROM accounts")
        except (OSError, RuntimeError, KeyError, IndexError, TypeError) as error:
            seen = str(error)[:200]
        if seen == expected:
            break
        time.sleep(.25)
    return round(time.time() - began, 1), seen


def one(turn, name, red):
    shutil.rmtree(WORK, True)
    servers = {}
    try:
        for server in NAMES:
            servers[server] = start(red, server)
        ask("primary", "CREATE TABLE accounts (id INTEGER PRIMARY KEY, n INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(0, ROWS, 1000):
            ask("primary", "INSERT INTO accounts (id, n, note) VALUES " + ",".join(
                f"({i}, 0, 'account number {i}')" for i in range(first, first + 1000)))
        ask("primary", "", "/checkpoint")
        for server in NAMES[1:]:
            took, seen = caught_up(server, (ROWS, 0), 60)
            if seen != (ROWS, 0):
                raise SystemExit(f"STOPPED: {server} does not follow, it has {seen}")
        out, confirmed = load(servers["primary"])
        expected = ROWS, 2 * confirmed
        seen = {"primary": caught_up("primary", expected, 1)[1]}
        for server in NAMES[1:]:
            out[server + "_behind_s"], seen[server] = caught_up(server, expected, 60)
        servers["primary"].kill()
        servers["primary"].wait()
        servers["primary"] = start(red, "primary")
        seen["after the kill"] = caught_up("primary", expected, 1)[1]
        good = all(value == expected for value in seen.values())
        print("RESULT", turn, name, json.dumps(out), flush=True)
        print("ROWS", turn, name, "good" if good else f"WRONG expected {expected}, got {seen}", flush=True)
    finally:
        for server, process in servers.items():
            process.kill()
            process.wait()
            shutil.copy(f"{WORK}/{server}/log", f"server-{turn}-{name}-{server}.log")


sums = [hashlib.sha256(open(red, "rb").read()).hexdigest() for _, red in PROGRAMS]
assert len(set(sums)) == len(sums), "two programs are the same file"
for (name, red), checksum in zip(PROGRAMS, sums):
    print("PROGRAM", name, subprocess.run([red, "--version"], capture_output=True, text=True).stdout.strip()[:80], checksum, flush=True)
for turn, (name, red) in enumerate(PROGRAMS + PROGRAMS[::-1]):
    left = LIMIT - (time.time() - BEGAN)
    if left < SECONDS + 100:
        raise SystemExit(f"STOPPED before turn {turn}: only {round(left)} s left of the limit")
    one(turn, name, red)
shutil.rmtree(WORK, True)
print("END after", round((time.time() - BEGAN) / 60, 1), "minutes", flush=True)
