"""One UPDATE of many rows as one commit: what it costs, and what a kill or a full disk leaves.
usage: whole_statement.py PART old=PROGRAM new=PROGRAM [name=PROGRAM]...

PART kind    200,000 rows changed in a table of 2,000,000: time, memory, waits of another table, the save after it
     trace   the same with a program that says who asks for a save
     two     2,000,000 rows changed in a container with 2 GB, budget found by the server; kills, and the start after them
     two1    the same with a budget of 1 GiB
     disk    400,000 rows, a disk that gets full inside the statement, and kills late in the statement
     diskp   the same on a primary
     log     2,000,000 rows: kills while the log is written, aimed by its size, and the start with 2 GB right after the save
     size    100,000 to 1,200,000 rows with 2 GB: where does the server end, before and now
     load    200,000 rows of 4 KB loaded with 2 GB, without a save of the client
     widesize 30,000 to 150,000 rows of 4 KB with 2 GB
     curve   where the memory of one statement goes: 400,000 rows, sampled all the time, two kinds of server
     wide    the same with 60,000 rows of 4 KB
     unique  a refused UPDATE of 20,000 rows: how many rows stay changed
     cpu     processor time for one UPDATE of 1, 2 and 100 rows, also with 6 connections
     trim    400,000 rows: what giving the memory back costs
     small   1 to 5,000 rows, one statement each in turns; the old one runs twice, so the noise is known
Every sum has to be the one before or the one after the statement. A refusal is reported, never passed over."""
import collections, os, re, shutil, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request
import psycopg2
import bench_common as common

PART = sys.argv[1]
PORT = 56700
RED = {name: os.path.abspath(path) for name, path in (pair.split("=", 1) for pair in sys.argv[2:])}
PAIR = ("old", "new")
bad = []
def say(text): print(text, flush=True)
def sh(*a, check=True): return subprocess.run(a, check=check, capture_output=True, text=True).stdout.strip()

class Server:
    """In a container, so that a limit of the memory is a real one."""
    def __init__(self, which, folder, port=PORT, limit=None, budget=None, role=None, bounded=True, log=None):
        self.log_filter = log; self.bounded = bounded; self.which, self.folder, self.port, self.limit, self.budget, self.role = which, folder, port, limit, budget, role
        self.name = f"red{port}"; self.starts = 0; self.start()
    def start(self):
        sh("docker", "rm", "-f", self.name, check=False)
        a = ["docker", "run", "-d", "--name", self.name, "--network", "host", "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{self.folder}:/data", "-v", f"{RED[self.which]}:/red:ro"]
        if self.limit: a += ["-m", self.limit, "--memory-swap", self.limit]
        if self.budget: a += ["-e", f"REDDB_MEMORY_BUDGET={self.budget}"]
        if self.log_filter: a += ["-e", f"RUST_LOG={self.log_filter}"]
        a += ["ubuntu:24.04", "/red", "server", "--path", "/data/data.rdb", *(["--bounded-disk-residency"] if self.bounded and not self.role else []), "--no-log-file", "--pg-bind", f"127.0.0.1:{self.port}", "--http-bind", f"127.0.0.1:{self.port + 1}"]
        if self.role: a += ["--role", self.role]
        begin = time.monotonic(); sh(*a); self.starts += 1
        self.pid = sh("docker", "inspect", "-f", "{{.State.Pid}}", self.name)
        while True:
            try: common.cursor(self.port).connection.close(); break
            except psycopg2.Error as error:
                if not self.alive() or time.monotonic() - begin > 900:
                    self.show("the start failed"); raise SystemExit(f"FAILED: no start of {self.which}: {error} {self.state()}")
                time.sleep(0.2)
        self.took = time.monotonic() - begin
    def alive(self): return sh("docker", "inspect", "-f", "{{.State.Running}}", self.name, check=False) == "true"
    def state(self): return sh("docker", "inspect", "-f", "exit {{.State.ExitCode}}, out of memory {{.State.OOMKilled}}", self.name, check=False)
    def peak(self):
        try: return int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{self.pid}/status").read())[1]) // 1024
        except (OSError, TypeError): return -1
    def log(self): r = subprocess.run(["docker", "logs", self.name], capture_output=True, text=True); return re.sub(r"\[[0-9;]*[A-Za-z]", "", r.stdout + r.stderr).splitlines()   # the colours cut "held_ms=" in two
    def show(self, why):
        say(f"  --- log, {why}: {self.state()}")
        for line in self.log()[-25:]: say("  LOG " + line[:400])
    def kill(self): sh("docker", "kill", "-s", "KILL", self.name, check=False); sh("docker", "wait", self.name, check=False)
    def stop(self): sh("docker", "stop", "-t", "600", self.name, check=False); sh("docker", "rm", "-f", self.name, check=False)

class Ended(Exception): pass
NOTE = ""
def fill(port, first, end, table="a", save_each=None):
    cur = common.cursor(port)
    step = 100 if NOTE else 5000   # a statement over 1 MiB closes the connection
    for x in range(first, end, step):
        if save_each and x > first and x % save_each == 0: common.save(port)
        for turn in range(60):
            try: cur.execute(f"INSERT INTO {table} (id, v, note) VALUES " + ", ".join(f"({i}, 1, 'note {i}{NOTE}')" for i in range(x, min(end, x + step)))); break
            except psycopg2.Error as error:
                name = f"red{port}"
                if sh("docker", "inspect", "-f", "{{.State.Running}}", name, check=False) != "true":
                    raise Ended(f"the server ended after {x - first:,} loaded rows of {table}: " + sh("docker", "inspect", "-f", "exit {{.State.ExitCode}}, out of memory {{.State.OOMKilled}}", name, check=False))
                if turn == 59 or cur.connection.closed: raise
                say(f"  INSERT refused, again: {str(error).splitlines()[0][:200]}"); time.sleep(1)
    cur.connection.close()

def tables(port, rows, save_each=None):
    cur = common.cursor(port)
    for t in "ao": cur.execute(f"CREATE TABLE {t} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    begin = time.monotonic(); fill(port, 0, rows, "a", save_each); loaded = time.monotonic() - begin
    say(f"  loaded {rows:,} rows in {loaded:.0f} s, save {common.save(port):.1f} s")

def total(port):
    cur = common.cursor(port); cur.execute("SELECT COUNT(*), SUM(v) FROM a"); a = cur.fetchone(); cur.connection.close()
    return int(a[0]), int(a[1])

class Update(threading.Thread):
    def __init__(self, port, first, rows):
        super().__init__(daemon=True); self.rows, self.sql, self.error = rows, f"UPDATE a SET v = v + 1 WHERE id >= {first} AND id < {first + rows}", None
        self.cur = common.cursor(port); self.done = threading.Event(); self.took = 0
    def run(self):
        begin = time.monotonic()
        try:
            self.cur.execute(self.sql)
            if self.cur.rowcount != self.rows: self.error = f"{self.cur.rowcount} rows instead of {self.rows}"
        except psycopg2.Error as error: self.error = (str(error).splitlines() or ["connection lost"])[0]
        self.took = time.monotonic() - begin; self.done.set()

class Beside(threading.Thread):
    """One client that inserts into another table. The longest wait of each phase."""
    ids = 0
    def __init__(self, port):
        super().__init__(daemon=True); self.cur, self.stop, self.phase = common.cursor(port), threading.Event(), "?"
        self.longest, self.count, self.error = collections.defaultdict(float), collections.Counter(), None
    def run(self):
        try:
            while not self.stop.is_set():
                Beside.ids += 1; phase, begin = self.phase, time.monotonic()
                self.cur.execute(f"INSERT INTO o (id, v, note) VALUES ({Beside.ids}, 1, 'x')")
                self.longest[phase] = max(self.longest[phase], time.monotonic() - begin); self.count[phase] += 1
        except psycopg2.Error as error: self.error = str(error).splitlines()[0]

SAVES = ("checkpoint held writers", "republishes a whole collection", "a whole collection is copied ahead", "applied cold delta")
def saves(lines):
    """How often each kind of save ran on table `a`, and the longest time it held the writers."""
    found, held = collections.Counter(), 0
    for line in lines:
        if "held_ms=" in line and SAVES[0] in line: held = max(held, int(re.search(r"held_ms=(\d+)", line)[1])); found["saves"] += 1
        for text, name in ((SAVES[1], "whole copies of a"), (SAVES[2], "copied ahead a"), (SAVES[3], "small saves of a")):
            if text in line and re.search(r'collection="?a"?[ ,]|collection="?a"?$', line): found[name] += 1
    return dict(found), held

def counters(port):
    """What the server counts about its saves."""
    text = urllib.request.urlopen(f"http://127.0.0.1:{port + 1}/metrics", timeout=120).read().decode()
    return {name: float(value) for name, value in re.findall(r"^reddb_(checkpoint_\S+_total(?:\{[^}]*\})?) (\S+)$", text, re.M)}

class Probe(threading.Thread):
    """Asks one address again and again, as a health check does. The longest answer of each phase."""
    def __init__(self, port, path):
        super().__init__(daemon=True); self.url, self.path, self.stop, self.phase = f"http://127.0.0.1:{port + 1}{path}", path, threading.Event(), "before"
        self.longest, self.answers = collections.defaultdict(float), collections.Counter()
    def run(self):
        while not self.stop.wait(0.2):
            phase, begin = self.phase, time.monotonic()
            try: answer = urllib.request.urlopen(self.url, timeout=120).status
            except urllib.error.HTTPError as error: answer = error.code
            except OSError as error: answer = str(error)[:40]
            self.longest[phase] = max(self.longest[phase], time.monotonic() - begin); self.answers[phase, answer] += 1

def kind():
    ROWS, CHANGED = 2_000_000, 200_000
    out = []
    for run, which in enumerate(("trace",) if PART == "trace" else ("old", "new", "new", "old")):
        with tempfile.TemporaryDirectory() as folder:
            server = Server(which, folder); say(f"== {which}, run {run}"); tables(PORT, ROWS)
            for turn in range(3):
                before = total(PORT); at = len(server.log()); beside = Beside(PORT); beside.phase = "before"; beside.start()
                probes = [Probe(PORT, "/health"), Probe(PORT, "/metrics")]; [x.start() for x in probes]; time.sleep(2)
                counted = counters(PORT)
                for x in (beside, *probes): x.phase = "statement"
                u = Update(PORT, turn * CHANGED, CHANGED); u.start(); u.join()
                say(f"  counted in the statement: { {k: int(v - counted.get(k, 0)) for k, v in counters(PORT).items() if v != counted.get(k, 0)} }")
                time.sleep(0.2); in_statement = saves(server.log()[at:]); at = len(server.log())
                for x in (beside, *probes): x.phase = "save"
                save = common.save(PORT); time.sleep(1)
                for x in (beside, *probes): x.stop.set(); x.join()
                for x in probes: say(f"PROBE {which} | run {run}, turn {turn} | {x.path} | longest answer: " + ", ".join(f"{phase} {x.longest[phase]:.2f} s" for phase in ("before", "statement", "save")) + f" | answers {dict(x.answers)}")
                after_it = saves(server.log()[at:])
                if u.error or beside.error: raise SystemExit(f"FAILED: {u.error} {beside.error}")
                if total(PORT) != (before[0], before[1] + CHANGED): raise SystemExit("FAILED: wrong sum")
                say(f"KIND {which} | run {run}, turn {turn} | UPDATE {u.took:.1f} s | save after it {save:.1f} s | longest wait of another table: before {beside.longest['before']:.2f} s, in the statement {beside.longest['statement']:.2f} s, in the save {beside.longest['save']:.2f} s | in the statement {in_statement[0]}, held {in_statement[1]} ms | after it {after_it[0]}, held {after_it[1]} ms | peak {server.peak()} MB")
                out.append((which, u.took, save, beside.longest["statement"], beside.longest["save"], in_statement[1] / 1000, after_it[1] / 1000, after_it[0].get("whole copies of a", 0), server.peak()))
            for line in server.log():
                if "TRACE" in line: say("  " + line[:300])
                elif any(text in line for text in SAVES[1:3]) and re.search(r'collection="?a"?[ ,]', line): say("  LOG " + line[:330])
                elif re.search(r'trigger|pressure|volume|working set', line): say("  LOG " + line[:500])
                elif SAVES[0] in line and int((re.search(r"held_ms=(\d+)", line) or [0, 0])[1]) >= 1000: say("  LOG " + line[:900])   # who asked for it, and which step was long
            server.stop()
    if PART == "trace": return
    names = ("UPDATE", "save after it", "longest wait in the statement", "longest wait in the save", "longest hold in the statement", "longest hold after it", "whole copies after it", "peak MB")
    say("\n| | old, middle (longest) | new, middle (longest) |\n|---|---:|---:|")
    for n, name in enumerate(names, 1):
        cells = []
        for which in PAIR: v = sorted(x[n] for x in out if x[0] == which); cells.append(f"{v[len(v) // 2]:.1f} ({v[-1]:.1f})")
        say(f"| {name} | {cells[0]} | {cells[1]} |")

def check(server, before, after, what, confirmed):
    now = total(server.port); state = "before" if now == before else "after" if now == after else "IN PART"
    wrong = state == "IN PART" or (confirmed and now != after)
    if wrong: bad.append(f"{server.which}: {what}: {state}, confirmed {confirmed}")
    say(f"  {'WRONG' if wrong else 'right'}: {what} | confirmed {confirmed} | {state} {now} | before {before}, after {after}")
    return now

def two(budget):
    """The statement has the memory of the whole machine. The start after the kill has 2 GB."""
    ROWS, CHANGED = 2_200_000, 2_000_000
    for which in ("new", "old"):
        folder = tempfile.mkdtemp()
        server = Server(which, folder, budget=budget); say(f"== {which}, budget {budget or 'found by the server'}"); tables(PORT, ROWS)
        now = total(PORT); took = None
        for what, share in (("no kill", None), ("kill after the answer", 1), ("kill at 50%", 0.5), ("kill at 75%", 0.75), ("kill at 90%", 0.9), ("kill at 97%", 0.97)):
            before, after = now, (now[0], now[1] + CHANGED); beside = Beside(PORT); beside.phase = "x"; beside.start()
            u = Update(PORT, 0, CHANGED); u.start()
            u.done.wait(3600 if share in (None, 1) else took * share)
            peak, alive, answered = server.peak(), server.alive(), u.done.is_set()
            say(f"TWO {which} | {what} | answered {answered}, {u.took:.0f} s, error {u.error if answered else None} | server runs {alive} {'' if alive else server.state()} | peak {peak} MB | longest wait of another table {beside.longest['x']:.1f} s")
            if share is None:
                if u.error: server.show("the UPDATE failed"); raise SystemExit("FAILED: no UPDATE of 2,000,000 rows to look at")
                took = u.took
            elif answered and u.error: bad.append(f"{which}: {what}: refused: {u.error}")
            beside.stop.set()
            if share is not None:
                server.kill(); u.done.wait(60); server.limit = "2g"; server.start()
                say(f"  start with 2 GB: {server.took:.1f} s, peak {server.peak()} MB of 2048")
            now = check(server, before, after, what, answered and not u.error)
            say(f"  save: {common.save(PORT):.1f} s, peak {server.peak()} MB")
            server.stop(); server.limit = None; server.start()
        server.stop(); shutil.rmtree(folder, ignore_errors=True)

def log_part():
    """Kills in the moment when the rows go into the log, and one after the save the statement asks for."""
    ROWS, CHANGED = 2_200_000, 2_000_000; out = []
    def size(folder):
        """All files of the log. One can go away in between."""
        found = 0
        for at, _, names in os.walk(folder):
            for n in names:
                if "uwal" in n:
                    try: found += os.path.getsize(os.path.join(at, n))
                    except OSError: pass
        return found
    def replayed(server):
        lines = [line for line in server.log() if "mid-replay" in line]
        for line in lines[:2] + lines[-1:]: say("  LOG " + line[:300])
        return len(lines)
    for which in ("new",):
        folder = tempfile.mkdtemp(); server = Server(which, folder); say(f"== {which}"); tables(PORT, ROWS); now = total(PORT)
        # Without a kill: how far the log grows, how long until it is cut, and what others wait for.
        before, first = now, size(folder); most = first; beside = Beside(PORT); beside.phase = "statement"; beside.start()
        u = Update(PORT, 0, CHANGED); u.start()
        while not u.done.is_set(): most = max(most, size(folder)); time.sleep(0.02)
        answered = time.monotonic(); beside.phase = "after"; most = max(most, size(folder))
        if u.error: raise SystemExit(f"FAILED: no UPDATE to look at: {u.error}")
        while size(folder) > (first + most) // 2 and time.monotonic() - answered < 240: time.sleep(0.1)
        cut, left, peak = time.monotonic() - answered, size(folder), server.peak(); time.sleep(1); beside.stop.set(); beside.join()
        if beside.error: raise SystemExit(f"FAILED: {beside.error}")
        grown = most - first
        say(f"LOG {which} | no kill | {u.took:.0f} s | log {first >> 20} to {most >> 20} MB, {left >> 20} MB {cut:.1f} s after the answer | longest wait of another table: {beside.longest['statement']:.1f} s in the statement, {beside.longest['after']:.1f} s after it | peak {peak} MB, {peak * 1048576 / CHANGED:,.0f} bytes for each row")
        out.append(f"{which} | statement {u.took:.0f} s, peak {peak} MB | log cut {cut:.1f} s after the answer | wait of others {beside.longest['statement']:.1f} / {beside.longest['after']:.1f} s")
        now = check(server, before, (now[0], now[1] + CHANGED), "no kill", True)
        server.kill(); server.limit = "2g"; server.start(); count = replayed(server)
        say(f"  start with 2 GB after the save: {server.took:.1f} s, peak {server.peak()} MB, saves in the start {count}"); out.append(f"{which} | start with 2 GB, kill after the save: {server.took:.1f} s")
        now = check(server, now, now, "kill after the save", True)
        for share in (0.1, 0.4, 0.7, 0.95):
            for turn in range(3):
                common.save(PORT); server.stop(); server.limit = None; server.start(); total(PORT)
                before, after, first = now, (now[0], now[1] + CHANGED), size(folder)
                u = Update(PORT, 0, CHANGED); u.start()
                while not u.done.is_set() and size(folder) - first < grown * share: time.sleep(0.001)
                sh("sudo", "kill", "-9", str(server.pid)); done = u.done.is_set() and not u.error; seen = size(folder) - first
                sh("docker", "wait", server.name, check=False); u.done.wait(60)
                server.limit = "2g"; server.start(); count = replayed(server)
                hit = not done and seen > 0
                say(f"LOG {which} | kill aimed at {share:.0%} of the log | {'HIT' if hit else 'MISSED'}: {seen >> 20} of {grown >> 20} MB, answered {done} | start with 2 GB {server.took:.1f} s, peak {server.peak()} MB, saves in the start {count}")
                now = check(server, before, after, f"kill at {share:.0%} of the log", done)
                if hit: out.append(f"{which} | kill at {seen * 100 // grown}% of the log: {'before' if now == before else 'after' if now == after else 'IN PART'}, start {server.took:.1f} s"); break
            else: bad.append(f"{which}: no kill hit the log at {share:.0%}")
        server.stop(); shutil.rmtree(folder, ignore_errors=True)
    say(""); [say("| " + line + " |") for line in out]

def size(ROWS=1_300_000, sizes=(600_000, 650_000, 700_000, 800_000), budgets=(None, 1 << 30), caches=("empty", "full")):
    """What works with 2 GB on `main` has to work with the new one. More has to be refused with a clear error."""
    global NOTE
    out, works = [], {}
    def read(): begin = time.monotonic(); cur = common.cursor(PORT); cur.execute("SELECT COUNT(*), SUM(v) FROM o"); cur.fetchone(); cur.connection.close(); return time.monotonic() - begin
    for budget in budgets:
        for which in ("new", "old"):
            folder = tempfile.mkdtemp(); server = Server(which, folder, limit="2g", budget=budget); label = "2 GB" if budget is None else "1 GiB"
            say(f"== {which}, 2 GB, budget {budget or 'found by the server'}"); tables(PORT, ROWS, 25_000 if NOTE else None)
            if "full" in caches:
                note, NOTE = NOTE, " " + "x" * 4000; fill(PORT, 0, 200_000, "o", 25_000); NOTE = note; common.save(PORT)   # 800 MB that others read
            now = total(PORT)
            for rows in sizes:
                for cache in caches:
                    server.stop(); server.start(); before, after = now, (now[0], now[1] + rows); speed = ""
                    if cache == "full": read(); read(); speed = f" | read of another table {read():.1f} s before"
                    u = Update(PORT, 0, rows); u.start(); u.join(); peak, alive = server.peak(), server.alive()
                    if speed and alive: speed += f", {read():.1f} s and {read():.1f} s after"
                    result = f"{which} | budget {label} | {rows:,} rows, cache {cache} | {u.took:.1f} s | {'done' if not u.error else 'FAILED ' + u.error} | server runs {alive} {'' if alive else server.state()} | peak {peak} MB{speed}"
                    died = ""
                    if not u.error:
                        try: result += f" | save after it {common.save(PORT):.1f} s, peak {server.peak()} MB"
                        except OSError as error: died = f"the save after it failed: {error}"; result += f" | {died}, {server.state()}"; alive = server.alive()
                    say("SIZE " + result); out.append(result); works[which, budget, rows, cache] = not u.error and not died
                    if not alive: server.start()
                    now = check(server, before, after, f"{rows:,} rows", not u.error)
                    if not alive or (u.error and "memory limit" not in u.error): bad.append(f"{which}: {rows:,} rows, cache {cache}, budget {label}: no clear refusal: {u.error} {died}")
            server.stop(); shutil.rmtree(folder, ignore_errors=True)
    for (which, budget, rows, cache), done in works.items():
        if which == "old" and done and not works["new", budget, rows, cache]: bad.append(f"new: {rows:,} rows, cache {cache}, budget {budget}: works with the old one only")
    say(""); [say("| " + line + " |") for line in out]

def load():
    """Rows of 4 KB with 2 GB and no save of the client's own: does a plain load end the server, before and now?"""
    global NOTE
    for first in (1_300_000, 0):
        for which in ("old", "new", "new", "old"):
            folder = tempfile.mkdtemp(); server = Server(which, folder, limit="2g"); NOTE = ""; tables(PORT, first)
            NOTE = " " + "x" * 4000; begin = time.monotonic(); result = "done"
            try: fill(PORT, 0, 200_000, "o")
            except Ended as error: result = str(error); server.show("the load ended the server")
            say(f"LOAD {which} | {first:,} short rows in another table before | 200,000 rows of 4 KB: {result} | {time.monotonic() - begin:.0f} s | peak {server.peak()} MB")
            if result != "done": bad.append(f"{which}: a load ends the server, {first:,} rows before")
            server.stop(); shutil.rmtree(folder, ignore_errors=True)

def widesize():
    global NOTE
    NOTE = " " + "x" * 4000; size(200_000, (30_000, 45_000, 60_000, 75_000, 90_000, 105_000, 120_000, 150_000), (None,), ("empty",))

def wide():
    global NOTE
    NOTE = " " + "x" * 4000; curve(150_000, 60_000)

def curve(ROWS=1_300_000, CHANGED=400_000):
    """The memory of the server while one statement runs, with its own count beside it."""
    table = []
    def anon(server): return int(re.search(r"RssAnon:\s+(\d+)", open(f"/proc/{server.pid}/status").read())[1]) // 1024
    def files(folder): return {n: os.path.getsize(os.path.join(folder, n)) >> 20 for n in sorted(os.listdir(folder)) if os.path.isfile(os.path.join(folder, n))}
    def pools(server):
        text = urllib.request.urlopen(f"http://127.0.0.1:{server.port + 1}/metrics", timeout=0.5).read().decode()
        return {name: int(float(value)) >> 20 for name, value in re.findall(r'reddb_resource_memory_pool_used_bytes\{pool="(\w+)"\} (\S+)', text) if float(value) >= 1 << 20}
    def pools_later(server):
        try: return pools(server)
        except OSError as error: return str(error)[:40]
    for kind, more in (("standalone", {}), ("primary", {"role": "primary"})):
        for which in RED:
            folder = tempfile.mkdtemp(); server = Server(which, folder, budget=2 << 30, **more); say(f"== {kind}, {which}"); tables(PORT, ROWS)
            for rows in (1, CHANGED):
                server.stop(); server.start(); total(PORT); before = anon(server); samples = []; now = total(PORT)
                u = Update(PORT, 0, rows); u.start(); begin = time.monotonic(); last = -9; seen = {}
                while not u.done.is_set():
                    at = time.monotonic() - begin
                    if at - last > 2:
                        last = at
                        try: seen = pools(server)
                        except OSError as error: seen = {"no answer": str(error)[:40]}
                    try: samples.append((at, anon(server), seen, files(folder)))
                    except (OSError, TypeError): pass   # a file went away in between
                    time.sleep(0.1)
                u.join(); check(server, now, (now[0], now[1] + rows), f"{rows:,} rows", not u.error)
                if rows == 1: continue
                top = max(s[1] for s in samples); step = max(1, len(samples) // 30)
                for at, memory, seen, sizes in samples[::step]: say(f"  CURVE {kind}, {which} | {at:5.1f} s | {memory} MB | {seen} | {sizes}")
                say(f"CURVE {kind}, {which} | {u.took:.1f} s | before {before} MB, highest {top} MB, {(top - before) * 1024 * 1024 / rows:,.0f} bytes for each row | right after {anon(server)} MB | {pools_later(server)}")
                table.append(f"| {kind} | {which} | {u.took:.1f} s | {before} | {top} | {(top - before) * 1024 * 1024 / rows:,.0f} |")
            server.stop(); shutil.rmtree(folder, ignore_errors=True)
    say("| Server | program | time | MB before | highest MB | bytes for each row |\n|---|---|---|---|---|---|"); [say(line) for line in table]

def disk(role):
    ROWS = CHANGED = 400_000
    for which in ("new", "old"):
        image = tempfile.mkdtemp(dir=os.environ.get("RUNNER_TEMP")); folder = f"{image}/disk"; os.mkdir(folder)
        sh("fallocate", "-l", "6G", f"{image}/image"); sh("mkfs.ext4", "-q", "-m", "0", f"{image}/image")
        sh("sudo", "mount", "-o", "loop", f"{image}/image", folder); sh("sudo", "chown", f"{os.getuid()}:{os.getgid()}", folder)
        server = Server(which, folder, role=role); say(f"== {which}, role {role or 'standalone'}"); tables(PORT, ROWS)
        now = total(PORT); u = Update(PORT, 0, CHANGED); u.start(); u.join()
        if u.error: raise SystemExit(f"FAILED: the first UPDATE: {u.error}")
        took = u.took; now = check(server, now, (now[0], now[1] + CHANGED), f"no fault, {took:.1f} s", True)
        for left in (8, 24, 48, 96):
            common.save(PORT); before, after = now, (now[0], now[1] + CHANGED)
            free = shutil.disk_usage(folder).free // 2**20; filler = f"{folder}/filler"
            if free > left: sh("fallocate", "-l", f"{free - left}M", filler)
            u = Update(PORT, 0, CHANGED); u.start(); u.done.wait(600)
            say(f"DISK {which} | {left} MB free of {free} | answered {u.done.is_set()}, {u.took:.1f} s, error {u.error} | server runs {server.alive()} | free now {shutil.disk_usage(folder).free // 2**20} MB")
            ok = u.done.is_set() and not u.error
            if server.alive():
                try: check(server, before, after, f"{left} MB free, still running", ok)
                except psycopg2.Error as error: say(f"  the sum is refused: {str(error).splitlines()[0][:200]}")
            server.kill(); os.path.exists(filler) and os.remove(filler); server.start()
            now = check(server, before, after, f"{left} MB free, after a start", ok)
        for turn in range(12):
            before, after = now, (now[0], now[1] + CHANGED); u = Update(PORT, 0, CHANGED); u.start()
            u.done.wait(took * (0.5 + 0.045 * turn)); server.kill(); ok = u.done.wait(60) and not u.error; server.start()
            now = check(server, before, after, f"kill at {50 + 4.5 * turn:.0f}%", ok)
        server.stop(); sh("sudo", "umount", folder); shutil.rmtree(image, ignore_errors=True)

def unique():
    """The last row gets the value of another one, so the statement is refused. No row may be changed after it."""
    ROWS = 20_000; seen = {}
    for role in (None, "primary"):
        for which in PAIR:
            folder = tempfile.mkdtemp(); server = Server(which, folder, role=role); cur = common.cursor(PORT)
            cur.execute("CREATE TABLE t (id INT, v INT UNIQUE)")
            for x in range(0, ROWS, 1000): cur.execute("INSERT INTO t (id, v) VALUES " + ", ".join(f"({i}, {i})" for i in range(x, x + 1000)))
            try: cur.execute(f"UPDATE t SET v = CASE WHEN id = {ROWS - 1} THEN 100000 ELSE v + 100000 END"); error = None
            except psycopg2.Error as e: error = str(e).splitlines()[0]
            def changed():
                cur = common.cursor(PORT); cur.execute("SELECT id, v FROM t"); rows = cur.fetchall()
                if len(rows) != ROWS: bad.append(f"{which}: {len(rows)} rows instead of {ROWS}")
                return sum(int(a) != int(b) for a, b in rows)
            now = changed(); server.kill(); server.start(); later = changed()
            say(f"UNIQUE {which}, role {role or 'standalone'} | refused: {error} | rows changed: {now} of {ROWS}, after a kill and a start: {later}")
            if not error or now or later: bad.append(f"{which}, role {role or 'standalone'}: refused {bool(error)}, {now} rows changed, {later} after a start")
            seen[which] = max(seen.get(which, 0), now); server.stop(); shutil.rmtree(folder, ignore_errors=True)
    if not seen["old"]: bad.append("the check doesn't show the fault with the old program")

def one_client(port, sql, rows, ids, seconds, seed, out):
    """A process of its own: threads of one Python would wait for each other."""
    import random
    r = random.Random(seed); cur = common.cursor(port); done = wrong = 0; end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            cur.execute(sql.format(r.randrange(ids))); done += 1
            if cur.rowcount != rows: raise SystemExit(f"FAILED: {cur.rowcount} rows instead of {rows}")
        except psycopg2.Error as error:
            if "conflict" not in str(error): raise
            wrong += 1
    out.put((done, wrong))

def cpu():
    """Processor time of the server for one UPDATE, with 1 and 6 connections. The turns alternate, the old one runs twice."""
    import multiprocessing, statistics
    IDS, ROUNDS, SLICES, SECONDS = 100_000, 6, 4, 5; tick = os.sysconf("SC_CLK_TCK")
    RED["old again"] = RED["old"]; names = ("old", "new", "old again"); servers = {}
    def used(server): f = open(f"/proc/{server.pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / tick
    for n, w in enumerate(names):
        servers[w] = Server(w, tempfile.mkdtemp(), PORT + 10 * n); tables(servers[w].port, IDS); cur = common.cursor(servers[w].port)
        for size in (100, 20_000): cur.execute(f"CREATE TABLE s{size} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)"); fill(servers[w].port, 0, size, f"s{size}")
    PLAN = (("1 row by its key", "UPDATE a SET v = v + 1 WHERE id = {}", 1, 1), ("1 row by its key", "UPDATE a SET v = v + 1 WHERE id = {}", 1, 6), ("100 rows", "UPDATE s100 SET v = v + 1", 100, 1), ("20,000 rows", "UPDATE s20000 SET v = v + 1", 20_000, 1))
    say("| Statement | connections | round | old, us of processor | new, us | new to old | old again to old | old, statements/s | new, statements/s | new to old |\n|---|---|---|---|---|---|---|---|---|---|")
    for name, sql, rows, clients in PLAN:
        over = 0
        for turn in range(ROUNDS):
            cost, speed, refused = {w: [] for w in names}, {w: [] for w in names}, 0
            for slice in range(SLICES):
                k = (slice + turn) % 3
                for w in names[k:] + names[:k]:
                    s = servers[w]; common.save(s.port); out = multiprocessing.Queue()
                    before, begin = used(s), time.monotonic()
                    all_ = [multiprocessing.Process(target=one_client, args=(s.port, sql, rows, IDS, SECONDS, turn * 1000 + slice * 10 + c, out)) for c in range(clients)]
                    for x in all_: x.start()
                    got = [out.get(timeout=120) for _ in all_]
                    for x in all_: x.join()
                    done = sum(g[0] for g in got); refused += sum(g[1] for g in got)
                    cost[w].append((used(s) - before) / done * 1e6); speed[w].append(done / (time.monotonic() - begin))
            m = {w: statistics.median(cost[w]) for w in names}; v = {w: statistics.median(speed[w]) for w in names}
            over += m["new"] / m["old"] > 1.05
            say(f"| {name} | {clients} | {turn} | {m['old']:.1f} | {m['new']:.1f} | {m['new'] / m['old'] - 1:+.1%} | {m['old again'] / m['old'] - 1:+.1%} | {v['old']:,.0f} | {v['new']:,.0f} | {v['new'] / v['old'] - 1:+.1%} |" + (f" {refused} conflicts" if refused else ""))
        if over > ROUNDS // 2: bad.append(f"new: {name}, {clients} connections: more than 5% above the old one in {over} of {ROUNDS} rounds")
    for s in servers.values(): s.stop()

def trim():
    """What giving the memory back after a large UPDATE costs, and what is left."""
    ROWS, CHANGED = 1_300_000, 400_000
    def anon(server): return int(re.search(r"RssAnon:\s+(\d+)", open(f"/proc/{server.pid}/status").read())[1]) // 1024
    for role in (None, "primary"):
        for which in PAIR:
            folder = tempfile.mkdtemp(); server = Server(which, folder, budget=2 << 30, role=role, log="info,reddb_server::runtime::allocator_pressure=debug"); tables(PORT, ROWS)
            for turn in range(3):
                now = total(PORT); at = len(server.log()); beside = Beside(PORT); beside.phase = "statement"; beside.start(); before = anon(server)
                u = Update(PORT, turn * CHANGED, CHANGED); u.start(); u.join(); left = [anon(server)]; beside.phase = "after"
                for wait in (1, 4, 10): time.sleep(wait); left.append(anon(server))
                beside.stop.set(); beside.join()
                check(server, now, (now[0], now[1] + CHANGED), "400,000 rows", not u.error)
                say(f"TRIM {which}, {role or 'standalone'}, turn {turn} | UPDATE {u.took:.1f} s | MB before {before}, at the answer {left[0]}, after 1, 5, 15 s {left[1:]} | longest wait of another table: {beside.longest['statement']:.2f} s in the statement, {beside.longest['after']:.2f} s after it")
                for line in server.log()[at:]:
                    if "allocator pages" in line: say("  LOG " + line[:300])
            server.stop(); shutil.rmtree(folder, ignore_errors=True)

def small():
    """One statement on each server in turns. A save by volume then hits single statements, not a whole turn."""
    import statistics
    PLAN = ((1, 400), (2, 400), (10, 400), (100, 200), (2000, 40), (5000, 20)); ROUNDS = 12
    RED["old again"] = RED["old"]; names = ("old", "new", "old again"); servers = {}
    for n, w in enumerate(names): servers[w] = Server(w, tempfile.mkdtemp(), PORT + 10 * n)
    cursors = {w: common.cursor(s.port) for w, s in servers.items()}
    for w, s in servers.items():
        tables(s.port, 100_000)
        # A table with just these rows: the time to find them must not hide the time to change them.
        for n, _ in PLAN[1:]: cursors[w].execute(f"CREATE TABLE s{n} (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)"); fill(s.port, 0, n, f"s{n}")
    say("| Rows | old, ms | new, ms | new to old, middle of the rounds | lowest and highest round | old again to old | mean, new to old |\n|---|---|---|---|---|---|---|")
    for rows, count in PLAN:
        middles = {w: [] for w in names}; every = {w: [] for w in names}
        for s in servers.values(): common.save(s.port)
        for turn in range(ROUNDS):
            took = {w: [] for w in names}
            for i in range(count):
                k = (i + turn) % 3
                for w in names[k:] + names[:k]:
                    cur = cursors[w]; begin = time.perf_counter()
                    cur.execute(f"UPDATE a SET v = v + 1 WHERE id = {(turn * count + i) * 7919 % 100_000}" if rows == 1 else f"UPDATE s{rows} SET v = v + 1")
                    took[w].append(time.perf_counter() - begin)
                    if cur.rowcount != rows: raise SystemExit(f"FAILED: {cur.rowcount} rows instead of {rows}")
            for w in names: middles[w].append(statistics.median(took[w])); every[w] += took[w]
        def against(w): return sorted(a / b - 1 for a, b in zip(middles[w], middles["old"]))
        new, noise = against("new"), against("old again")
        say(f"| {rows} | {statistics.median(middles['old']) * 1000:.3f} | {statistics.median(middles['new']) * 1000:.3f} | {statistics.median(new):+.1%} | {new[0]:+.1%}, {new[-1]:+.1%} | {statistics.median(noise):+.1%} | {statistics.mean(every['new']) / statistics.mean(every['old']) - 1:+.1%} |")
    for s in servers.values(): s.stop()

{"kind": kind, "trace": kind, "two": lambda: two(None), "two1": lambda: two(1 << 30), "disk": lambda: disk(None), "diskp": lambda: disk("primary"), "small": small, "cpu": cpu, "load": load, "trim": trim, "unique": unique, "wide": wide, "widesize": widesize, "size": size, "log": log_part, "curve": curve}[PART]()
say(f"\n{len(bad)} faults"); [say("FAULT " + b) for b in bad]
# Faults of the old one are what the check looks for. Those of the new one end it.
new = [b for b in bad if not b.startswith("old")]
say(f"RESULT done, faults of the new one: {len(new)}")
sys.exit(1 if new else 0)
