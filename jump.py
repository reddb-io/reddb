"""B-1215: why does an often updated small table get slow?   jump.py FOLDER PROGRAM CASE...
CASE = name:rows:where:bounded:statements   where = all | key
After the statements: a rest of 30 s, 50 statements, POST /checkpoint, 50 statements. One server at a time, throwaway data."""
import http.client, json, os, re, shutil, subprocess, sys, time

FOLDER, PROGRAM = sys.argv[1:3]
CORE = os.environ.get("CORE", "10")
os.sched_setaffinity(0, {int(os.environ.get("DRIVER", "13"))})


class Server:
    def __init__(self, name, bounded):
        self.port, self.root = 57330, os.path.join(FOLDER, name); shutil.rmtree(self.root, True); os.makedirs(self.root)
        env = {"PATH": "/usr/bin:/bin", "HOME": self.root, "RUST_LOG": "warn,reddb_server::runtime::mvcc_maintenance=debug,reddb::checkpoint=info,reddb_server::runtime::memory_admission=debug"}
        self.path = os.path.join(self.root, "log"); self.log = open(self.path, "wb")
        self.proc = subprocess.Popen(["taskset", "-c", CORE, PROGRAM, "server", "--no-auth", "--path", os.path.join(self.root, "data.rdb"), *(["--bounded-disk-residency"] if bounded else []), "--no-log-file", "--http-bind", f"127.0.0.1:{self.port}"], env=env, stdin=subprocess.DEVNULL, stdout=self.log, stderr=subprocess.STDOUT)
        self.con, end = None, time.monotonic() + 60
        while True:
            try: self.sql("SELECT 1", True); break
            except OSError:
                if self.proc.poll() is not None or time.monotonic() > end: raise SystemExit("FAILED: no start: " + open(self.path).read()[-1500:])
                time.sleep(0.1)
    def post(self, path, body, again=False):
        if not self.con: self.con = http.client.HTTPConnection("127.0.0.1", self.port, timeout=120)
        try:
            self.con.request("POST", path, body, {"Content-Type": "application/json"}); answer = self.con.getresponse(); text = answer.read()
        except OSError:
            self.con = None
            if again: raise
            return self.post(path, body, True)
        if answer.status != 200: raise SystemExit(f"FAILED: {path} {body[:80]}: {answer.status} {text[:300]}")
        return json.loads(text)
    def sql(self, text, again=False): return self.post("/query", json.dumps({"query": text}), again)
    def cpu(self):
        total = 0
        for t in os.listdir(f"/proc/{self.proc.pid}/task"):
            try: total += int(open(f"/proc/{self.proc.pid}/task/{t}/schedstat").read().split()[0])
            except OSError: pass
        return total
    def versions(self):
        """Rows of all versions in the table, from the segments."""
        con = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60); con.request("GET", "/stats"); answer = con.getresponse(); text = answer.read().decode(); con.close()
        if answer.status != 200: return f"{answer.status}"
        self.stats = text; found = []
        def walk(x, path):
            if isinstance(x, dict):
                for k, v in x.items(): walk(v, path + [str(k)])
            elif isinstance(x, list):
                for v in x: walk(v, path)
            elif isinstance(x, int) and path[-1] in ("total_entities", "entities", "entity_count") : found.append(x)
        walk(json.loads(text), [])
        return ",".join(map(str, found[:4]))
    def rss(self): return int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{self.proc.pid}/status").read())[1]) // 1024
    def removed(self):
        """Old versions that the cleanup removed so far, and in how many steps."""
        self.log.flush(); found = [int(n) for n in re.findall(r"reclaimed_versions=(\d+)", re.sub(r"\x1b\[[0-9;]*m", "", open(self.path, errors="replace").read()))]
        return sum(found), len(found)


for case in sys.argv[3:]:
    name, rows, where, bounded, statements = case.split(":"); rows, statements = int(rows), int(statements)
    s = Server(name, bounded == "1")
    try:
        s.sql("CREATE TABLE s (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
        for first in range(0, rows, 5000): s.sql("INSERT INTO s (id, v, note) VALUES " + ", ".join(f"({i}, 1, 'note {i}')" for i in range(first, min(rows, first + 5000))))
        print(f"\n{name}: {rows} rows, {'all of them' if where == 'all' else 'one by its key'}, {'bounded' if bounded == '1' else 'all in memory'}\n| Statements | versions made | cpu ms each | SUM(v) ms | removed by the cleanup, in steps | versions there | memory MB |\n|---|---|---|---|---|---|---|")
        made = done = 0
        def part(label, count):
            global made, done
            before = s.cpu()
            for i in range(count):
                changed = s.sql("UPDATE s SET v = v + 1" if where == "all" else f"UPDATE s SET v = v + 1 WHERE id = {done % rows}")["affected_rows"]
                made += changed; done += 1
            used = (s.cpu() - before) / max(count, 1) / 1e6
            begin = time.perf_counter(); s.sql("SELECT SUM(v) FROM s"); took = (time.perf_counter() - begin) * 1000
            print(f"| {label} | {made:,} | {used:.3f} | {took:.2f} | {s.removed()[0]:,} in {s.removed()[1]} | {s.versions()} | {s.rss()} |", flush=True)
        for n in range(10): part(f"{done}+", statements // 10)
        time.sleep(30); part("after 30 s of rest", max(50, statements // 100))
        begin = time.monotonic(); s.post("/checkpoint", "{}"); part(f"after a save of {time.monotonic() - begin:.1f} s", max(50, statements // 100))
        time.sleep(10); part("10 s later", max(50, statements // 100))
        begin = time.monotonic(); s.post("/checkpoint", "{}"); part(f"after a second save of {time.monotonic() - begin:.1f} s", max(50, statements // 100))
        time.sleep(60); part("after 60 s of rest", 20)
        if name.endswith("stats"): print("STATS " + s.stats[:3000])
        lines = [re.sub(r"\x1b\[[0-9;]*m", "", x) for x in open(s.path, errors="replace").read().splitlines()]
        for line in [x for x in lines if "paced MVCC" not in x][:6]: print("LOG " + line[:260])
    finally:
        s.proc.terminate(); s.proc.wait(60); shutil.rmtree(s.root, True)
print("RESULT done")
