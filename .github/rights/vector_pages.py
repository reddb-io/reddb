# Made-up data on 127.0.0.1: does the file grow with every start, do older programs open it, how fast are INSERTs?
# usage: vector_pages.py grow <red> | versions <new> <old> | speed <before> <after>     (env VECTORS, ROUNDS)
import http.client, json, os, pathlib, random, shutil, socket, subprocess, sys, tempfile, threading, time

BAD = []


def free():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); n = s.getsockname()[1]; s.close(); return n


class Server:
    def __init__(self, folder):
        self.file = pathlib.Path(folder) / "data.rdb"; self.child = None

    def start(self, red):
        self.stop(); self.port = free()
        log = open(str(self.file) + ".out", "ab")
        self.child = subprocess.Popen([red, "server", "--path", str(self.file), "--no-log-file", "--http-bind", f"127.0.0.1:{self.port}",
                                       "--grpc-bind", f"127.0.0.1:{free()}"], stdout=log, stderr=log)
        begin = time.time()
        while time.time() - begin < 300:
            if self.child.poll() is not None: raise SystemExit(f"{red} ended: " + open(str(self.file) + ".out", errors="replace").read()[-1500:])
            try:
                self.line = self.connect(); self.run("SELECT 1"); return time.time() - begin
            except OSError: time.sleep(0.05)
        raise SystemExit("no start in 300 s")

    def connect(self): return http.client.HTTPConnection("127.0.0.1", self.port, timeout=600)

    def post(self, path, body, line=None):
        line = line or self.line
        line.request("POST", path, json.dumps(body), {"content-type": "application/json"})
        answer = line.getresponse(); return answer.status, answer.read().decode("utf-8", "replace")

    def run(self, sql, line=None):
        status, text = self.post("/query", {"query": sql}, line)
        if status != 200: raise RuntimeError(f"{status} {sql[:80]}: {text[:300]}")
        return text

    def save(self):
        status, text = self.post("/checkpoint", {})
        if status != 200: raise RuntimeError(f"checkpoint {status} {text[:300]}")
        return round(self.file.stat().st_size / 1048576, 1)

    def written(self):
        lines = open(f"/proc/{self.child.pid}/io").read().splitlines()
        return int(dict(l.split(": ") for l in lines)["write_bytes"])

    def stop(self):
        if self.child:
            self.child.terminate()
            try: self.child.wait(timeout=300)
            except subprocess.TimeoutExpired: self.child.kill(); self.child.wait()
        self.child = None


def vector(seed, dim=32):
    rnd = random.Random(seed); return "[" + ", ".join(f"{rnd.uniform(-1, 1):.4f}" for _ in range(dim)) + "]"


def insert(name, numbers, dim=32):
    return f"INSERT INTO {name} VECTOR (dense, content) VALUES " + ", ".join(f"({vector(f'{name}-{n}', dim)}, 'c{n}.')" for n in numbers)


def finds(server, name, n, dim=32):
    """The nearest vector to a stored one is itself."""
    text = server.run(f"VECTOR SEARCH {name} SIMILAR TO {vector(f'{name}-{n}', dim)} LIMIT 1")
    return f"c{n}." in text


def check(what, good):
    if not good: BAD.append(what); print("  BAD", what, flush=True)


def look(server, what, counts):
    for name, count in counts.items():
        text = server.run(f"SELECT COUNT(*) AS n FROM {name}")
        check(f"{what}: {name} has not {count}: {text[-200:]}", f'"n":{count}' in text.replace(" ", ""))
        for n in (0, count // 2, count - 1): check(f"{what}: {name} does not find {n}", finds(server, name, n))


def grow(red):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        s = Server(folder); s.start(red); counts = {}
        for k in range(10):
            s.run(f"CREATE VECTOR v{k} DIM 32 METRIC cosine"); s.run(insert(f"v{k}", range(20))); counts[f"v{k}"] = 20
        sizes = [s.save()]
        for _ in range(8):
            s.start(red)
            for name in counts: s.run(insert(name, [counts[name]])); counts[name] += 1
            sizes.append(s.save())
        look(s, "after 8 starts", counts); print("  10 collections, MiB after each start with one INSERT each:", sizes, flush=True)
        for name in counts: s.run(f"DROP VECTOR {name}")
        s.save(); s.start(red); dropped = s.save(); again = []
        for turn in range(3):
            for name in counts: s.run(f"CREATE VECTOR {name}{turn} DIM 32 METRIC cosine"); s.run(insert(f"{name}{turn}", range(28)))
            s.save(); s.start(red); again.append(s.save())
            for name in counts: s.run(f"DROP VECTOR {name}{turn}")
            s.save(); s.start(red); again.append(s.save())
        print("  all dropped:", dropped, "MiB; made again and dropped again, three times:", again, flush=True)
        s.stop(); return sizes


def versions(new, old):
    """A folder of the old program goes to the new one, and one of the new program to the old one and back."""
    for title, order in (("old folder", [old, old, old, new, new, new, new]), ("back and forth", [new, new, old, old, new, old, new])):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
            s = Server(folder); s.start(order[0]); counts = {}; sizes = []
            for k in range(5): s.run(f"CREATE VECTOR v{k} DIM 32 METRIC {('cosine', 'l2')[k % 2]}"); s.run(insert(f"v{k}", range(60))); counts[f"v{k}"] = 60
            sizes.append(("old" if order[0] == old else "new", s.save()))
            for turn, red in enumerate(order[1:]):
                s.start(red); look(s, f"{title}, start {turn + 1}", counts)
                for name in counts: s.run(insert(name, range(counts[name], counts[name] + 3))); counts[name] += 3
                look(s, f"{title}, INSERT {turn + 1}", counts); sizes.append(("old" if red == old else "new", s.save()))
            print(f"  {title}, MiB after each program:", sizes, flush=True); s.stop()


def speed(before, after):
    total, rounds, dim = int(os.environ.get("VECTORS", "100000")), int(os.environ.get("ROUNDS", "3")), 128
    print(f"  one collection, {total} vectors of {dim} numbers")
    loads = [insert("big", range(a, a + 100), dim) for a in range(0, total, 100)]
    singles = [insert("big", [n], dim) for n in range(total, total + 12000)]
    for turn in range(rounds):
        for title, red in (("before", before), ("after", after))[:: 1 if turn % 2 == 0 else -1]:
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
                s = Server(folder); s.start(red); s.run(f"CREATE VECTOR big DIM {dim} METRIC cosine")
                out = [f"{turn + 1} {title:6}"]

                def timed(what, count, work):
                    wrote, begin = s.written(), time.time(); work(); took = time.time() - begin
                    out.append(f"{what} {count / took:.0f}/s"); s.save(); out.append(f"{(s.written() - wrote) / count:.0f} bytes each")

                timed("load by 100", total, lambda: [s.run(sql) for sql in loads]); out.append(f"file {s.save()} MiB")
                out.append(f"start {s.start(red):.1f} s")
                timed("one client", 2000, lambda: [s.run(sql) for sql in singles[:2000]])

                def eight():
                    def one(k):
                        line = s.connect()
                        for sql in singles[2000 + k:12000:8]: s.run(sql, line)
                    threads = [threading.Thread(target=one, args=(k,)) for k in range(8)]
                    for t in threads: t.start()
                    for t in threads: t.join()

                timed("eight clients", 10000, eight); s.start(red); out.append(f"file {s.save()} MiB")
                text = s.run("SELECT COUNT(*) AS n FROM big"); check(f"{title}: count {text[-200:]}", f'"n":{total + 12000}' in text.replace(" ", ""))
                found = sum(finds(s, "big", n, dim) for n in range(0, total + 12000, 1120)); out.append(f"finds {found} of 100")
                print("  " + ", ".join(out), flush=True); s.stop()


kind, *names = sys.argv[1:]
names = [os.path.abspath(n) for n in names]
print(kind, *[subprocess.run([n, "--version"], capture_output=True, text=True).stdout.split("\n")[0] for n in names], flush=True)
sizes = {"grow": grow, "versions": versions, "speed": speed}[kind](*names)
if os.environ.get("MUST_STAY"): check(f"the file grew: {sizes}", sizes[-1] < sizes[0] + 2)
print("RESULT", "bad: " + "; ".join(BAD[:10]) if BAD else "good", flush=True)
sys.exit(bool(BAD))
