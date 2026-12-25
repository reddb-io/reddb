"""B-1144: does a KV PUT cost the same after a save?
usage: kv_put.py OLD NEW [ENTRIES]     prints Markdown tables

Each case has a new database and a new server. Cases:
    no save      CREATE KV, then the entries
    saved        CREATE KV, one save, then the entries
    saves        the same while a second client saves all the time
    replaced     the entries are there and saved; each gets a new value
Beside each fill one client changes one row of another table, to see whether the entries hold up other work."""
import statistics, sys, tempfile, threading, time, os, shutil
from bench_common import cursor, one, save, start_red

OLD, NEW = sys.argv[1], sys.argv[2]
ENTRIES = int(sys.argv[3]) if len(sys.argv) > 3 else 20_000
CLIENTS, ROUNDS, PORT = 8, 3, 57100
TEXT = "x" * 60
def say(text): print(text, flush=True)


def processor(p):
    f = open(f"/proc/{p.pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


class Beside(threading.Thread):
    """One client that does the same small thing until it is told to stop."""
    def __init__(self, work):
        super().__init__(daemon=True); self.work, self.over, self.times, self.error = work, threading.Event(), [], None
    def run(self):
        try:
            while not self.over.is_set():
                begin = time.perf_counter(); self.work(); self.times.append(time.perf_counter() - begin)
        except BaseException as error: self.error = error
    def finish(self):
        self.over.set(); self.join()
        if self.error or not self.times: raise SystemExit(f"FAILED beside the fill: {self.error}")
        return self.times


def fill(value):
    """Stores every entry once, over all clients. Seconds."""
    errors, gate = [], threading.Barrier(CLIENTS + 1)
    def client(number):
        try:
            cur = cursor(PORT); gate.wait()
            for i in range(number, ENTRIES, CLIENTS): cur.execute(f"KV PUT kvs.key{i} = '{value}{i:06d}'")
            cur.connection.close()
        except BaseException as error: errors.append(error); gate.abort()
    all_ = [threading.Thread(target=client, args=(n,)) for n in range(CLIENTS)]
    for x in all_: x.start()
    gate.wait(); begin = time.monotonic()
    for x in all_: x.join()
    if errors: raise SystemExit(f"FAILED fill: {errors[0]}")
    return time.monotonic() - begin


def measure(program, case):
    folder = tempfile.mkdtemp(); p = start_red(program, folder, PORT, f"{folder}/log")
    try:
        cur = cursor(PORT); cur.execute("CREATE TABLE other (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"); cur.execute("INSERT INTO other (id, v) VALUES (1, 0)"); cur.execute("CREATE KV kvs")
        value = TEXT[:58]
        if case == "replaced": fill("y" * 58)
        if case != "no save": save(PORT)
        side = cursor(PORT); small = Beside(lambda: (side.execute("UPDATE other SET v = v + 1 WHERE id = 1"), time.sleep(0.002))); small.start()
        saves = Beside(lambda: save(PORT)) if case == "saves" else None
        if saves: saves.start()
        cpu = processor(p); wall = fill(value); cpu = processor(p) - cpu
        waits = sorted(small.finish()); n_saves = len(saves.finish()) if saves else 0
        # Nothing lost, nothing twice, and the last value is the one that counts.
        for turn in ("before", "after"):
            found = one(PORT, "SELECT COUNT(*) FROM kvs")
            if found != ENTRIES: raise SystemExit(f"FAILED: {found} entries of {ENTRIES}, {turn} a save")
            for i in range(0, ENTRIES, ENTRIES // 40):
                cur.execute(f"SELECT value FROM kvs WHERE key = 'key{i}'"); rows = cur.fetchall()
                if [str(r[0]) for r in rows] != [f"{value}{i:06d}"]: raise SystemExit(f"FAILED: key{i} is {rows}, {turn} a save")
            if turn == "before": save(PORT)
        return {"rate": ENTRIES / wall, "cpu": cpu / ENTRIES * 1e6, "wait": (statistics.median(waits) - 0.002) * 1000, "longest": (waits[-1] - 0.002) * 1000, "saves": n_saves}
    finally:
        p.terminate(); p.wait(120); shutil.rmtree(folder, ignore_errors=True)


rows = []
for case in ("no save", "saved", "saves", "replaced"):
    got = {"old": [], "new": []}
    for turn in range(ROUNDS):
        for name, program in ((("old", OLD), ("new", NEW)) if turn % 2 == 0 else (("new", NEW), ("old", OLD))):
            got[name].append(measure(program, case)); r = got[name][-1]
            say(f"  {case}, {name}: {r['rate']:,.0f} entries/s, {r['cpu']:.0f} us, another UPDATE {r['wait']:.2f} ms (longest {r['longest']:.0f}), {r['saves']} saves")
    for name, all_ in got.items():
        m = {k: statistics.median(x[k] for x in all_) for k in all_[0]}
        rows.append(f"| {case} | {name} | {m['rate']:,.0f} | {min(x['rate'] for x in all_):,.0f} to {max(x['rate'] for x in all_):,.0f} | {m['cpu']:.0f} | {m['wait']:.2f} | {max(x['longest'] for x in all_):.0f} | {m['saves']:.0f} |")
say("\n| Case | Program | Entries/s, middle | lowest to highest | processor, us each | another UPDATE, ms | its longest, ms | saves beside it |\n|---|---|---|---|---|---|---|---|")
for row in rows: say(row)
say("RESULT done")
