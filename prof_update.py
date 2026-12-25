"""Where one UPDATE of many rows spends its time, outside of a transaction and inside of BEGIN.
usage: prof_update.py ROWS RED   (RED with symbols and frame pointers; needs perf and sudo)"""
import collections, os, re, subprocess, sys, tempfile, time
from bench_common import cursor, one, save, start_red

ROWS, RED, PORT, BIG = int(sys.argv[1]), sys.argv[2], 56600, 200_000
TICK = os.sysconf("SC_CLK_TCK")

def cpu(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / TICK

def disk(pid):
    text = subprocess.run(["sudo", "cat", f"/proc/{pid}/io"], capture_output=True, text=True, check=True).stdout
    return {k: int(v) for k, v in re.findall(r"(\w+): (\d+)", text)}

def clean(symbol):
    symbol = re.sub(r"\+0x[0-9a-f]+$", "", symbol); symbol = re.sub(r"::h[0-9a-f]{16}$", "", symbol)
    return re.sub(r"reddb_server::|reddb_engine::|alloc::|core::", "", symbol)[:150]

def stacks(data):
    """(thread, functions from the outermost to the innermost) of each sample."""
    text = subprocess.Popen(["perf", "script", "-i", data, "-F", "comm,tid,ip,sym"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace")
    now, who = [], "?"
    for line in text.stdout:
        if not line.strip():
            if now: yield who, now[::-1]
            now = []
        elif line[0].isspace() and re.match(r"\s+[0-9a-f]+ ", line):
            now.append(clean(line.strip().split(" ", 1)[1]))
        else: who = line.strip()
    if now: yield who, now[::-1]

def tree(samples, per):
    def show(items, depth, name):
        if len(items) < limit or depth > 30: return
        nexts = collections.defaultdict(list)
        for s, k in items:
            if k < len(s): nexts[s[k]].append((s, k + 1))
        only = [n for n, v in nexts.items() if len(v) > 0.97 * len(items)]
        if only and depth: show(nexts[only[0]], depth, only[0]); return
        print(f"TREE {len(items) * per:7.2f} s {'  ' * depth}{name}")
        for n, v in sorted(nexts.items(), key=lambda x: -len(x[1])): show(v, depth + 1, n)
    limit = max(1, 0.012 * len(samples)); show([(s, 0) for s in samples], 0, "all")

with tempfile.TemporaryDirectory() as folder:
    p = start_red(RED, folder, PORT, f"{folder}/log"); cur = cursor(PORT)
    cur.execute("CREATE TABLE a (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    for a in range(0, ROWS, 5000):
        cur.execute("INSERT INTO a (id, v, note) VALUES " + ", ".join(f"({i}, 0, 'note {i}')" for i in range(a, a + 5000)))
    print(f"FILLED {ROWS} rows, saved in {save(PORT):.1f} s", flush=True)
    # Each statement has its own part of the table. The turns with rows of another number show whether the time grows with them.
    plan = [("alone", BIG), ("BEGIN", BIG), ("alone", BIG // 4), ("alone", BIG // 2), ("BEGIN", BIG // 2)]
    low = 0
    for profile in (False, True):
        for kind, rows in plan:
            time.sleep(1); saved = save(PORT); data = f"{folder}/perf.data"
            t = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "cpu-clock", "-F", "497", "-g", "-p", str(p.pid), "-o", data], stderr=subprocess.PIPE, text=True) if profile else None
            if t: time.sleep(1.5)
            before, io, start = cpu(p.pid), disk(p.pid), time.monotonic()
            if kind == "BEGIN": cur.execute("BEGIN")
            cur.execute(f"UPDATE a SET v = v + 1 WHERE id >= {low} AND id < {low + rows}")
            if cur.rowcount != rows: raise SystemExit(f"FAILED: {cur.rowcount} rows instead of {rows}")
            statement = time.monotonic() - start
            if kind == "BEGIN": cur.execute("COMMIT")
            seconds = time.monotonic() - start; used = cpu(p.pid) - before; after = disk(p.pid); low += rows
            print(f"UPDATE {kind}, {rows} rows{', with perf' if profile else ''}: {seconds:.1f} s (statement {statement:.1f} s), server CPU {used:.1f} s, written {(after['write_bytes'] - io['write_bytes']) / 1e6:.0f} MB in {after['syscw'] - io['syscw']} calls, save before it {saved:.1f} s", flush=True)
            if not t: continue
            subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); t.communicate(timeout=120); subprocess.run(["sudo", "chmod", "a+r", data], check=True)
            samples = [s for _, s in stacks(data)]
            if len(samples) < 200: raise SystemExit(f"FAILED: only {len(samples)} samples")
            per = used / len(samples)
            whole, own = collections.Counter(), collections.Counter()
            for s in samples: whole.update(set(s)); own[s[-1]] += 1
            for n, c in own.most_common(25): print(f"SELF {c * per:7.2f} s {n}")
            for n, c in whole.most_common(70): print(f"WHOLE {c * per:7.2f} s {n}")
            tree(samples, per); subprocess.run(["sudo", "rm", "-f", data])
    if one(PORT, "SELECT SUM(v) FROM a") != low: raise SystemExit("FAILED: the sum is wrong")
    p.terminate(); p.wait(timeout=600)
print("RESULT done", flush=True)
