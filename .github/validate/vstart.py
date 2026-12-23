# vstart.py NEW OLD OUTDIR   Start time and memory with 100,000 vectors, and the way back from NEW to OLD. Linux, loopback only, throwaway data.
import os, sys
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "vproof.py"), encoding="utf8").read(); exec(src[:src.index("print(subprocess.run([NEW")])
import statistics
def put(w, ids):
    for a in range(0, len(ids), 100): w.ask(insert(ids[a:a + 100]))
root = tempfile.mkdtemp(prefix="vstart.", dir="/var/tmp"); N = 100_000
def peak(s): return int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{s.p.pid}/status").read())[1]) / 1024
def fresh(folder, to): shutil.rmtree(to, ignore_errors=True); shutil.copytree(folder, to); return to
# 1. The way back: OLD leaves records of vectors that were never committed, NEW writes, OLD opens the folder.
for turn in range(int(os.environ.get('BACK', '3'))):
    base = f"{root}/back{turn}"; s = Server(OLD, base); w = s.wire(); w.ask(CREATE); w.ask("SET CONFIG runtime.result_cache.enabled = false"); put(w, range(300))
    for k in range(3): o = s.wire(); o.ask("BEGIN"); o.ask(insert(range(900000 + 100 * k, 900100 + 100 * k)))
    s.kill()
    for name, ends in (("hard stop", ["kill"]), ("normal stop", ["stop"]), ("POST /checkpoint, normal stop", ["checkpoint", "stop"]), ("POST /checkpoint, hard stop", ["checkpoint", "kill"]), ("two normal stops", ["stop", "start", "stop"])):
        f = fresh(base, f"{root}/b"); s = Server(NEW, f); w = s.wire(); put(w, range(700000, 700200))
        for e in ends: print("   checkpoint", s.http("POST", "/checkpoint")) if e == "checkpoint" else getattr(s, e)()
        want = set(range(300)) | set(range(700000, 700200)); s = Server(OLD, f); w = s.wire(); have = stored(w); a = found(w, want); x = found(w, want, "EXACT"); s.kill()
        print("BACK", "ok" if a == x == have == want else "NO", f"{name}: v1.62.24 stored {len(have)}, APPROXIMATE {len(a)}, EXACT {len(x)} of {len(want)}", flush=True)
# 2. The start with 100,000 vectors of 128 numbers.
vload.DIM = 128; CREATE = f"CREATE VECTOR v DIM {vload.DIM} METRIC cosine"
made = {}
for name, red in (("old", OLD), ("new", NEW)):
    f = f"{root}/big-{name}"; s = Server(red, f); w = s.wire(); w.ask(CREATE)
    for a in range(0, N, 20): w.ask(insert(range(a, a + 20)))
    s.kill(); made[f"{name}, hard stop"] = f; g = fresh(f, f + "-stopped"); Server(red, g).stop(); made[f"{name}, normal stop"] = g
rows = {}
for turn in range(7):
    for where, f in made.items():
        for name, red in ((("old", OLD), ("new", NEW)) if turn % 2 else (("new", NEW), ("old", OLD))):
            g = fresh(f, f"{root}/x"); s = Server(red, g); p0 = peak(s); t = time.time(); w = s.wire(); hit = search(w, 77); first = time.time() - t; assert hit == {77}, hit
            time.sleep(1); rows.setdefault((where, name), []).append((s.ready * 1000, first * 1000, p0, peak(s))); s.kill()
for (where, name), v in sorted(rows.items()):
    m = [statistics.median(c) for c in zip(*v)]; print(f"START folder of {where}; opened by {name}: ready {m[0]:.0f} ms, first approximate search {m[1]:.0f} ms, memory {m[2]:.0f} MB at the start, {m[3]:.0f} MB after the search  (ready {min(x[0] for x in v):.0f} to {max(x[0] for x in v):.0f})")
os.makedirs(OUT, exist_ok=True); json.dump({f"{a}|{b}": v for (a, b), v in rows.items()}, open(f"{OUT}/start.json", "w"))
