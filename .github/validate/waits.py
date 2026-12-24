# waits.py OUTDIR NAME...   Longest wait and p99 of each phase, median over the rounds, from once.py's files; then whole copies and checkpoints from the server logs.
import glob, json, re, statistics as st, sys
out, names = sys.argv[1], sys.argv[2:]; got = {}
for n in names:
    for f in glob.glob(f"{out}/{n}-*.jsonl"):
        for l in open(f): d = json.loads(l); got.setdefault(d["phase"], {}).setdefault(n, []).append((d["per_s"], d["cpu_us_per_op"], d["ms"]["p99"], d["ms"]["max"]))
print(f"{'phase':20}" + "".join(f"{n:>40}" for n in names)); print(" " * 20 + "    per s  cpu us  p99 ms  max ms       " * len(names))
for p, by in got.items():
    print(f"{p:20}" + "".join("{:>9.0f} {:>7.1f} {:>7.1f} {:>7.0f}          ".format(*(st.median(x[k] for x in by[n]) for k in range(4))) if n in by else " " * 40 for n in names))
for n in names:
    c, held = {}, []
    for f in glob.glob(f"{out}/server-{n}-*.log"):
        t = re.sub(r"\x1b\[[0-9;]*m", "", open(f, errors="replace").read())
        for l in t.splitlines():
            if "checkpoint held writers" in l and (m := re.search(r"held_ms=(\d+)", l)): held.append(int(m[1]))
        for x in re.findall(r'whole collection is copied.*?collection=(\w+)', t): c[x] = c.get(x, 0) + 1
    if held or c:
        print(n, "whole copies in all rounds:", c, "| checkpoint lock intervals:", len(held), "held ms total/max:", sum(held), max(held, default=0))
