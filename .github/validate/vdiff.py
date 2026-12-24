# vdiff.py OUTDIR PHASE A B [N]   CPU microseconds per search of each function (not inlined, with what it calls), version A against B: share of the samples times the CPU time per search without perf.
import collections, glob, gzip, json, re, statistics as st, sys
D, P, A, B = sys.argv[1:5]; N = int(sys.argv[5]) if len(sys.argv) > 5 else 45
def short(s): return re.sub(r"::h[0-9a-f]{16}$", "", re.sub(r"\+0x[0-9a-f]+$", "", s.strip()))
def read(n):
    incl, own, total = collections.Counter(), collections.Counter(), 0; stack = []
    for f in sorted(glob.glob(f"{D}/{P.replace(':', '-')}.{n}-*.stacks.gz")):
        for l in gzip.open(f, "rt", errors="replace"):
            if l.strip():
                if re.match(r"\s*(.+?)\s+(\d+)\s+([\d.]+):\s+(\d+)", l) and not stack: continue
                p = l.split(None, 1); stack.append(short(p[1]) if len(p) > 1 else "?"); continue
            if stack:
                total += 1; own[next((x for x in stack if "(inlined)" not in x), stack[0])] += 1
                for x in {x for x in stack if "(inlined)" not in x}: incl[x] += 1
            stack = []
    us = st.median(json.loads(l)["cpu_us_per_op"] for f in glob.glob(f"{D}/{n}-*.jsonl") for l in open(f) if json.loads(l)["phase"] == P)
    return us, total, {k: v * us / total for k, v in incl.items()}, {k: v * us / total for k, v in own.items()}
a, b = read(A), read(B); print(f"{P}: {A} {a[0]:.0f} us ({a[1]} samples), {B} {b[0]:.0f} us ({b[1]} samples), difference {b[0] - a[0]:+.1f} us")
for title, i in (("with what it calls", 2), ("the function itself", 3)):
    print(f"--- {title}\n{A:>8} {B:>8} {'diff':>7}")
    for k in sorted(set(a[i]) | set(b[i]), key=lambda k: -abs(b[i].get(k, 0) - a[i].get(k, 0)))[:N]: print(f"{a[i].get(k, 0):8.1f} {b[i].get(k, 0):8.1f} {b[i].get(k, 0) - a[i].get(k, 0):+7.1f}  {k[:140]}")
