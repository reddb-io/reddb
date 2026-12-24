# summary.py FOLDER A B [split]   Medians per phase of two versions from <name>-<round>.jsonl of vload.py. split: rounds above it used random vectors.
import glob, json, os, re, statistics as st, sys
D, A, B = sys.argv[1:4]; split = int(sys.argv[4]) if len(sys.argv) > 4 else 10**9; r = {}
for f in glob.glob(D + "/*.jsonl"):
    m = re.match(r"(\w+)-(\d+)\.jsonl$", os.path.basename(f))
    if not m or m[1] not in (A, B): continue
    for l in open(f):
        x = json.loads(l); r.setdefault(("suite" if int(m[2]) <= split else "random", x["phase"]), {}).setdefault(m[1], {})[int(m[2])] = (x["per_s"], x["cpu_us_per_op"], x["ms"]["p50"])
print(f"{'data':7} {'phase':13} {A:>9} {B:>9}  speed | cpu us per op          | p50 ms        | B against A in each round")
for (d, k), v in sorted(r.items()):
    if A not in v or B not in v: continue
    a, b = ([st.median(x[i] for x in v[n].values()) for i in range(3)] for n in (A, B)); pair = [v[B][n][0] / v[A][n][0] - 1 for n in sorted(v[B]) if n in v[A]]
    print(f"{d:7} {k:13} {a[0]:9.0f} {b[0]:9.0f} {(b[0] / a[0] - 1) * 100:+6.1f}% | {a[1]:7.0f} {b[1]:7.0f} {(b[1] / max(a[1], 1) - 1) * 100:+6.1f}% | {a[2]:6.2f} {b[2]:6.2f} | {' '.join('%+.0f' % (p * 100) for p in pair)}")
