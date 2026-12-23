# vcpus_table.py OUTDIR   Median per second, by program and CPUs, and the growth against the smallest number of CPUs.
import glob, json, os, re, statistics as st, sys
r = {}
for f in glob.glob(sys.argv[1] + "/*_cpus*-*.jsonl"):
    m = re.match(r"(.+)_cpus(\d+)-(\d+)\.jsonl$", os.path.basename(f))
    for l in open(f): x = json.loads(l); r.setdefault((x["phase"], m[1]), {}).setdefault(int(m[2]), []).append((x["per_s"], x["cpus"], x["cpu_us_per_op"]))
cpus = sorted({c for v in r.values() for c in v}); print(f"{'line':14} {'program':10}" + "".join(f"{f'{c} CPU':>26}" for c in cpus))
for (p, n), v in sorted(r.items()):
    base = st.median(x[0] for x in v[min(v)]); out = ""
    for c in cpus: a = [st.median(x[i] for x in v[c]) for i in range(3)] if c in v else None; out += f"{f'{a[0]:.0f}/s x{a[0] / max(base, 1):.1f} uses {a[1]:.1f}':>26}" if a else f"{'-':>26}"
    print(f"{p:14} {n:10}{out}")
