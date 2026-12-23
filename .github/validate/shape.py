# shape.py OUTDIR   Median of the rounds for each phase of once.py: vectors per second, CPU per vector, time of one batch.
import collections, glob, json, statistics as st, sys
g = collections.defaultdict(list)
for f in glob.glob(sys.argv[1] + "/*-[0-9]*.jsonl"):
    for i, l in enumerate(open(f)): r = json.loads(l); g[r["phase"], f.replace("\\", "/").split("/")[-1].rsplit("-", 1)[0]].append(r)
for (p, n), rs in sorted(g.items()): print(f"{p:18} {n:6} {st.median(r['per_s'] for r in rs):8.0f}/s  {st.median(r['cpu_us_per_op'] for r in rs):7.1f} us CPU  p50 {st.median(r['ms']['p50'] for r in rs):7.2f} ms  ({len(rs)} rounds)")
