"""usage: timeline.py <name> <seconds>: the last seconds of an update8 run, by quarter second."""
import ast, collections, datetime, json, re, sys
n, last = sys.argv[1], float(sys.argv[2]); x = json.load(open("ops.json")); end = max(t + d for t, d in x); a = end - last
ops, begin, events, busy = collections.Counter(), collections.defaultdict(list), collections.defaultdict(list), collections.defaultdict(collections.Counter)
b = lambda t: int((t - a) / .25)
for t, d in x:
    ops[b(t + d)] += 1
    if d > .4: begin[b(t)].append(round(d, 2))
for l in open(f"u8-{n}/log", errors="replace"):
    l = re.sub(r"\x1b\[[0-9;]*m", "", l); m = re.match(r"(\d{4}-\d\d-\d\dT[\d:.]+)Z +\w+ [\w:]+: (.*)", l)
    if not m: continue
    t = datetime.datetime.fromisoformat(m[1][:26]).replace(tzinfo=datetime.timezone.utc).timestamp()
    if t < a or "install_backing" in m[2] or "elapsed_ms=0" in m[2]: continue
    s = m[2]; events[b(t)].append(re.sub(r"\b\w+=0\b ?", "", s)[:230])
for l in open("probe.out"):
    t, c = l.split(" ", 1); t = float(t)
    if t >= a: busy[b(t)].update(ast.literal_eval(c))
for i in range(int(last * 4)):
    print(f"T {i / 4:6.2f} {ops[i]:5d}", begin.get(i, ""), "|", " ".join(f"{k}*{v}" for k, v in busy[i].most_common(5)))
    for e in events.get(i, ()): print("T              #", e)
