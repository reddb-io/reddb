import re, sys, collections
bs = chr(92) + "x"; un = lambda t: bytes.fromhex(t.replace(bs, "")).decode("latin1").split("/")[-1] if t.startswith(bs) else t
op = {}; ev = []
for l in open("strace.txt", errors="replace"):
    m = re.match(r"(\d+)\s+([\d.]+) (.*)", l)
    if not m: continue
    tid, t, s = m[1], float(m[2]), m[3]
    if s.endswith("<unfinished ...>"): op[tid] = (t, s[:-16]); continue
    r = re.match(r"<\.\.\. \w+ resumed>(.*)", s); t0 = t
    if r and tid in op: t0, h = op.pop(tid); s = h + r[1]
    c = re.match(r"(\w+)\(\d+<([^>]*)>(.*)\)\s+= (-?\d+).*?(?:<([\d.]+)>)?$", s)
    if c: ev.append((t0, t0 + float(c[5]) if c[5] else t, c[1], un(c[2]), int(c[4])))
cuts = [e[1] for e in ev if e[2] == "ftruncate"]; a, b = cuts[int(sys.argv[1])], cuts[int(sys.argv[1]) + 1]; W = .05
home = collections.Counter(); old = collections.Counter(); com = collections.Counter(); sy = collections.defaultdict(list)
for t0, t1, n, f, r in ev:
    if not a <= t0 < b: continue
    k = int((t0 - a) / W)
    if n == "io_uring_enter": com[k] += 1
    elif n == "write" and f == "data.rdb": home[k] += r
    elif n == "write" and f == "data.rdb-uwal": old[k] += r
    elif n in ("fsync", "fdatasync", "ftruncate"): sy[k].append(f"{n} {f[8:] or 'home'} {(t1-t0)*1e3:.0f}ms")
print("ms commits home_MB log_MB syncs")
for k in range(int((b - a) / W) + 1): print(f"{k*50:5} {com[k]:4} {home[k]/1e6:6.1f} {old[k]/1e6:6.1f} {'; '.join(sy[k])[:150]}")
