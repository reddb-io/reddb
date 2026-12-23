"""shares.py <red> <name> <seconds>   (root for bpftrace) Which bytes does the steady load write, and what starts the checkpoints? name "pages" sets the switch of the old programs."""
import collections, json, multiprocessing as mp, os, re, signal, struct, subprocess, sys, time
SECS = int(sys.argv[3]); sys.argv.append("shares.jsonl"); import steady_pages as s
BT = r"""
kprobe:ext4_file_write_iter /pid == PID/ { $k = (struct kiocb *)arg0; $i = (struct iov_iter *)arg1; $f = str($k->ki_filp->f_path.dentry->d_name.name); @b[$f] = sum($i->count); @w[$f, $k->ki_pos, $i->count] = count(); }
"""
srv, w = s.start(); w.query(s.frame("SET CONFIG runtime.result_cache.enabled = false")); w.query(s.frame("CREATE TABLE t (id INT, n INT, pad TEXT)"))
for a in range(0, s.ROWS, 500): w.query(s.frame("INSERT INTO t (id, n, pad) VALUES " + ",".join(f"({i}, 0, '{'x' * 200}')" for i in range(a, a + 500))))
w.query(s.frame("CREATE INDEX t_id ON t (id) USING HASH")); time.sleep(5)
open("w.bt", "w").write(BT.replace("PID", str(srv.pid)))
bt = subprocess.Popen(["sudo", "BPFTRACE_MAX_MAP_KEYS=3000000", "bpftrace", "-o", "w.txt", "w.bt"], stderr=open("w.err", "w")); time.sleep(12); before = len(open(s.W + "/log", errors="replace").read())
ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); s.SECS = SECS; ps = [mp.Process(target=s.client, args=(k, ready, go, q)) for k in range(8)]; [p.start() for p in ps]; [ready.acquire() for _ in ps]; w0 = s.io(srv); go.set()
got = [q.get() for _ in ps]; [p.join() for p in ps]; w1 = s.io(srv); rows = sum(len(o) for _, o, _ in got); subprocess.run(["sudo", "pkill", "-INT", "-x", "bpftrace"]); bt.wait(); print(open("w.err").read()[:600])
time.sleep(10); log = re.sub(r"\x1b\[[0-9;]*m", "", open(s.W + "/log", errors="replace").read()[before:]); srv.kill(); srv.wait()
data = open(s.D + "/data.rdb", "rb").read(); PG = 16384
def role(n):
    p = data[n * PG:(n + 1) * PG]
    if len(p) < PG: return "past the end"
    t, cells = p[0], struct.unpack_from("<H", p, 2)[0]
    if t != 1: return {0: "free now", 2: "index or table, inner page", 3: "overflow", 5: "free list", 6: "header", 11: "metadata"}.get(t, f"type {t}")
    if not cells: return "leaf, empty"
    at = struct.unpack_from("<H", p, 40)[0]
    for a in (at, at + 32):
        try: k, v = struct.unpack_from("<HI", p, a)
        except struct.error: continue
        if 0 < k < 1100 and v < 5000: return f"leaf, key of {k} bytes, " + ("index entries" if v <= 1 else "rows")
    return "leaf, ?"
names = [e.name for e in os.scandir(s.D)]; by = collections.Counter(); writes = collections.Counter(); pages = collections.defaultdict(set); sizes = collections.Counter()
for l in open("w.txt", errors="replace"):
    if m := re.match(r"@b\[(.*)\]: (\d+)", l): by["file " + m[1]] += int(m[2])
    elif m := re.match(r"@w\[(.*), (\d+), (\d+)\]: (\d+)", l):
        f, pos, size, n = m[1], int(m[2]), int(m[3]), int(m[4]); sizes[f, size] += n
        if f == "data.rdb":
            for g in range(pos // PG, (pos + size + PG - 1) // PG): r = role(g); writes[r] += n; pages[r].add(g)
print(f"== {s.NAME}: {rows} rows changed, {(w1 - w0) / rows / 1e3:.0f} KB written per row"); tot = sum(by.values())
for k, v in by.most_common(12): print(f"{k:42} {v / rows / 1e3:8.1f} KB per row  {v / tot:6.1%}")
print("-- pages of data.rdb, by what they hold at the end"); all_ = sum(writes.values())
for k, v in writes.most_common(16): print(f"{k:42} {v / rows:8.2f} page writes per row  {v / all_:6.1%}  {len(pages[k])} different pages")
print("-- largest groups of equal writes"); [print(f, z, n, f"{z * n / rows / 1e3:.1f} KB per row") for (f, z), n in sorted(sizes.items(), key=lambda x: -x[0][1] * x[1])[:14]]
for word in ("background checkpoint completed", "applied cold delta", "held writers", "republishes a whole", "checkpoint publication"):
    x = [l for l in log.splitlines() if word in l]; print(f"-- {len(x)} x {word}"); [print("  ", l[:1500]) for l in x[-2:]]
