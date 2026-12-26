"""B-1215: where does an UPDATE of all 100 rows spend its time while many old versions lie there, before and after a save?
usage: prof_versions.py FOLDER PROGRAM   (symbols and frame pointers, perf, sudo)"""
import collections, os, re, subprocess, sys, time
FOLDER, PROGRAM = sys.argv[1:3]
work = open("prof_walk.py").read()
exec(work[work.index("def clean("):work.index("def own(")])
sys.argv = [sys.argv[0], FOLDER, PROGRAM]
exec(open("jump.py").read().split("\nfor case in ")[0])
s = Server("prof", True)
try:
    s.sql("CREATE TABLE s (id BIGINT PRIMARY KEY, v INTEGER NOT NULL, note TEXT NOT NULL)")
    s.sql("INSERT INTO s (id, v, note) VALUES " + ", ".join(f"({i}, 1, 'note {i}')" for i in range(100)))
    done = 0
    def some(count):
        global done
        for _ in range(count): s.sql("UPDATE s SET v = v + 1"); done += 1
    def profile(label, count):
        data = os.path.join(FOLDER, "perf.data")
        t = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "cpu-clock", "-F", "997", "-g", "-p", str(s.proc.pid), "-o", data], stderr=subprocess.PIPE, text=True)
        time.sleep(1.5); before, there = s.cpu(), s.versions(); begin = time.monotonic(); some(count)
        took, used = (time.monotonic() - begin) * 1000 / count, (s.cpu() - before) / 1e6 / count
        subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); print(t.communicate(timeout=60)[1][-300:]); subprocess.run(["sudo", "chmod", "a+r", data])
        samples = list(stacks(data)); per = used * 1000 / max(len(samples), 1)
        print(f"PROFILE {label}: {took:.1f} ms and {used:.1f} cpu ms each, versions {there} -> {s.versions()}, removed so far {s.removed()[0]}, {len(samples)} samples", flush=True)
        alone, whole = collections.Counter(), collections.Counter()
        for x in samples: alone[x[-1]] += 1; whole.update(set(x))
        for n, c in alone.most_common(30): print(f"SELF {c * per:7.0f} us {n}")
        for n, c in whole.most_common(80): print(f"WHOLE {c * per:7.0f} us {n}")
        tree(samples, per); subprocess.run(["sudo", "rm", "-f", data])
    some(20); profile("few versions", 200)
    some(500); profile("many versions, never saved", 120)
    begin = time.monotonic(); s.post("/checkpoint", "{}"); print(f"save {time.monotonic() - begin:.2f} s")
    profile("many versions, just saved", 120)
    print("RESULT done")
finally:
    s.proc.terminate(); s.proc.wait(60)
