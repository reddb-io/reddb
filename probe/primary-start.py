"""primary-start.py ROWS PROGRAM   B-880: where does the start of a primary after kill -9 spend its time?  Linux, perf, sudo; loopback, made-up data."""
import re, sys
from pathlib import Path
total, red = int(sys.argv[1]), sys.argv[2]
sys.argv = ["commits.py", "none"]
exec(Path(__file__).with_name("commits.py").read_text("utf8").split("\nif sys.argv[1]")[0])
W = os.path.abspath("wstart")
def profile(name, what):
    out = subprocess.run(["sudo", "perf", "report", "-i", name, "--stdio", "--no-inline", "-g", "none", "--percent-limit", "1.5", *what], capture_output=True, text=True).stdout
    lines = [re.sub(r"\s+", " ", l)[:230] for l in out.splitlines() if l.strip() and not l.startswith("#")]
    print("\n".join(lines[:70]), flush=True)
for case in ("as-is", "first", "at-end"):
    shutil.rmtree(W, True); p = start(red, "a", P, "--role", "primary"); c = Wire(P + 2)
    c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)"); batch = 500
    for k in range(0, total, batch):
        c.query("INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({i},{i % 97},'text of row {i}')" for i in range(k, k + batch)))
        if case == "first" and k + batch == 40000: http(P, "/checkpoint", {})
    if case == "at-end": http(P, "/checkpoint", {})
    p.kill(); p.wait()
    print(f"\n######## {case}: files"); [print(round(f.stat().st_size / 2**20, 1), f.relative_to(W)) for f in sorted(Path(W + "/a").rglob("*")) if f.is_file() and f.stat().st_size > 4 * 2**20]
    subprocess.run("sync; echo 1 | sudo tee /proc/sys/vm/drop_caches >/dev/null", shell=True)
    rec = subprocess.Popen(["sudo", "perf", "record", "-q", "-a", "-F", "499", "--call-graph", "fp", "-o", f"{case}.data", "sleep", "60"])
    time.sleep(1); t = time.time(); q = start(red, "a", P, "--role", "primary"); took = time.time() - t
    cpu_s = cpu(q); io = dict(l.split(": ") for l in open(f"/proc/{q.pid}/io").read().splitlines())
    subprocess.run(["sudo", "pkill", "-INT", "-f", "perf record"]); rec.wait()
    n = must(P, "SELECT COUNT(*) AS c FROM t")[0]["c"]
    print(f"START {case}: {took:.1f} s, {cpu_s:.1f} s of CPU, read {int(io['rchar']) / 2**20:.0f} MB, written {int(io['wchar']) / 2**20:.0f} MB, {n} rows", flush=True)
    if n != total: raise SystemExit("WRONG")
    print("---- threads"); profile(f"{case}.data", ["--no-children", "--pid", str(q.pid), "--sort", "comm"]); print("---- with what they call"); profile(f"{case}.data", ["--children", "--pid", str(q.pid), "--sort", "symbol"])
    print("---- alone"); profile(f"{case}.data", ["--no-children", "--pid", str(q.pid), "--sort", "symbol"])
    q.kill(); q.wait()
print("END")
