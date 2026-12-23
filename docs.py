"""docs.py PID WIRE_PORT HTTP_PORT CLIENTS KIND ROWS LABEL     KIND = docs | rows, batches of 100, every client waits for its answer (as the comparison test does with one client).
Prints rows per second, server CPU time per row, the client's own share, and the server's thread CPU time."""
import json, multiprocessing as mp, os, sys, time
PID, WIRE, HTTP, CLIENTS, KIND, ROWS, LABEL = int(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5], int(sys.argv[6]), sys.argv[7]
sys.argv = ["load", str(PID), WIRE, HTTP, "none"]
import load
from load import Wire, frame
R, PAD = ("us-east", "us-west", "eu-central", "ap-south"), "N" * 180
def doc(i):  # same fields, types and size as the comparison test, made-up values
    r = R[i % 4]
    return dict(doc_id=i, region=r, tier="vip" if i % 20 == 0 else "std", score=i % 1000, amount=round(10 + i * 37 % 500 * .25, 2), active=i % 10 != 0, tags=["cloud", "edge", f"g{i % 8}"], profile=dict(org=f"org_{i % 50}", country=r.split("-")[0].upper(), prefs=dict(theme="dark", alerts=i % 2 == 0)), note=f"{PAD}_{i}")
def text(i): return "(" + json.dumps(doc(i), separators=(",", ":")) + ")" if KIND == "docs" else load.row(i)
HEAD = "INSERT INTO d DOCUMENT VALUES " if KIND == "docs" else "INSERT INTO m14_orders (id, tenant_id, amount, payload) VALUES "
def client(k, first, ready, go, q):
    frames = [frame(HEAD + ",".join(text(i) for i in range(a, a + 100))) for n, a in enumerate(range(first, first + ROWS, 100)) if n % CLIENTS == k]
    c = Wire(); ready.release(); go.wait(); out = []
    for f in frames: t = time.time(); c.query(f); out.append((t, time.time()))
    q.put(out)
if __name__ == "__main__":
    w = Wire(); state = f"next-{PID}-{KIND}"
    if not os.path.exists(state): w.query(frame("CREATE DOCUMENT d" if KIND == "docs" else "CREATE TABLE m14_orders (id INT PRIMARY KEY, tenant_id INT, amount INT, payload TEXT)")); first = 1
    else: first = int(open(state).read())
    ready, go, q = mp.Semaphore(0), mp.Event(), mp.Queue(); ps = [mp.Process(target=client, args=(k, first, ready, go, q)) for k in range(CLIENTS)]; [p.start() for p in ps]; [ready.acquire() for _ in ps]
    m0, c0 = load.metrics(), load.threads(); go.set(); got = [x for _ in ps for x in q.get()]; c1, m1 = load.threads(), load.metrics(); [p.join() for p in ps]
    took = max(e for _, e in got) - min(s for s, _ in got); lat = sorted(e - s for s, e in got); open(state, "w").write(str(first + ROWS))
    cpu = {k: round((c1[k] - c0[k]) * 1e6 / ROWS, 1) for k in c1 if c1[k] - c0[k] > .005}
    keep = {k: round(m1[k] - m0.get(k, 0), 3) for k in m1 if m1[k] != m0.get(k, 0) and "bucket" not in k and any(x in k for x in ("checkpoint_lock_hold_ms_total", "headroom_wait_ms_total", "wait_us_total", "duration_seconds_sum{kind=\"insert\""))}
    n = int(json.loads(w.query(frame("SELECT COUNT(*) AS c FROM " + ("d" if KIND == "docs" else "m14_orders")))[4:] or b"{}").get("c", -1)) if False else None
    print("DOCS " + json.dumps(dict(label=LABEL, kind=KIND, clients=CLIENTS, rows=ROWS, per_s=round(ROWS / took), cpus=round(sum(cpu.values()) * ROWS / 1e6 / took, 2), cpu_us=round(sum(cpu.values()), 1), statement_ms=dict(p50=round(lat[len(lat) // 2] * 1e3, 2), p99=round(lat[len(lat) * 99 // 100] * 1e3, 2), max=round(lat[-1] * 1e3, 1)), threads=cpu, metrics=keep)), flush=True)
