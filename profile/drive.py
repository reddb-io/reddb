"""Time ranges of B-733 for a profile, over HTTP.   usage: drive.py <http port> load | checkpoint | <kind> <questions> [server pid] [seconds]
kinds: count8 = COUNT(*) over 8 blocks   average3 = COUNT, AVG, MIN, MAX per device over 3 blocks   last10 = newest 10 values of a device   all = COUNT(*) of every row with a condition on metric_val
100,000 rows in 10 blocks of 10 s and 500 in an 11th, 16 devices, as in the benchmark. Ranges begin and end inside a block. Own test data."""
import glob, http.client, json, os, random, statistics, sys, time
port, what = int(sys.argv[1]), sys.argv[2]; n = int(sys.argv[3]) if len(sys.argv) > 3 else 0; pid = sys.argv[4] if len(sys.argv) > 4 else None; seconds = float(sys.argv[5]) if len(sys.argv) > 5 else 1e9
B, S = 1_700_000_000_000_000_000, 10_000_000_000; c = http.client.HTTPConnection("127.0.0.1", port, timeout=300); random.seed(os.getpid())
def post(path, body): c.request("POST", path, json.dumps(body), {"content-type": "application/json"}); r = c.getresponse(); a = r.read(); assert r.status == 200, (str(body)[:200], r.status, a[:300]); return a
def q(sql): return post("/query", {"query": sql})
q("SET CONFIG runtime.result_cache.enabled = false")
if what == "load":
    q("CREATE HYPERTABLE points TIME_COLUMN ts CHUNK_INTERVAL '10s'"); step = S // 10000
    rows = [(B + k * S + i * step, (k * 3 + i) % 16, round(20 + (k * 7 + i * 13) % 600 / 10, 2)) for k in range(10) for i in range(10000)] + [(B + 10 * S + (i + 1) * (S // 1000), i % 16, round(20 + i % 60 / 10, 2)) for i in range(500)]
    for i in range(0, len(rows), 500): q("INSERT INTO points (ts, device_id, metric_val) VALUES " + ",".join(f"({t},{d},{v})" for t, d, v in rows[i:i + 500]))
    sys.exit()
if what == "checkpoint": post("/checkpoint", {}); sys.exit()
def question():
    d = random.randrange(1, S); a = B + d + random.randrange(0, 2) * S
    if what == "count8": return f"SELECT COUNT(*) AS n FROM points WHERE ts >= {a} AND ts <= {a + 8 * S - 1}", 80000
    if what == "average3": a += random.randrange(0, 6) * S; return f"SELECT device_id, COUNT(*) AS n, AVG(metric_val) AS a, MIN(metric_val) AS lo, MAX(metric_val) AS hi FROM points WHERE ts >= {a} AND ts <= {a + 3 * S - 1} GROUP BY device_id", 30000
    if what == "last10": return f"SELECT ts, metric_val FROM points WHERE device_id = {random.randrange(16)} AND ts >= {B + 7 * S + d} ORDER BY ts DESC LIMIT 10", 1
    if what == "all": return f"SELECT COUNT(*) AS n FROM points WHERE metric_val >= {random.randrange(200, 700) / 10 + random.random() / 1000}", 100500
def threads():
    out = {}
    for f in glob.glob(f"/proc/{pid}/task/*/stat"):
        try: x = open(f).read(); name = x[x.index("(") + 1:x.rindex(")")]; v = x.rsplit(")", 1)[1].split(); out[(name, f.split("/")[4])] = (int(v[11]) + int(v[12])) * 10
        except OSError: pass
    return out
def faults(): return [int(x) for x in open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()[7:10:2]]
for _ in range(3): q(question()[0])
a, f, t, begin = threads() if pid else {}, faults() if pid else 0, [], time.perf_counter()
while len(t) < n and time.perf_counter() - begin < seconds:
    sql, rows = question(); x = time.perf_counter(); q(sql); t.append((time.perf_counter() - x) * 1000)
line = f"{what:10} {len(t):5} questions, middle {statistics.median(t):8.2f} ms, {1000 * statistics.median(t) / rows:7.2f} us per row in the range"
if pid:
    b = threads(); g = faults(); used = {k: b[k] - a.get(k, 0) for k in b if b[k] - a.get(k, 0)}; total = sum(used.values()); names = {}
    for (k, _), v in used.items(): names[k] = names.get(k, 0) + v
    line += f", processor {total / len(t):8.2f} ms per question {({k: round(v / len(t), 2) for k, v in sorted(names.items(), key=lambda i: -i[1])[:5]})}, page faults {(g[0] - f[0]) / len(t):.0f}"
print(line, flush=True)
