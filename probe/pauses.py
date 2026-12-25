"""pauses.py CLIENT ROUNDS main=PROGRAM new=PROGRAM    B-918: what the server waits for in a pause.  Linux; loopback, made-up data, the disk of the machine.
CPU 0 for the client and this program, 1-3 for the server. Beside the server a process of its own writes 4 KB and waits for the disk, every 10 ms: a pause with a slow
write there is a pause of the disk. Late writes: above 30 ms."""
import http.client, json, multiprocessing as mp, os, re, shutil, statistics, subprocess, sys, time, urllib.request
from datetime import datetime
rounds = int(sys.argv.pop(2))
import count
W = count.W; os.sched_setaffinity(0, {0})
def disk(stop, out):
    f = os.open("probe.dat", os.O_CREAT | os.O_WRONLY); took = []
    while not stop.is_set():
        a = time.monotonic(); os.pwrite(f, b"x" * 4096, 0); os.fdatasync(f); b = time.monotonic(); took.append((a * 1e3, (b - a) * 1e3)); time.sleep(.01)
    out.put(took)
def sample(stop, pid, out):
    # The device's own numbers and the CPU time the machine was not given.
    dev = os.stat("."); name = os.path.basename(os.path.realpath(f"/sys/dev/block/{os.major(dev.st_dev)}:{os.minor(dev.st_dev)}")); got = []
    while not stop.is_set():
        if not os.path.exists(f"/proc/{pid}/stat"): break
        d = next(l.split()[3:] for l in open("/proc/diskstats") if l.split()[2] == name); s = open("/proc/stat").readline().split()
        try: got.append((time.monotonic() * 1e3, int(d[4]), int(d[6]) >> 11, int(d[7]), int(d[8]), int(s[8]) * 10, count.cpu(pid) * 1e3))
        except (OSError, IndexError): break
        time.sleep(.02)
    out.put(got)
def freed(stop, out):
    # What the caches had to give back so far: how often, and how many bytes.
    got = []; one = lambda text, name: float(re.search(rf"^{name}(?:{{[^}}]*}})? ([0-9.e+]+)$", text, re.M)[1])
    while not stop.is_set():
        try: text = urllib.request.urlopen(f"http://127.0.0.1:{count.P}/metrics", timeout=30).read().decode()
        except (OSError, http.client.HTTPException): break
        got.append((time.monotonic() * 1e3, *(one(text, "reddb_resource_memory_" + n) for n in ("pressure_reclamations_total", "pressure_reclaimed_bytes_total", "used_bytes", "high_water_bytes", "admissions_denied_total")))); time.sleep(.2)
    out.put(got)
def once(name, case):
    stop, a, b, c = mp.Event(), mp.Queue(), mp.Queue(), mp.Queue(); hands = []
    def during(pid):
        for f, args in ((disk, (stop, a)), (sample, (stop, pid, b)), (freed, (stop, c))): hands.append(mp.Process(target=f, args=args)); hands[-1].start()
    r = count.run(name, case, 24, during); stop.set(); probe, samples, memory = a.get(), b.get(), c.get(); [h.join() for h in hands]
    groups = []
    for end, took in r["late"]:
        if groups and end - groups[-1][1] <= 20: g = groups[-1]; g[0] = min(g[0], end - took); g[1] = max(g[1], end); g[2] += 1
        else: groups.append([end - took, end, 1])
    logs = []
    for d, _, fs in os.walk(W):
        for f in fs:
            if f == "log" or f.startswith("reddb.log"):
                for l in open(os.path.join(d, f), errors="replace"):
                    m = re.search(r"(20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)Z", l)
                    if m: logs.append((datetime.fromisoformat(m[1][:26] + "+00:00").timestamp() * 1e3 - (time.time() - time.monotonic()) * 1e3, re.sub(r"\x1b\[[0-9;]*m", "", l.strip())))
    shift = (time.time() - time.monotonic()) * 1e3; gate = []
    for l in open(W + "/log", errors="replace"):
        m = re.match(r"GATE at=(\d+) who=(\w+) ms=(\d+) got=(\w+) fence=(\w+)", l)
        if m: gate.append((int(m[1]) - shift, int(m[3]), m[2], m[4] == "true", m[5] == "true"))
    seen = []
    for start, end, n in groups:
        inside = max((min(x + t, end) - max(x, start) for x, t in probe if x < end and x + t > start), default=0); s = [x for x in samples if start - 25 <= x[0] <= end + 25]
        diff = [s[-1][i] - s[0][i] for i in range(1, 7)] if len(s) > 1 else [0] * 6
        m = [x for x in memory if x[0] <= start][-1:] + [x for x in memory if x[0] > start and x[0] <= end + 400]
        at_gate = [g for g in gate if g[0] - g[1] < end and g[0] > start]
        over = {w: max((g[1] for g in at_gate if g[2] == w), default=0) for w in ("checkpoint", "statement")}
        seen.append(dict(gate_checkpoint_ms=over["checkpoint"], gate_statement_ms=over["statement"], freed_times=round(m[-1][1] - m[0][1]) if m else None, freed_mb=round((m[-1][2] - m[0][2]) / 2**20, 1) if m else None, used_mb=round(m[0][3] / 2**20) if m else None, ms=round(end - start), writes=n, disk_wait_ms=round(inside), device_writes=diff[0], device_mb=diff[1], steal_ms=diff[4], server_cpu_ms=round(diff[5]), in_flight=max((x[4] for x in s), default=0)))
        if end - start > 250: print("  LONG", name, seen[-1], *["\n     " + l[:330] for t, l in logs if start - 300 <= t <= end + 50][:14], flush=True)
    r["freed"] = [round(memory[-1][1] - memory[0][1]), round((memory[-1][2] - memory[0][2]) / 2**20)]; r["most_used_mb"] = round(max(x[4] for x in memory) / 2**20); r["denied"] = round(memory[-1][5])
    r["gate"] = [list(g[1:]) for g in gate]
    r.pop("late"); r["groups"] = seen; r["probe_p99"] = round(sorted(t for _, t in probe)[len(probe) * 99 // 100], 1); r["probe_max"] = round(max(t for _, t in probe), 1)
    return r
CASES = [(f"answers of 60 KB, budget {m} MB", "1-3", "0", 48, "90,5,5", [], False, 58000, m << 20) for m in (512, 1024)]
found, names = {}, list(count.PROGRAMS)
for turn in range(rounds):
    for case in CASES:
        for name in names[:: 1 if turn % 2 == 0 else -1]:
            r = once(name, case); found.setdefault((case[0], name), []).append(r); g = r["groups"]
            print("ROUND", turn, case[0][-6:], name, json.dumps({k: r[k] for k in ("per_s", "refused", "alive", "peak_mb", "slow_writes", "pauses", "update_p99", "update_max", "read_max", "probe_p99", "probe_max", "freed", "most_used_mb", "denied")}), "longest", max(g, key=lambda x: x["ms"], default=None), flush=True)
print("\n| case | program | per s | update p99 | pauses | pauses above 100 ms | of them the disk | longest | longest not the disk | peak MB, most | refused |\n" + "|---" * 11 + "|")
for (case, name), v in found.items():
    g = [x for r in v for x in r["groups"]]; long = [x for x in g if x["ms"] > 100]; own = [x["ms"] for x in g if x["disk_wait_ms"] < x["ms"] / 2]; m = lambda k: statistics.median(r[k] for r in v)
    print(f"| {case} | {name} | {m('per_s')} | {m('update_p99')} | {m('pauses')} | {len(long)} | {sum(x['disk_wait_ms'] >= x['ms'] / 2 for x in long)} | {max((x['ms'] for x in g), default=0)} | {max(own, default=0)} | {max(r['peak_mb'] for r in v)} | {sum(r['refused'] for r in v)} |")
print("\nWaits of 20 ms or more at the gate")
print("| case | program | who | holds the fence | waits | above 200 ms | above 1 s | ended by the time limit | longest ms | all ms |\n" + "|---" * 10 + "|")
for (case, name), v in found.items():
    for who in ("checkpoint", "statement"):
        for fence in (True, False):
            g = [x for r in v for x in r["gate"] if x[1] == who and x[3] == fence]
            print(f"| {case} | {name} | {who} | {'yes' if fence else 'no'} | {len(g)} | {sum(x[0] > 200 for x in g)} | {sum(x[0] > 1000 for x in g)} | {sum(not x[2] for x in g)} | {max((x[0] for x in g), default=0)} | {sum(x[0] for x in g)} |")
print("\nPauses above 100 ms, and whether someone waited at the gate meanwhile")
print("| case | program | pauses | with a checkpoint at the gate | with a statement at the gate | with neither | longest with neither ms | rounds with a longer own pause than main |\n" + "|---" * 8 + "|")
own = lambda r: max((x["ms"] for x in r["groups"] if x["disk_wait_ms"] < x["ms"] / 2), default=0)
for (case, name), v in found.items():
    g = [x for r in v for x in r["groups"] if x["ms"] > 100]; none = [x["ms"] for x in g if not x["gate_checkpoint_ms"] and not x["gate_statement_ms"]]
    print(f"| {case} | {name} | {len(g)} | {sum(x['gate_checkpoint_ms'] > 0 for x in g)} | {sum(x['gate_statement_ms'] > 0 for x in g)} | {len(none)} | {max(none, default=0)} | {sum(own(a) > own(b) for a, b in zip(v, found[case, names[0]]))} of {len(v)} |")
print("END")
