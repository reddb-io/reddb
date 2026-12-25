"""b891.py PROGRAM CLIENT ROUNDS    B-891: what do 48 clients wait for?  Linux; loopback, made-up data.
Environment: SERVER=1-3 and CLIENT=0 are the CPUs; DISK_US=270 makes the time of the disk with a sleep, DISK_US=real uses the disk; PROFILE=0 leaves out `perf`.
A request's time is split: way in (client's send until the server has the frame), inside, way back (the rest)."""
import json, os, re, shutil, subprocess, sys, time, urllib.request
red, load, rounds = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
P = 17100; W = os.path.abspath("w891"); CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "B891_"))}
MIX = "75,15,10"; S, C, DISK = os.environ.get("SERVER", "1-3"), os.environ.get("CLIENT", "0"), os.environ.get("DISK_US", "270"); SYNC = {} if DISK == "real" else {"B891_SYNC_US": DISK}
SERVER_CPUS = [x for part in S.split(",") for x in range(int(part.split("-")[0]), int(part.split("-")[-1]) + 1)]; N = len(SERVER_CPUS)
CASES = [  # name, server CPUs, connections, mix, environment, arguments, a spinner of the lowest priority on every CPU of the server
    ("mix", S, 48, MIX, SYNC, [], False), ("mix, free disk", S, 48, MIX, {"B891_SYNC_US": "0"}, [], False),
    ("mix, CPUs never sleep", S, 48, MIX, SYNC, [], True),
    ("mix, look at the network every 8", S, 48, MIX, {**SYNC, "B891_EVENT": "8", "B891_GLOBAL": "8"}, [], False), ("mix, look at the network every 2", S, 48, MIX, {**SYNC, "B891_EVENT": "2", "B891_GLOBAL": "2"}, [], False),
    ("mix, workers = CPUs", S, 48, MIX, SYNC, ["--workers", str(N)], False), ("mix, 2 workers for each CPU", S, 48, MIX, SYNC, ["--workers", str(2 * N)], False),
    ("mix, wake only own wave", S, 48, MIX, {**SYNC, "B891_HERD": "1"}, [], False), ("mix, own wave, every 8, workers = CPUs", S, 48, MIX, {**SYNC, "B891_HERD": "1", "B891_EVENT": "8", "B891_GLOBAL": "8"}, ["--workers", str(N)], False),
    ("reads", S, 48, "100,0,0", SYNC, [], False), ("reads, workers = CPUs", S, 48, "100,0,0", SYNC, ["--workers", str(N)], False), ("writes", S, 48, "0,60,40", SYNC, [], False),
    ("1 client", S, 1, MIX, SYNC, [], False), ("1 client, every 8, workers = CPUs", S, 1, MIX, {**SYNC, "B891_EVENT": "8", "B891_GLOBAL": "8"}, ["--workers", str(N)], False),
]
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def switches(pid):
    n = 0
    for t in os.listdir(f"/proc/{pid}/task"):
        try: n += sum(int(x) for x in re.findall(r"ctxt_switches:\s+(\d+)", open(f"/proc/{pid}/task/{t}/status").read()))
        except OSError: pass
    return n
def counters(log):
    text = open(log, errors="replace").read(); m, l = re.findall(r"^B891 (\{.*\})$", text, re.M), re.findall(r"^LOCKS (\{.*\})$", text, re.M)
    return (json.loads(m[-1]) if m else {}), (json.loads(l[-1]) if l else {})
def run(case, seconds=8, during=None):
    name, cpus, conns, mix, env, more, awake = case; shutil.rmtree(W, True); os.makedirs(W); log = W + "/log"
    p = subprocess.Popen(["taskset", "-c", cpus, red, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", *more],
        env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false", **env}, stdout=open(log, "ab"), stderr=subprocess.STDOUT)
    for _ in range(300):
        if p.poll() is not None: raise SystemExit("ended " + open(log).read()[-900:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError: time.sleep(.1)
    subprocess.run([load, f"127.0.0.1:{P+2}", "setup", "16", "5000"], check=True)
    spin = [subprocess.Popen(["taskset", "-c", str(x), "chrt", "-i", "0", "sh", "-c", "while :; do :; done"]) for x in SERVER_CPUS] if awake else []
    c = subprocess.Popen(["taskset", "-c", C, load, f"127.0.0.1:{P+2}", "run", "16", "5000", str(conns), str(seconds), mix, "10000000"], stdout=subprocess.PIPE, text=True)
    if c.stdout.readline() != "ON\n": raise SystemExit("client " + open(log).read()[-900:])
    a, sa, ca, (k, kl), t = cpu(p.pid), switches(p.pid), cpu(c.pid), counters(log), time.time()
    if during: during(p.pid)
    c.stdout.readline(); b, sb, cb, took = cpu(p.pid), switches(p.pid), cpu(c.pid), time.time() - t; e, el = counters(log)
    r = json.loads(c.stdout.read()); c.wait(); p.kill(); p.wait(); [x.kill() for x in spin]; [x.wait() for x in spin]; d = {n: e.get(n, 0) - k.get(n, 0) for n in e}; ops = r["per_s"] * took
    reads, wr = d.get("hits", 0) + d.get("off_reads", 0), d.get("off_writes", 0); us = lambda x, n: round(d.get(x, 0) / max(1, n) / 1000, 1); all_writes = max(1, r["update"]["n"] + r["insert"]["n"])
    total_read, total_write = r["read"]["mean"] * 1000, (r["update"]["mean"] * r["update"]["n"] + r["insert"]["mean"] * r["insert"]["n"]) / all_writes * 1000
    way = dict(read_us=round(total_read, 1), read_in=us("arrive_read_ns", reads), read_inside=us("inside_read_ns", reads), write_all_us=round(total_write, 1), write_in=us("arrive_write_ns", wr), write_inside=us("inside_write_ns", wr), durable_us=us("durable_ns", wr), permit_us=us("permit_ns", reads + wr))
    way["read_back"] = round(way["read_us"] - way["read_in"] - way["read_inside"], 1) if reads else 0; way["write_back"] = round(way["write_all_us"] - way["write_in"] - way["write_inside"], 1) if wr else 0
    workers = max(1, e.get("workers", 1)); way["workers"] = workers; way["workers_busy"] = round(d.get("worker_busy_ns", 0) / 1e9 / took, 2); way["parks_op"] = round(d.get("worker_parks", 0) / max(1, ops), 2)
    locks = []
    for at, (n, ns) in el.items():
        n0, ns0 = kl.get(at, [[0] * 4, [0] * 4])
        for kind, who in enumerate(("other", "read", "write", "read off worker")):
            if n[kind] > n0[kind]: locks.append(((ns[kind] - ns0[kind]) / 1000, n[kind] - n0[kind], who, at))
    per_kind = {"read": max(1, reads), "write": max(1, wr), "read off worker": max(1, d.get("off_reads", 0)), "other": max(1, ops)}
    way["lock_us"] = {who: round(sum(x[0] for x in locks if x[2] == who) / per_kind[who], 2) for who in per_kind}; way["locks"] = [f"{who} {x / per_kind[who]:.2f} us each, {n / per_kind[who] * 100:.2f}% wait {x / n:.0f} us: {at[-70:]}" for x, n, who, at in sorted(locks, reverse=True)[:14]]
    per = lambda x, n, f=1000: round(d.get(x, 0) / max(1, d.get(n, 0)) / f, 1); writes = d.get("off_writes", 0); off = max(1, writes + d.get("off_reads", 0))
    return dict(way, case=name, per_s=round(r["per_s"]), read_ms=[r["read"][x] for x in ("p50", "p99")], update_ms=[r["update"][x] for x in ("p50", "p99")], insert_ms=[r["insert"][x] for x in ("p50", "p99")],
        server_cpus=round((b - a) / took, 2), client_cpus=round((cb - ca) / took, 2), cpu_us_op=round((b - a) / ops * 1e6, 1), switches_op=round((sb - sa) / ops, 2),
        hits=d.get("hits"), off_reads=d.get("off_reads"), hit_us=per("hit_ns", "hits"), start_us=round(d.get("start_ns", 0) / off / 1000, 1), read_us=per("exec_read_ns", "off_reads"), write_us=per("exec_write_ns", "off_writes"), back_us=round(d.get("back_ns", 0) / off / 1000, 1),
        waves_s=round(d.get("waves", 0) / took), writes_wave=round(writes / max(1, d.get("waves", 0)), 1), wave_us=per("wave_ns", "waves"), gap_us=per("gap_ns", "gaps"), gaps=d.get("gaps"), wait_us=per("linger_ns", "waves"), wakes_write=round(d.get("wakes", 0) / max(1, writes), 2), empty_wakes_write=round(d.get("empty_wakes", 0) / max(1, writes), 2))
def off_cpu(name):
    """Every sleep of the server's threads for 2 s, by the code that sleeps, and how long a woken thread waits for a CPU."""
    def during(pid):
        time.sleep(2); subprocess.run(["sudo", "perf", "record", "-q", "-a", "-m", "4096", "-e", "sched:sched_switch,sched:sched_wakeup", "--call-graph", "fp", "-o", "off.data", "sleep", "1.5"], check=False)
    r = run(next(c for c in CASES if c[0] == name), 10, during); print("PROFILED", json.dumps(r), flush=True)
    text = subprocess.Popen(["sudo", "perf", "script", "-i", "off.data", "--no-inline", "-F", "comm,tid,time,event,ip,sym,trace"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, errors="replace").stdout
    out, woken, sleeps, delay, n, head, stack = {}, {}, {}, {}, 0, None, []
    def end():
        nonlocal n
        if not head: return
        at, event, rest = head; n += 1
        if "switch" in event:
            m = re.search(r"(?:prev_comm=)?(.*?):(\d+) \[\d+\] (\S+) ==> (.*?):(\d+) \[", rest) or re.search(r"prev_comm=(.*?) prev_pid=(\d+) prev_prio=\d+ prev_state=(\S+) ==> next_comm=(.*?) next_pid=(\d+)", rest)
            if not m: return
            who, tid, state, nwho, ntid = m[1], m[2], m[3], m[4], m[5]
            if not state.startswith("R"): out[tid] = (at, tuple(stack))
            if ntid in out:
                t, s = out.pop(ntid); w = woken.pop(ntid, at); key = s; x = sleeps.setdefault(key, [0, 0.0, nwho]); x[0] += 1; x[1] += max(0, w - t); y = delay.setdefault(nwho, [0, 0.0]); y[0] += 1; y[1] += max(0, at - w)
        else:
            m = re.search(r"(?:comm=)?(.*?)[: ](?:pid=)?(\d+) (?:\[|prio)", rest)
            if m and m[2] in out: woken.setdefault(m[2], at)
    for l in text:
        l = l.rstrip("\n")
        if not l: end(); head = None; stack = []; continue
        m = re.match(r"\s*(.*?)\s+(\d+)\s+(\d+\.\d+):\s+(\S+):\s*(.*)$", l)
        if m and not l.startswith("\t"): end(); head = (float(m[3]), m[4], m[5]); stack = []
        elif head: stack.append(re.sub(r"::h[0-9a-f]{16}$", "", re.sub(r"^\s*[0-9a-f]+\s+", "", l)))
    end(); print("events", n, "threads that waited for a CPU after a wake (count, mean us):", {k: (v[0], round(v[1] / v[0] * 1e6, 1)) for k, v in sorted(delay.items(), key=lambda x: -x[1][0])[:8]})
    plain = re.compile(r"^(__schedule|schedule|futex|do_futex|__x64_sys|x64_sys|do_syscall|entry_SYSCALL|__futex|\[unknown\]|syscall|sched|core::|std::sys|prepare_task|finish)")
    for s, (c, t, who) in sorted(sleeps.items(), key=lambda x: -x[1][0])[:45]:
        if who.startswith(("swapper", "perf", "load")): continue
        own = [f for f in s if not plain.match(f)][:9]; print(f"{c:7} sleeps {t / c * 1e6:9.1f} us  {who:15} {' < '.join(f[:70] for f in own)}")
if __name__ == "__main__":
    print(subprocess.run("lscpu -e; uname -r", shell=True, capture_output=True, text=True).stdout, flush=True); found = {}
    for turn in range(rounds):
        for case in CASES[:: 1 if turn % 2 == 0 else -1]: r = run(case); found.setdefault(case[0], []).append(r); print("ROUND", turn, json.dumps(r), flush=True)
    mid = lambda v: sorted(v)[len(v) // 2]
    for title, keys in (("load", ("per_s", "server_cpus", "client_cpus", "cpu_us_op", "switches_op", "waves_s", "writes_wave", "wave_us", "gap_us", "empty_wakes_write", "off_reads")),
                        ("where the time of a request goes, us", ("read_us", "read_in", "read_inside", "read_back", "hit_us", "write_all_us", "write_in", "write_inside", "write_back", "start_us", "write_us", "durable_us", "back_us", "permit_us")), ("workers", ("workers", "workers_busy", "parks_op"))):
        print(f"\n{title + ', median of the rounds':46}" + "".join(f"{k[:12]:>13}" for k in keys) + ("   read p50/p99  update p50/p99  insert p50/p99" if title == "load" else ""))
        for case in CASES:
            v = found[case[0]]; print(f"{case[0]:46}" + "".join(f"{mid([x[k] or 0 for x in v]):>13}" for k in keys) + ("   " + "  ".join("/".join(str(mid([x[k][i] for x in v])) for i in (0, 1)) for k in ("read_ms", "update_ms", "insert_ms")) if title == "load" else ""))
    print("\nwaiting for locks, last round")
    for case in CASES:
        v = found[case[0]][-1]; print(f"## {case[0]}: us for each request {v['lock_us']}"); [print("   ", x) for x in v["locks"]]
    print("offloaded reads", {c: [x["off_reads"] for x in v] for c, v in found.items()})
    for name in ("mix", "reads") if os.environ.get("PROFILE", "1") == "1" else (): print("\n#### sleeps:", name, flush=True); off_cpu(name)
    print("END")
