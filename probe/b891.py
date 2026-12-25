"""b891.py PROGRAM CLIENT ROUNDS    B-891: what holds the mixed load back?  Linux; loopback, made-up data.
Server on CPUs 1-3 (or fewer), client on CPU 0. The time of the disk is made (a sleep), so every machine gives the same, unless a case says `disk`."""
import json, os, re, shutil, subprocess, sys, time, urllib.request
red, load, rounds = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
P = 17100; W = os.path.abspath("w891"); CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "B891_"))}
MIX = "75,15,10"; SYNC = {"B891_SYNC_US": "270"}
CASES = [  # name, server CPUs, connections, mix, environment, arguments
    ("mix", "1-3", 48, MIX, SYNC, []), ("mix, 2 CPUs", "2-3", 48, MIX, SYNC, []), ("mix, 1 CPU", "3", 48, MIX, SYNC, []),
    ("mix, free disk", "1-3", 48, MIX, {"B891_SYNC_US": "0"}, []), ("mix, real disk", "1-3", 48, MIX, {}, []),
    ("reads", "1-3", 48, "100,0,0", SYNC, []), ("writes", "1-3", 48, "0,60,40", SYNC, []), ("writes, free disk", "1-3", 48, "0,60,40", {"B891_SYNC_US": "0"}, []),
    ("mix, leader waits 16/150", "1-3", 48, MIX, {**SYNC, "B891_WAIT_TARGET": "16", "B891_WAIT_US": "150"}, []),
    ("mix, leader waits 16/400", "1-3", 48, MIX, {**SYNC, "B891_WAIT_TARGET": "16", "B891_WAIT_US": "400"}, []),
    ("mix, wake only own wave", "1-3", 48, MIX, {**SYNC, "B891_HERD": "1"}, []),
    ("mix, block_in_place", "1-3", 48, MIX, {**SYNC, "B891_WRITES": "1"}, []),
    ("mix, write on worker, 48 workers", "1-3", 48, MIX, {**SYNC, "B891_WRITES": "2"}, ["--workers", "48"]),
    ("mix, write on worker, 48 workers, own wave", "1-3", 48, MIX, {**SYNC, "B891_WRITES": "2", "B891_HERD": "1"}, ["--workers", "48"]),
    ("mix, 8 workers", "1-3", 48, MIX, SYNC, ["--workers", "8"]),
    ("1 client", "1-3", 1, MIX, SYNC, []), ("1 client, leader waits 16/150", "1-3", 1, MIX, {**SYNC, "B891_WAIT_TARGET": "16", "B891_WAIT_US": "150"}, []),
    ("1 client, wake only own wave", "1-3", 1, MIX, {**SYNC, "B891_HERD": "1"}, []),
    ("1 client, write on worker, 48 workers", "1-3", 1, MIX, {**SYNC, "B891_WRITES": "2"}, ["--workers", "48"]),
]
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def switches(pid):
    n = 0
    for t in os.listdir(f"/proc/{pid}/task"):
        try: n += sum(int(x) for x in re.findall(r"ctxt_switches:\s+(\d+)", open(f"/proc/{pid}/task/{t}/status").read()))
        except OSError: pass
    return n
def counters(log):
    m = re.findall(r"^B891 (\{.*\})$", open(log, errors="replace").read(), re.M); return json.loads(m[-1]) if m else {}
def run(case, seconds=8, during=None):
    name, cpus, conns, mix, env, more = case; shutil.rmtree(W, True); os.makedirs(W); log = W + "/log"
    p = subprocess.Popen(["taskset", "-c", cpus, red, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", *more],
        env={**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false", **env}, stdout=open(log, "ab"), stderr=subprocess.STDOUT)
    for _ in range(300):
        if p.poll() is not None: raise SystemExit("ended " + open(log).read()[-900:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError: time.sleep(.1)
    subprocess.run([load, f"127.0.0.1:{P+2}", "setup", "16", "5000"], check=True)
    c = subprocess.Popen(["taskset", "-c", "0", load, f"127.0.0.1:{P+2}", "run", "16", "5000", str(conns), str(seconds), mix, "10000000"], stdout=subprocess.PIPE, text=True)
    if c.stdout.readline() != "ON\n": raise SystemExit("client " + open(log).read()[-900:])
    a, sa, ca, k, t = cpu(p.pid), switches(p.pid), cpu(c.pid), counters(log), time.time()
    if during: during(p.pid)
    c.stdout.readline(); b, sb, cb, took = cpu(p.pid), switches(p.pid), cpu(c.pid), time.time() - t; time.sleep(.0); e = counters(log)
    r = json.loads(c.stdout.read()); c.wait(); p.kill(); p.wait(); d = {n: e.get(n, 0) - k.get(n, 0) for n in e}; ops = r["per_s"] * took
    per = lambda x, n, f=1000: round(d.get(x, 0) / max(1, d.get(n, 0)) / f, 1); writes = d.get("off_writes", 0); off = max(1, writes + d.get("off_reads", 0))
    return dict(case=name, per_s=round(r["per_s"]), read_ms=[r["read"][x] for x in ("p50", "p99")], update_ms=[r["update"][x] for x in ("p50", "p99")], insert_ms=[r["insert"][x] for x in ("p50", "p99")],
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
    print("\nmedian of the rounds"); keys = ("per_s", "server_cpus", "client_cpus", "cpu_us_op", "switches_op", "hit_us", "start_us", "write_us", "back_us", "waves_s", "writes_wave", "wave_us", "gap_us", "wait_us", "wakes_write", "empty_wakes_write")
    mid = lambda v: sorted(v)[len(v) // 2]
    print(f"{'case':46}" + "".join(f"{k[:11]:>12}" for k in keys) + "   read p50/p99  update p50/p99  insert p50/p99")
    for case in CASES:
        v = found[case[0]]; print(f"{case[0]:46}" + "".join(f"{mid([x[k] for x in v]):>12}" for k in keys) + "   " + "  ".join("/".join(str(mid([x[k][i] for x in v])) for i in (0, 1)) for k in ("read_ms", "update_ms", "insert_ms")))
    print("offloaded reads", {c: [x["off_reads"] for x in v] for c, v in found.items()})
    for name in ("mix", "mix, write on worker, 48 workers", "reads"): print("\n#### sleeps:", name, flush=True); off_cpu(name)
    print("END")
