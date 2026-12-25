"""count.py CLIENT main=PROGRAM new=PROGRAM    B-918: reads and writes before and after.  Linux; loopback, made-up data, the disk of the machine.
4 CPUs: 0 is for the client (0-1 where the server has two), the others for the server. Each case with both programs in turn, the median of the rounds."""
import json, os, re, shutil, subprocess, sys, time, urllib.request
LOAD = os.path.abspath(sys.argv[1]); PROGRAMS = {k: os.path.abspath(v) for k, v in (x.split("=") for x in sys.argv[2:])}
P = 17300; W = os.path.abspath("wcount"); CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "PAD"))}; ROUNDS = 5; MIX = "75,15,10"
CASES = [  # name, server CPUs, client CPUs, connections, mix, server arguments, saved first, bytes added to each text, budget
    ("reads", "1-3", "0", 48, "100,0,0", [], False, 0, 0), ("reads, table saved", "1-3", "0", 48, "100,0,0", [], True, 0, 0),
    ("reads, server on 1 CPU", "3", "0-1", 48, "100,0,0", [], False, 0, 0), ("reads, server on 2 CPUs", "2-3", "0-1", 48, "100,0,0", [], False, 0, 0),
    ("reads, 3 workers", "1-3", "0", 48, "100,0,0", ["--workers", "3"], False, 0, 0), ("reads, 6 workers", "1-3", "0", 48, "100,0,0", ["--workers", "6"], False, 0, 0),
    ("mix", "1-3", "0", 48, MIX, [], False, 0, 0), ("mix, table saved", "1-3", "0", 48, MIX, [], True, 0, 0), ("mix, 3 workers", "1-3", "0", 48, MIX, ["--workers", "3"], False, 0, 0),
    ("writes", "1-3", "0", 48, "0,60,40", [], False, 0, 0), ("1 client, mix", "1-3", "0", 1, MIX, [], False, 0, 0), ("1 client, reads", "1-3", "0", 1, "100,0,0", [], False, 0, 0),
    ("answers of 60 KB, budget 512 MB", "1-3", "0", 48, "90,5,5", [], False, 58000, 512 << 20), ("answers of 60 KB, budget 256 MB", "1-3", "0", 48, "90,5,5", [], False, 58000, 256 << 20),
]
def cpu(pid): f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def status(pid, key): return next((int(l.split()[1]) // 1024 for l in open(f"/proc/{pid}/status") if l.startswith(key)), 0)
def run(name, case, seconds=8, during=None):
    _, server, client, conns, mix, more, saved, pad, budget = case; shutil.rmtree(W, True); os.makedirs(W); log = W + "/log"; env = {**CLEAN, "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false"}
    if budget: env["REDDB_MEMORY_BUDGET"] = str(budget)
    p = subprocess.Popen(["taskset", "-c", server, PROGRAMS[name], "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}", *more], env=env, stdout=open(log, "ab"), stderr=subprocess.STDOUT)
    for _ in range(300):
        if p.poll() is not None: raise SystemExit("ended " + open(log).read()[-900:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError: time.sleep(.1)
    tables, rows = ("2", "500") if pad else ("16", "5000"); own = {**CLEAN, **({"PAD": str(pad)} if pad else {})}
    subprocess.run([LOAD, f"127.0.0.1:{P+2}", "setup", tables, rows], check=True, env=own)
    if saved: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}/checkpoint", data=b"{}", headers={"content-type": "application/json"}), timeout=120).read()
    c = subprocess.Popen(["taskset", "-c", client, LOAD, f"127.0.0.1:{P+2}", "run", tables, rows, str(conns), str(seconds), mix, "10000000"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=own)
    if c.stdout.readline() != "ON\n": raise SystemExit(f"client {name} {case} " + c.stderr.read()[-900:] + open(log, errors="replace").read()[-900:])
    a, ca, t = cpu(p.pid), cpu(c.pid), time.time()
    if during: during(p.pid)
    c.stdout.readline(); b, cb, took = cpu(p.pid), cpu(c.pid), time.time() - t; peak = status(p.pid, "VmHWM"); text, err = c.communicate(); alive = p.poll() is None; p.kill(); p.wait()
    r = json.loads(text); ops = r["per_s"] * took
    return dict(per_s=r["per_s"], cpu_us_op=round((b - a) / ops * 1e6, 1), server_cpus=round((b - a) / took, 2), client_cpus=round((cb - ca) / took, 2), peak_mb=peak, refused=r["refused"], alive=alive, said=err[:300],
        **{f"{k}_{q}": r[k][q] for k in ("read", "update", "insert") for q in ("p50", "p99", "max")})
if __name__ == "__main__":
    print(subprocess.run("lscpu -e; uname -r", shell=True, capture_output=True, text=True).stdout, flush=True); found = {}; names = list(PROGRAMS)
    for turn in range(ROUNDS):
        for case in CASES:
            for name in names[:: 1 if turn % 2 == 0 else -1]: r = run(name, case); found.setdefault((case[0], name), []).append(r); print("ROUND", turn, case[0], name, json.dumps(r), flush=True)
    mid = lambda v: sorted(v)[len(v) // 2]
    keys = ("per_s", "cpu_us_op", "server_cpus", "client_cpus", "peak_mb", "refused", "read_p50", "read_p99", "update_p50", "update_p99", "insert_p50", "insert_p99")
    print(f"\n{'median of the rounds':40}" + "".join(f"{k:>12}" for k in keys))
    for case in CASES:
        for name in names: print(f"{case[0] + ' ' + name:40}" + "".join(f"{mid([x[k] for x in found[case[0], name]]):>12}" for k in keys) + f"   {[x['per_s'] for x in found[case[0], name]]}" + ("" if all(x["alive"] for x in found[case[0], name]) else "  THE SERVER ENDED"))
    for name in names:
        for case in (CASES[0], CASES[7]):
            def during(pid): subprocess.run(["sudo", "perf", "record", "-q", "-p", str(pid), "-F", "1500", "--call-graph", "fp", "-o", "cpu.data", "sleep", "4"], stderr=subprocess.DEVNULL)
            run(name, case, 8, during); print(f"\n#### CPU, {case[0]}, {name}", flush=True)
            for extra in (["--no-children", "-g", "none"], ["--children", "-g", "none"]):
                text = subprocess.run(["sudo", "perf", "report", "-i", "cpu.data", "--stdio", "--sort", "sym", *extra], capture_output=True, text=True, errors="replace").stdout
                print("\n".join([l[:170] for l in text.splitlines() if re.match(r"\s*\d", l)][:55 if "--children" in extra else 45]), "\n--", flush=True)
    print("END")
