"""mixed.py CLIENT TURNS SECONDS NAME=PROGRAM...   48 clients on 4 saved tables of 250,000 rows: reads, one-row UPDATEs, INSERTs. BUDGET in bytes. Linux; loopback, made-up data.
Server on CPUs 1-3, client on CPU 0."""
import gzip, json, os, re, shutil, statistics, subprocess, sys, time, urllib.error, urllib.request
client, turns, seconds = os.path.abspath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]); programs = [a.split("=", 1) for a in sys.argv[4:]]
P, W, T, ROWS = 17300, os.path.abspath("wmixed"), 4, 250000
CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def http(path, body=None):
    r = urllib.request.Request(f"http://127.0.0.1:{P}{path}", None if body is None else json.dumps(body).encode(), {"content-type": "application/json"})
    return urllib.request.urlopen(r, timeout=600).read().decode()
def save():
    t = time.time()
    while True:
        try: http("/checkpoint", {}); return time.time() - t
        except urllib.error.HTTPError as e:
            if e.code != 503 or time.time() - t > 400: raise
def stat(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split(); status = {l.split(":")[0]: l.split()[1] for l in open(f"/proc/{pid}/status") if l.startswith(("VmHWM", "VmRSS"))}
    wrote = next(int(l.split()[1]) for l in open(f"/proc/{pid}/io") if l.startswith("write_bytes"))
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"), int(status["VmHWM"]) >> 10, wrote
def load(*args): return subprocess.Popen(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", *map(str, args)], stdout=subprocess.PIPE, text=True, env=CLEAN)
print("| mix | program | per s | CPU us | read p50 / p99 / max ms | update p50 / p99 / max | insert p50 / p99 / max | MB written per s | peak MiB | then saved in s | whole copies | rows right |\n" + "|---" * 12 + "|", flush=True)
got = {}
for turn in range(turns):
    for mix in ("75,15,10", "0,60,40"):
        for name, path in programs if turn % 2 == 0 else programs[::-1]:
            shutil.rmtree(W, True); os.makedirs(W); log = open(W + "/log", "ab")
            p = subprocess.Popen(["taskset", "-c", "1-3", os.path.abspath(path), "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env={**CLEAN, "REDDB_MEMORY_BUDGET": os.environ["BUDGET"], "RUST_LOG": "info"}, stdout=log, stderr=log)
            for _ in range(600):
                try: http("/health"); break
                except OSError: time.sleep(.1)
            if load("setup", T, ROWS).wait(): raise SystemExit("setup " + open(W + "/log").read()[-1500:])
            save(); mark = os.path.getsize(W + "/log"); c = load("run", T, ROWS, 48, seconds, mix, 10000000)
            if c.stdout.readline() != "ON\n": raise SystemExit("client " + open(W + "/log").read()[-1500:])
            a = stat(p.pid); c.stdout.readline(); b = stat(p.pid); r = json.loads(c.stdout.read())
            if c.wait(): raise SystemExit("the client failed")
            saved = save(); rows = sum(json.loads(http("/query", {"query": f"SELECT COUNT(*) AS n FROM t{t}"}))["result"]["records"][0]["values"]["n"] for t in range(T))
            text = open(W + "/log", errors="replace").read(); copies = f"{text.count('republishes a whole collection')} + {text.count('whole collection is copied ahead')} ahead"
            f = lambda k: f"{r[k]['p50']} / {r[k]['p99']} / {r[k]['max']}"
            print(f"| {mix} | {name} | {r['per_s']} | {(b[0]-a[0])/seconds/r['per_s']*1e6:.1f} | {f('read')} | {f('update')} | {f('insert')} | {(b[2]-a[2])/seconds/2**20:.1f} | {b[1]} | {saved:.1f} | {copies} | {rows - T * ROWS == r['next'] - 10000000} |", flush=True)
            seen = re.sub(r"\x1b\[[0-9;]*m", "", open(W + "/log", errors="replace").read()[mark:])
            held = sorted((int(re.search(r"held_ms=(\d+)", l)[1]), l) for l in seen.splitlines() if "checkpoint held writers" in l and "held_ms=" in l)
            print("   ROOM", name, mix, {l.split()[0][23:]: float(l.split()[1]) for l in http("/metrics").splitlines() if l.startswith("reddb_checkpoint_volume_delta_") and "{" not in l and ("room" in l or "completed" in l)}, flush=True)
            print("   HELD", name, mix, [h for h, _ in held], "longest wait ms", max(r[k]["max"] for k in ("read", "update", "insert")), flush=True)
            for _, l in held[-1:]: print("   ", l[:600], flush=True)
            for l in [l for l in seen.splitlines() if re.search(r"elapsed_ms|waited|room|pressure|close together|inline", l) and "held writers" not in l][:6]: print("     LOG", l[:300], flush=True)
            got.setdefault((mix, name), []).append((r["per_s"], r["update"]["p99"], r["update"]["max"], r["insert"]["max"], b[1]))
            p.kill(); p.wait(); os.makedirs("logs", exist_ok=True); gzip.open(f"logs/{mix.replace(',', '-')}-{name}-{turn}.gz", "wb").write(open(W + "/log", "rb").read())
print("\n| mix | program | median per s | update p99 ms | longest update ms | longest insert ms | peak MiB |\n|---|---|---|---|---|---|---|")
for (mix, name), v in sorted(got.items()): print(f"| {mix} | {name} | " + " | ".join(f"{statistics.median(x):.1f}" for x in zip(*v)) + " |")
print("END")
