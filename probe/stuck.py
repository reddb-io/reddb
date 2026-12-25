"""stuck.py CLIENT PROGRAM MINUTES    Who waits when a checkpoint waits for more than a second at the gate.  Linux; loopback, made-up data."""
import glob, json, os, re, shutil, subprocess, sys, time, urllib.request
client, program, minutes, budgets = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3]), [int(x) << 20 for x in sys.argv[4].split(',')]
P, W, S = 17300, os.path.abspath("wstuck"), os.path.abspath("stacks"); CLEAN = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "PAD"))}
os.makedirs(S, exist_ok=True); begin, n, shown = time.time(), 0, set()
def short(f): return re.sub(r"<[^<>]*>|::h[0-9a-f]{16}|\(.*", "", re.sub(r"<[^<>]*>", "", f)).strip()[:110]
def show(path):
    print("####", os.path.basename(path))
    for t in open(path, errors="replace").read().split("\nThread ")[1:]:
        frames = [short(m[1]) for m in re.finditer(r"^#\d+\s+(?:0x[0-9a-f]+ in )?(.*)$", t, re.M)]
        own = [f for f in frames if "reddb" in f]
        if any(re.search("admit_|lock_row|rmw|execute_|checkpoint|insert|delete|commit|publication", f) for f in own): print("  *", t.split("\n")[0][:60], "|", " < ".join(own[:14]))
    sys.stdout.flush()
while time.time() - begin < minutes * 60:
    shutil.rmtree(W, True); os.makedirs(W); log = open(W + "/log", "ab")
    p = subprocess.Popen(["taskset", "-c", "1-3", program, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], env={**CLEAN, "REDDB_MEMORY_BUDGET": str(budgets[n % len(budgets)]), "REDDB_RUNTIME_RESULT_CACHE_ENABLED": "false", "STACKS": S}, stdout=log, stderr=log)
    for _ in range(600):
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError: time.sleep(.1)
    own = {**CLEAN, "PAD": "58000"}; subprocess.run([client, f"127.0.0.1:{P+2}", "setup", "2", "500"], check=True, env=own)
    c = subprocess.run(["taskset", "-c", "0", client, f"127.0.0.1:{P+2}", "run", "2", "500", "48", "120", "90,5,5", "10000000"], stdout=subprocess.PIPE, text=True, env=own)
    r = json.loads(c.stdout.split("OFF\n")[1]); n += 1; time.sleep(1); p.kill(); p.wait(); cuts = open(W + "/log", errors="replace").read().count("background checkpoint completed")
    for l in open(W + "/log", errors="replace"):
        if l.startswith("GATE") and int(re.search(r"ms=(\d+)", l)[1]) >= 200: print("  ", l.strip())
    print("SLICE", n, "budget", budgets[(n - 1) % len(budgets)] >> 20, "per s", r["per_s"], "refused", r["refused"], "update p99", r["update"]["p99"], "max", r["update"]["max"], "checkpoints in the log", cuts, flush=True)
    for f in sorted(glob.glob(S + "/stacks-*.txt")):
        new = f.replace("stacks-", f"slice{n}-"); os.rename(f, new); show(new)
print("STUCK", len(glob.glob(S + "/slice*")), "in", n, "slices"); print("END")
