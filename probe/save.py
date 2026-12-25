"""save.py CLIENT ROWS ROUNDS name=program ...     B-902: the first save after a load.  Linux; loopback, made-up data.
Each run: load ROWS rows over 4 connections, then POST /checkpoint while two connections change single rows. Kill -9 after it, start again, compare every sum.
Then the same with a kill in the middle of the save, at a third and at two thirds of the time that it took."""
import http.client, json, os, re, shutil, subprocess, sys, threading, time, urllib.error, urllib.request
CLIENT, ROWS, ROUNDS = os.path.abspath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]); PROGRAMS = {k: v.split("@") for k, v in (x.split("=") for x in sys.argv[4:])}  # name=program[@postings]
KILLS = "KILLS" in os.environ; WINDOW = 12; W = os.path.abspath("wsave"); P = 17200; ENV = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; ENV |= {"RUST_LOG": "info,reddb_server::storage=debug", "NO_COLOR": "1"}
def http_(path, body, limit=600):
    try: r = urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}{path}", data=None if body is None else json.dumps(body).encode(), headers={"content-type": "application/json"}), timeout=limit); return r.status, r.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
def start(red, memory, most=None):
    t = time.time(); log = open(W + "/log", "ab")
    p = subprocess.Popen(["sudo", "systemd-run", "--quiet", "--scope", "-p", f"MemoryMax={memory}", "-p", "MemorySwapMax=0", "--uid", str(os.getuid()), "env", *[f"{k}={v}" for k, v in ENV.items() if k in ("RUST_LOG", "NO_COLOR", "PATH", "HOME")], *([f"PROBE_POSTINGS={most}"] if most else []),
        red, "server", "--no-auth", "--path", W + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    while True:
        if p.poll() is not None: raise SystemExit("ended: " + open(W + "/log", errors="replace").read()[-1500:])
        try: urllib.request.urlopen(f"http://127.0.0.1:{P}/health", timeout=5).read(); break
        except OSError as e:
            time.sleep(.05)
            if getattr(e, "code", 0) == 503 and time.time() - t > 15:
                seen = [issues()]; saved = http_("/checkpoint", {}); seen.append(issues()); time.sleep(20); seen.append(issues())
                print("HEALTH 503", json.dumps(dict(zip(("before a checkpoint", "after it", "20 s later"), seen))), saved[0], flush=True); break
        if time.time() - t > 180: stuck("start")
    pid = int(subprocess.run(["pgrep", "-f", f"^{re.escape(red)} server"], capture_output=True, text=True).stdout.split()[0]); return p, pid, round(time.time() - t, 1)
def issues():
    s, b = http_("/health", None); b = json.loads(b); d = b.get("diagnostics", {})
    return [s, b.get("state"), b.get("issues"), {k: v for k, v in d.items() if "native_header" in k or k.startswith("metadata.") or "page_count" in k}]
def kill(p, pid): subprocess.run(["kill", "-9", str(pid)]); p.wait()
def status(pid, key): return next((int(l.split()[1]) for l in open(f"/proc/{pid}/status") if l.startswith(key)), 0)
def written(pid): return int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{pid}/io").read(), re.M)[1])
def said(): return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in open(W + "/log", errors="replace").read().splitlines()]
def sums(table):
    s, b = http_("/query", {"query": f"SELECT COUNT(*) AS c, SUM(n) AS n FROM {table}"}); found = {}
    def look(x):
        if isinstance(x, dict):
            for k, v in x.items():
                if k in ("c", "n") and not isinstance(v, (dict, list)): found.setdefault(k, v)
                look(v)
        elif isinstance(x, list):
            for v in x: look(v)
    look(json.loads(b)); assert s == 200 and "c" in found, b[:400]; return int(found["c"]), int(float(found.get("n") or 0))
def bulk():
    c = http.client.HTTPConnection("127.0.0.1", P, timeout=600)
    for a in range(0, ROWS, 2000):
        c.request("POST", "/collections/t/bulk/rows", json.dumps({"items": [{"fields": {"id": i, "n": 0, "pad": "made up text that is as long as a short note, about eighty characters in a row"}} for i in range(a, a + 2000)]}), {"content-type": "application/json"})
        x = c.getresponse(); b = x.read()
        if x.status not in (200, 201): print(x.status, b[:300]); return False
    return True
def stuck(what):
    print("STUCK", what, flush=True)
    for path, body in (("/health", None), ("/checkpoint", {}), ("/query", {"query": "SELECT COUNT(*) FROM t"})):
        try: print(path, *[str(x)[:600] for x in http_(path, body, 30)], flush=True)
        except Exception as e: print(path, repr(e), flush=True)
    print(chr(10).join(l[:300] for l in said()[-60:]), flush=True)
    print(subprocess.run("sudo apt-get install -y -q gdb >/dev/null 2>&1; sudo gdb -p $(pgrep -f 'red-[a-z0-9]* server' | tail -1) -batch -ex 'thread apply all bt 14' 2>/dev/null | cut -c1-200 | head -400", shell=True, capture_output=True, text=True).stdout, flush=True)
    subprocess.run(["sudo", "pkill", "-9", "-f", "red-[a-z0-9]* server"]); os._exit(3)
def run(name, memory, stop_after=None, stacks=False):
    red, most = os.path.abspath(PROGRAMS[name][0]), (PROGRAMS[name] + [None])[1]; subprocess.run(["sudo", "rm", "-rf", W]); os.makedirs(W); p, pid, _ = start(red, memory, most); r = {"program": name, "memory": memory}
    t = time.time(); filled = subprocess.run([CLIENT, f"127.0.0.1:{P+2}", "fill", "0", "4"], stderr=subprocess.DEVNULL).returncode == 0 and bulk()
    if not filled:  # the server ended, or it refused a row
        time.sleep(1); kernel = [l for l in subprocess.run(["sudo", "dmesg"], capture_output=True, text=True, errors="replace").stdout.splitlines() if f"rocess {pid} " in l]
        r |= {"load_failed_after_s": round(time.time() - t, 1), "server_ended": p.poll() is not None, "exit": p.poll(), "kernel": [l[-200:] for l in kernel], "last_lines": [l[-220:] for l in said()[-3:]]}
        if p.poll() is None: kill(p, pid)
        print(json.dumps(r), flush=True); return None
    r["load_s"] = round(time.time() - t, 1); r["rss_before_mb"] = status(pid, "VmRSS") // 1024
    mark = len(said()); open(f"/proc/{pid}/clear_refs", "w").write("5"); io = written(pid)
    c = subprocess.Popen([CLIENT, f"127.0.0.1:{P+2}", "pulse", str(ROWS)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True); assert c.stdout.readline() == "ON\n"
    if stacks: perf = subprocess.Popen(["sudo", "perf", "record", "-q", "-p", str(pid), "-e", "syscalls:sys_enter_fdatasync,syscalls:sys_enter_fsync,syscalls:sys_enter_sync_file_range", "--call-graph", "fp", "-o", "sync.data"], stderr=subprocess.DEVNULL); time.sleep(1)
    t = time.time(); answers = []
    def save():
        while True:
            try: s, b = http_("/checkpoint", {})
            except Exception as e: answers.append(type(e).__name__); return
            answers.append(s)
            if s == 200: return
            time.sleep(.2)
    h = threading.Thread(target=save); h.start()
    if stop_after: print('kill after', stop_after, flush=True); h.join(stop_after); r["killed_at_s"] = round(time.time() - t, 1); r["save_was_over"] = not h.is_alive(); kill(p, pid); h.join()
    else: h.join()
    took = time.time() - t; r["save_s"] = round(took, 1); r["answers"] = answers
    if stacks: subprocess.run(["sudo", "pkill", "-INT", "perf"]); perf.wait()
    if not stop_after:
        r["peak_mb"] = status(pid, "VmHWM") // 1024; r["written_mb"] = (written(pid) - io) // 1000000
        c.stdin.write("m"); c.stdin.flush(); time.sleep(max(0, WINDOW - (time.time() - t))); r["window_s"] = round(time.time() - t, 1); c.stdin.close()
    else: c.stdin.close()
    pulse = json.loads(c.stdout.read()); c.wait(); r["changes"] = pulse
    lines = said()[mark:]; r["publications"] = sum("publication retired_ms" in l or "publication steps" in l or "resume_ms" in l for l in lines); r["copied"] = [l[-160:] for l in lines if "copied ahead" in l]; r["probe"] = [l[:700] for l in lines if l.startswith("PROBE") or "off-lock first publication" in l]
    ended = any(l.startswith("PROBE copied=") for l in lines)
    if stop_after: r["hit"] = "after the save" if r["save_was_over"] else "in the copy" if r["copied"] and not ended else "in the last step" if r["copied"] else "without a copy"; HITS.append(r["hit"])
    if not r["copied"] and not stop_after: print("NO COPY", name, memory, *said()[max(0, mark - 40):][:160], sep=chr(10), flush=True)
    r["publication_ms"] = {k: sum(int(x) for l in lines for x in re.findall(k + r"_ms=(\d+)", l) if "resume_ms" in l) for k in ("retired", "proofs", "resume", "catalog_switch", "release")}
    if not stop_after: r["file_mb"] = os.path.getsize(W + "/a.rdb") // 1000000; kill(p, pid)
    p, pid, r["start_s"] = start(red, memory); got = {x: sums(x) for x in ("t", "s")}
    for x, rows in (("t", ROWS), ("s", 1000)):
        n, extra = got[x][1] - pulse[x]["n"], got[x][0] - rows
        # One change may have been on its way when the server was killed.
        if extra or n < 0 or n > 1: raise SystemExit(f"WRONG DATA {name} {x}: {got[x]} confirmed {pulse[x]} {r}")
    if stop_after:
        t = time.time(); s, b = http_("/checkpoint", {}); r["save_after_s"] = round(time.time() - t, 1); assert s in (200, 503), b[:300]
        while s != 200:
            s, b = http_("/checkpoint", {}); r["save_after_s"] = round(time.time() - t, 1); time.sleep(.2)
            if time.time() - t > 180: stuck("save after the kill")
        kill(p, pid); p, pid, _ = start(red, memory); assert {x: sums(x) for x in ("t", "s")} == got; r["file_mb"] = os.path.getsize(W + "/a.rdb") // 1000000
    kill(p, pid); print(json.dumps(r), flush=True); return r
found = {}; HITS = []
for turn in range(ROUNDS):
    names = list(PROGRAMS)
    for name in names[turn % len(names):] + names[:turn % len(names)]:
        for memory in (("4G",) if KILLS else ("4G", "2G")):
            found.setdefault((name, memory), []).append(run(name, memory))
for (name, memory), v in found.items(): print(f"LOADS THAT ENDED {name} {memory}: {v.count(None)} of {len(v)}", flush=True)
found = {k: [x for x in v if x] for k, v in found.items()}; found = {k: v for k, v in found.items() if v}
if KILLS:
    for name in PROGRAMS:
        usual = sorted(x["save_s"] for x in found[name, "4G"])[len(found[name, "4G"]) // 2]
        for k in range(20): run(name, ("4G", "2G")[k % 2], max(.2, usual * (.05 + .045 * k)))
    print("KILLS", {h: HITS.count(h) for h in set(HITS)}, flush=True)
    if HITS.count("in the copy") < 5: raise SystemExit("too few kills hit a running copy")
print("\n| program | memory | load, s | save, s | publications | longest wait t, ms | longest wait s, ms | p99 t, ms | memory before / peak, MB | written, MB | file, MB | start, s |"); print("|" + "---|" * 12)
mid = lambda v: sorted(v)[len(v) // 2]
for (name, memory), v in found.items():
    print(f"| {name} | {memory} | " + " | ".join(str(x) for x in (mid([x["load_s"] for x in v]), [x["save_s"] for x in v], [x["publications"] for x in v], [x["changes"]["t"]["max"] for x in v], [x["changes"]["s"]["max"] for x in v], mid([x["changes"]["t"]["p99"] for x in v]), f'{mid([x["rss_before_mb"] for x in v])} / {mid([x["peak_mb"] for x in v])}', mid([x["written_mb"] for x in v]), mid([x["file_mb"] for x in v]), mid([x["start_s"] for x in v]))) + " |")
print("Only saves with a whole copy")
for (name, memory), v in found.items():
    v = [x for x in v if x["copied"]]
    if v: print(f"COPY {name} {memory} rounds {len(v)}: save_s {mid([x['save_s'] for x in v])} written_mb {mid([x['written_mb'] for x in v])} publications {mid([x['publications'] for x in v])} longest t {mid([x['changes']['t']['max'] for x in v])} p99 t {mid([x['changes']['t']['p99'] for x in v])} p50 t {mid([x['changes']['t']['p50'] for x in v])} changes {mid([x['changes']['t']['n'] for x in v])} catalog_switch_ms {mid([x['publication_ms']['catalog_switch'] for x in v])}")
for (name, memory), v in found.items():
    v = [x for x in v if x["copied"]]
    for what in ("p99", "max"): print(f"EACH {name} {memory} {what} t:", sorted(x["changes"]["t"][what] for x in v), "s:", sorted(x["changes"]["s"][what] for x in v), flush=True)
    print(f"EACH {name} {memory} save:", sorted(x["save_s"] for x in v), "changes a second:", sorted(round(x["changes"]["t"]["during"] / x["save_s"]) for x in v), f"changes in {WINDOW} s:", sorted(x["changes"]["t"]["n"] for x in v), "publications:", sorted(x["publications"] for x in v), "written:", sorted(x["written_mb"] for x in v), flush=True)
subprocess.run(["sudo", "pkill", "-9", "-f", "red-[a-z0-9]* server"]); print("END")
