"""hang.py ROUNDS NAME=PROGRAM...   Loads documents and two tables in turns with one client; when a statement takes 15 s: all stacks of the server, its CPU and disk use. Loopback, made-up data."""
import json, os, shutil, subprocess, sys, tempfile, threading, time
rounds, programs = int(sys.argv[1]), [a.split("=", 1) for a in sys.argv[2:]]; WIRE, HTTP = 45798, 45796
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
ROWS = int(os.environ.get("ROWS", 50000))
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def io(p): return {k: int(v) >> 20 for k, v in (l.split(": ") for l in open(f"/proc/{p}/io")) if k in ("read_bytes", "write_bytes")}
def stacks(p): print(subprocess.run(["sudo", "gdb", "-p", str(p), "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 40"], capture_output=True, text=True).stdout, flush=True)
for n in range(rounds):
    for name, red in programs if n % 2 == 0 else programs[::-1]:
        D = tempfile.mkdtemp(prefix="hang-", dir="/tmp"); log = open(D + "/log", "ab"); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
        p = subprocess.Popen([red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        for _ in range(240):
            try: w = Wire(); w.s.settimeout(40); break
            except (OSError, EOFError): time.sleep(.25)
        began = [None, ""]; seen = []; stop = threading.Event()
        def watch():
            while not stop.wait(.5):
                t, what = began
                if t and time.time() - t > 15 and what not in seen:
                    seen.append(what); a, i = cpu(p.pid), io(p.pid); time.sleep(3); print(f"HANG {name} round {n}: {what}, cpu in 3 s {cpu(p.pid) - a:.1f}, disk {i} -> {io(p.pid)}", flush=True); stacks(p.pid); time.sleep(5); print("== second look", flush=True); stacks(p.pid)
        t = threading.Thread(target=watch); t.start(); slow = 0; start = time.time(); ok = True
        def run(what, sql):
            global slow
            began[:] = [time.time(), what]; w.query(frame(sql)); slow = max(slow, time.time() - began[0]); began[0] = None
        try:
            for s in ("CREATE DOCUMENT d", "CREATE INDEX d_id ON d (id) USING HASH", "CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT)", "CREATE TABLE u (id INT, n INT, pad TEXT)", "CREATE INDEX u_id ON u (id) USING HASH"): run(s, s)
            pad = "x" * 100
            for s in range(0, ROWS, 500):
                r = range(s, s + 500); run(f"documents {s}", "INSERT INTO d DOCUMENT VALUES " + ",".join(f'({{"id":{i},"n":0,"pad":"{pad}"}})' for i in r))
                for x in "tu": run(f"{x} {s}", f"INSERT INTO {x} (id, n, pad) VALUES " + ",".join(f"({i}, 0, '{pad}')" for i in r))
        except Exception as e: ok = False; print("STOPPED", name, n, began[1], type(e).__name__, str(e)[:200], flush=True)
        stop.set(); t.join(); print("ROUND", json.dumps(dict(program=name, round=n, ok=ok, seconds=round(time.time() - start, 1), longest_s=round(slow, 2))), flush=True)
        if not ok or seen: print("LOG", open(D + "/log", errors="replace").read()[-3000:], flush=True)
        p.kill(); p.wait(); shutil.rmtree(D, True)
