"""nokey.py ROWS KINDS NAME=PROGRAM...   B-755: 8 clients, 500 rows per INSERT, tables without a key, with a key, without a key but with an index. Loopback, made-up data, one fresh server per load."""
import json, multiprocessing as mp, os, re, shutil, subprocess, sys, tempfile, time, urllib.error, urllib.request
rows, kinds, programs = int(sys.argv[1]), sys.argv[2].split(","), [a.split("=", 1) for a in sys.argv[3:]]; WIRE, HTTP = 45798, 45796
sys.argv = ["load", "0", str(WIRE), str(HTTP), "none"]
from load import Wire, frame
NOTE = "made up text that is as long as a short note, about eighty characters in a row ..."
def cpu(p): f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def io(p): return {k: int(v) for k, v in (l.split(": ") for l in open(f"/proc/{p}/io"))}["write_bytes"]
def peak(p): return next(int(l.split()[1]) >> 10 for l in open(f"/proc/{p}/status") if l.startswith("VmHWM"))
def save():
    t = time.time()
    while True:
        try: urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{HTTP}/checkpoint", data=b"{}", method="POST"), timeout=300).read(); return time.time()
        except urllib.error.HTTPError as e:
            if e.code != 503 or time.time() - t > 400: raise
def client(k, q):
    w = Wire(); w.s.settimeout(300); out = []
    for s in range(k * 500, rows, 8 * 500):
        sql = "INSERT INTO t (code, grp, amount, note) VALUES " + ",".join(f"({i}, {i % 50}, {i * 7919 % 1000003}, '{NOTE}')" for i in range(s, s + 500))
        t = time.time(); w.query(frame(sql)); out.append((time.time(), time.time() - t))
    q.put(out)
for turn in range(int(os.environ.get("TURNS", 4))):
    for kind in kinds:
        for name, red in programs if turn % 2 == 0 else programs[::-1]:
            D = tempfile.mkdtemp(prefix="nokey-", dir="/tmp"); log = open(D + "/log", "ab"); env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}; env.update(REDDB_MEMORY_BUDGET=os.environ["BUDGET"])
            p = subprocess.Popen([red, "server", "--path", D + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
            for _ in range(240):
                try: w = Wire(); break
                except (OSError, EOFError): time.sleep(.25)
            w.query(frame(f"CREATE TABLE t (code INTEGER {'PRIMARY KEY' if kind == 'key' else 'NOT NULL'}, grp INTEGER NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL)"))
            if kind == "index": w.query(frame("CREATE INDEX t_grp ON t (grp) USING BTREE"))
            if kind == "random": w.query(frame("CREATE INDEX t_amount ON t (amount) USING BTREE"))
            q = mp.Queue(); ps = [mp.Process(target=client, args=(k, q)) for k in range(8)]; c, d, t0 = cpu(p.pid), io(p.pid), time.time()
            for x in ps: x.start()
            got = []
            while len(got) < 8 and not all(x.exitcode is not None for x in ps):
                try: got.append(q.get(timeout=5))
                except Exception: pass
            if len(got) < 8 and any(x.exitcode for x in ps):
                print("LOADFAIL", name, kind, turn, [l[:300] for l in open(D + "/log", errors="replace").read().splitlines()[-4:]], flush=True); [x.kill() for x in ps]; p.kill(); p.wait(); shutil.rmtree(D, True); continue
            while len(got) < 8: got.append(q.get(timeout=60))
            done = sorted(y for x in got for y in x); end = done[-1][0]; [x.join() for x in ps]
            lat = sorted(x for _, x in done); slices = [0] * (int((end - t0) / 5) + 1)
            for t, _ in done: slices[int((t - t0) / 5)] += 100
            used, wrote, top = cpu(p.pid) - c, io(p.pid) - d, peak(p.pid)
            saved = save(); all_bytes = io(p.pid) - d; files = sum(os.path.getsize(os.path.join(a, f)) for a, _, fs in os.walk(D) for f in fs if f != "log") >> 20
            total = re.search(rb'"n":\s*(\d+)', w.query(frame("SELECT COUNT(*) AS n, SUM(code) AS s FROM t")))
            text = re.sub(r"\x1b\[[0-9;]*m", "", open(D + "/log", errors="replace").read()); reasons = {}
            for l in text.splitlines():
                if "republishes a whole collection" in l or "whole collection is copied" in l:
                    r = re.search(r'reason="?([^"]*?)"?(?: \w+=|$)', l); r = r[1] if r else "?"; reasons[r] = reasons.get(r, 0) + 1
            print("LOAD", json.dumps(dict(program=name, rows_per_s_until_saved=round(rows / (saved - t0)), save_s=round(saved - end, 1), bytes_per_row_until_saved=round(all_bytes / rows), files_mib=files, kind=kind, turn=turn, rows_per_s=round(rows / (end - t0)), wait_p50_ms=round(lat[len(lat) // 2] * 1e3), wait_p99_ms=round(lat[len(lat) * 99 // 100] * 1e3), wait_max_s=round(lat[-1], 1), cpu_us_per_row=round(used * 1e6 / rows, 1), written_bytes_per_row=round(wrote / rows), peak_mib=top, right=bool(total) and int(total[1]) == rows, whole_copies=reasons, rows_per_s_every_5_s=slices)), flush=True)
            # Every copy of the table, and the five longest INSERTs with the second they began.
            import datetime
            for l in text.splitlines():
                if "whole collection" in l and "collection=t " in l:
                    at = datetime.datetime.fromisoformat(re.search(r"20[^ ]*Z", l)[0].replace("Z", "+00:00")).timestamp() - t0; n = re.search(r"rows=([0-9]+)", l)
                    print(f"   COPY {name} at {at:.1f} s rows={n and n[1]} ahead={'ahead of' in l} {re.search('reason=.*', l)[0][:90]}")
            for e, x in sorted(done, key=lambda y: -y[1])[:5]: print(f"   LONG {name} {x:.1f} s from {e - x - t0:.1f} to {e - t0:.1f} s")
            sys.stdout.flush()
            p.kill(); p.wait(); shutil.rmtree(D, True)
