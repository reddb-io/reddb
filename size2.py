"""How long do writers wait when ONE checkpoint saves the whole list?   python size.py PROGRAM FOLDER [BASE ROWS=1000000] [CHANGED,...]     needs the measuring build
Table of BASE rows, saved. Then CHANGED new rows without any checkpoint, then one checkpoint while a second client inserts single rows. Then the same with updates of existing rows. Memory of the process before and after the changes."""
import sys, re, json, shutil, threading; from pathlib import Path
prog, folder, first = sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 1_000_000; sizes = [int(x) for x in (sys.argv[4] if len(sys.argv) > 4 else "16000,20000,200000,1000000").split(",")]
import os; os.environ_no = None; sys.argv = [sys.argv[0], prog, folder, "none"]; src = Path(__file__).with_name("lost_list.py").read_text("utf8").split("for case in cases:")[0].replace('env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}', 'env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))} | EXTRA'); EXTRA = {"RED_MEASURE_NO_VOLUME": "1"}; exec(src)
def rss(s):
    try: return next(int(l.split()[1]) // 1024 for l in open(f"/proc/{s.p.pid}/status") if l.startswith("VmRSS"))
    except OSError: return None
def save(s, at=None):
    try: s.post("/checkpoint", {})
    except RuntimeError as e: print("ANSWER", str(e)[:120], flush=True)
    end = time.time() + 600
    while at is not None and time.time() < end and not any("held writers" in l for l in s.log()[at:]): time.sleep(.05)
for size in sizes:
    for kind in ("insert", "update"):
        if kind == "update" and size > first: continue
        d = base / f"size-{kind}-{size}"; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d)
        try:
            s.q("CREATE TABLE t (id INT, grp INT, name TEXT, v FLOAT, txt TEXT)"); s.q("CREATE INDEX t_grp ON t (grp) USING BTREE"); s.q("CREATE TABLE probe (n INT)"); n, _ = load(s, 0, first, 2_000); save(s); save(s); m0, f0 = rss(s), mb(d); t = time.time()
            if kind == "insert": n, _ = load(s, n, size, 2_000)
            else:
                step = first // size
                for i in range(0, size, 1_000): s.q(f"UPDATE t SET v = v + 1 WHERE id >= {i} AND id < {i + 1_000}")
            took, m1, w = time.time() - t, rss(s), wal(d); at = len(s.log()); worst, stop = [0], threading.Event()
            def probe():
                i = 0
                while not stop.is_set(): a = time.time(); s.q(f"INSERT INTO probe (n) VALUES ({i})"); worst[0] = max(worst[0], time.time() - a); i += 1; time.sleep(.002)
            th = threading.Thread(target=probe); th.start(); time.sleep(.2); t = time.time(); save(s, at); cp = time.time() - t; stop.set(); th.join(); L = s.log()[at:]
            right = s.one("SELECT COUNT(*) AS n FROM t") == n; held = [int(m[1]) for l in L if (m := re.search(r"checkpoint held writers held_ms=(\d+)", l))]; cold = [re.sub(r"^.*held_ms", "held_ms", l)[:230] for l in L if 'cold delta collection="t"' in l]; copies = [l[l.find("reason="):][:120] for l in L if "whole collection" in l and "collection=t " in l]
            print(json.dumps({"kind": kind, "changed": size, "table": first, "load_s": round(took, 1), "log_mb": w, "rss_before": m0, "rss_after": m1, "rss_end": rss(s), "checkpoint_s": round(cp, 2), "held_ms": held, "writer_waited_ms": round(worst[0] * 1000), "delta": cold, "whole_copy": copies, "files_mb": [f0, mb(d)], "right": right}), flush=True)
        finally: s.p.kill(); s.p.wait(); s.out.close()
