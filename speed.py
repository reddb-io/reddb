"""COPY of a made-up file: seconds, highest memory, checkpoints, log, then kill, start, count.   python speed.py FOLDER TURNS ROWS name=PROGRAM..."""
import sys, re, json, shutil, statistics as st; from pathlib import Path
folder, turns, total, progs = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), [a.split("=", 1) for a in sys.argv[4:]]
sys.argv = [sys.argv[0], progs[0][1], folder, "none"]; exec((Path(__file__).parent / "lost_list.py").read_text("utf8").split("for case in cases:")[0])
base.mkdir(parents=True, exist_ok=True); f = base / "rows.csv"
def mem(p, key):
    try: return round(int(re.search(key + r":\s+(\d+)", Path(f"/proc/{p}/status").read_text())[1]) / 1024)
    except OSError: return None
for turn in range(turns):
    for name, prog in (progs if turn % 2 == 0 else progs[::-1]):
        for col in ("id", "num"):
            n = total if name != "old" else min(total, 20_000)
            with open(f, "w", encoding="utf8") as o: o.write(f"{col},grp,name,v,txt\n"); o.writelines(f"{i},{i % 1000},n{i},{i}.5,some longer text of row {i} that is never searched\n" for i in range(n))
            d = base / "db"; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); red = prog; s = Server(d)
            s.q(f"CREATE TABLE t ({col} INT, grp INT, name TEXT, v FLOAT, txt TEXT)"); m0 = mem(s.p.pid, "VmRSS"); t = time.time()
            def go():
                try: s.q(f"COPY t FROM '{f.as_posix()}' WITH (FORMAT csv, HEADER true)")
                except Exception as e: print("   answer:", str(e)[:120])
            go(); took = time.time() - t
            while s.one("SELECT COUNT(*) AS n FROM t") < n: time.sleep(.2); took = time.time() - t
            held = [int(m[1]) for l in s.log() if (m := re.search(r"checkpoint held writers held_ms=(\d+)", l))]; peak = mem(s.p.pid, "VmHWM"); w = wal(d)
            s.p.kill(); s.p.wait(); s = Server(d); after = s.one("SELECT COUNT(*) AS n FROM t")
            print(json.dumps({"turn": turn, "program": name, "column": col, "rows": n, "s": round(took, 2), "rows_per_s": round(n / took), "csv_mb": round(f.stat().st_size / 1e6), "rss_before_mb": m0, "peak_mb": peak, "wal_mb": w, "held": len(held), "held_max_ms": max(held, default=0), "start_after_kill_s": round(s.ready, 2), "rows_after_kill": after}), flush=True); s.p.kill(); s.p.wait()
