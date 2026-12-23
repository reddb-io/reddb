"""Does the file get smaller again after the copy of a whole table?   python after_copy.py PROGRAM FOLDER"""
import sys, time, json, shutil; from pathlib import Path
sys.argv = [sys.argv[0], sys.argv[1], sys.argv[2], "none"]; src = Path(__file__).with_name("lost_list.py").read_text("utf8").split("for case in cases:")[0]; exec(src)
for case in ("control", "one-big"):
    d = base / ("after-" + case); shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d); size = lambda: round((d / "d.rdb").stat().st_size / 1e6, 1)
    try:
        s.q("CREATE TABLE t (id INT, grp INT, name TEXT, v FLOAT, txt TEXT)"); n, _ = load(s, 0, 60_000, 2_000); s.post("/checkpoint", {})
        if case == "one-big": n, _ = load(s, n, 20_000, 20_000)
        else: n, _ = load(s, n, 20_000, 2_000)
        n, _ = load(s, n, 200_000, 200); out = [("after the load", size())]; s.post("/checkpoint", {}); out.append(("checkpoint", size()))
        for k in range(4): n, _ = load(s, n, 40_000, 2_000); s.post("/checkpoint", {}); out.append((f"+40,000 rows and a checkpoint ({n:,})", size()))
        time.sleep(35); s.post("/checkpoint", {}); out.append(("35 s later, checkpoint", size()))
        s.post("/lifecycle/shutdown", {}) if False else s.p.terminate(); s.p.wait(); s = Server(d); s.post("/checkpoint", {}); out.append(("restart, checkpoint", size()))
        right = s.one("SELECT COUNT(*) AS n FROM t") == n; print(json.dumps({"case": case, "right": right, "file_mb": out}), flush=True)
    finally: s.p.kill(); s.p.wait(); s.out.close()
