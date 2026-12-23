"""Why does the wait of a checkpoint grow with the table?   python growth.py PROGRAM FOLDER ROWS [auto|none]
auto = the first column is called id (the server builds an index for it by itself), none = it is called num. One client, statements of 2,000 rows."""
import sys, re, json, shutil, statistics as st; from pathlib import Path
prog, folder, total, kinds = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4:] or ["auto", "none"]
sys.argv = [sys.argv[0], prog, folder, "none"]; exec(Path(__file__).with_name("lost_list.py").read_text("utf8").split("for case in cases:")[0])
for kind in kinds:
    d = base / ("growth-" + kind); shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d); col = "id" if kind == "auto" else "num"; n = 0
    try:
        s.q(f"CREATE TABLE t ({col} INT, grp INT, name TEXT, v FLOAT, txt TEXT)"); step = total // 5
        while n < total:
            at, t = len(s.log()), time.time()
            for i in range(n, n + step, 2_000): s.q(rows(i, 2_000).replace("(id,", f"({col},", 1))
            n += step; took = time.time() - t; L = s.log()[at:]; get = lambda key, word: [int(m[1]) for l in L if word in l and (m := re.search(rf"\b{key}=(\d+)", l))]; med = lambda v: round(st.median(v)) if v else None
            print(json.dumps({"kind": kind, "rows": n, "rows_per_s": round(step / took), "holds_logged": len(get("held_ms", "held writers")), "held": med(get("held_ms", "held writers")), "held_sum_s": round(sum(get("held_ms", "held writers")) / 1000, 1), **{k: med(get(k, "cold delta")) for k in ("validate_ms", "data_ms", "postings_ms", "posting_changes", "sorted_trees")}, **{k: med(get(k, "catalog barriers")) for k in ("prepare_ms", "sync_ms")}, "wal_mb": wal(d), "file_mb": round((d / "d.rdb").stat().st_size / 1e6)}), flush=True)
    finally: s.p.kill(); s.p.wait(); s.out.close()
