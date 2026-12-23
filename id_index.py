"""The automatic HASH index on `id` against a BTREE index and against none.   python id_index.py PROGRAM FOLDER ROWS [IDS,...=asc,random,text] [KIND,...=hash,btree,none] [TURNS=1]
The same rows in every case. BTREE = `CREATE INDEX … USING BTREE` before the first row, so the server builds no HASH index. none = the column is called num.
Load: one client, 2,000 rows per statement. Then a checkpoint, a kill and a start, and reads: every answer is compared with the made-up data."""
import sys, re, json, shutil, random, statistics as st; from pathlib import Path
prog, folder, total = sys.argv[1], sys.argv[2], int(sys.argv[3]); IDS = (sys.argv[4] if len(sys.argv) > 4 else "asc,random,text").split(","); KINDS = (sys.argv[5] if len(sys.argv) > 5 else "hash,btree,none").split(","); TURNS = int(sys.argv[6]) if len(sys.argv) > 6 else 1
sys.argv = [sys.argv[0], prog, folder, "none"]; exec(Path(__file__).with_name("lost_list.py").read_text("utf8").split("for case in cases:")[0])
def ids(kind):
    if kind == "asc": return list(range(total))
    r = random.Random(7); v = r.sample(range(10 ** 12), total); return v if kind == "random" else [f"k{x:012d}" for x in v]
def med(v): return round(st.median(v), 2) if v else None
def times(s, sqls, check):
    c = http.client.HTTPConnection("127.0.0.1", s.port, timeout=300); t = []
    for sql, want in sqls:
        a = time.perf_counter(); c.request("POST", "/query", json.dumps({"query": sql}), {"content-type": "application/json"}); r = json.loads(c.getresponse().read()); t.append((time.perf_counter() - a) * 1000); assert r.get("ok"), str(r)[:200]; got = check(r["result"]["records"]); assert got == want, (sql, got, want)
    c.close(); return [med(t), round(max(t), 1)]
for turn in range(TURNS):
    for idk in IDS:
        V = ids(idk); lit = (lambda x: f"'{x}'") if idk == "text" else str; S = sorted(V); pos = {v: i for i, v in enumerate(V)}; r = random.Random(turn)
        for kind in (KINDS if turn % 2 == 0 else KINDS[::-1]):
            d = base / f"id-{idk}-{kind}"; shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True); s = Server(d); col = "num" if kind == "none" else "id"
            try:
                s.q(f"CREATE TABLE t ({col} {'TEXT' if idk == 'text' else 'INT'}, grp INT, name TEXT, v FLOAT, txt TEXT)")
                if kind == "btree": s.q(f"CREATE INDEX ix_id ON t ({col}) USING BTREE")
                parts, t = [], time.time()
                for i in range(0, total, 2_000):
                    s.q(f"INSERT INTO t ({col}, grp, name, v, txt) VALUES " + ",".join(f"({lit(V[j])},{j % 1000},'n{j}',{j}.5,'some longer text of row {j} that is never searched')" for j in range(i, min(i + 2_000, total))))
                    if (i + 2_000) % (total // 5) == 0: parts.append(round((total // 5) / (time.time() - t))); t = time.time()
                L = s.log(); held = [int(m[1]) for l in L if (m := re.search(r"checkpoint held writers held_ms=(\d+)", l))]; a = time.time(); s.post("/checkpoint", {}); cp = time.time() - a; size = round((d / "d.rdb").stat().st_size / 1e6)
                s.p.kill(); s.p.wait(); s = Server(d); times(s, [("SELECT COUNT(*) AS n FROM t", total)], lambda q: list(q[0]["values"].values())[0]); val = lambda q: [x["values"]["name"] for x in q]; out = {}
                pick = [r.choice(V) for _ in range(300)]; few = 5 if kind == "none" else 300; out["one"] = times(s, [(f"SELECT name FROM t WHERE {col} = {lit(x)}", [f"n{pos[x]}"]) for x in pick[:few]], val)
                few = 5 if kind == "none" else 30; starts = [r.randrange(total - 100) for _ in range(few)]
                out["range100"] = times(s, [(f"SELECT name FROM t WHERE {col} >= {lit(S[k])} AND {col} < {lit(S[k + 100])}", sorted(f"n{pos[x]}" for x in S[k:k + 100])) for k in starts[:5 if kind == 'hash' else few]], lambda q: sorted(val(q)))
                out["order10"] = times(s, [(f"SELECT name FROM t ORDER BY {col} LIMIT 10", [f"n{pos[x]}" for x in S[:10]])] * 5, val)
                out["update"] = times(s, [(f"UPDATE t SET v = 1.5 WHERE {col} = {lit(x)}", 0) for x in pick[:5 if kind == 'none' else 100]], lambda q: 0)
                print(json.dumps({"turn": turn, "ids": idk, "index": kind, "rows": total, "rows_per_s": parts, "holds": len(held), "held_med": med(held), "held_sum_s": round(sum(held) / 1000, 1), "last_checkpoint_s": round(cp, 1), "file_mb": size, "ms_median_max": out}), flush=True)
            except AssertionError as e: print("PROBLEM", idk, kind, str(e)[:300], flush=True)
            finally: s.p.kill(); s.p.wait(); s.out.close()
