"""Do the rows of COPY reach a replica, a transaction and an event queue?   python copy_replica.py PROGRAM FOLDER"""
import sys, shutil, os; from pathlib import Path
RED, W = sys.argv[1], Path(sys.argv[2]) / "copy-replica"; shutil.rmtree(W, ignore_errors=True)
sys.argv = [sys.argv[0], RED, str(W), "good"]
src = (Path(__file__).parent / "replica.py").read_text("utf8"); exec(src.split('a = start("primary"')[0])
W = Path(W); import atexit; a = start("primary", P, "--role", "primary"); b = start("early", R1, *REP); atexit.register(lambda: [x.kill() for x in (a, b) if x])
f = W / "t.csv"; f.write_text("id,amount\n1,10\n2,20\n"); g = W / "u.csv"; g.write_text("id,amount\n3,30\n")
for q in ("CREATE TABLE t (id INT, amount INT)", "INSERT INTO t (id, amount) VALUES (90, 90)", f"COPY t FROM '{f.as_posix()}' WITH (FORMAT csv, HEADER true)", "INSERT INTO t (id, amount) VALUES (91, 91)"): print(q[:40], sql(P, q)[0])
time.sleep(6); print("primary", rows(P, "SELECT id FROM t ORDER BY id")); print("replica", rows(R1, "SELECT id FROM t ORDER BY id"))
