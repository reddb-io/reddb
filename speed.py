"""B-651 part 2: time of CREATE, DROP and a checkpoint next to many small collections. usage: speed.py NAME=PROGRAM ... (turns: forward, backward)"""
import json, os, shutil, statistics as st, subprocess, sys, time, urllib.request
P = 15970; ROWS = 100
def call(path, body):
    with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{P}{path}", json.dumps(body).encode(), {"content-type": "application/json"}), timeout=300) as r: return r.read()
def sql(q): return call("/query", {"query": q})
def ms(f): t = time.perf_counter(); f(); return (time.perf_counter() - t) * 1e3
def turn(name, red, kind, counts):
    d = os.path.abspath("w"); shutil.rmtree(d, True); os.makedirs(d)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    p = subprocess.Popen([red, "server", "--no-auth", "--role", "primary", "--path", d + "/a.rdb", "--http-bind", f"127.0.0.1:{P}", "--grpc-bind", f"127.0.0.1:{P+1}", "--wire-bind", f"127.0.0.1:{P+2}"], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT, env=env)
    for _ in range(200):
        try: sql("SHOW COLLECTIONS"); break
        except OSError: time.sleep(.1)
    sql("CREATE TABLE beat (id INT)"); n = 0
    for count in counts:
        while n < count:
            if kind == "vectors": sql(f"CREATE VECTOR c{n}_items DIM 16 METRIC cosine"); sql(f"INSERT INTO c{n}_items VECTOR (dense, content) VALUES " + ",".join(f"([{','.join(str((i * j + n) % 97 / 97) for j in range(1, 17))}], 'row {i}')" for i in range(ROWS)))
            elif kind == "tables": sql(f"CREATE TABLE c{n}_items (id INT, note TEXT)"); sql(f"INSERT INTO c{n}_items (id, note) VALUES " + ",".join(f"({i}, 'row {i}')" for i in range(ROWS)))
            n += 1
        create, drop, check = [], [], []
        for i in range(7):
            create.append(ms(lambda: sql(f"CREATE TABLE extra_{count}_{i} (id INT)"))); drop.append(ms(lambda: sql(f"DROP TABLE extra_{count}_{i}")))
            sql(f"INSERT INTO beat (id) VALUES ({i})"); check.append(ms(lambda: call("/checkpoint", {})))
        size = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(d) for f in fs)
        print("SPEED", json.dumps(dict(program=name, kind=kind, collections=count, create_ms=round(st.median(create), 1), drop_ms=round(st.median(drop), 1), checkpoint_ms=round(st.median(check), 1), files_mb=round(size / 1e6, 1))), flush=True)
    p.kill(); p.wait()
programs = [a.split("=", 1) for a in sys.argv[1:]]
for order in (programs, programs[::-1]):
    for kind, counts in (("vectors", (1, 50, 150)), ("tables", (150,))):
        for name, red in order: turn(name, red, kind, counts)
