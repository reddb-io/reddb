"""Unforced wire batches on the normal server. Every unsuccessful round fails the job."""
import json, os, signal, subprocess, sys, tempfile, time, traceback
from pathlib import Path
WIRE, HTTP, ROWS = 45798, 45796, 50000
import socket, struct
MAGIC, MINOR, KIND_RESULT = 0xFE, 1, 2
class Wire:
    def __init__(self):
        self.n = 0; self.s = socket.create_connection(("127.0.0.1", WIRE), timeout=120); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.sendall(bytes([MAGIC, MINOR]))
        self.send(0x10, json.dumps({"versions": [MINOR], "auth_methods": ["anonymous"], "features": 1, "client_name": "load"}).encode()); self.recv()
        self.send(0x13, b"{}"); self.recv()
    def send(self, kind, body):
        self.n += 1; self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)
    def some(self, n):
        b = bytearray()
        while len(b) < n:
            x = self.s.recv(n - len(b))
            if not x: raise EOFError
            b += x
        return bytes(b)
    def recv(self):
        size, kind, *_ = struct.unpack("<IBBHQ", self.some(16)); return kind, self.some(size - 16)
    def query(self, frame):
        self.send(0x28, frame); kind, body = self.recv()
        if kind != KIND_RESULT or b'"ok":false' in body[:200]: raise RuntimeError(body[:300])
        return body

def frame(sql): b = sql.encode(); return struct.pack("<I", len(b)) + b + struct.pack("<I", 0)

EXE = str(Path(sys.argv[1]).resolve(strict=True))
PASSES = int(sys.argv[2])
PAD = "x" * 100
def timeout(signum, stack):
    raise TimeoutError("wire statement exceeded 30 seconds")
signal.signal(signal.SIGALRM,timeout)

def start(root, name):
    cmd = [EXE,"server","--path",str(root/"data.rdb"),"--http-bind",f"127.0.0.1:{HTTP}",
           "--grpc-bind",f"127.0.0.1:{HTTP+1}","--wire-bind",f"127.0.0.1:{WIRE}"]
    env = {k:v for k,v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    with (root/name).open('wb') as log:
        p = subprocess.Popen(cmd,env=env,stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL,cwd=root)
    try:
        for _ in range(200):
            assert p.poll() is None, (name,p.returncode)
            try:
                signal.alarm(5)
                w=Wire()
                w.s.settimeout(30)
                return p,w
            except (OSError, EOFError):
                time.sleep(.2)
            finally:
                signal.alarm(0)
        raise RuntimeError("server startup timeout")
    except BaseException:
        if p.poll() is None: p.kill()
        p.wait(timeout=10)
        raise

def stop(p,w):
    try:
        assert p.poll() is None, p.returncode
        p.kill()
        assert p.wait(timeout=10)==-9
    finally:
        w.s.close()

def query(w,sql):
    signal.alarm(30)
    try:
        return json.loads(w.query(frame(sql)))
    finally:
        signal.alarm(0)

def verify(w,table,count):
    def rows(sql):
        return [x["values"] for x in query(w,sql)["result"]["records"]]
    total=rows(f"SELECT COUNT(*) AS x FROM {table}")
    assert len(total)==1 and total[0]["x"]==count,(table,total,count)
    for lo in range(0,count,5000):
        hi=min(lo+5000,count)
        seen=set()
        for r in rows(f"SELECT id, n, pad FROM {table} WHERE id >= {lo} AND id < {hi}"):
            key=r["id"]
            assert type(key) in (int,float) and key==int(key) and lo<=key<hi and key not in seen,(table,lo,key)
            assert type(r["n"]) in (int,float) and r["n"]==0 and r["pad"]==PAD,(table,key,r)
            seen.add(key)
        assert len(seen)==hi-lo,(table,lo,hi,len(seen))

def round_trip(i,root):
    name="startup.log"
    current="start"
    done=dict.fromkeys("dtu",0)
    worst=0
    ok=False
    load_ok=False
    began=time.monotonic()
    print("BEGIN",i,flush=True)
    try:
        p,w=start(root,name)
        try:
            for current in ("CREATE DOCUMENT d","CREATE INDEX d_id ON d (id) USING HASH",
                            "CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT)",
                            "CREATE TABLE u (id INT, n INT, pad TEXT)","CREATE INDEX u_id ON u (id) USING HASH"):
                query(w,current)
            for offset in range(0,ROWS,500):
                r=range(offset,offset+500)
                for table in "dtu":
                    if table=="d":
                        sql="INSERT INTO d DOCUMENT VALUES "+",".join(f'({{"id":{n},"n":0,"pad":"{PAD}"}})' for n in r)
                    else:
                        sql=f"INSERT INTO {table} (id, n, pad) VALUES "+",".join(f"({n}, 0, '{PAD}')" for n in r)
                    current=f"{table} {offset}"
                    t=time.monotonic()
                    result=query(w,sql)
                    duration=time.monotonic()-t
                    assert result.get('affected_rows')==500,(current,str(result)[:300])
                    done[table]+=500
                    assert duration<30,(current,duration)
                    worst=max(worst,duration)
            load_ok=all(n==ROWS for n in done.values())
        except Exception:
            print("LOAD FAILED",i,current,done,flush=True)
            traceback.print_exc()
        finally:
            stop(p,w)
        print("KILLED",i,done,"max_batch_s",round(worst,4),flush=True)
        name="restart.log"
        current="restart"
        p,w=start(root,name)
        try:
            for table,count in done.items():
                current=f"reopen {table} {count}"
                verify(w,table,count)
                print("EXACT",i,table,count,flush=True)
            ok=load_ok
        finally:
            stop(p,w)
    except Exception:
        ok=False
        print("CHECK FAILED",i,current,flush=True)
        traceback.print_exc()
    if not ok:
        for path in root.glob("*.log"):
            print(path.name,path.read_text(errors='replace')[-1600:],flush=True)
    print("ROUND",json.dumps(dict(index=i,ok=ok,rows=done,seconds=round(time.monotonic()-began,3))),flush=True)
    return ok

outcomes=[]
for i in range(PASSES):
    with tempfile.TemporaryDirectory() as d:
        outcomes.append(round_trip(i,Path(d)))
print("SEQUENCE",json.dumps(outcomes),flush=True)
if len(outcomes)!=PASSES or not all(outcomes):
    raise SystemExit(1)
print("VERIFIED",PASSES,"rounds",PASSES*3*ROWS,"reopened rows",flush=True)
