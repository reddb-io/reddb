"""One ABBA setup comparison. Both programs get the same wire frames and socket timeout."""
import json, os, shutil, subprocess, tempfile, threading, time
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
CLOCK = os.sysconf("SC_CLK_TCK")

def sample(pid):
    parts = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    data = dict(line.split(": ") for line in Path(f"/proc/{pid}/io").read_text().splitlines())
    return dict(cpu_ms=round(1000 * (int(parts[11]) + int(parts[12])) / CLOCK),
                **{k:int(data[k]) for k in ("read_bytes", "write_bytes", "rchar", "wchar")})

def trace(pid):
    try:
        r = subprocess.run(["sudo","-n","gdb","-q","-nx","-p",str(pid),"-batch","-ex","set pagination off","-ex","thread apply all bt 40"],
                           capture_output=True, text=True, timeout=20, errors="replace")
        print(r.stdout, r.stderr[-350:], flush=True)
    except (OSError, subprocess.TimeoutExpired) as e:
        print("TRACE_ERROR",type(e).__name__,flush=True)

def attempt(name, n):
    done = {"documents":0, "t":0, "u":0}
    affected = {k:0 for k in done}
    longest = {k:0.0 for k in (*done,"ddl")}
    path = tempfile.mkdtemp(prefix="hang-",dir="/tmp")
    log = open(path+"/log","ab")
    env = {k:v for k,v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
    red = "./red-"+name
    p = subprocess.Popen([red, "server", "--path", path + "/data.rdb", "--http-bind", f"127.0.0.1:{HTTP}", "--grpc-bind", f"127.0.0.1:{HTTP+1}", "--wire-bind", f"127.0.0.1:{WIRE}"], env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
    stop=threading.Event()
    active=[None,""]
    def emit(event, **details):
        print(event, json.dumps(dict(program=name, round=n, **details),separators=(",",":")),flush=True)
    def watch():
        seen=set()
        while not stop.wait(.5):
            start,what=active
            if start is None or what in seen or time.monotonic()-start <= 15:
                continue
            seen.add(what)
            def peek():
                emit("SAMPLE",stage=what,age=round(time.monotonic()-start,2),completed=done.copy(),io=sample(p.pid))
            peek()
            for age in (18,23,60,110):
                if stop.wait(max(0,start+age-time.monotonic())) or active[0]!=start:
                    break
                peek()
                if age in (18,23):
                    trace(p.pid)
    watcher=threading.Thread(target=watch,daemon=True)
    w=None
    start=time.monotonic()
    ok=False
    try:
        for _ in range(240):
            try:
                w=Wire()
                break
            except (OSError,EOFError):
                time.sleep(.25)
        if w is None:
            raise RuntimeError("server did not start")
        assert w.s.gettimeout()==120
        watcher.start()
        start=time.monotonic()
        emit("BEGIN",io=sample(p.pid))
        def run(what,sql):
            stage=what.split()[0] if not what.startswith("CREATE") else "ddl"
            active[:]=[time.monotonic(),what]
            reply=w.query(frame(sql))
            elapsed=time.monotonic()-active[0]
            active[0]=None
            longest[stage]=max(longest[stage],round(elapsed,5))
            if stage!="ddl":
                done[stage]+=500
                affected[stage]+=json.loads(reply).get("affected_rows",0)
            if stage=="ddl" or done[stage]%5000==0 or elapsed>=1:
                emit("PROGRESS",stage=what,elapsed=round(elapsed,5),completed=done.copy(),io=sample(p.pid))
        try:
            for s in ("CREATE DOCUMENT d", "CREATE INDEX d_id ON d (id) USING HASH", "CREATE TABLE t (id INT PRIMARY KEY, n INT, pad TEXT)", "CREATE TABLE u (id INT, n INT, pad TEXT)", "CREATE INDEX u_id ON u (id) USING HASH"): run(s, s)
            pad = "x" * 100
            for s in range(0, ROWS, 500):
                r = range(s, s + 500); run(f"documents {s}", "INSERT INTO d DOCUMENT VALUES " + ",".join(f'({{"id":{i},"n":0,"pad":"{pad}"}})' for i in r))
                for x in "tu": run(f"{x} {s}", f"INSERT INTO {x} (id, n, pad) VALUES " + ",".join(f"({i}, 0, '{pad}')" for i in r))
            assert all(v==ROWS for v in done.values()),done
            assert done==affected,(done,affected)
            ok=True
        except Exception as e:
            waiting=round(time.monotonic()-active[0],3) if active[0] else 0
            emit("STOPPED",stage=active[1],wait_s=waiting,kind=type(e).__name__,error=str(e)[:250],
                 completed=done,io=sample(p.pid) if p.poll() is None else None)
            print(f"::warning::{name} turn {n} at {active[1]} after {waiting}s {type(e).__name__}",flush=True)
        stop.set()
        emit("ROUND",ok=ok,completed=done,affected=affected,longest_s=longest,seconds=round(time.monotonic()-start,3),
             io=sample(p.pid) if p.poll() is None else None)
        if not ok:
            print("LOG",Path(path+"/log").read_text(errors="replace")[-3000:],flush=True)
        return ok
    finally:
        stop.set()
        if watcher.is_alive():
            watcher.join(25)
        if w is not None:
            w.s.close()
        if p.poll() is None:
            p.kill()
        p.wait(timeout=30)
        log.close()
        shutil.rmtree(path)

outcomes=[attempt(name,i) for i,name in enumerate(("parent","pr4139","pr4139","parent"))]
print("COMPLETED_SEQUENCE",json.dumps(outcomes),flush=True)
if not all(outcomes):
    raise SystemExit(1)
