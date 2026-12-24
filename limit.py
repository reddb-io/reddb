"""One server at a time. Clients and observers stay outside the server's cgroup."""
import json, os, signal, socket, struct, subprocess, sys, threading, time, urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from array import array
from statistics import median
root = Path.cwd()
MIB, PORT, ROWS, CLIENTS, TOTAL = 1<<20, 16100, 100_000, 8, 600_000
CAP, BUDGET = 512*MIB, 384*MIB
assert __debug__ and sys.platform == "linux"
def http(port, path, body=None):
    r = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode() if body is not None else None, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(r, timeout=120) as x: return x.status, x.read().decode()
    except urllib.error.HTTPError as e: return e.code, e.read().decode()
    except OSError as e: return 0, repr(e)
def must(port, q):
    s, t = http(port, "/query", {"query": q})
    if s != 200: raise SystemExit(f"{q[:80]}: {s} {t[:300]}")
    return [r["values"] for r in json.loads(t)["result"]["records"]]

class Wire:
    def __init__(self, port):
        self.n = 0; self.s = socket.create_connection(("127.0.0.1", port), timeout=120); self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); self.s.sendall(bytes([0xFE, 1]))
        self.send(0x10, json.dumps({"versions": [1], "auth_methods": ["anonymous"], "features": 1, "client_name": "load"}).encode()); self.recv(); self.send(0x13, b"{}"); self.recv()
    def send(self, kind, body): self.n += 1; self.s.sendall(struct.pack("<IBBHQ", 16 + len(body), kind, 0, 0, self.n) + body)
    def some(self, n):
        b = b""
        while len(b) < n:
            x = self.s.recv(n - len(b))
            if not x: raise EOFError
            b += x
        return b
    def recv(self): size, kind, *_ = struct.unpack("<IBBHQ", self.some(16)); return kind, self.some(size - 16)
    def query(self, sql):
        b = sql.encode(); self.send(0x28, struct.pack("<I", len(b)) + b + struct.pack("<I", 0)); kind, body = self.recv()
        if kind != 2 or b'"ok":false' in body[:200]: raise RuntimeError(body[:300])
        return body

def emit(label, **fields):
    print(label, json.dumps(fields, separators=(",",":")), flush=True)

def read_group(cg):
    def read(name):
        return (cg/name).read_text().strip()
    result = {k:int(read("memory."+k)) for k in ("current","peak","max","swap.max","swap.current")}
    result["events"] = {k:int(v) for k,v in (l.split() for l in read("memory.events").splitlines())}
    result["stat"] = {k:int(v) for k,v in (l.split() for l in read("memory.stat").splitlines()) if k in ("anon","file","kernel")}
    assert result["max"] == CAP and result["swap.max"] == result["swap.current"] == 0, result
    return result

def launch(exe, db, cg, name):
    flags={k:v for k,v in os.environ.items() if not k.startswith(("RED_","REDDB_"))}
    flags["REDDB_MEMORY_BUDGET"]=str(BUDGET)
    # Stop the launcher before exec so even the server's first allocation is capped.
    args = [sys.executable, "-c", "import os,signal,sys; os.kill(os.getpid(),signal.SIGSTOP); os.execv(sys.argv[1],sys.argv[1:])",
            str(exe),"server","--no-auth","--path",str(db/"a.rdb"),"--http-bind",f"127.0.0.1:{PORT}",
            "--grpc-bind",f"127.0.0.1:{PORT+1}","--wire-bind",f"127.0.0.1:{PORT+2}"]
    with open(name+".log","ab") as log:
        p=subprocess.Popen(args,env=flags,cwd=db,stdin=subprocess.DEVNULL,stdout=log,stderr=log)
    try:
        pid,status=os.waitpid(p.pid,os.WUNTRACED)
        assert pid==p.pid and os.WIFSTOPPED(status)
        subprocess.run(["sudo","-n","tee",str(cg/"cgroup.procs")],input=f"{pid}\n",text=True,check=True,stdout=subprocess.DEVNULL)
        membership=Path(f"/proc/{pid}/cgroup").read_text().strip()
        assert membership == "0::/"+cg.name and (cg/"cgroup.procs").read_text().split()==[str(pid)],membership
        emit("CAP",name=name,pid=pid,membership=membership,group=read_group(cg))
        p.send_signal(signal.SIGCONT)
        for _ in range(900):
            if p.poll() is not None: raise RuntimeError(("early exit",p.returncode))
            if http(PORT,"/health")[0]==200:
                try:
                    c=Wire(PORT+2)
                    c.s.close()
                    return p
                except (OSError,EOFError): pass
            time.sleep(.1)
        raise TimeoutError("wire readiness")
    except BaseException:
        if p.poll() is None:p.kill(); p.wait(30)
        raise

def snapshot(name,p,cg,db,phase):
    assert p.poll() is None and str(p.pid) in (cg/"cgroup.procs").read_text().split()
    g=read_group(cg)
    code,metrics=http(PORT,"/metrics")
    assert code==200,code
    metrics={l.rsplit(" ",1)[0]:float(l.rsplit(" ",1)[1]) for l in metrics.splitlines()
             if l.startswith(("reddb_resource_memory_","reddb_page_cache_capacity_pages ","reddb_storage_pages{","reddb_checkpoint_volume_delta_completed_total "))}
    budget=metrics["reddb_resource_memory_budget_bytes"]
    assert budget==BUDGET,(name,budget,BUDGET)
    files=[f.stat() for f in db.rglob("*") if f.is_file()]
    rss=next(int(l.split()[1])*1024 for l in Path(f"/proc/{p.pid}/status").read_text().splitlines() if l.startswith("VmRSS:"))
    emit("SAMPLE",name=name,phase=phase,group=g,budget=budget,rss=rss,
         cache=metrics.get('reddb_resource_memory_pool_used_bytes{pool="page_cache"}',0),
         slots=metrics["reddb_page_cache_capacity_pages"],counted=metrics["reddb_resource_memory_used_bytes"],
         total=metrics.get('reddb_storage_pages{state="total"}'),free=metrics.get('reddb_storage_pages{state="free"}'),
         checkpoints=metrics.get("reddb_checkpoint_volume_delta_completed_total"),
         size=sum(f.st_size for f in files),allocated=sum(f.st_blocks*512 for f in files))

def verify(name,phase,expected):
    r=must(PORT,"SELECT COUNT(*) AS c, SUM(n) AS s FROM t")
    assert len(r)==1 and r[0]["c"]==ROWS and r[0]["s"]==expected,r
    for k in range(1,ROWS+1,500):
        row=must(PORT,f"SELECT n FROM t WHERE id = {k}")
        assert len(row)==1 and row[0]["n"]==expected//ROWS,(k,row)
    emit("VERIFIED",name=name,phase=phase,rows=ROWS,total=expected,keys=200)

def seed():
    c=Wire(PORT+2)
    try:
        c.query("CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)")
        for a in range(0,ROWS,500):
            c.query("INSERT INTO t (id, n, txt) VALUES "+",".join(f"({i+1},0,'some text of row {i}')" for i in range(a,a+500)))
    finally: c.s.close()
    for _ in range(2):
        status,body=http(PORT,"/checkpoint",{})
        assert status==200 and b'"ok":false' not in body.encode(),(status,body[:100])
    time.sleep(5)
def measure(name,cg):
    start=[]
    ready=threading.Barrier(CLIENTS,timeout=120,action=lambda:start.append(time.monotonic_ns()))
    counts=[0]*CLIENTS
    def one(k):
        c=Wire(PORT+2)
        lat=array("Q")
        times=array("Q")
        try:
            ready.wait()
            for i in range(TOTAL//CLIENTS):
                key=(i*CLIENTS+k)*7919%ROWS+1
                sql=f"UPDATE t SET n = n + 1 WHERE id = {key}"
                t=time.monotonic_ns()
                body=c.query(sql)
                done=time.monotonic_ns()
                if json.loads(body).get("affected_rows")!=1: raise RuntimeError((key,body[:180]))
                lat.append(done-t)
                times.append(done)
                counts[k]+=1
        finally:c.s.close()
        return lat,times
    with ThreadPoolExecutor(CLIENTS) as pool:
        fs=[pool.submit(one,k) for k in range(CLIENTS)]
        while any(not f.done() for f in fs):
            concurrent_done=[f for f in fs if f.done()]
            for f in concurrent_done:f.result()
            if any(not f.done() for f in fs):
                from concurrent.futures import wait, FIRST_EXCEPTION
                wait(fs,timeout=30,return_when=FIRST_EXCEPTION)
            emit("PROGRESS",name=name,done=sum(counts),group=read_group(cg))
        batches=[f.result() for f in fs]
    stamps=sorted(t for _,v in batches for t in v)
    lat=sorted(t for v,_ in batches for t in v)
    assert len(stamps)==len(lat)==sum(counts)==TOTAL
    elapsed=(stamps[-1]-start[0])/1e9
    worst=max(t-s for t,s in zip(stamps,[start[0]]+stamps[:-1]))
    emit("RESULT",name=name,completed=len(stamps),errors=0,seconds=elapsed,per_second=TOTAL/elapsed,
         p50_ms=median(lat)/1e6,p99_ms=lat[99*TOTAL//100-1]/1e6,max_ms=lat[-1]/1e6,max_silence_ms=worst/1e6,
         per_client_max_ms=[max(v)/1e6 for v,_ in batches],per_client_count=counts)

def stop(p):
    assert p.poll() is None,p.returncode
    p.terminate()
    assert p.wait(timeout=150) in (0,-signal.SIGTERM),p.returncode

def run(name,cg):
    exe=(root/"pkg"/("red-"+name)).resolve(strict=True)
    db=root/("data-"+name)
    db.mkdir()
    p=None
    try:
        p=launch(exe,db,cg,name)
        snapshot(name,p,cg,db,"boot")
        seed()
        verify(name,"seed",0)
        snapshot(name,p,cg,db,"start")
        measure(name,cg)
        snapshot(name,p,cg,db,"end")
        time.sleep(30)
        snapshot(name,p,cg,db,"idle30")
        verify(name,"live",TOTAL)
        stop(p)
        emit("STOPPED",name=name,group=read_group(cg))
        p=launch(exe,db,cg,name)
        time.sleep(5)
        snapshot(name,p,cg,db,"reopen")
        verify(name,"reopen",TOTAL)
        snapshot(name,p,cg,db,"verified")
        stop(p)
    finally:
        if p is not None and p.poll() is None:
            p.kill();p.wait(timeout=30)
        group=read_group(cg)
        emit("FINAL",name=name,group=group)
        assert not group["events"]["oom"] and not group["events"]["oom_kill"]

errors=[]
for name in ("before","fixed"):
    cg=Path("/sys/fs/cgroup")/("reddb-"+os.environ["GITHUB_RUN_ID"]+"-"+name)
    try: run(name,cg)
    except (Exception,SystemExit) as exc:
        import traceback
        traceback.print_exc()
        errors.append((name,repr(exc)))
        emit("FAIL",name=name,error=repr(exc),group=read_group(cg))
emit("DONE",errors=errors)
assert not errors, errors
