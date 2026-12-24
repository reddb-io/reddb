# usage: health_while_starting.py <new folder> NAME=RED ...   B-752
# `red health` against a server that recovers for a while, one that runs, one that is frozen, and other ports.
import json, os, signal, socket, subprocess, sys, time, urllib.error, urllib.request
OUT = os.path.abspath(sys.argv[1]); os.makedirs(OUT); PORT = 29800
env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
def sql(text):
    r = urllib.request.Request(f"http://127.0.0.1:{PORT}/query", json.dumps({"query": text}).encode(), {"content-type": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=300).read())
def health(red, *args):
    t = time.monotonic(); r = subprocess.run([red, "health", *args], capture_output=True, text=True, env=env | {"REDDB_HTTP_TLS_CERT": f"{OUT}/cert.pem", "REDDB_GRPC_TLS_CERT": f"{OUT}/cert.pem"})
    return r.returncode, round(time.monotonic() - t, 2), (r.stdout + r.stderr).strip()
def start(red, name, *extra, env=env):
    return subprocess.Popen([red, "server", "--path", f"{OUT}/{name}/data.rdb", "--http-bind", f"127.0.0.1:{PORT}", "--grpc-bind", f"127.0.0.1:{PORT+1}", "--wire-bind", f"127.0.0.1:{PORT+2}", "--pg-bind", f"127.0.0.1:{PORT+3}", *extra], env=env, stdout=open(f"{OUT}/{name}.log", "ab"), stderr=subprocess.STDOUT)
def ready():
    try: return urllib.request.urlopen(f"http://127.0.0.1:{PORT}/health/ready", timeout=1).status == 200
    except Exception: return False
def is_open():
    try: socket.create_connection(("127.0.0.1", PORT), timeout=1).close(); return True
    except OSError: return False
ways = {"--http": ["--http", "--bind", f"127.0.0.1:{PORT}"], "ready --http": ["ready", "--http", "--bind", f"127.0.0.1:{PORT}"], "--grpc": ["--grpc", "--bind", f"127.0.0.1:{PORT+1}"], "no option, HTTP port": ["--bind", f"127.0.0.1:{PORT}"], "no option, gRPC port": ["--bind", f"127.0.0.1:{PORT+1}"], "no option, RedWire port": ["--bind", f"127.0.0.1:{PORT+2}"], "no option, PostgreSQL port": ["--bind", f"127.0.0.1:{PORT+3}"]}
subprocess.run(["sudo", "sh", "-c", "echo +cpu > /sys/fs/cgroup/cgroup.subtree_control; mkdir -p /sys/fs/cgroup/slow; echo '4000 100000' > /sys/fs/cgroup/slow/cpu.max"], check=True)   # 4% of a CPU for the start after the kill
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{OUT}/key.pem", "-out", f"{OUT}/cert.pem", "-days", "2", "-subj", "/CN=localhost", "-addext", "basicConstraints=critical,CA:FALSE", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], check=True, capture_output=True)
bad = 0
for name, red in (a.split("=", 1) for a in sys.argv[2:]):
    os.makedirs(f"{OUT}/{name}"); p = start(red, name)
    while not ready():
        if p.poll() is not None: raise RuntimeError("server startup failed")
        time.sleep(.1)
    for t in range(2):
        sql(f"CREATE TABLE t{t} (id INT PRIMARY KEY, a TEXT)")
        for s in range(0, 50000, 1000): sql(f"INSERT INTO t{t} (id, a) VALUES " + ",".join(f"({i}, '{'x' * 200}{i}')" for i in range(s, s + 1000)))
    print(name, "running", flush=True)
    for title, args in ways.items(): r = health(red, *args); bad += name != "old" and r[0] != 0; print(f"  {title}: {r}")
    p.send_signal(signal.SIGSTOP)
    print(name, "frozen")
    for title, args in ways.items(): r = health(red, *args); bad += name != "old" and (r[0] == 0 or r[1] > 3); print(f"  {title}: {r}")
    p.send_signal(signal.SIGCONT); p.kill(); p.wait()
    p = start(red, name); subprocess.run(["sudo", "sh", "-c", f"echo {p.pid} > /sys/fs/cgroup/slow/cgroup.procs"], check=True); begun = time.monotonic()
    while not is_open(): time.sleep(.005)
    seen = {}; answers = 0; early = {}
    early_ready = health(red, *ways["ready --http"])
    print("Readiness from first open port", early_ready, flush=True)
    seen[("ready --http",early_ready[0])] = [1,early_ready[2],early_ready[1]]
    answers += 1
    for path in ("/health", "/health/ready", "/health/startup", "/health/live"):
        try: early[path] = urllib.request.urlopen(f"http://127.0.0.1:{PORT}{path}", timeout=.5).read().decode()[:60]
        except Exception as e: early[path] = repr(e)[:60]
    print("  right after the port opened:", early); r = health(red, "--http", "--bind", f"127.0.0.1:{PORT+9}"); print("  closed port:", r); bad += r[0] == 0 or r[1] > 3
    bad += name != "old" and ("starting" not in early["/health/live"] or any(early[k][:1] == "{" for k in early if k != "/health/live"))
    while True:
        done = ready()
        for title in ("--http", "ready --http", "--grpc", "no option, HTTP port"):
            r = health(red, *ways[title]); print("DURING RECOVERY", round(time.monotonic()-begun,2), "ready_before", done, title, r, "direct", health(red, *ways["--http"]), flush=True); answers += 1; seen.setdefault((title, r[0]), [0, r[2], 0])[0] += 1; seen[(title, r[0])][2] = max(seen[(title, r[0])][2], r[1])
        if done: break
    print(name, f"start after a kill took {time.monotonic() - begun:.1f} s, {answers} checks in that time:", *(f"\n  {k}: {v}" for k, v in seen.items()), flush=True)
    bad += name != "old" and (any(code for title, code in seen if title[:5] != "ready") or ("ready --http", 1) not in seen or ("ready --http", 0) not in seen)
    print("final grpc samples", [health(red,*ways["--grpc"]) for i in range(4)], flush=True)
    print("log tail", open(f"{OUT}/{name}.log").read()[-1600:])
    print("  rows after it:", sql("SELECT COUNT(*) AS n FROM t0")["result"]["records"][0]["values"]); p.terminate(); p.wait()
for name, red in (a.split("=", 1) for a in sys.argv[2:]):   # a server with a login, and with TLS ports
    if name == "old": continue
    n = name + "-login"; os.makedirs(f"{OUT}/{n}")
    login = env | {"REDDB_GRPC_TLS_BIND":f"127.0.0.1:{PORT+6}","REDDB_GRPC_TLS_CERT":f"{OUT}/cert.pem","REDDB_GRPC_TLS_KEY":f"{OUT}/key.pem","REDDB_BOOTSTRAP_PRESET": "production", "REDDB_BOOTSTRAP_CERT_OUT": f"{OUT}/{n}/bootstrap.json", "REDDB_USERNAME": "root", "REDDB_PASSWORD": "admin-pass-1"}
    p = start(red, n, "--vault", "--require-auth", "--http-tls-bind", f"127.0.0.1:{PORT+4}", "--http-tls-cert", f"{OUT}/cert.pem", "--http-tls-key", f"{OUT}/key.pem", "--wire-tls-bind", f"127.0.0.1:{PORT+5}", "--wire-tls-cert", f"{OUT}/cert.pem", "--wire-tls-key", f"{OUT}/key.pem", env=login)
    for _ in range(300):
        if ready() or p.poll() is not None: break
        time.sleep(.1)
    if p.poll() is not None or not ready(): print(open(f"{OUT}/{n}.log").read()[-3000:]); bad += 1; break
    try: sql("SELECT 1"); print("  a query without a login is accepted"); bad += 1
    except urllib.error.HTTPError as e: print(n, "running, a query without a login:", e.code)
    more = ways | {"gRPC TLS": ["--grpc","--bind",f"127.0.0.1:{PORT+6}"],"HTTPS port, --http": ["--http", "--bind", f"127.0.0.1:{PORT+4}"], "HTTPS port, ready": ["ready", "--http", "--bind", f"127.0.0.1:{PORT+4}"], "HTTPS port, no option": ["--bind", f"127.0.0.1:{PORT+4}"], "RedWire TLS port, no option": ["--bind", f"127.0.0.1:{PORT+5}"]}
    import yaml
    docs=yaml.safe_load_all(open("rendered-exec.yml"))
    work=next(d for d in docs if d and d.get("kind") in ("Deployment","StatefulSet"))
    app=next(c for c in work["spec"]["template"]["spec"]["containers"] if "readinessProbe" in c)
    for probe in ("livenessProbe","readinessProbe","startupProbe"):
        command=app[probe]["exec"]["command"]
        more["chart "+probe]=command[1:-1]+[f"127.0.0.1:{PORT}"]
    for title, args in more.items(): r = health(red, *args); bad += r[0] != 0; print(f"  {title}: {r}")
    p.send_signal(signal.SIGSTOP); print(n, "frozen")
    for title, args in more.items(): r = health(red, *args); bad += r[0] == 0 or r[1] > 3; print(f"  {title}: {r}")
    p.send_signal(signal.SIGCONT); p.kill(); p.wait()
print("RESULT", "PASS" if not bad else f"{bad} FAIL"); sys.exit(bool(bad))
