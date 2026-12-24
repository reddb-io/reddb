# usage: kind_limits.py old=CHART new=CHART      needs kind, kubectl, helm, docker, sudo      B-761
# The official image in a real small Kubernetes. The server is made slow, so that its start needs about 480 s and its
# planned stop about 120 s. What does Kubernetes do with the limits of each chart, and are all rows there afterwards?
import http.client, json, subprocess, sys, time
NODE, ROWS = "kind-control-plane", 300_000
def sh(cmd, check=True, wait=1800):
    r = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, timeout=wait)
    if check and r.returncode: raise SystemExit(f"{cmd}\n{r.stdout[-3000:]}\n{r.stderr[-3000:]}")
    return r.stdout.strip()
def pod(ns): return json.loads(sh(f"kubectl -n {ns} get pod -o json"))["items"][0]
def restarts(ns): return pod(ns)["status"].get("containerStatuses", [{}])[0].get("restartCount", 0)
def ask(ip, path, sql=None, wait=300):
    c = http.client.HTTPConnection(ip, PORT, timeout=wait)
    try: c.request("POST" if sql else "GET", path, json.dumps({"query": sql}) if sql else None, {"content-type": "application/json"}); r = c.getresponse(); return r.status, r.read().decode()
    except OSError as e: return 0, repr(e)
    finally: c.close()
def cgroup(ns): return sh(f"docker exec {NODE} find /sys/fs/cgroup -type d -name '*pod{pod(ns)['metadata']['uid'].replace('-', '_')}.slice'").splitlines()[0]
def used(g): return int(sh(f"docker exec {NODE} cat {g}/cpu.stat").split("usage_usec ")[1].split()[0]) / 1e6
def speed(g, percent): sh(f"docker exec {NODE} sh -c \"echo '{'max' if percent is None else max(1000, int(percent * 10000))} 1000000' > {g}/cpu.max\"")
# 0.1% is the smallest share. A busy process with the same weight in the same pod halves it once more.
def share(g):
    sh(f"docker exec {NODE} sh -c 'w=$(cat $(ls -d {g}/*/ | head -1)cpu.weight); mkdir -p {g}/hog; echo $w > {g}/hog/cpu.weight'")
    sh(f"docker exec -d {NODE} sh -c 'echo $$ > {g}/hog/cgroup.procs; while :; do :; done'")
def alone(g): sh(f"docker exec {NODE} sh -c 'echo 1 > {g}/hog/cgroup.kill; sleep 1; rmdir {g}/hog'", False)
def until_ready(ns, limit, path="/health/ready", stop_at=None):
    t = time.monotonic(); first = restarts(ns)
    while time.monotonic() - t < limit:
        if ask(pod(ns)["status"].get("podIP", "127.0.0.1"), path, wait=5)[0] == 200: return time.monotonic() - t
        if stop_at and restarts(ns) - first >= stop_at: return None
        time.sleep(1)
    return None
def count(ns): return json.loads(ask(pod(ns)["status"]["podIP"], "/query", "SELECT COUNT(*) AS n FROM t")[1])["result"]["records"][0]["values"]["n"]
def load(ns, start):
    ip = pod(ns)["status"]["podIP"]
    for s in range(start, start + ROWS, 1000):
        r = ask(ip, "/query", "INSERT INTO t (id, n, txt) VALUES " + ",".join(f"({x}, {x % 50}, '{x:0200d}')" for x in range(s, s + 1000)))
        if r[0] != 200: raise SystemExit(f"load: {r}")
def follow(ns, name): return subprocess.Popen(["bash", "-c", f"kubectl -n {ns} logs -f --tail=5 {pod(ns)['metadata']['name']} > {name}.log 2>&1"])
def delete(ns, name):
    f = follow(ns, name); t = time.monotonic(); sh(f"kubectl -n {ns} delete pod {pod(ns)['metadata']['name']} --wait=true"); took = time.monotonic() - t; f.wait(30); return took
print(sh("kind version; kubectl version --client; helm version --short; kind create cluster --wait 180s 2>&1 | tail -3"), flush=True)
sh(f"sudo ip route add 10.244.0.0/16 via $(docker inspect -f '{{{{range .NetworkSettings.Networks}}}}{{{{.IPAddress}}}}{{{{end}}}}' {NODE})")
for name, chart in (a.split("=", 1) for a in sys.argv[1:]):
    ns = f"b761-{name}"; print(f"=== {name} chart", flush=True)
    sh(f"kubectl create namespace {ns}; helm install r {chart} -n {ns} --set auth.enabled=false --set networkPolicy.enabled=false")
    for _ in range(300):
        if json.loads(sh(f"kubectl -n {ns} get pod -o json"))["items"]: break
        time.sleep(1)
    spec = pod(ns)["spec"]; c = spec["containers"][0]; PORT = next(p["containerPort"] for p in c["ports"] if p["name"] == "http")
    print("image", c["image"], "| startup", c["startupProbe"], "| stop limit", spec["terminationGracePeriodSeconds"], flush=True)
    if until_ready(ns, 600) is None: raise SystemExit("never ready " + sh(f"kubectl -n {ns} describe pod | tail -40; kubectl -n {ns} logs {pod(ns)['metadata']['name']} --tail=40", False))
    ask(pod(ns)["status"]["podIP"], "/query", "CREATE TABLE t (id INT PRIMARY KEY, n INT, txt TEXT)"); load(ns, 0)
    # How much work are a recovery and a stop?
    g = cgroup(ns); before = used(g); sh(f"docker exec {NODE} pkill -9 -x red"); time.sleep(2); took = until_ready(ns, 900); work = max(.05, used(g) - before)
    print(f"recovery at full speed: ready after {took:.1f} s, {work:.2f} s of CPU, rows {count(ns)}", flush=True)
    load(ns, ROWS); g = cgroup(ns); before = used(g); sh(f"docker exec {NODE} pkill -9 -x red"); speed(g, work / 480 * 100); share(g); first = restarts(ns); t = time.monotonic()
    took = until_ready(ns, 1500, "/health/startup", stop_at=3); times = restarts(ns) - first
    print(f"SLOW START: " + (f"accepted after {took:.0f} s, " if took else f"NOT accepted in {time.monotonic() - t:.0f} s, ") + f"restart count grew by {times} (1 is the kill itself, it may be counted before)", flush=True)
    alone(g); speed(g, None); print(sh(f"kubectl -n {ns} get events --sort-by=.lastTimestamp | grep -iE 'probe|kill|back-off' | tail -8", False), flush=True)
    if until_ready(ns, 900) is None: raise SystemExit("not ready at full speed")
    print("rows after it:", count(ns), "expected", 2 * ROWS, flush=True)
    took = delete(ns, f"stop-{name}-full"); time.sleep(3); until_ready(ns, 900); print(f"stop at full speed: {took:.1f} s", flush=True)
    load(ns, 2 * ROWS); g = cgroup(ns); before = used(g); sh(f"docker exec {NODE} sh -c 'pkill -TERM -x red'"); time.sleep(20); work = max(.05, used(g) - before); until_ready(ns, 900)
    print(f"stop and start again: {work:.2f} s of CPU", flush=True)
    load(ns, 3 * ROWS); g = cgroup(ns); speed(g, work / 600 * 100); took = delete(ns, f"stop-{name}-slow")
    print(f"SLOW STOP: gone after {took:.0f} s; last lines of its log:\n" + sh(f"tail -4 stop-{name}-slow.log | cut -c1-300", False), flush=True)
    time.sleep(3); took = until_ready(ns, 900); print(f"next start: ready after {took:.1f} s, rows {count(ns)}, expected {4 * ROWS}", flush=True)
    sh(f"helm uninstall r -n {ns}; kubectl delete namespace {ns} --wait=true")
