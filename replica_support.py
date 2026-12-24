# KIND=insert (default) or KIND=update (one of ROWS=10000 rows). RESTART=1: at the end, updates after a kill of the replica
# usage: replica_lag.py <red> <new work folder> [clients=8] [write seconds=60] [longest wait seconds=3600] [perf]
# A primary and one replica. <clients> connections write single rows over HTTP for a while, then stop.
# Every 10 seconds it prints what the replica has, both states and what each server used, until the replica
# has everything. At the end it compares every row.
import http.client, json, os, re, subprocess, sys, threading, time, urllib.error, urllib.request

RED, WORK = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
CLIENTS = int(sys.argv[3]) if len(sys.argv) > 3 else 8
SECONDS = float(sys.argv[4]) if len(sys.argv) > 4 else 60
LONGEST = float(sys.argv[5]) if len(sys.argv) > 5 else 3600
UPDATE = os.environ.get("KIND") == "update"
ROWS = int(os.environ.get("ROWS", "10000"))
PERF = "perf" in sys.argv[6:]
PRIMARY, REPLICA = 29700, 29710
TICK, HZ = 10, os.sysconf("SC_CLK_TCK")
os.makedirs(WORK)
env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_"))}
env["RED_BACKUP_ON_SHUTDOWN"] = "0"
procs = {}


def start(name, port, *extra):
    folder = os.path.join(WORK, name)
    os.makedirs(folder, exist_ok=True)
    log = open(folder + ".log", "ab")
    procs[name] = subprocess.Popen(
        (["strace","-D","-ff","-ttt","-yy","-s","1","-o",WORK+"/trace","-e","trace=write,pwrite64,writev,pwritev,pwritev2,fsync,fdatasync"] if name==os.environ["TRACE_TARGET"] else []) + [RED, "server", "--path", f"{folder}/data.rdb", "--http-bind", f"127.0.0.1:{port}", "--grpc-bind", f"127.0.0.1:{port + 1}", "--wire-bind", f"127.0.0.1:{port + 2}", *extra],
        stdout=log, stderr=subprocess.STDOUT, env=env, cwd=folder)
    for _ in range(3000):
        if procs[name].poll() is not None:
            sys.exit(f"{name} stopped:\n" + open(folder + ".log", errors="replace").read()[-2000:])
        if get(port, "/health")[0]:
            return
        time.sleep(0.2)
    sys.exit(f"{name}: no answer")


def get(port, path, wait=20):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=wait) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:
        return 0, repr(e)


def sql(port, text, wait=300):
    request = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps({"query": text}).encode(), {"content-type": "application/json"})
    try:
        return json.loads(urllib.request.urlopen(request, timeout=wait).read())
    except urllib.error.HTTPError as e:
        return {"error": f"{e.code} {e.read().decode()[:300]}"}
    except Exception as e:
        return {"error": repr(e)}


def one(port, text):
    answer = sql(port, text)
    try:
        return list(answer["result"]["records"][0]["values"].values())
    except (KeyError, IndexError):
        return [str(answer)[:200]]


def metrics(port):
    out = {}
    for line in get(port, "/metrics")[1].splitlines():
        found = re.match(r"(reddb_[a-z_]+)(\{[^}]*\})? ([-0-9.e+]+)$", line)
        if found:
            out[found[1]] = out.get(found[1], 0) + float(found[3])
    return out


def used(name):
    """CPU seconds, bytes given to the disk, and memory in MB."""
    pid = procs[name].pid
    try:
        fields = open(f"/proc/{pid}/stat").read().rsplit(") ", 1)[1].split()
        disk = int(re.search(r"^write_bytes: (\d+)", open(f"/proc/{pid}/io").read(), re.M)[1])
        memory = int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{pid}/status").read())[1]) // 1024
        return (int(fields[11]) + int(fields[12])) / HZ, disk, memory
    except (FileNotFoundError, TypeError):
        return 0.0, 0, 0


def threads(name):
    pid, out = procs[name].pid, {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            head, rest = open(f"/proc/{pid}/task/{tid}/stat").read().rsplit(") ", 1)
        except (FileNotFoundError, ProcessLookupError):
            continue
        fields = rest.split()
        label = head.split("(", 1)[1]
        out[label] = out.get(label, 0) + (int(fields[11]) + int(fields[12])) / HZ
    return out


def folder_size(name):
    total, parts = 0, {}
    base = os.path.join(WORK, name)
    for root, _, files in os.walk(base):
        for file in files:
            try:
                size = os.path.getsize(os.path.join(root, file))
            except OSError:
                continue
            total += size
            top = os.path.relpath(os.path.join(root, file), base).split(os.sep)[0]
            parts[top] = parts.get(top, 0) + size
    return total, ", ".join(f"{k} {v / 1e6:.0f} MB" for k, v in sorted(parts.items(), key=lambda x: -x[1])[:5])


