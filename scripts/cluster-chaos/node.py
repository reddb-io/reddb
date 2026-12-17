"""One private controller per disposable pod. Only its own RedDB child can be killed."""

import hashlib
import json
import os
import re
import secrets
import select
import shutil
import socket
import socketserver
import subprocess
import threading
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

config = json.loads(Path("config").read_bytes())
if config["cpus"]:
    os.sched_setaffinity(0, config["cpus"])
    assert os.sched_getaffinity(0) == set(config["cpus"])
node = int(config["name"][-1])
peers = ",".join(
    f"node-{i}=grpc=http://{ip}:55055;http=http://{ip}:5000;redwire={ip}:5050"
    for i, ip in enumerate(config["nodes"], 1)
)
digest = hashlib.sha256(Path("red").read_bytes()).hexdigest()
assert digest == config["sha"]
loads = {}
server = case = None
epoch = 0
streams = {}
blocked = set()
relay_lock = threading.Lock()


class ForwardGrpc(socketserver.BaseRequestHandler):
    def handle(self):
        peer = self.client_address[0]
        # Register atomically with the check so no connection escapes a cut.
        with relay_lock:
            if peer in blocked:
                return
            streams[self.request] = peer
        try:
            with socket.create_connection(("127.0.0.1", 55056)) as upstream:
                pair = [self.request, upstream]
                while True:
                    for source in select.select(pair, [], [])[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        (upstream if source is self.request else self.request).sendall(data)
        except OSError:
            pass
        finally:
            with relay_lock:
                del streams[self.request]


def grpc_reachable(ip):
    # The relay still accepts TCP during a split. Require the real server's
    # initial HTTP/2 SETTINGS frame in response to the client preface.
    try:
        with socket.create_connection((ip, 55055), timeout=1) as sock, sock.makefile("rb") as reader:
            sock.sendall(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + b"\x00\x00\x00\x04\x00\x00\x00\x00\x00")
            header = reader.read(9)
            if header[3:] != b"\x04\x00\x00\x00\x00\x00":
                return False
            size = int.from_bytes(header[:3], "big")
            return size <= 16384 and size % 6 == 0 and len(reader.read(size)) == size
    except OSError:
        return False


def launch(cluster):
    global server, epoch
    role = "cluster-member" if cluster else "standalone"
    path = Path(case) / "cluster" / "data.rdb"
    if cluster:
        path.parent.mkdir(exist_ok=True)
    else:
        # Reopen a copy. Leave every byte of the killed cluster intact for the
        # simultaneous reboot, even if standalone recovery publishes a checkpoint.
        audit = Path(case) / "audit"
        shutil.copytree(path.parent, audit)
        path = audit / path.name
    args = ["./red", "server", "--role", role, "--no-auth", "--workers", "2",
            "--path", str(path.absolute()), "--grpc-bind", "0.0.0.0:55055",
            "--http-bind", "0.0.0.0:5000", "--wire-bind", "0.0.0.0:5050"]
    env = dict(os.environ, RUST_LOG="info,reddb::replication::supervisor=debug",
               REDDB_REQUIRE_AUTH="false", REDDB_AUTH="false", REDDB_BOOTSTRAP_PRESET="simple",
               REDDB_VAULT="false")
    if case == "partition":
        args[args.index("--grpc-bind") + 1] = "127.0.0.1:55056"
        env["REDDB_GRPC_ADVERTISE_ADDR"] = f"http://{config['nodes'][node - 1]}:55055"
    if cluster:
        env.update(
            REDDB_TOPOLOGY="cluster", REDDB_CLUSTER_ID=case, REDDB_CLUSTER_REPLICATION_FACTOR="3",
            REDDB_CLUSTER_COMMIT_POLICY="quorum", REDDB_CLUSTER_RANGES_PER_COLLECTION="12",
            REDDB_CLUSTER_PEERS=peers, REDDB_NODE_ID=f"node-{node}",
            REDDB_CLUSTER_VOTERS="node-1,node-2,node-3",
            REDDB_SUPERVISOR_SHARED_SECRET=config["secret"],
            REDDB_CLUSTER_FAILURE_DOMAINS="node-1=a,node-2=b,node-3=c",
            REDDB_CLUSTER_FAILOVER_MS="1250", REDDB_SUPERVISOR_HEARTBEAT_MS="120",
            REDDB_SUPERVISOR_LEASE_WINDOW_MS="1100", REDDB_SUPERVISOR_LEASE_SAFETY_MARGIN_MS="800",
            REDDB_SUPERVISOR_ELECTION_TIMEOUT_MS="1300", REDDB_SUPERVISOR_ELECTION_JITTER_MS="300",
        )
    else:
        args.extend(["--storage-preset", "cluster"])
    epoch += 1
    with open(f"{case}/{epoch}-{role}.log", "ab") as log:
        server = subprocess.Popen(args, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
    return dict(epoch=epoch, pid=server.pid)


def command(action, params):
    global case, epoch
    candidate = params["case"]
    if action == "init":
        assert re.fullmatch(r"native|partition|(?:early|standard)-[0-9]+", candidate)
        assert not server or server.poll() is not None
        if case:
            # The host has already retrieved the previous case's evidence.
            shutil.rmtree(Path("/work") / case)
        if shutil.disk_usage("/work").free < 2**31:
            raise RuntimeError("less than 2 GiB free")
        Path(candidate).mkdir()
        case, epoch = candidate, 0
        if case == "partition":
            socketserver.ThreadingTCPServer.allow_reuse_address = True
            relay = socketserver.ThreadingTCPServer((config["nodes"][node - 1], 55055), ForwardGrpc)
            threading.Thread(target=relay.serve_forever, daemon=True).start()
        loads.clear()
        return dict(sha=digest, cpu=Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
                    affinity=sorted(os.sched_getaffinity(0)))
    assert candidate == case
    if case == "partition" and action in ("links", "isolate", "heal"):
        assert server.poll() is None and server.pid == params["pid"]
        if action == "links":
            return [i for i, ip in enumerate(config["nodes"], 1) if i != node and grpc_reachable(ip)]
        with relay_lock:
            blocked.clear()
            if action == "isolate":
                leader = params["leader"]
                blocked.update(ip for i, ip in enumerate(config["nodes"], 1)
                               if i != node and leader in (node, i))
                for stream, peer in streams.items():
                    if peer in blocked:
                        with suppress(OSError):
                            stream.shutdown(socket.SHUT_RDWR)
        return True
    if action in ("launch", "audit"):
        assert not server or server.poll() is not None
        return launch(action == "launch")
    if action == "kill":
        assert server.poll() is None and server.pid == params["pid"]
        server.kill()
        return dict(exit=server.wait(timeout=10), pid=server.pid)
    if action == "pressure":
        cycle = params["cycle"]
        assert cycle in (1, 2) and cycle not in loads and server.poll() is None
        load = subprocess.Popen(["./load"], stdout=subprocess.PIPE, text=True)
        loads[cycle] = load
        assert load.stdout.readline().strip() == "running"
        return dict(started=True)
    if action == "samples":
        result = {}
        for cycle, load in loads.items():
            assert load.wait(timeout=12) == 0
            duration, cores, periods, throttled = load.stdout.readline().split()
            result[cycle] = dict(duration=float(duration), cpu_pct=round(float(cores) * 50, 3),
                                 periods=int(periods), throttled=int(throttled))
        return result
    raise ValueError("unknown operation")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.client_address[0] != config["client"] or not secrets.compare_digest(
            self.headers.get("X-Lab", ""), config["secret"]
        ):
            self.send_error(403)
            return
        try:
            size = int(self.headers["Content-Length"])
            assert 0 < size < 512
            data = json.dumps(command(self.path[1:], json.loads(self.rfile.read(size)))).encode()
        except Exception as exc:
            self.send_error(409, str(exc)[:120])
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


HTTPServer((config["nodes"][node - 1], 8080), Handler).serve_forever()
