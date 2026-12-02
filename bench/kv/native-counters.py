"""Compare two Linux RedDB binaries and Redis with identical fixed-minute traffic."""

import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen
import uuid

SOURCE = Path(__file__).resolve().parent
REDIS_IMAGE = "redis:8.4.0-bookworm@sha256:c22af04bb576503bf16b3e34a1fd2fd82de0f765afd866d2e380145e0af30d78"


def run(*args, **options):
    return subprocess.run(args, text=True, check=True, **options)


def main(baseline, candidate, output):
    output.mkdir(exist_ok=True, parents=True)
    output = output.resolve()
    binaries = {"baseline": baseline.resolve(), "candidate": candidate.resolve()}
    cpus = sorted(os.sched_getaffinity(0))
    server_cpus = cpus[:max(1, min(4, len(cpus) - 1))]
    client_cpus = cpus[len(server_cpus):] or server_cpus
    cpu_list = lambda group: ",".join(map(str, group))
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        for file in ("rate-limit.mjs", "counter-crash.mjs"):
            shutil.copy(SOURCE / file, work)
        shutil.copytree(SOURCE / "phases", work / "phases")
        run("npm", "install", "--ignore-scripts", "--no-audit", "--no-fund", "--no-save",
            "@reddb-io/client@1.46.0", "redis@5.12.4", "undici@6.21.3", cwd=work)
        run("cc", "-O2", "-shared", "-fPIC", str(SOURCE / "phases/sync-count.c"),
            "-o", str(work / "probe.so"))
        run("docker", "pull", REDIS_IMAGE)
        os.chmod(work, 0o755)

        def cell(variant, workers, tokens, crash=False):
            redis = variant == "redis"
            engine = "redis" if redis else "reddb"
            label = f"{variant}-{workers}-{tokens}" + ("-inflight" if crash else "")
            print(f"Starting {label}", flush=True)
            with tempfile.TemporaryDirectory(dir=work) as data:
                data = Path(data)
                counter = data / "sync-count"
                counter.write_bytes(bytes(24))
                counter.chmod(0o666)
                container = "reddb-counter-" + uuid.uuid4().hex
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                url = f"{'redis' if redis else 'http'}://127.0.0.1:{port}"
                client = dict(os.environ, KV_BENCH_SYNC_COUNTER=str(counter),
                              KV_BENCH_WORKERS=str(workers))
                server = dict(os.environ, REDDB_BOOTSTRAP_PRESET="", REDDB_AUTH="false",
                              REDDB_REQUIRE_AUTH="false", REDDB_VAULT="false",
                              REDDB_WIRE_BIND_ADDR="", REDDB_GRPC_BIND_ADDR="",
                              REDDB_RUNTIME_RESULT_CACHE_ENABLED="false",
                              REDDB_DURABILITY_MODE="sync", REDDB_DURABILITY="sync",
                              REDDB_MEMORY_BUDGET=str(1 << 30), LD_PRELOAD=str(work / "probe.so"),
                              KV_BENCH_SYNC_COUNTER=str(counter))
                node = ["taskset", "-c", cpu_list(client_cpus), "node"]
                proc = None
                created = False
                with (output / (label + ".log")).open("w") as log:
                    def start():
                        nonlocal proc, created
                        if redis:
                            if created:
                                run("docker", "start", container, stdout=log)
                            else:
                                run("docker", "run", "-d", "--name", container,
                                    "--cpuset-cpus", cpu_list(server_cpus),
                                    "-p", f"127.0.0.1:{port}:6379",
                                    "-v", f"{work}/probe.so:/probe.so:ro",
                                    "-v", f"{counter}:/sync-count",
                                    "-e", "LD_PRELOAD=/probe.so", "-e", "KV_BENCH_SYNC_COUNTER=/sync-count",
                                    REDIS_IMAGE, "redis-server", "--save", "", "--appendonly", "yes",
                                    "--appendfsync", "always", "--io-threads", "4",
                                    "--maxmemory", "1gb", "--maxmemory-policy", "noeviction", stdout=log)
                                created = True
                        else:
                            proc = subprocess.Popen(["taskset", "-c", cpu_list(server_cpus),
                                binaries[variant], "server", "--http", "--http-bind",
                                f"127.0.0.1:{port}", "--path", str(data / "bench.rdb"),
                                "--workers", "4", "--http-max-handlers", "64", "--no-auth"],
                                env=server, stdout=log, stderr=log)
                        deadline = time.monotonic() + 90
                        while time.monotonic() < deadline:
                            if proc and proc.poll() is not None:
                                raise RuntimeError(f"{label}: RedDB exited {proc.returncode}")
                            try:
                                if redis:
                                    with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
                                        s.sendall(b"*1\r\n$4\r\nPING\r\n")
                                        if s.recv(64).startswith(b"+PONG"):
                                            return
                                else:
                                    with urlopen(url + "/health", timeout=2) as response:
                                        if response.status == 200:
                                            return
                            except OSError:
                                pass
                            time.sleep(.2)
                        raise RuntimeError(f"{label}: startup timed out")

                    def kill():
                        if redis:
                            run("docker", "kill", "--signal=KILL", container, stdout=log)
                            code = run("docker", "inspect", "-f", "{{.State.ExitCode}}",
                                       container, capture_output=True).stdout.strip()
                            assert code == "137"
                        else:
                            proc.kill()
                            assert proc.wait(30) == -signal.SIGKILL

                    def result(args, env):
                        return json.loads(run(*node, *args, cwd=work, env=env,
                                              stdout=subprocess.PIPE, timeout=3600).stdout)

                    try:
                        start()
                        if crash:
                            ledger = str(data / "flight.json")
                            with subprocess.Popen([*node, "counter-crash.mjs", "write", url, ledger],
                                                  cwd=work, env=client, stdout=subprocess.PIPE,
                                                  text=True) as writer:
                                assert writer.stdout.readline().strip() == "READY"
                                kill()
                                assert writer.wait(120) == 0
                            start()
                            row = {"inFlight": result(["counter-crash.mjs", "read", url, ledger], client)}
                        else:
                            ledger = data / "ledger.json"
                            profile = data / "sync.json"
                            client.update(KV_BENCH_RECOVERY_LEDGER=str(ledger))
                            sample = ["rate-limit.mjs", engine, url]
                            counts = [str(tokens), "46000", "1"]
                            row = result(sample + ["replay"] + counts, dict(client,
                                KV_BENCH_PROFILE=str(profile), KV_BENCH_SYNC_ONLY="1",
                                KV_BENCH_OBSERVE_503="1"))
                            kill()
                            start()
                            row["recovery"] = result(sample + ["recover"] + counts, client)
                            row["physicalSyncs"] = json.loads(profile.read_text())
                            row["recoveredCount"] = sum(entry["stored"] or 0 for entry in json.loads(ledger.read_text()))
                            assert row["recovery"]["acknowledged"] + row["errors"] == row["ops"]
                            assert row["physicalSyncs"]["failed"] == 0
                            if row["errors"] == 0:
                                assert row["allowed"] == 100 * tokens
                            if (data / "sync.json.unavailable.json").exists():
                                shutil.copy(data / "sync.json.unavailable.json", output / (label + "-errors.json"))
                        row.update(variant=variant, serverCpus=server_cpus, clientCpus=client_cpus)
                        with (output / "results.jsonl").open("a") as f:
                            print(json.dumps(row, separators=(",", ":")), file=f)
                        print(label, json.dumps(row), flush=True)
                    finally:
                        if proc and proc.poll() is None:
                            proc.kill()
                            proc.wait()
                        if created:
                            run("docker", "rm", "-f", "-v", container, stdout=log)

        for workers in (1, 32):
            for tokens in (1, 256):
                order = ("baseline", "redis", "candidate") if tokens == 1 else ("candidate", "redis", "baseline")
                for variant in order:
                    cell(variant, workers, tokens)
        for variant in binaries:
            cell(variant, 32, 1, crash=True)


if __name__ == "__main__":
    main(*(Path(arg) for arg in sys.argv[1:]))
