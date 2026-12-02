"""Run the durable rate limiter matrix with two Linux x86-64 RedDB binaries in Docker."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import subprocess
import time
import uuid

SOURCE = Path(__file__).resolve().parent
REDIS = "redis@sha256:c22af04bb576503bf16b3e34a1fd2fd82de0f765afd866d2e380145e0af30d78"
REDDB = "ghcr.io/reddb-io/reddb@sha256:f1e6a29a44d633132913691c974eb85a3f3697d9cbb2e410902326423559025d"


def docker(*args):
    return subprocess.run(["docker", *args], text=True, check=True, stdout=subprocess.PIPE).stdout.strip()


def run_matrix(baseline, candidate, output, ops, resume=False, repeat_contended=False):
    output.mkdir(parents=True, exist_ok=resume)
    prefix = "kv-incr-" + uuid.uuid4().hex[:12]
    net, probe, client = (prefix + suffix for suffix in ("-net", "-probe", "-client"))
    cores = int(docker("info", "--format", "{{.NCPU}}"))
    server_cores = min(4, max(1, cores - 1))
    server_set = ",".join(map(str, range(server_cores)))
    client_set = ",".join(map(str, range(server_cores, min(cores, server_cores + 2)))) or "0"
    manifest = dict(ops=ops, redImage=REDDB, redisImage=REDIS, serverCpuSet=server_set,
                    clientCpuSet=client_set, durability="wal_durable_grouped", redisFsync="always",
                    baselineSha256=hashlib.sha256(baseline.read_bytes()).hexdigest(),
                    candidateSha256=hashlib.sha256(candidate.read_bytes()).hexdigest())
    if repeat_contended:
        manifest["repeat"] = "RedDB, 32 clients, reverse engine order"
    manifest_file = output / "manifest.json"
    results = output / "results.jsonl"
    completed = set()
    if resume:
        if json.loads(manifest_file.read_text()) != manifest:
            raise ValueError("recorded binaries or test parameters differ")
        if results.exists():
            for line in results.read_text().splitlines():
                row = json.loads(line)
                completed.add((row["variant"], row["workers"], row["tokens"], "inFlight" in row))
    else:
        manifest_file.write_text(json.dumps(manifest, indent=2))
    with ExitStack() as cleanup:
        docker("network", "create", "--internal", net)
        cleanup.callback(docker, "network", "rm", net)
        docker("volume", "create", probe)
        cleanup.callback(docker, "volume", "rm", probe)
        docker("run", "-d", "--name", client, "--cpuset-cpus", client_set, "--memory", "1g",
               "-v", probe + ":/probe", "-w", "/bench", "node:22-bookworm", "sleep", "infinity")
        cleanup.callback(docker, "rm", "-fv", client)
        docker("exec", client, "npm", "install", "--ignore-scripts", "--no-audit", "--no-fund",
               "--no-save", "@reddb-io/client@1.46.0", "redis@5.12.4", "undici@6.21.3")
        docker("network", "connect", net, client)
        docker("network", "disconnect", "bridge", client)
        for script in ("phases", "rate-limit.mjs", "counter-crash.mjs"):
            docker("cp", str(SOURCE / script), client + ":/bench/")
        for variant, binary in (("baseline", baseline), ("candidate", candidate)):
            docker("cp", str(binary), client + ":/probe/" + variant)
            docker("exec", client, "chmod", "755", "/probe/" + variant)
        docker("exec", client, "cc", "-O2", "-shared", "-fPIC", "phases/sync-count.c", "-o", "/probe/count.so")
        docker("exec", client, "sh", "-ec", "truncate -s 24 /probe/count && chmod 666 /probe/count")

        def cell(variant, workers, tokens, crash=False):
            if (variant, workers, tokens, crash) in completed:
                return
            redis = variant == "redis"
            label = f"{variant}-{workers}-{tokens}" + ("-inflight" if crash else "")
            print("Starting", label, flush=True)
            server = prefix + "-server"
            args = ["run", "-d", "--name", server, "--network", net, "--network-alias", "db",
                    "--cpuset-cpus", server_set, "--memory", "2g", "--memory-swap", "2g",
                    "--log-opt", "max-size=5m", "-v", probe + ":/probe",
                    "-e", "LD_PRELOAD=/probe/count.so", "-e", "KV_BENCH_SYNC_COUNTER=/probe/count"]
            if redis:
                args += [REDIS, "redis-server", "--save", "", "--appendonly", "yes", "--appendfsync", "always",
                         "--io-threads", "4", "--maxmemory", "1gb", "--maxmemory-policy", "noeviction",
                         "--protected-mode", "no"]
            else:
                for setting in ("REDDB_AUTH=false", "REDDB_REQUIRE_AUTH=false", "REDDB_VAULT=false",
                                "REDDB_WIRE_BIND_ADDR=", "REDDB_GRPC_BIND_ADDR=", "REDDB_BOOTSTRAP_PRESET=",
                                "REDDB_MEMORY_BUDGET=1073741824", "REDDB_RUNTIME_RESULT_CACHE_ENABLED=false",
                                "REDDB_DURABILITY=wal_durable_grouped", "REDDB_DURABILITY_MODE=wal_durable_grouped"):
                    args += ["-e", setting]
                args += ["-v", "/data/red", "--entrypoint", "/probe/" + variant, REDDB,
                         "server", "--http", "--http-bind", "0.0.0.0:5000", "--path", "/data/red/bench.rdb",
                         "--workers", "4", "--http-max-handlers", "64", "--no-auth"]
            server_id = docker(*args)
            try:
                def ready():
                    for _ in range(100):
                        if docker("inspect", "-f", "{{.State.Running}}", server_id) != "true":
                            raise RuntimeError(label + ": server exited before readiness")
                        check = (["exec", server_id, "redis-cli", "ping"] if redis else
                                 ["exec", client, "node", "-e", "fetch('http://db:5000/health').then(r=>console.log(r.status)).catch(()=>{})"])
                        try:
                            response = docker(*check)
                        except subprocess.CalledProcessError:
                            response = ""
                        if response == ("PONG" if redis else "200"):
                            return
                        time.sleep(.25)
                    raise RuntimeError(label + ": startup timeout")

                def kill():
                    docker("kill", "--signal=KILL", server_id)
                    assert docker("inspect", "-f", "{{.State.ExitCode}}", server_id) == "137"

                ready()
                url = "redis://db:6379" if redis else "http://db:5000"
                if redis:
                    for key, value in (("appendonly", "yes"), ("appendfsync", "always")):
                        assert docker("exec", server_id, "redis-cli", "--raw", "CONFIG", "GET", key).splitlines() == [key, value]
                if crash:
                    cmd = ["exec", client, "node", "counter-crash.mjs"]
                    with subprocess.Popen(["docker", *cmd, "write", url, "/bench/flight.json"],
                                          stdout=subprocess.PIPE, text=True) as writer:
                        assert writer.stdout.readline().strip() == "READY"
                        kill()
                        assert writer.wait(120) == 0
                    docker("start", server_id)
                    ready()
                    row = {"inFlight": json.loads(docker(*cmd, "read", url, "/bench/flight.json"))}
                else:
                    dest = "/bench/" + label
                    client_env = ["-e", f"KV_BENCH_WORKERS={workers}", "-e", "KV_BENCH_RECOVERY_LEDGER=" + dest + ".ledger"]
                    driver = [client, "node", "rate-limit.mjs", "redis" if redis else "reddb", url]
                    counts = [str(tokens), str(ops), "2" if repeat_contended else "1"]
                    row = json.loads(docker("exec", *client_env, "-e", "KV_BENCH_PROFILE=" + dest + ".sync",
                            "-e", "KV_BENCH_SYNC_ONLY=1", "-e", "KV_BENCH_SYNC_COUNTER=/probe/count",
                            "-e", "KV_BENCH_OBSERVE_503=1", *driver, "replay", *counts))
                    kill()
                    docker("start", server_id)
                    ready()
                    row["recovery"] = json.loads(docker("exec", *client_env, *driver, "recover", *counts))
                    row["physicalSyncs"] = json.loads(docker("exec", client, "cat", dest + ".sync"))
                    ledger = json.loads(docker("exec", client, "cat", dest + ".ledger"))
                    row["recoveredCount"] = sum(entry["stored"] or 0 for entry in ledger)
                    assert row["recovery"]["acknowledged"] + row["errors"] == ops
                    assert row["physicalSyncs"]["failed"] == 0
                    if row["errors"]:
                        docker("cp", client + ":" + dest + ".sync.unavailable.json", str(output / (label + "-errors.json")))
                    else:
                        assert row["allowed"] == min(ops, 100 * tokens)
                    if ops == 46000 and workers == tokens == 1:
                        row["clock"] = json.loads(docker("exec", "-e", "KV_BENCH_WORKERS=1",
                            *driver, "clock", *counts))
                row.update(variant=variant, workers=workers, tokens=tokens)
                with results.open("a") as f:
                    print(json.dumps(row, separators=(",", ":")), file=f)
                print("Completed", label, json.dumps(row), flush=True)
            finally:
                with (output / (label + ".log")).open("w") as f:
                    subprocess.run(["docker", "logs", "--tail", "100", server_id], stdout=f, stderr=subprocess.STDOUT)
                docker("rm", "-fv", server_id)

        if repeat_contended:
            for tokens, order in ((1, ("candidate", "baseline")), (256, ("baseline", "candidate"))):
                for variant in order:
                    cell(variant, 32, tokens)
            return
        for workers in (32, 1):
            for tokens in (1, 256):
                order = ("baseline", "redis", "candidate") if tokens == 1 else ("candidate", "redis", "baseline")
                for variant in order:
                    cell(variant, workers, tokens)
        for variant in ("baseline", "candidate"):
            cell(variant, 32, 1, crash=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("baseline", "candidate", "output"):
        parser.add_argument(argument, type=Path)
    parser.add_argument("--ops", type=int, default=46000)
    parser.add_argument("--resume", action="store_true", help="skip completed cells with matching binaries and parameters")
    parser.add_argument("--repeat-contended", action="store_true", help="repeat the four concurrent RedDB cells in reverse engine order")
    args = parser.parse_args()
    run_matrix(args.baseline, args.candidate, args.output, args.ops, args.resume, args.repeat_contended)
