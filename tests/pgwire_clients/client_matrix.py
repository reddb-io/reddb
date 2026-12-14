"""Compare real psql clients and extended-query traces on disposable servers."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
from pathlib import Path
import re
import subprocess
from textwrap import dedent
import time

from psql_cases import CASES

IMAGES = {
    "17.12": "postgres:17.12-trixie@sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9",
    "18.7": "postgres:18.7-trixie@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328",
    "19.0": "postgres:19.0-trixie@sha256:4ea94de574c17f0372722806c949757050fbb1cd7648410fe45d6bba275cc00e",
}
PYTHON = "python@sha256:c5ba3deef00c7758561a0f03c26f44f10589263d40e732b8748e0d1f38f6dd89"
DSN = "postgres://reddb@127.0.0.1:15432/reddb?sslmode=disable&connect_timeout=3"
HERE = Path(__file__).resolve().parent
SQLSTATE = re.compile(r"^ERROR:\s+([0-9A-Z]{5}):", re.MULTILINE)


def docker(*args, **options):
    return subprocess.run(
        ["docker", *args], capture_output=True, encoding="utf-8", **options
    )


@contextmanager
def database(image, red=None):
    common = ["run", "-d", "--network", "none"]
    if red:
        args = [
            "--tmpfs", "/data", "-w", "/data",
            "--mount", f"type=bind,src={red},dst=/red,readonly",
            "--entrypoint", "/red", image, "server",
            "--path", "/data/test.rdb", "--no-auth", "--no-log-file",
            "--pg-bind", "127.0.0.1:15432", "--http-bind", "127.0.0.1:0",
            "--wire-bind", "127.0.0.1:0", "--grpc-bind", "127.0.0.1:0",
        ]
    else:
        args = [
            "--tmpfs", "/var/lib/postgresql",
            "-e", "PGDATA=/var/lib/postgresql/test",
            "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_USER=reddb",
            "-e", "POSTGRES_DB=reddb", image,
            "-p", "15432", "-c", "listen_addresses=127.0.0.1",
        ]
    result = docker(*common, *args, timeout=180)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    container = result.stdout.strip()
    try:
        # The official image's temporary initialization server uses a Unix socket.
        for _ in range(60):
            ready = docker("exec", container, "pg_isready", "-d", DSN, timeout=5)
            if ready.returncode == 0:
                break
            time.sleep(0.5)
        else:
            logs = docker("logs", "--tail", "10", container, timeout=5)
            raise RuntimeError(f"database did not accept TCP connections: {logs.stderr}")
        yield container
    finally:
        docker("rm", "-fv", container, timeout=20)


def sql_observation(container, sql):
    try:
        reply = docker(
            "exec", "-i", "-e", "PGCLIENTENCODING=UTF8", "-e", "PGTZ=UTC",
            container, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
            "-v", "VERBOSITY=verbose", "-P", "null=<null>", "-d", DSN,
            input=dedent(sql).strip() + "\n", timeout=20,
        )
    except subprocess.TimeoutExpired:
        return {"status": "timeout", "output": ""}
    state = SQLSTATE.search(reply.stderr)
    if reply.returncode == 0:
        status = "ok"
    elif state:
        status = state[1]
    elif 'unexpected field count in "D" message' in reply.stderr.splitlines():
        status = "protocol_error"
    else:
        status = "client_error"
    output = re.sub(r"(?m)(received from server process with PID )\d+\.$", r"\1<PID>.", reply.stdout)
    observation = {"status": status, "output": output.rstrip("\r\n")}
    if reply.returncode:
        observation["error"] = reply.stderr.strip()
    return observation


def observations(image, red=None):
    with database(image, red) as container:
        sql = {name: sql_observation(container, statement) for name, statement, *_ in CASES}
        try:
            trace = docker(
                "run", "--rm", "--network", f"container:{container}",
                "--mount", f"type=bind,src={HERE / 'extended_trace.py'},dst=/trace.py,readonly",
                PYTHON, "python", "/trace.py", timeout=90,
            )
            if trace.returncode == 0:
                return sql, json.loads(trace.stdout)
            return sql, {"connection": trace.stderr.strip() or "trace client exited with an error"}
        except subprocess.TimeoutExpired:
            return sql, {"connection": "trace timed out"}


def compare(version, image, red):
    control_sql, control_trace = observations(image)
    red_sql, red_trace = observations(image, red)
    results = []
    for name, _, *expected_state in CASES:
        control = control_sql[name]
        status = expected_state[0] if expected_state else "ok"
        candidate = red_sql[name]
        matches = all(candidate[field] == control[field] for field in ("status", "output"))
        results.append({
            "client": f"psql {version}",
            "case": name,
            "result": ("control_failed" if control["status"] != status else
                       "match" if matches else "different"),
            "postgresql": control,
            "reddb": candidate,
        })
    for name in list(dict.fromkeys([*control_trace, *red_trace])):
        control = control_trace.get(name)
        candidate = red_trace.get(name)
        results.append({
            "client": f"protocol 3.0 vs PostgreSQL {version}",
            "case": name,
            "result": ("control_failed" if name == "connection" and control else
                       "match" if control == candidate else "different"),
            "postgresql": control,
            "reddb": candidate,
        })
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", required=True, type=Path, help="Linux red executable")
    parser.add_argument("--json", type=Path, help="write observations to this report")
    args = parser.parse_args()
    red = args.red.resolve(strict=True)
    if not red.is_file():
        parser.error("--red must point to an executable file")

    results = []
    with ThreadPoolExecutor(max_workers=len(IMAGES)) as workers:
        jobs = {version: workers.submit(compare, version, image, red)
                for version, image in IMAGES.items()}
        for version, job in jobs.items():
            try:
                results.extend(job.result())
            except (RuntimeError, subprocess.TimeoutExpired, ValueError) as exc:
                results.append({
                    "client": f"psql {version}", "case": "environment",
                    "result": "environment_failed", "error": str(exc),
                })

    for case in results:
        print(f"{case['result']:18} {case['client']:34} {case['case']}")
        if case["result"] != "match":
            print(f"  PostgreSQL {case.get('postgresql')!r}")
            print(f"  RedDB      {case.get('reddb', case.get('error'))!r}")
    passed = sum(case["result"] == "match" for case in results)
    print(f"{passed}/{len(results)} client and protocol comparisons matched")
    if args.json:
        args.json.write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
