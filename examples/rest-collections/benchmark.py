"""Measure the native joined GET on a disposable, loopback RedDB instance."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import math
import multiprocessing
from pathlib import Path
import platform
import secrets
import time
from urllib.parse import urlsplit

from api import query, request
from demo import database, publish


PATH = "/rest/v1/leads/L42?include=form,tags"
TENANTS = 8
LEADS_PER_TENANT = 64


def provision(origin, admin):
    def sql(statement):
        query(origin, admin, statement)

    publish(sql)
    tables = {
        "forms": "id TEXT, name TEXT, org TEXT, UNIQUE (org,id)",
        "leads": "id TEXT, form_id TEXT, email EMAIL, status TEXT, org TEXT, UNIQUE (org,id)",
        "tags": "id TEXT, label TEXT, org TEXT, UNIQUE (org,id)",
        "lead_tags": "lead_id TEXT, tag_id TEXT, org TEXT, UNIQUE (org,lead_id,tag_id)",
    }
    for table, columns in tables.items():
        sql(f"CREATE TABLE {table} ({columns})")
    policy = {"id": "bench_read", "version": 1, "statements": [{
        "effect": "allow", "actions": ["select"], "resources": ["table:" + t for t in tables],
        "condition": {"tenant_match": True}}]}
    request(origin, "PUT", "/admin/policies/bench_read", policy, admin)
    sessions = []
    for n in range(TENANTS):
        org = f"bench{n:02}"
        tag = f"src{n:02}"
        sql(f"INSERT INTO forms (id,name,org) VALUES ('site','Form {org}','{org}')")
        sql(f"INSERT INTO tags (id,label,org) VALUES ('vip','VIP {org}','{org}'),"
            f"('{tag}','Source {org}','{org}')")
        leads = [f"('L{i}','site','l{i}@{org}.test','new','{org}')" for i in range(LEADS_PER_TENANT)]
        links = [f"('L{i}','{key}','{org}')" for i in range(LEADS_PER_TENANT) for key in ('vip', tag)]
        sql("INSERT INTO leads (id,form_id,email,status,org) VALUES " + ",".join(leads))
        sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES " + ",".join(links))
        login = {"username": "reader", "tenant_id": org, "password": secrets.token_urlsafe(32)}
        request(origin, "POST", "/auth/users", {**login, "role": "read"}, admin)
        request(origin, "PUT", f"/admin/users/{org}.reader/policies/bench_read", {}, admin)
        token = request(origin, "POST", "/auth/login", login)[1]["token"]
        expected = {"id": "L42", "form_id": "site", "email": f"l42@{org}.test", "status": "new",
                    "form": {"id": "site", "name": f"Form {org}"},
                    "tags": [{"id": tag, "label": f"Source {org}"}, {"id": "vip", "label": f"VIP {org}"}]}
        sessions.append(({"Authorization": "Bearer " + token}, expected))
    for table in tables:
        column = "lead_id" if table == "lead_tags" else "id"
        sql(f"CREATE INDEX bench_{table}_key ON {table} ({column}) USING HASH")
        sql(f"ALTER TABLE {table} ENABLE TENANCY ON (org)")
    sql("SET CONFIG rest.enabled = true")
    sql("SET CONFIG rest.rate_limit.max_requests = 0")
    return sessions


def warm(origin, sessions, enabled):
    conn = HTTPConnection(origin, timeout=15)
    verified = []
    try:
        for headers, expected in sessions:
            for _ in range(6):
                conn.request("GET", PATH, headers=headers)
                response = conn.getresponse()
                body = response.read()
                if response.status != 200 or json.loads(body) != expected:
                    raise RuntimeError(f"Incorrect tenant response during warm-up (HTTP {response.status})")
                if response.getheader("X-RedDB-Cache") == ("hit" if enabled else "bypass"):
                    break
            else:
                raise RuntimeError("Cache did not reach the requested state")
            verified.append((headers, body))
    finally:
        conn.close()
    return verified


def admission_limits(host, admin):
    conn = HTTPConnection(host, timeout=15)
    try:
        conn.request("GET", "/metrics", headers={"Authorization": "Bearer " + admin})
        response = conn.getresponse()
        lines = response.read().decode().splitlines()
        if response.status != 200:
            return {"metrics_http_status": response.status}
    finally:
        conn.close()
    names = {'http_handler_cap{transport="http"}', "reddb_execution_active_limit", "reddb_execution_queue_limit"}
    return {name: int(value) for line in lines if line and not line.startswith("#")
            for name, value in [line.rsplit(" ", 1)] if name in names}


def install_start_gate(barrier, clock):
    global start_gate, start_clock
    start_gate, start_clock = barrier, clock


def load_group(host, sessions, indices, clients, seconds):
    # Each generator process has its own interpreter. Concurrent clients use
    # independent persistent connections with one outstanding request each.
    cpu_start = time.process_time()

    def worker(index):
        conn = HTTPConnection(host, timeout=15)
        successes, errors, cache, by_tenant = [], Counter(), Counter(), Counter()
        try:
            conn.connect()
            start_gate.wait()
            start_gate.wait()
            deadline = start_clock.value + seconds * 1_000_000_000
            tenant = index % len(sessions)
            while time.perf_counter_ns() < deadline:
                headers, expected = sessions[tenant]
                before = time.perf_counter_ns()
                try:
                    conn.request("GET", PATH, headers=headers)
                    response = conn.getresponse()
                    body = response.read()
                    elapsed = time.perf_counter_ns() - before
                    if response.status != 200:
                        code = str(response.status)
                        try:
                            code += " " + json.loads(body).get("error_code", "")
                        except (ValueError, AttributeError):
                            pass
                        errors[code.strip()] += 1
                    elif body != expected:
                        raise RuntimeError(f"Incorrect payload for tenant {tenant}")
                    else:
                        successes.append(elapsed)
                        cache[response.getheader("X-RedDB-Cache", "missing")] += 1
                        by_tenant[tenant] += 1
                except (OSError, HTTPException) as err:
                    errors[type(err).__name__] += 1
                    conn.close()
                # Cover every tenant at low concurrency. At 8+ each worker
                # keeps its tenant and has at most one request outstanding.
                if clients < len(sessions):
                    tenant = (tenant + clients) % len(sessions)
            return successes, errors, cache, by_tenant, time.perf_counter_ns()
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=len(indices)) as pool:
        outcomes = list(pool.map(worker, indices))
    return outcomes, time.process_time() - cpu_start


def measure(host, sessions, clients, seconds):
    ctx = multiprocessing.get_context("spawn")
    gate, clock = ctx.Barrier(clients + 1, timeout=45), ctx.RawValue("q", 0)
    groups = min(4, clients)
    with ProcessPoolExecutor(groups, mp_context=ctx, initializer=install_start_gate,
                             initargs=(gate, clock)) as pool:
        workers = [pool.submit(load_group, host, sessions, range(i, clients, groups), clients, seconds)
                   for i in range(groups)]
        gate.wait()  # all connections established, generators ready
        started_unix_s = time.time()
        clock.value = time.perf_counter_ns()
        gate.wait()
        results = [w.result() for w in workers]
    outcomes = [row for group, _ in results for row in group]
    return {
        "started_unix_s": started_unix_s,
        "elapsed_s": (max(row[4] for row in outcomes) - clock.value) / 1e9,
        "client_cpu_s": sum(cpu for _, cpu in results),
        "latencies": [ns for row in outcomes for ns in row[0]],
        "errors": sum((row[1] for row in outcomes), Counter()),
        "cache": sum((row[2] for row in outcomes), Counter()),
        "per_tenant": sum((row[3] for row in outcomes), Counter()),
    }


def summarize(runs):
    latencies = sorted(ns for run in runs for ns in run["latencies"])
    elapsed = sum(run["elapsed_s"] for run in runs)
    return {
        "ok": len(latencies), "elapsed_s": round(elapsed, 3),
        "ok_rps": round(len(latencies) / elapsed, 2),
        "p95_ms": round(latencies[math.ceil(0.95 * len(latencies)) - 1] / 1e6, 3) if latencies else None,
        "client_cpu_cores": round(sum(r["client_cpu_s"] for r in runs) / elapsed, 3),
        **{k: dict(sum((r[k] for r in runs), Counter())) for k in ("errors", "cache", "per_tenant")},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", type=Path, required=True)
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 4, 8, 16, 24, 32])
    parser.add_argument("--seconds", type=int, default=10, help="Measured seconds per run")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.clients + [args.seconds, args.rounds]) < 1:
        parser.error("clients, seconds and rounds must be positive")
    exe = args.red.resolve(strict=True)
    digest = sha256()
    with exe.open("rb") as binary:
        for chunk in iter(lambda: binary.read(1024 * 1024), b""):
            digest.update(chunk)
    report = {"binary_sha256": digest.hexdigest(), "platform": platform.platform(),
              "python": platform.python_version(), "path": PATH,
              "tenants": TENANTS, "leads_per_tenant": LEADS_PER_TENANT, "seconds_per_run": args.seconds,
              "rounds": args.rounds, "concurrency": args.clients, "runs": [], "aggregate": []}
    groups = defaultdict(list)
    with database(str(exe)) as (origin, admin, _):
        sessions = provision(origin, admin)
        host = urlsplit(origin).netloc
        report["admission_limits"] = admission_limits(host, admin)
        for repeat in range(args.rounds):
            levels = args.clients if repeat % 2 == 0 else list(reversed(args.clients))
            for clients in levels:
                modes = [False, True] if (args.clients.index(clients) + repeat) % 2 == 0 else [True, False]
                for enabled in modes:
                    query(origin, admin, f"SET CONFIG rest.cache.enabled = {str(enabled).lower()}")
                    verified = warm(host, sessions, enabled)
                    run = measure(host, verified, clients, args.seconds)
                    if not enabled and set(run["cache"]) - {"bypass"}:
                        raise RuntimeError("Result reuse was active in the disabled-cache run")
                    groups[clients, enabled].append(run)
                    row = {"round": repeat + 1, "clients": clients, "enabled": enabled,
                           "started_unix_s": round(run["started_unix_s"], 3), **summarize([run])}
                    report["runs"].append(row)
                    print(json.dumps(row), flush=True)
        report["aggregate"] = [
            {"clients": c, "enabled": enabled, **summarize(groups[c, enabled])}
            for c in args.clients for enabled in (False, True)
        ]
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
