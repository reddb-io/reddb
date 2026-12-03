"""Measure public lead submissions on fresh, equally populated loopback databases."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
import hashlib
from http.client import HTTPConnection, HTTPException
import json
import math
from pathlib import Path
import platform
import re
import secrets
import subprocess
from threading import Barrier
import time
from urllib.parse import urlsplit
from urllib.request import Request

from api import LOCAL_HTTP, query, request
from benchmark import TENANTS, admission_limits
from demo import database, publish


PATH = "/rest/v1/leads"
QUOTA = 1_000_000


def address(mode, slot):
    prefix = "n" if mode == "new" else "d"
    return f"{prefix}{slot:06}@example.test"


def provision(origin, admin, count):
    def sql(statement):
        return query(origin, admin, statement)

    publish(sql)
    sql("CREATE TABLE forms (id TEXT PRIMARY KEY, name TEXT, org TEXT, accepting BOOLEAN)")
    sql("CREATE TABLE leads (id TEXT PRIMARY KEY, form_id TEXT NOT NULL, email EMAIL NOT NULL, "
        "status TEXT DEFAULT='new', org TEXT NOT NULL, UNIQUE (org,form_id,email))")
    readers = []
    sql("CREATE QUEUE crm FANOUT")
    for action, name in (("select", "bench_read"), ("insert", "bench_insert")):
        request(origin, "PUT", "/admin/policies/" + name, {"id": name, "version": 1, "statements": [{
            "effect": "allow", "actions": [action], "resources": ["table:leads"],
            "condition": {"tenant_match": True}}]}, admin)
    request(origin, "PUT", "/admin/groups/__rest_visitor__/policies/bench_insert", {}, admin)
    for tenant in range(TENANTS):
        org = f"org{tenant}"
        form = f"form{tenant}"
        sql(f"INSERT INTO forms (id,name,org,accepting) VALUES ('{form}','Lead form','{org}',true)")
        sql(f"CREATE QUEUE {org}__crm FANOUT")
        sql(f"QUEUE GROUP CREATE {org}__crm workers")
        for start in range(0, count // TENANTS, 64):
            rows = [f"('seed-{tenant}-{i}','{form}','{address('duplicate', i)}','{org}')"
                    for i in range(start, min(start + 64, count // TENANTS))]
            sql("INSERT INTO leads (id,form_id,email,org) VALUES " + ",".join(rows))
        login = {"username": "reader", "tenant_id": org, "password": secrets.token_urlsafe(24)}
        request(origin, "POST", "/auth/users", {**login, "role": "read"}, admin)
        request(origin, "PUT", f"/admin/users/{org}.reader/policies/bench_read", {}, admin)
        readers.append(request(origin, "POST", "/auth/login", login)[1]["token"])
    for table in ("forms", "leads"):
        sql(f"ALTER TABLE {table} ENABLE TENANCY ON (org)")
    sql("CREATE POLICY intake ON leads FOR INSERT TO visitor USING (org=CURRENT_TENANT())")
    sql("CREATE POLICY inspection ON leads FOR SELECT TO read USING (org=CURRENT_TENANT())")
    sql("ALTER TABLE leads ENABLE EVENTS (INSERT) TO crm")
    sql("SET CONFIG rest.enabled = true")
    for scope in ("visitor_per_ip", "visitor_per_publication"):
        sql(f"SET CONFIG rest.rate_limit.{scope} = {QUOTA}")
    with closing(HTTPConnection(urlsplit(origin).netloc, timeout=90)) as conn:
        for tenant in range(TENANTS):
            warm = json.dumps({"form_id": f"form{tenant}", "email": "warm@example.test"}).encode()
            for _ in range(2):
                conn.request("POST", PATH, warm, headers={"Content-Type": "application/json"})
                response = conn.getresponse()
                if response.read() != b"" or response.status != 201:
                    raise ValueError(f"Unexpected warm-up receipt (HTTP {response.status})")
    return readers


def inspect_rows(origin, readers):
    rows = {}
    for tenant, token in enumerate(readers):
        path = PATH + "?limit=250"
        while path:
            req = Request(origin + path, headers={"Authorization": "Bearer " + token})
            with LOCAL_HTTP.open(req, timeout=30) as response:
                page = json.load(response)
                link = response.headers.get("Link")
            for row in page:
                key = (tenant, row["email"])
                if row["form_id"] != f"form{tenant}" or key in rows:
                    raise ValueError("Unexpected tenant, form or duplicate row during inspection")
                rows[key] = row["id"]
            path = re.fullmatch(r'<(/rest/v1/[^>]+)>; rel="next"', link)[1] if link else None
    return rows


def measure(host, clients, count, mode):
    bodies = [json.dumps({"form_id": f"form{i % TENANTS}", "email": address(mode, i // TENANTS)},
                         separators=(",", ":")).encode() for i in range(count)]
    start = []
    gate = Barrier(clients, action=lambda: start.append(time.perf_counter_ns()), timeout=45)

    def worker(index):
        accepted, errors = [], Counter()
        conn = HTTPConnection(host, timeout=30)
        try:
            conn.connect()
            gate.wait()
            for i in range(index, count, clients):
                before = time.perf_counter_ns()
                try:
                    conn.request("POST", PATH, body=bodies[i], headers={"Content-Type": "application/json"})
                    response = conn.getresponse()
                    payload = response.read()
                    elapsed = time.perf_counter_ns() - before
                    if response.status == 201 and not payload:
                        accepted.append((i, elapsed))
                    elif response.status == 201:
                        raise ValueError("Public POST returned a nonempty receipt")
                    else:
                        errors[str(response.status)] += 1
                except (OSError, HTTPException) as err:
                    errors[type(err).__name__] += 1
                    conn.close()
            return accepted, errors, time.perf_counter_ns()
        finally:
            conn.close()

    cpu_start = time.process_time()
    with ThreadPoolExecutor(clients) as pool:
        results = list(pool.map(worker, range(clients)))
    return {"accepted": [pair for rows, _, _ in results for pair in rows],
            "errors": sum((errors for _, errors, _ in results), Counter()),
            "elapsed_s": (max(end for _, _, end in results) - start[0]) / 1e9,
            "client_cpu_s": time.process_time() - cpu_start}


def summarize(runs):
    latencies = sorted(ns for run in runs for _, ns in run["accepted"])
    elapsed = sum(run["elapsed_s"] for run in runs)
    return {"accepted": len(latencies), "seconds": round(elapsed, 4),
            "accepted_rps": round(len(latencies) / elapsed, 2),
            "p95_ms": round(latencies[math.ceil(.95 * len(latencies)) - 1] / 1e6, 3) if latencies else None,
            "errors": dict(sum((r["errors"] for r in runs), Counter())),
            "client_cpu_cores": round(sum(r["client_cpu_s"] for r in runs) / elapsed, 2)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--red", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--clients", nargs="+", type=int, default=[1, 8, 16])
    parser.add_argument("--requests", type=int, default=1024)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if (args.requests < TENANTS or args.requests % TENANTS or min(args.clients) < 1
            or max(args.clients) > args.requests or args.rounds < 1):
        parser.error("use a positive multiple of eight requests and valid clients and rounds")
    exe = args.red.resolve(strict=True)
    report = {"started_utc": datetime.now(timezone.utc).isoformat(),
              "version": subprocess.check_output([str(exe), "--version"], text=True).strip(),
              "binary_sha256": hashlib.sha256(exe.read_bytes()).hexdigest(), "platform": platform.platform(),
              "tenants": TENANTS, "path": PATH, "requests_per_run": args.requests,
              "visitor_quota_per_ip_and_publication": QUOTA, "rounds": args.rounds,
              "insert_events": True, "runs": [], "aggregate": []}
    groups = defaultdict(list)
    for repeat in range(args.rounds):
        for clients in (args.clients if repeat % 2 == 0 else args.clients[::-1]):
            modes = ("new", "duplicate")
            if (repeat + args.clients.index(clients)) % 2:
                modes = modes[::-1]
            for mode in modes:
                with database(str(exe)) as (origin, admin, _):
                    readers = provision(origin, admin, args.requests)
                    host = urlsplit(origin).netloc
                    if not report["runs"]:
                        report["admission_limits"] = admission_limits(host, admin)
                    before = inspect_rows(origin, readers)
                    for i in range(args.requests):
                        slot, tenant = divmod(i, TENANTS)
                        if before.get((tenant, address("duplicate", slot))) != f"seed-{tenant}-{slot}":
                            raise ValueError("Missing seeded address")
                    if len(before) != args.requests + TENANTS:
                        raise ValueError("Unexpected fixture cardinality")
                    run = measure(host, clients, args.requests, mode)
                    after = inspect_rows(origin, readers)
                    additions = {(i % TENANTS, address("new", i // TENANTS)) for i, _ in run["accepted"]
                                 if mode == "new"}
                    if (after.keys() - before.keys() != additions or
                            any(after.get(k) != v for k, v in before.items())):
                        raise ValueError("Persisted leads do not match successful receipts by tenant")
                    if not run["accepted"]:
                        raise ValueError(f"No successful requests: {run['errors']}")
                    groups[clients, mode].append(run)
                    row = {"round": repeat + 1, "clients": clients, "mode": mode,
                           "persisted_additions": len(additions),
                           "accepted_per_tenant": dict(sorted(Counter(i % TENANTS for i, _ in run["accepted"]).items())),
                           **summarize([run])}
                    report["runs"].append(row)
                    report["aggregate"] = [{"clients": c, "mode": m, **summarize(runs)}
                                           for (c, m), runs in groups.items()]
                    checkpoint = args.output.with_suffix(args.output.suffix + ".tmp")
                    checkpoint.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                    checkpoint.replace(args.output)
                    print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
