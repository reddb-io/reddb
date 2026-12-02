"""Run with Python 3.10+ and a RedDB 1.46 red executable."""
import argparse
import contextlib
from html import escape
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import webbrowser
from http.server import ThreadingHTTPServer
from urllib.parse import urlencode
from urllib.error import URLError

from api import Handler, Problem, REST_PAGE_DEFAULTS, query, request


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def database(executable):
    with tempfile.TemporaryDirectory(prefix="reddb-rest-") as temp:
        root = Path(temp)
        password = secrets.token_urlsafe(32)
        secret = root / "bootstrap-password"
        secret.write_text(password, encoding="ascii")
        port = free_port()
        origin = f"http://127.0.0.1:{port}"
        args = [executable, "server", "--http", "--http-bind", f"127.0.0.1:{port}",
                "--path", str(root / "demo.rdb"), "--require-auth", "--vault", "true",
                "--bootstrap-preset", "production", "--bootstrap-admin", "demo_setup",
                "--bootstrap-admin-password-file", str(secret),
                "--bootstrap-cert-out", str(root / "unseal"), "--no-log-file"]
        # Isolate the demo from operator credentials and deployment presets.
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("RED_", "REDDB_"))}
        with (root / "startup.log").open("wb") as log:
            proc = subprocess.Popen(args, cwd=root, env=env, stdout=log, stderr=log,
                                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                until = time.monotonic() + 90
                while time.monotonic() < until:
                    if proc.poll() is not None:
                        raise RuntimeError(f"RedDB exited with code {proc.returncode}")
                    try:
                        _, reply = request(origin, "POST", "/auth/login",
                                           {"username": "demo_setup", "password": password})
                        break
                    except (URLError, TimeoutError):
                        time.sleep(0.15)
                else:
                    raise RuntimeError("RedDB startup timed out")
                yield origin, reply["token"], root
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


@contextlib.contextmanager
def counter_store(executable, *, disposable=False):
    origin = os.environ.get("REDDB_REST_COUNTER_ORIGIN")
    token = os.environ.get("REDDB_REST_COUNTER_TOKEN")
    if not disposable and (origin or token):
        if not (origin and token):
            raise ValueError("Set both REDDB_REST_COUNTER_ORIGIN and REDDB_REST_COUNTER_TOKEN")
        yield origin.rstrip("/"), token
        return
    # Application credentials have no identity in this private database.
    with database(executable) as (db, admin, _):
        query(db, admin, "CREATE KV rest_counters")
        name = "rest_meter"
        request(db, "POST", "/auth/users", {"username": name, "password": secrets.token_urlsafe(32),
                                            "role": "write"}, admin)
        rule = {"effect": "allow", "actions": ["select", "insert"], "resources": ["collection:rest_counters"]}
        request(db, "PUT", "/admin/policies/" + name,
                {"id": name, "version": 1, "statements": [rule]}, admin)
        request(db, "PUT", f"/admin/users/{name}/policies/{name}", {}, admin)
        _, key = request(db, "POST", "/auth/api-keys",
                         {"username": name, "role": "write", "name": "rest-counter"}, admin)
        yield db, key["key"]


def seed(db, admin, check=False):
    forms = [("site", "Site", "acme"), ("expo", "Expo", "orbit")]
    def sql(statement, *params):
        return query(db, admin, statement, *params)

    for key, value in REST_PAGE_DEFAULTS.items():
        sql(f"SET CONFIG rest.pagination.{key} = {value}")
    sql("SET CONFIG rest.rate_limit.max_requests = 0")
    sql("SET CONFIG rest.rate_limit.window_seconds = 60")
    definitions = {
        "forms": "id TEXT PRIMARY KEY, name TEXT, org TEXT",
        "leads": "id TEXT PRIMARY KEY, form_id TEXT, email EMAIL, status TEXT, org TEXT",
        "tags": "id TEXT PRIMARY KEY, label TEXT, org TEXT",
        "lead_tags": "lead_id TEXT NOT NULL, tag_id TEXT NOT NULL, org TEXT, UNIQUE (org, lead_id, tag_id)",
    }
    if check:
        # A schema-specific conflict for the HTTP test, independent of the REST contract.
        definitions["leads"] += ", UNIQUE (org, form_id, email)"
    for name, columns in definitions.items():
        sql(f"CREATE TABLE {name} ({columns})")
    for row in forms:
        sql("INSERT INTO forms (id,name,org) VALUES ($1,$2,$3)", *row)
    for key, form, status, org in [("L42", "site", "new", "acme"),
                                  ("L43", "site", "contacted", "acme"),
                                  ("L99", "expo", "new", "orbit")]:
        sql("INSERT INTO leads (id,form_id,email,status,org) VALUES ($1,$2,$3,$4,$5)",
            key, form, f"{key}@example.test", status, org)
    for tag, label, org in [("vip", "VIP", "acme"), ("partner", "Partner", "orbit")]:
        sql("INSERT INTO tags (id,label,org) VALUES ($1,$2,$3)", tag, label, org)
    sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES ('L42','vip','acme')")
    sql("INSERT INTO tags (id,label,org) VALUES ('web','Web','acme')")
    sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES ('L42','web','acme')")
    sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES ('L99','partner','orbit')")
    # These deliberately inconsistent links exercise RLS on both join hops.
    sql("INSERT INTO tags (id,label,org) VALUES ('internal','Internal','acme')")
    sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES ('L42','internal','orbit')")
    sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES ('L42','partner','acme')")
    if check:
        sql("INSERT INTO forms (id,name,org) VALUES ('empty','Empty','acme')")
        sql("INSERT INTO leads (id,form_id,org) VALUES ('Lhidden','site','orbit')")
        labels = [f"Z{i:02d}" for i in range(27)]
        sql("INSERT INTO tags (id,label,org) VALUES " +
            ",".join(f"('{label}','Example','orbit')" for label in labels))
        sql("INSERT INTO lead_tags (lead_id,tag_id,org) VALUES " +
            ",".join(f"('L99','{label}','orbit')" for label in labels))
    sql("CREATE DOCUMENT notes")
    sql('INSERT INTO notes DOCUMENT VALUES ({"lead_id":"L42","title":"Demo requested","org":"acme"})')
    # Same apparent application key on a document outside Acme exercises destination RLS.
    sql('INSERT INTO notes DOCUMENT VALUES ({"lead_id":"L42","title":"Orbit only","org":"orbit"})')
    for name in [*definitions, "notes"]:
        sql(f"ALTER TABLE {name} ENABLE TENANCY ON (org)")
    sql("CREATE TIMESERIES visits")
    sql("""INSERT INTO visits (metric,value,tags,timestamp) VALUES ('site',2,{"org":"acme"},101)""")
    sql("""INSERT INTO visits (metric,value,tags,timestamp) VALUES ('site',3,{"org":"acme"},101)""")
    sql("""INSERT INTO visits (metric,value,tags,timestamp) VALUES ('site',17,{"org":"orbit"},102)""")
    sql("ALTER TABLE visits ENABLE TENANCY ON (tags.org)")
    sql("CREATE KV settings")
    sql("INSERT INTO settings KV (key,value) VALUES ('language','pt-BR')")
    sql("CREATE QUEUE crm FANOUT")
    for tenant in ("acme", "orbit"):
        sql(f"CREATE QUEUE {tenant}__crm FANOUT")
        sql(f"QUEUE GROUP CREATE {tenant}__crm workers")
    sql("ALTER TABLE leads ENABLE EVENTS (INSERT) TO crm")

    def allow(actions, resources, scoped=True):
        rule = {"effect": "allow", "actions": actions, "resources": resources}
        if scoped:
            rule["condition"] = {"tenant_match": True}
        return rule

    policies = {
        "capture": [allow(["insert"], ["table:leads"])],
        "sales": [allow(["select"], ["table:" + name for name in [*definitions, "notes", "visits", "settings"]]),
                  allow(["update", "delete"], ["table:leads"])],
        "worker": [allow(["queue:read", "queue:ack"], ["queue:acme__crm"])],
    }
    users = [("acme", "capture"), ("acme", "sales"), ("orbit", "sales"), ("acme", "worker")]
    if check:
        policies["limited"] = [allow(["select"], ["table:leads", "table:tags"])]
        policies["remove"] = [allow(["delete"], ["table:leads"])]
        users.extend([("acme", "limited"), ("acme", "remove")])
    config_keys = ["config:red.config/rest.enabled", "config:red.config/rest.rate_limit.max_requests",
                   "config:red.config/rest.rate_limit.window_seconds"]
    config_keys.extend("config:red.config/rest.pagination." + key for key in REST_PAGE_DEFAULTS)
    for name, rules in policies.items():
        rules.append(allow(["config:read"], config_keys, scoped=False))
        request(db, "PUT", "/admin/policies/" + name,
                {"id": name, "version": 1, "statements": rules}, admin)
    sessions = {}
    for tenant, name in users:
        password = secrets.token_urlsafe(32)
        login = {"username": name, "tenant_id": tenant, "password": password}
        request(db, "POST", "/auth/users", {**login, "role": "write"}, admin)
        request(db, "PUT", f"/admin/users/{tenant}.{name}/policies/{name}", {}, admin)
        _, reply = request(db, "POST", "/auth/login", login)
        sessions[f"{tenant}.{name}"] = reply["token"]
    return sessions, {key: org for key, _, org in forms}


def main():
    parser = argparse.ArgumentParser(description="Local REST collections lab")
    parser.add_argument("--red", default="red", help="Path to the RedDB executable")
    parser.add_argument("--check", action="store_true", help="Run the HTTP scenarios and exit")
    parser.add_argument("--open", action="store_true", help="Open the local playground in a browser")
    parser.add_argument("--enable-rest", action="store_true", help="Enable REST on this disposable database")
    parser.add_argument("--port", type=int, default=0, help="Loopback playground port (default: auto)")
    args = parser.parse_args()
    exe = shutil.which(args.red)
    if not exe:
        parser.error("Provide a RedDB 1.46 executable with --red")
    print("Starting a disposable RedDB instance...", flush=True)
    exe = os.path.abspath(exe)
    with database(exe) as (db, admin, root), counter_store(exe, disposable=args.check) as meter:
        sessions, owners = seed(db, admin, check=args.check)
        with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
            server.db = db
            server.meter = meter
            server.form_owners = owners
            server.page = Path(__file__).with_name("playground.html").read_bytes()
            origin = f"http://127.0.0.1:{server.server_port}"
            if args.check:
                from checks import check
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    check(origin, sessions, db, admin, meter)
                finally:
                    server.shutdown()
                    thread.join()
            else:
                if args.enable_rest:
                    query(db, admin, "SET CONFIG rest.enabled = true")
                print(f"Native RedDB endpoint: {db}", flush=True)
                if not args.enable_rest:
                    print("Collections REST is off. Enable it with SET CONFIG rest.enabled = true.", flush=True)
                # The URL fragment stays in the browser. Only disposable, non-admin sessions.
                playground = f"{origin}/#{urlencode(sessions)}"
                launcher = root / "playground.html"
                launcher.write_text(
                    '<!doctype html><meta charset="utf-8"><title>RedDB</title>'
                    f'<meta http-equiv="refresh" content="0;url={escape(playground)}">'
                    f'<a href="{escape(playground)}">Open RedDB playground</a>', encoding="utf-8")
                print(f"Open the local playground:\n{launcher}", flush=True)
                if args.open:
                    webbrowser.open(playground)
                server.serve_forever()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
