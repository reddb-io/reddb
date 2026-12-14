"""Run with Python 3.10+ and the red executable built from this branch."""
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
import json
import time
import webbrowser
from urllib.parse import urlencode
from urllib.error import URLError

from api import  REST_PAGE_DEFAULTS, query, request


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.contextmanager
def database(executable, port=0, meter=None, directory=None):
    with (contextlib.nullcontext(directory) if directory else tempfile.TemporaryDirectory(prefix="reddb-rest-")) as temp:
        root = Path(temp)
        secret = root / "bootstrap-password"
        if not secret.exists():
            secret.write_text(secrets.token_urlsafe(32), encoding="ascii")
        password = secret.read_text(encoding="ascii")
        ui = root / "ui"
        ui.mkdir(exist_ok=True)
        shutil.copyfile(Path(__file__).with_name("playground.html"), ui / "index.html")
        port = port or free_port()
        origin = f"http://127.0.0.1:{port}"
        args = [executable, "server", "--ui", "--ui-dir", str(ui), "--http", "--http-bind", f"127.0.0.1:{port}",
                "--path", str(root / "demo.rdb"), "--require-auth", "--vault", "true",
                "--bootstrap-preset", "production", "--bootstrap-admin", "demo_setup",
                "--bootstrap-admin-password-file", str(secret),
                "--bootstrap-cert-out", str(root / "unseal"), "--no-log-file"]
        # Isolate the demo from operator credentials and deployment presets.
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("RED_", "REDDB_"))}
        if (root / "unseal").exists():
            env["REDDB_CERTIFICATE_FILE"] = str(root / "unseal")
        if meter:
            env["REDDB_REST_COUNTER_ORIGIN"], env["REDDB_REST_COUNTER_TOKEN"] = meter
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
                    except (URLError, ConnectionResetError, TimeoutError):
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


def publish(sql, check=False):
    # The public key and fields are application-owned. The bridge itself has no REST route.
    resources = {
        "forms": {"fields": ["id", "name"], "key": "id", "relations": {
            "leads": {"target": "leads", "local": "id", "foreign": "form_id"},
            "visits": {"target": "visits", "local": "id", "foreign": "metric"}}},
        "leads": {"fields": ["id", "form_id", "email", "status"], "key": "id",
                  "insert": ["form_id", "email"], "generate_key": True,
                  "visitor_insert": {"relation": "form", "open_field": "accepting", "deduplicate_by": "email"},
                  "update": ["status"], "delete": True, "relations": {
            "form": {"target": "forms", "local": "form_id", "foreign": "id", "one": True},
            "notes": {"target": "notes", "local": "id", "foreign": "lead_id"},
            "tags": {"target": "tags", "local": "id", "foreign": "id",
                     "via": ["lead_tags", "lead_id", "tag_id"]}}},
        "tags": {"fields": ["id", "label"], "key": "id", "relations": {
            "leads": {"target": "leads", "local": "id", "foreign": "id",
                      "via": ["lead_tags", "tag_id", "lead_id"]}}},
        "notes": {"fields": ["lead_id", "title"]},
        "visits": {"fields": ["metric", "timestamp_ns", "value"], "time": "timestamp_ns",
                   "nested_only": True},
        "settings": {"fields": ["key", "value"], "key": "key"},
        "crm": {"queue_group": "workers"},
        "reports": {"cache_namespace": "daily_reports"},
    }
    if check:
        resources["policy_probe"] = {"fields": ["id"], "key": "id"}
        resources["owned_notes"] = {"fields": ["id", "owner", "title", "org"], "key": "id",
                                   "insert": ["id", "owner", "title"], "update": ["owner", "title"],
                                   "delete": True}
    payload = json.dumps(resources, separators=(",", ":")).replace("'", "''")
    sql(f"SET CONFIG rest.resources = '{payload}'")


def seed(db, admin, check=False):
    forms = [("site", "Site", "acme"), ("expo", "Expo", "orbit")]
    def sql(statement, *params):
        return query(db, admin, statement, *params)

    publish(sql, check)
    for key, value in REST_PAGE_DEFAULTS.items():
        sql(f"SET CONFIG rest.pagination.{key} = {value}")
    sql("SET CONFIG rest.rate_limit.max_requests = 0")
    sql("SET CONFIG rest.rate_limit.window_seconds = 60")
    definitions = {
        "forms": "id TEXT PRIMARY KEY, name TEXT, org TEXT, accepting BOOLEAN DEFAULT=false",
        "leads": "id TEXT PRIMARY KEY, form_id TEXT NOT NULL, email EMAIL NOT NULL, status TEXT DEFAULT='new' CHECK (status IN ('new','contacted')), org TEXT",
        "tags": "id TEXT PRIMARY KEY, label TEXT, org TEXT",
        "lead_tags": "lead_id TEXT NOT NULL, tag_id TEXT NOT NULL, org TEXT, UNIQUE (org, lead_id, tag_id)",
    }
    # The two intake forms are fixed fixtures. Enforce their ownership in the
    # collection schema so engine writes through any transport see the same rule.
    allowed_forms = [(key, org) for key, _, org in forms]
    if check:
        allowed_forms.append(("retired", "orbit"))
    owners = " OR ".join(f"(form_id='{key}' AND org='{org}')" for key, org in allowed_forms)
    definitions["leads"] += f" NOT NULL CHECK ({owners})"
    definitions["leads"] += ", UNIQUE (org, form_id, email)"
    for name, columns in definitions.items():
        sql(f"CREATE TABLE {name} ({columns})")
    for row in forms:
        sql("INSERT INTO forms (id,name,org,accepting) VALUES ($1,$2,$3,true)", *row)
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
        sql("INSERT INTO leads (id,form_id,email,org) VALUES ('Lhidden','retired','old@example.test','orbit')")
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
        "reader": [allow(["select"], ["table:" + name for name in [*definitions, "notes", "visits", "settings"]])],
        "capture": [allow(["insert"], ["table:leads"])],
        "sales": [allow(["select"], ["table:" + name for name in [*definitions, "notes", "visits", "settings"]]),
                  allow(["update", "delete"], ["table:leads"])],
        "worker": [allow(["queue:read", "queue:ack"], ["queue:acme__crm"])],
    }
    policies["reader"].append(allow(["cache:read"], ["cache:daily_reports"]))
    policies["sales"].append(allow(["cache:read", "cache:write", "cache:invalidate"], ["cache:daily_reports"]))
    users = [("acme", "reader"), ("acme", "capture"), ("acme", "sales"), ("orbit", "sales"), ("acme", "worker")]
    if check:
        sql("CREATE TABLE policy_probe (id TEXT PRIMARY KEY)")
        sql("INSERT INTO policy_probe (id) VALUES ('reader'),('sales')")
        sql("ALTER TABLE policy_probe ENABLE ROW LEVEL SECURITY")
        sql("CREATE POLICY visible ON policy_probe FOR SELECT USING (id='sales')")
        policies["reader"].append(allow(["select"], ["table:policy_probe"]))
        policies["limited"] = [allow(["select"], ["table:leads", "table:tags"])]
        policies["maintainer"] = [allow(["select", "insert", "update", "delete"],
                                        ["table:tags", "table:forms", "table:lead_tags"])]
        policies["remove"] = [allow(["delete"], ["table:leads"])]
        users.extend([("acme", "limited"), ("acme", "remove"), ("acme", "maintainer")])
        sql("CREATE TABLE owned_notes (id TEXT PRIMARY KEY, owner TEXT, title TEXT, org TEXT) TENANT BY (org)")
        sql("CREATE POLICY own ON owned_notes USING (owner=CURRENT_USER())")
        for name in ("sales", "maintainer"):
            policies[name].append(allow(["select", "insert", "update", "delete"], ["table:owned_notes"]))
    for name, rules in policies.items():
        request(db, "PUT", "/admin/policies/" + name,
                {"id": name, "version": 1, "statements": rules}, admin)
    request(db, "PUT", "/admin/policies/public_capture",
            {"id": "public_capture", "version": 1,
             "statements": [allow(["insert"], ["table:leads"])]}, admin)
    request(db, "PUT", "/admin/groups/__rest_visitor__/policies/public_capture", {}, admin)
    sessions = {}
    for tenant, name in users:
        password = secrets.token_urlsafe(32)
        login = {"username": name, "tenant_id": tenant, "password": password}
        request(db, "POST", "/auth/users", {**login, "role": "read" if name in ("reader", "limited") else "write"}, admin)
        request(db, "PUT", f"/admin/users/{tenant}.{name}/policies/{name}", {}, admin)
        _, reply = request(db, "POST", "/auth/login", login)
        sessions[f"{tenant}.{name}"] = reply["token"]
    return sessions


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
        parser.error("Provide the red executable built from this branch with --red")
    print("Starting a disposable RedDB instance...", flush=True)
    exe = os.path.abspath(exe)
    meter = None
    if not args.check:
        origin = os.environ.get("REDDB_REST_COUNTER_ORIGIN")
        token = os.environ.get("REDDB_REST_COUNTER_TOKEN")
        if bool(origin) != bool(token):
            parser.error("Set both REDDB_REST_COUNTER_ORIGIN and REDDB_REST_COUNTER_TOKEN")
        if origin:
            meter = origin, token
    with database(exe, args.port, meter=meter) as (db, admin, root):
        sessions = seed(db, admin, check=args.check)
        if args.check:
            from checks import check, check_policy_restart, check_publications, check_shared_meter, check_visitor
            check(db, sessions, db, admin)
            check_visitor(db, sessions, admin)
            check_shared_meter(database, exe, db, admin)
            check_publications(db, sessions, admin, exe)
            check_policy_restart(database, seed, exe)
            return
        if args.enable_rest:
            query(db, admin, "SET CONFIG rest.enabled = true")
            query(db, admin, "SET CONFIG rest.cache.enabled = true")
        print(f"Native RedDB endpoint: {db}", flush=True)
        if not args.enable_rest:
            print("Collections REST is off. Enable it with SET CONFIG rest.enabled = true.", flush=True)
        playground = f"{db}/#{urlencode(sessions)}"
        launcher = root / "playground.html"
        launcher.write_text(
            '<!doctype html><meta charset="utf-8"><title>RedDB</title>'
            f'<meta http-equiv="refresh" content="0;url={escape(playground)}">'
            f'<a href="{escape(playground)}">Open RedDB playground</a>', encoding="utf-8")
        print(f"Open the local playground:\n{launcher}", flush=True)
        if args.open:
            webbrowser.open(playground)
        while True:
            time.sleep(60)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
