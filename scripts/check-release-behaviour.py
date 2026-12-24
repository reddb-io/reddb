#!/usr/bin/env python3
"""Run small behaviour checks against one finished `red` program.

  check-release-behaviour.py --binary path/to/red [--only text] [--json results.json]

Each check has its own data and prints the statements, the answers and one of three results:
  still there   the answer is wrong
  repaired      the answer is right
  can't tell    the check could not decide; read the answer
Run it on two versions to compare them: a check that was "repaired" must stay so.
The program must already exist. Nothing is built, and only servers started here are stopped.
"""
import argparse
import concurrent.futures
import http.client
import importlib.util
import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

STILL, REPAIRED, UNKNOWN = "still there", "repaired", "can't tell"
CHECKS, BINARY, OLD, ROOT = [], None, None, None
PASSWORD = "made-up-password-1"


def check(title):
    def add(function):
        CHECKS.append((title, function))
        return function
    return add


class Refused(Exception):
    pass


def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    for s in sockets:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def clean_env(extra=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RED_", "REDDB_", "RUST_LOG"))}
    env.update(extra or {})
    return env


class Server:
    """One server in a folder of its own. `notes` keeps what the running check did."""

    def __init__(self, *options, env=None, folder=None, binary=None):
        self.folder = pathlib.Path(folder or tempfile.mkdtemp(dir=ROOT))
        self.binary = binary or BINARY
        self.options, self.env, self.notes, self.token, self.process = options, env or {}, [], None, None
        self.start()

    def start(self):
        self.http, self.grpc, self.wire, self.pg = free_ports(4)
        self.log = self.folder / "server.log"
        with open(self.log, "ab") as log:
            self.process = subprocess.Popen(
                [self.binary, "server", "--path", str(self.folder / "data.rdb"),
                 "--http-bind", f"127.0.0.1:{self.http}", "--grpc-bind", f"127.0.0.1:{self.grpc}",
                 "--wire-bind", f"127.0.0.1:{self.wire}", "--pg-bind", f"127.0.0.1:{self.pg}", *self.options],
                cwd=self.folder, env=clean_env(self.env), stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        end = time.monotonic() + 60
        while time.monotonic() < end:
            if self.process.poll() is not None:
                raise RuntimeError(f"the server stopped at the start: {self.log.read_text(errors='replace')[-500:]}")
            try:
                if self.send("GET", "/health/live", quiet=True)[0]:
                    return self
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("the server did not answer in 60 seconds")

    def stop(self, kill=False):
        if self.process and self.process.poll() is None:
            self.process.kill() if kill else self.process.terminate()
            try:
                self.process.wait(30)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(30)

    def restart(self, kill=False, options=None, env=None, binary=None):
        self.stop(kill)
        self.options = self.options if options is None else options
        self.env = self.env if env is None else env
        self.binary = binary or self.binary
        self.notes.append("-- " + ("kill" if kill else "stop") + " and start")
        return self.start()

    def send(self, method, path, body=None, token=None, timeout=60, quiet=False):
        connection = http.client.HTTPConnection("127.0.0.1", self.http, timeout=timeout)
        headers = {"content-type": "application/json"}
        if token or self.token:
            headers["authorization"] = "Bearer " + (token or self.token)
        try:
            connection.request(method, path, None if body is None else json.dumps(body), headers)
            reply = connection.getresponse()
            text = reply.read().decode(errors="replace")
        finally:
            connection.close()
        if not quiet:
            shown = "" if body is None else " " + json.dumps(body, ensure_ascii=False)
            self.note(f"{method} {path}{shown}", f"{reply.status} {text}")
        return reply.status, text

    def note(self, what, answer):
        cut = lambda s, n: s if len(s) <= n else s[:n] + f"… ({len(s)} characters)"
        self.notes.append(f"{cut(what, 500)}\n      → {cut(' '.join(str(answer).split()), 400)}")

    def sql(self, text, params=None, token=None, timeout=60, quiet=False):
        """Rows as dictionaries. An error answer is raised as Refused."""
        body = {"query": text} if params is None else {"query": text, "params": params}
        status, answer = self.send("POST", "/query", body, token, timeout, quiet=True)
        shown = text if params is None else f"{text}  params {json.dumps(params)}"
        try:
            reply = json.loads(answer)
        except ValueError:
            reply = {"ok": False, "error": answer}
        if status != 200 or not reply.get("ok", True) or reply.get("error"):
            error = reply.get("error")
            error = error.get("message", error) if isinstance(error, dict) else error
            self.note(shown, f"{status} {error}")
            raise Refused(f"{status} {error}")
        rows = [r.get("values", r) for r in (reply.get("result") or {}).get("records", [])]
        if not quiet:
            self.note(shown, json.dumps(rows, ensure_ascii=False) if rows else f"ok, affected {reply.get('affected_rows')}, no rows")
        return rows

    def make(self, *statements):
        for statement in statements:
            self.sql(statement, quiet=True)
            self.notes.append(statement if len(statement) < 500 else statement[:500] + "…")

    def attempt(self, text, **options):
        try:
            return self.sql(text, **options)
        except Refused as error:
            return str(error)

    def psql(self, *statements, user=None):
        """All statements in one PostgreSQL session."""
        command = ["psql", "-X", "-A", "-t", "-v", "ON_ERROR_STOP=0", "-h", "127.0.0.1", "-p", str(self.pg),
                   "-U", user or "reddb", "-d", "reddb"]
        for statement in statements:
            command += ["-c", statement]
        done = subprocess.run(command, capture_output=True, text=True, timeout=90,
                              env=clean_env({"PGPASSWORD": PASSWORD, "PGSSLMODE": "disable", "PGCONNECT_TIMEOUT": "10"}))
        answer = (done.stdout + done.stderr).strip()
        self.note("one session: " + "; ".join(statements), answer)
        return answer

    def rows(self, table, count, make, size=2000, token=None):
        """Bulk load. `make(i)` returns the fields of row i, from 1."""
        for first in range(1, count + 1, size):
            items = [{"fields": make(i)} for i in range(first, min(first + size, count + 1))]
            status, text = self.send("POST", f"/collections/{table}/bulk/rows", {"items": items}, token, quiet=True)
            if status not in (200, 201):
                raise RuntimeError(f"bulk load: {status} {text[:200]}")
        self.notes.append(f"-- {count} rows loaded into {table} with /bulk/rows")


def red(*arguments, env=None, folder=None, stdin=None, timeout=60):
    done = subprocess.run([BINARY, *arguments], capture_output=True, text=True, timeout=timeout, input=stdin or "",
                          env=clean_env(env), cwd=folder or tempfile.mkdtemp(dir=ROOT))
    return done.returncode, (done.stdout + done.stderr).strip()


def judge(answer, right, wrong=None):
    if answer == right:
        return REPAIRED
    if isinstance(answer, str) and answer[:3].isdigit() and wrong is None:
        return UNKNOWN
    if wrong is None or answer == wrong:
        return STILL
    return UNKNOWN


def column(rows, name):
    return rows if isinstance(rows, str) else [r.get(name) for r in rows]


def number(value):
    if isinstance(value, dict) and len(value) == 1:
        value = next(iter(value.values()))
    try:
        return int(value)
    except (TypeError, ValueError):
        return value


def is_error(answer):
    return isinstance(answer, str) and answer[:3].isdigit()


# --------------------------------------------------------------------------- wrong or lost data

@check("ROLLBACK and tree commands")
def _(s):
    bad, ran = [], 0
    commands = {"insert": "TREE INSERT INTO {g}.org PARENT {root} LABEL squad", "delete": "TREE DELETE {g}.org NODE {child}",
                "move": "TREE MOVE {g}.org NODE {child} TO PARENT {root} POSITION FIRST",
                "rebalance": "TREE REBALANCE {g}.org", "drop": "DROP TREE org IN {g}"}
    for name, command in commands.items():
        g = "tree_" + name
        s.make(f"CREATE GRAPH {g}")
        root = re.search(r'root_id\D*(\d+)', json.dumps(s.sql(f"CREATE TREE org IN {g} ROOT LABEL company MAX_CHILDREN 4")))[1]
        s.sql(f"TREE INSERT INTO {g}.org PARENT {root} LABEL wing")
        child = re.search(r'node_id\D*(\d+)', json.dumps(s.sql(f"TREE INSERT INTO {g}.org PARENT {root} LABEL team")))[1]
        state = lambda: (sorted(column(s.sql(f"SELECT label FROM {g}"), "label")), s.attempt(f"TREE VALIDATE {g}.org"))
        before = state()
        answer = s.psql("BEGIN", command.format(g=g, root=root, child=child), "ROLLBACK")
        after = state()
        ran += 1
        if before != after:
            bad.append(name)
        elif "ERROR" in answer:
            s.notes.append(f"-- {name}: refused inside the transaction, nothing changed")
    return (STILL, "changed after ROLLBACK: " + ", ".join(bad)) if bad else (REPAIRED, f"{ran} commands, all as before")


@check("Column names after a WITH name")
def _(s):
    s.make("CREATE TABLE wa (id INTEGER)", "CREATE TABLE wb (n INTEGER)", "INSERT INTO wa (id) VALUES (1), (2)")
    read = column(s.attempt("WITH q (x) AS (SELECT id FROM wa) SELECT x FROM q ORDER BY x"), "x")
    s.attempt("WITH q (x) AS (SELECT id FROM wa) INSERT INTO wb (n) SELECT x FROM q")
    stored = column(s.attempt("SELECT n FROM wb ORDER BY n"), "n")
    return judge([read, stored], [[1, 2], [1, 2]])


@check("Field inside an object in ORDER BY with LIMIT")
def _(s):
    s.make("CREATE DOCUMENT od")
    for i, n in ((1, 30), (2, 10), (3, 20), (4, 50), (5, 40)):
        s.make("INSERT INTO od DOCUMENT VALUES (%s)" % json.dumps({"id": i, "n": [0, 11, 7, 8, 5, 9][i], "deep": {"n": n}}))
    answer = [column(s.attempt(f"SELECT id FROM od ORDER BY {f}"), "id") for f in
              ("deep.n ASC LIMIT 1", "deep.n DESC LIMIT 1", "deep.n ASC", "od.body.deep.n ASC")]
    return judge(answer, [[2], [4], [2, 3, 1, 5, 4], [2, 3, 1, 5, 4]])


@check("JOIN and a column that the INSERT left out")
def _(s):
    s.make("CREATE TABLE jo (id INTEGER, note TEXT, email TEXT)", "CREATE TABLE jp (id INTEGER, email TEXT)",
           "INSERT INTO jp (id, email) VALUES (1,'p1'),(2,'p2'),(3,'p3'),(5,'p5')",
           "INSERT INTO jo (id, note) VALUES (2,'x'),(3,'x')", "INSERT INTO jo (id, note) VALUES (5,'x')",
           "INSERT INTO jo (id, note, email) VALUES (1,'x','h1')",
           "CREATE TABLE ja (id INTEGER, note TEXT)", "INSERT INTO ja (id, note) VALUES (2,'x'),(3,'x')",
           "ALTER TABLE ja ADD COLUMN email TEXT")
    plain = s.sql("SELECT o.id AS id, o.email AS mail FROM jo o JOIN jp p ON o.id = p.id ORDER BY o.id")
    added = s.sql("SELECT o.id AS id, o.email AS mail FROM ja o JOIN jp p ON o.id = p.id ORDER BY o.id")
    empty = s.sql("SELECT o.id AS id FROM jo o JOIN jp p ON o.id = p.id WHERE o.email IS NULL ORDER BY o.id")
    return judge([column(plain, "mail"), column(added, "mail"), column(empty, "id")],
                 [["h1", None, None, None], [None, None], [2, 3, 5]])


@check("Calculation with an alias that is also a field name")
def _(s):
    s.make("CREATE DOCUMENT ca", 'INSERT INTO ca DOCUMENT VALUES ({"id": 1, "a": "x", "info": {"n": -7}})')
    control = column(s.sql("SELECT ABS(z.info.n) AS v FROM ca z"), "v")
    return judge([control, column(s.attempt("SELECT ABS(a.info.n) AS v FROM ca a"), "v")], [[7], [7]], [[7], [None]])


@check("INSERT … KV on an existing key")
def _(s):
    s.make("CREATE KV ik")
    s.attempt("INSERT INTO ik KV (key, value) VALUES ('a', 1)")
    s.attempt("INSERT INTO ik KV (key, value) VALUES ('a', 2)")
    rows = s.sql("SELECT key, value FROM ik")
    return (REPAIRED if len(rows) == 1 else STILL), f"{len(rows)} rows with the key"


@check("JSON parameter 2.0 over HTTP")
def _(s):
    s.make("CREATE TABLE np (n INTEGER)", "INSERT INTO np (n) VALUES (5)")
    return judge([column(s.attempt("SELECT n / $1 AS v FROM np", params=[2.0]), "v"),
                  column(s.attempt("SELECT n / $1 AS v FROM np", params=[2.5]), "v")], [[2.5], [2]], [[2], [2]])


@check("JSON parameter 2.0 in a prepared gRPC statement")
def _(s):
    stub, pb = grpc_client(s)
    s.make("CREATE TABLE gp (n INTEGER)", "INSERT INTO gp (n) VALUES (5)")
    prepared = stub.PrepareQuery(pb.PrepareQueryRequest(query="SELECT n / $1 AS v FROM gp"))
    reply = stub.ExecutePrepared(pb.ExecutePreparedRequest(prepared_id=prepared.prepared_id, bind_json=["2.0"]))
    s.note("ExecutePrepared SELECT n / $1 AS v FROM gp, bind 2.0", reply.result_json)
    return (REPAIRED if "2.5" in reply.result_json else STILL), ""


@check("Unknown function name in a condition")
def _(s):
    s.make("CREATE TABLE uf (id INTEGER, n INTEGER)", "INSERT INTO uf (id, n) VALUES (1, 1), (2, 2)")
    answers = [s.attempt("SELECT id FROM uf WHERE no_such_function(n) = 1"),
               s.attempt("SELECT id FROM uf WHERE NOT (no_such_function(n) = 1)"),
               s.attempt("DELETE FROM uf WHERE NOT (no_such_function(n) = 1)")]
    return (REPAIRED if all(map(is_error, answers)) else STILL), f"{sum(map(is_error, answers))} of 3 refused"


@check("JOIN of two ENUM columns with different lists")
def _(s):
    s.make("CREATE TABLE ea (id INTEGER, s ENUM('new','paid','sent'))", "CREATE TABLE eb (id INTEGER, s ENUM('sent','new','paid'))",
           "INSERT INTO ea (id, s) VALUES (1,'new'),(2,'paid'),(3,'sent')", "INSERT INTO eb (id, s) VALUES (1,'new'),(2,'paid'),(3,'sent')")
    rows = s.attempt("SELECT a.id AS x, b.id AS y FROM ea a JOIN eb b ON a.s = b.s ORDER BY a.id")
    if is_error(rows):
        return UNKNOWN
    return judge(sorted((r["x"], r["y"]) for r in rows), [(1, 1), (2, 2), (3, 3)])


@check("JOIN with a view that has a GROUP BY")
def _(s):
    s.make("CREATE TABLE gt (shop TEXT, n INTEGER)", "INSERT INTO gt (shop, n) VALUES ('a',1),('a',2),('a',3),('b',4)",
           "CREATE TABLE gk (shop TEXT)", "INSERT INTO gk (shop) VALUES ('a'),('b')",
           "CREATE VIEW gv AS SELECT shop, COUNT(*) AS total FROM gt GROUP BY shop")
    s.attempt("SELECT shop, total FROM gv ORDER BY shop")
    rows = s.attempt("SELECT o.shop AS shop, w.total AS total FROM gk o JOIN gv w ON w.shop = o.shop ORDER BY o.shop")
    if is_error(rows):
        return UNKNOWN
    return judge([(r.get("shop"), r.get("total")) for r in rows], [("a", 3), ("b", 1)])


@check("Documents saved with storage.binary_document_body = false")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        s.make("SET CONFIG storage.binary_document_body = false", "CREATE DOCUMENT tb",
               'INSERT INTO tb DOCUMENT VALUES ({"id": 1, "city": "Rio"})', 'INSERT INTO tb DOCUMENT VALUES ({"id": 2, "city": "Lima"})')
        return judge([column(s.attempt("SELECT id FROM tb WHERE city = 'Rio'"), "id"),
                      column(s.attempt("SELECT id FROM tb WHERE city NOT IN ('Rio', 'Lima')"), "id")], [[1], []])
    finally:
        s.stop()


@check("INSERT into a view")
def _(s):
    s.make("CREATE TABLE vt (id INTEGER, n INTEGER)", "INSERT INTO vt (id, n) VALUES (1, 1)", "CREATE VIEW vv AS SELECT id, n FROM vt")
    answer = s.attempt("INSERT INTO vv (id, n) VALUES (9, 9)")
    stored = column(s.sql("SELECT id FROM vt ORDER BY id"), "id")
    s.attempt("SELECT id FROM vv ORDER BY id")
    return REPAIRED if is_error(answer) or stored == [1, 9] else STILL


@check("SEARCH TEXT inside documents")
def _(s):
    s.make("CREATE DOCUMENT sd", 'INSERT INTO sd DOCUMENT VALUES ({"id": 1, "note": "the zebra sleeps"})',
           "CREATE TABLE st (id INTEGER, note TEXT)", "INSERT INTO st (id, note) VALUES (1, 'the zebra sleeps')")
    control = s.attempt("SEARCH TEXT 'zebra' IN st LIMIT 5")
    found = s.attempt("SEARCH TEXT 'zebra' IN sd LIMIT 5")
    if is_error(control) or not control:
        return UNKNOWN, "the same search in a table found nothing"
    return REPAIRED if found and not is_error(found) else STILL


@check("Graph functions with the nodes of other graphs")
def _(s):
    s.make("CREATE GRAPH g_one", "CREATE GRAPH g_two", "INSERT INTO g_one NODE (label, name) VALUES ('p', 'a'), ('p', 'b')",
           "INSERT INTO g_two NODE (label, name) VALUES ('p', 'c'), ('p', 'd'), ('p', 'e')")
    counts = [len(r) if isinstance(r, list) else r for r in
              (s.attempt("SELECT * FROM components(g_one)"), s.attempt("SELECT * FROM louvain(g_one)"))]
    if not all(isinstance(c, int) for c in counts):
        return UNKNOWN
    return (REPAIRED if counts == [2, 2] else STILL), f"2 nodes in the graph, {counts[0]} and {counts[1]} in the answers"


@check("Columns collection and kind")
def _(s):
    s.make("CREATE GRAPH ck_graph", "INSERT INTO ck_graph NODE (label, name) VALUES ('person', 'n1')",
           "CREATE TIMESERIES ck_series", "INSERT INTO ck_series (metric, value, timestamp) VALUES ('m1', 1.5, 1704067200000000000)",
           "CREATE VECTOR ck_vector DIM 2 METRIC cosine", "INSERT INTO ck_vector VECTOR (embedding, content) VALUES ([1, 0], 'c1')")
    wrong = []
    for name, condition in (("ck_graph", "name = 'n1'"), ("ck_series", "metric = 'm1'"), ("ck_vector", "content = 'c1'")):
        rows = s.attempt(f"SELECT collection, kind FROM {name} WHERE {condition}")
        if is_error(rows) or len(rows) != 1 or rows[0].get("collection") != name or not rows[0].get("kind"):
            wrong.append(name)
    return (STILL, "wrong for " + ", ".join(wrong)) if wrong else REPAIRED


@check("New column name in a lookup by row ID")
def _(s):
    s.make("CREATE TABLE ra (id INTEGER, note TEXT)", "INSERT INTO ra (id, note) VALUES (1, 'hello')")
    rid = number(s.sql("SELECT rid FROM ra")[0]["rid"])
    return judge([column(s.attempt(f"SELECT note AS x FROM ra WHERE {c} = {rid}"), "x") for c in ("rid", "_entity_id")],
                 [["hello"], ["hello"]])


@check("Document by row ID over gRPC")
def _(s):
    stub, pb = grpc_client(s)
    s.make("CREATE DOCUMENT rd", 'INSERT INTO rd DOCUMENT VALUES ({"id": 1, "name": "Ana \\"A\\"", "tags": [1, 2]})')
    rid, bad = number(s.sql("SELECT rid FROM rd")[0]["rid"]), 0
    for text in (f"SELECT * FROM rd WHERE rid = {rid}", f"SELECT * FROM rd WHERE _entity_id = {rid}", f"SELECT id FROM rd WHERE _entity_id = {rid}"):
        reply = stub.Query(pb.QueryRequest(query=text)).result_json
        s.note("gRPC " + text, reply)
        try:
            bad += "Ana" not in json.dumps(json.loads(reply)) and "*" in text
        except ValueError:
            bad += 1
    return (STILL if bad else REPAIRED), f"{bad} of 3 answers wrong"


@check("ROLLBACK MIGRATION")
def _(s):
    s.make("CREATE TABLE mt (id INTEGER, n INTEGER)", "INSERT INTO mt (id, n) VALUES (1, 1)",
           "CREATE MIGRATION mig_one AS UPDATE mt SET n = 5 WHERE id = 1", "APPLY MIGRATION mig_one", "INSERT INTO mt (id, n) VALUES (2, 2)")
    answer = s.attempt("ROLLBACK MIGRATION mig_one")
    rows = [(r["id"], r["n"]) for r in s.sql("SELECT id, n FROM mt ORDER BY id")]
    return (STILL, "refused, as documented") if is_error(answer) else judge(rows, [(1, 1), (2, 2)])


@check("MAX of a FLOAT above 9.2e18")
def _(s):
    s.make("CREATE TABLE mf (g TEXT, f FLOAT)", "INSERT INTO mf (g, f) VALUES ('a', 5e18), ('a', 1e19), ('a', 3e19), ('a', 2e19)")
    answer = [column(s.attempt(q), "m") for q in ("SELECT MAX(f) AS m FROM mf", "SELECT MAX(f) AS m FROM mf GROUP BY g")]
    answer.append(column(s.attempt("SELECT MIN(f) AS m FROM mf WHERE f > 6e18"), "m"))
    try:
        answer = [[float(number(v) if isinstance(v, dict) else v) for v in a] for a in answer]
    except (TypeError, ValueError):
        return UNKNOWN
    return judge(answer, [[3e19], [3e19], [1e19]])


@check("TIME compared with a bad text")
def _(s):
    s.make("CREATE TABLE tt (id INTEGER, at TIME)", "INSERT INTO tt (id, at) VALUES (1, '08:00:00'), (2, '09:00:00')")
    s.sql("SELECT id FROM tt WHERE at = '08:00:00'")
    answers = [s.attempt(f"SELECT id FROM tt WHERE at {o} 'not a time'") for o in ("=", "<>", ">")]
    return (REPAIRED if all(map(is_error, answers)) else STILL), f"{sum(map(is_error, answers))} of 3 give an error"


@check("SUM of whole numbers over a JOIN")
def _(s):
    s.make("CREATE TABLE sa (id INTEGER, big BIGINT)", "INSERT INTO sa (id, big) VALUES (1, 9007199254740993), (2, 2)",
           "CREATE TABLE sb (id INTEGER)", "INSERT INTO sb (id) VALUES (1), (2)")
    alone = [number(v) for v in column(s.sql("SELECT SUM(big) AS v FROM sa"), "v")]
    answer = column(s.attempt("SELECT SUM(a.big) AS v FROM sa a JOIN sb b ON a.id = b.id"), "v")
    small = s.psql("SELECT SUM(a.id) AS v FROM sa a JOIN sb b ON a.id = b.id")
    joined = answer if isinstance(answer, str) else [number(v) for v in answer]
    exact = joined == [9007199254740995] and not any(isinstance(v, float) for v in answer) and "." not in small
    return (UNKNOWN if alone != [9007199254740995] else REPAIRED if exact else STILL), f"alone {alone}, joined {answer}"


@check("Backslash in LIKE and ILIKE")
def _(s):
    s.make("CREATE TABLE lk (id INTEGER, t TEXT)")
    for i, t in ((1, "50%"), (2, "50x"), (3, "50\\x")):
        s.sql(f"INSERT INTO lk (id, t) VALUES ({i}, $1)", params=[t])
    a, b = (column(s.attempt(f"SELECT id FROM lk WHERE t {o} '50\\%' ORDER BY id"), "id") for o in ("LIKE", "ILIKE"))
    return (REPAIRED if a == b else STILL), f"LIKE {a}, ILIKE {b}"


@check("COPY … HEADER false")
def _(s):
    path = s.folder / "people.csv"
    path.write_text("7,Ana\n8,Bia\n")
    s.make("CREATE TABLE cp (id INTEGER, name TEXT)")
    s.attempt(f"COPY cp FROM '{path}' WITH (FORMAT csv, HEADER false)")
    rows = s.sql("SELECT * FROM cp")
    if not rows:
        return UNKNOWN
    return judge(sorted((number(r.get("id")), r.get("name")) for r in rows), [(7, "Ana"), (8, "Bia")])


@check("Objects inside a log entry")
def _(s):
    entry = {"message": "m", "ctx": {"a": 1, "list": [1, {"b": 2}]}}
    status, text = s.send("POST", "/logs/app/append", entry)
    if status not in (200, 201):
        return UNKNOWN
    status, text = s.send("GET", "/logs/app/query?limit=5")
    s.attempt("SELECT ctx FROM app")
    entries = json.loads(text).get("entries") or [{}]
    return judge(entries[0].get("ctx"), entry["ctx"])


@check("red insert without --path or --bind")
def _(s):
    code, text = red("insert", "users", '{"name": "Ana"}')
    s.note("red insert users '{\"name\": \"Ana\"}'", f"exit code {code}: {text}")
    return STILL if code == 0 else REPAIRED


@check("Commit policy quorum without a replica")
def _(_s):
    s = Server("--role", "primary", env={"RED_PRIMARY_COMMIT_POLICY": "quorum", "RED_REPLICATION_QUORUM_MODE": "sync",
                                              "RED_REPLICATION_QUORUM_TIMEOUT_MS": "1500", "RED_REPLICATION_ACK_TIMEOUT_MS": "1500"})
    _s.notes = s.notes
    s.notes.append("-- a primary with RED_PRIMARY_COMMIT_POLICY=quorum, RED_REPLICATION_QUORUM_MODE=sync and no replica")
    try:
        answers = [is_error(s.attempt("CREATE TABLE qt (id INTEGER)")), is_error(s.attempt("INSERT INTO qt (id) VALUES (1)")),
                   s.send("POST", "/collections/qt/rows", {"fields": {"id": 2}})[0] >= 400,
                   s.send("POST", "/collections/qt/bulk/rows", {"items": [{"fields": {"id": 3}}]})[0] >= 400]
        return (REPAIRED if all(answers) else STILL), f"refused: CREATE {answers[0]}, INSERT {answers[1]}, /rows {answers[2]}, /bulk/rows {answers[3]}"
    finally:
        s.stop()


# --------------------------------------------------------------------------- a remote store and a lease

def lease_env(root, archive):
    env = {"RED_BACKEND": "fs", "RED_FS_PATH": str(root / "store"), "RED_BACKUP_ON_SHUTDOWN": "true", "RED_AUTO_RESTORE": "true",
           "RED_LEASE_REQUIRED": "true", "RED_LEASE_TTL_SECS": "5"}
    return env | ({"RED_SERVERLESS_WAL_ARCHIVE": "true"} if archive else {})


@check("Restart with a lease and a log archive")
def _(_s):
    notes, wrong, ran = _s.notes, [], 0
    for preset in (None, "embedded", "serverless"):
        for wait in (1, 8):
            root = pathlib.Path(tempfile.mkdtemp(dir=ROOT))
            (root / "store").mkdir()
            name = f"preset {preset or 'none'}, kill after {wait} s"
            try:
                s = Server(*(("--storage-preset", preset) if preset else ()), env=lease_env(root, True))
            except RuntimeError as error:
                notes.append(f"-- {name}: {error}")
                continue
            try:
                s.make("CREATE TABLE lt (id INTEGER)", "INSERT INTO lt (id) VALUES (1)")
                s.send("POST", "/checkpoint", {})
                s.make("INSERT INTO lt (id) VALUES (2)")
                time.sleep(wait)
                s.stop(kill=True)
                time.sleep(6)
                s.start()
                rows = column(s.attempt("SELECT id FROM lt ORDER BY id"), "id")
                notes.append(f"-- {name}: rows 1, checkpoint, 2, kill, wait 6 s, start on the same disk → {rows}")
                ran += 1
                if rows != [1, 2]:
                    wrong.append(name)
            finally:
                s.stop()
    return (STILL if wrong else REPAIRED if ran else UNKNOWN), f"{ran} cases, wrong: {wrong or 'none'}"


@check("Restart with a lease when only data.rdb is missing")
def _(_s):
    mixed, ran = [], 0
    for preset in (None, "embedded"):
        root = pathlib.Path(tempfile.mkdtemp(dir=ROOT))
        (root / "store").mkdir()
        s = Server(*(("--storage-preset", preset) if preset else ()), env=lease_env(root, False))
        try:
            s.make("CREATE TABLE lm (id INTEGER)", "INSERT INTO lm (id) VALUES (1)")
            s.send("POST", "/checkpoint", {})
            s.stop()
            time.sleep(6)
            s.start()
            s.make("INSERT INTO lm (id) VALUES (2)", "UPDATE lm SET id = 10 WHERE id = 1")
            s.stop(kill=True)
            time.sleep(6)
            files = sorted(str(p.relative_to(s.folder)) for p in s.folder.rglob("*") if p.is_file())
            (s.folder / "data.rdb").unlink()
            s.notes.append(f"-- preset {preset or 'none'}: kill, delete only data.rdb, start. Files before: {files}")
            try:
                s.start()
                rows = column(s.attempt("SELECT id FROM lm ORDER BY id"), "id")
                ran += 1
                if rows not in ([1], [2, 10]):
                    mixed.append(f"{preset or 'none'}: {rows}")
            except RuntimeError as error:
                s.notes.append(f"-- {error}")
        finally:
            s.stop()
            _s.notes += s.notes
    return (STILL if mixed else REPAIRED if ran == 2 else UNKNOWN), f"copy and old log mixed: {mixed or 'no'} ([1] is the older copy, [2, 10] are the newest rows)"


# --------------------------------------------------------------------------- stops, blocks or is slow

@check("/health after an export")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        s.make("CREATE TABLE xt (id INTEGER)", "INSERT INTO xt (id) VALUES (1)")
        before = s.send("GET", "/health")[0]
        s.send("POST", "/export", {"name": "one"})
        after = [s.send("GET", p)[0] for p in ("/health", "/ready", "/health/ready")]
        s.send("POST", "/checkpoint", {})
        later = s.send("GET", "/health")[0]
        return (UNKNOWN if before != 200 else REPAIRED if after[:2] == [200, 200] else STILL), f"before {before}, after {after}, after a checkpoint {later}"
    finally:
        s.stop()


def many_creates(s, prefix, statement="CREATE TABLE {t} (id INTEGER)"):
    """Tables created at once: errors, and how many of those tables exist anyway."""
    def one(i):
        try:
            s.sql(statement.format(t=f"{prefix}{i}"), quiet=True)
            return None
        except Refused as error:
            return i, str(error)
    kept = list(s.notes)
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        errors = [e for e in pool.map(one, range(240)) if e]
    s.notes[:] = kept
    exist = sum(not is_error(s.attempt(f"SELECT id FROM {prefix}{i}")) for i, _ in errors)
    s.notes[:] = kept + [f"-- 240 times {statement} from 8 connections: {len(errors)} errors, {exist} of these tables exist. First error: {errors[0][1][:300] if errors else 'none'}"]
    return len(errors)


@check("Tables created at once on a single server")
def _(s):
    errors = many_creates(s, "many")
    return (STILL if errors else REPAIRED), f"{errors} of 240 answered an error"


@check("Tables created at once on a primary")
def _(_s):
    s = Server("--role", "primary")
    _s.notes = s.notes
    try:
        errors = [many_creates(s, "many"), many_creates(s, "more", "INSERT INTO {t} (id) VALUES (1)")]
        return (STILL if any(errors) else REPAIRED), f"errors: {errors[0]} of 240 CREATE TABLE, {errors[1]} of 240 first INSERT"
    finally:
        s.stop()


def seconds(s, text, times=3):
    best = 1e9
    for _ in range(times):
        start = time.monotonic()
        try:
            s.sql(text, quiet=True)
        except Refused:
            return time.monotonic() - start
        best = min(best, time.monotonic() - start)
    s.notes.append(f"{text}\n      → {best:.3f} s")
    return best


@check("Range on an indexed column after many updates and deletes")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        s.make("CREATE TABLE rg (id INTEGER, amount INTEGER, pad TEXT)")
        s.rows("rg", 200000, lambda i: {"id": i, "amount": i * 7 % 200003, "pad": "x" * 40})
        s.make("CREATE INDEX rg_amount ON rg (amount) USING BTREE")
        fresh = seconds(s, "SELECT id FROM rg WHERE amount >= 1000 AND amount < 1200")
        for first in range(1, 20001, 2000):
            s.sql(f"DELETE FROM rg WHERE id >= {first} AND id < {first + 2000}", quiet=True)
        for i in range(30001, 32001):
            s.sql(f"UPDATE rg SET amount = amount + 1 WHERE id = {i}", quiet=True)
        s.notes.append("-- 20,000 rows deleted, 2,000 rows updated one by one")
        used = seconds(s, "SELECT id FROM rg WHERE amount >= 1000 AND amount < 1201")
        s.send("POST", "/checkpoint", {})
        saved = seconds(s, "SELECT id FROM rg WHERE amount >= 1000 AND amount < 1202")
        slow = max(used, saved)
        return (STILL if slow > 1 else REPAIRED if slow < max(0.05, fresh * 4) else UNKNOWN), f"fresh {fresh:.3f} s, after the changes {used:.3f} s, after a checkpoint {saved:.3f} s"
    finally:
        s.stop()


@check("UPDATE of 9,000 rows on a primary and on a single server")
def _(_s):
    took, memory = {}, {}
    for role in ("standalone", "primary"):
        s = Server("--role", role)
        try:
            s.make("CREATE TABLE up (id INTEGER, n INTEGER, pad TEXT)")
            s.rows("up", 9000, lambda i: {"id": i, "n": 0, "pad": "x" * 60})
            memory[role] = int(re.search(r"VmRSS:\s+(\d+)", pathlib.Path(f"/proc/{s.process.pid}/status").read_text())[1]) // 1024
            took[role] = min(seconds(s, f"UPDATE up SET n = {k}", 1) for k in (1, 2, 3))
        finally:
            s.stop()
        _s.notes += s.notes
    ratio = took["primary"] / took["standalone"]
    return (STILL if ratio > 3 else REPAIRED if ratio < 2 else UNKNOWN), f"single server {took['standalone']:.2f} s, primary {took['primary']:.2f} s, {ratio:.1f} times; memory after the load {memory} MB"


@check("INSERT … SELECT … NOT EXISTS")
def _(s):
    s.make("CREATE TABLE ia (id INTEGER PRIMARY KEY, n INTEGER)", "CREATE TABLE ib (id INTEGER PRIMARY KEY, n INTEGER)", "CREATE TABLE ic (id INTEGER PRIMARY KEY, n INTEGER)")
    s.rows("ia", 5000, lambda i: {"id": i, "n": i})
    s.rows("ib", 2500, lambda i: {"id": i * 2, "n": i})
    plain = seconds(s, "INSERT INTO ic (id, n) SELECT id, n FROM ia", 1)
    slow = seconds(s, "INSERT INTO ib (id, n) SELECT a.id, a.n FROM ia a WHERE NOT EXISTS (SELECT 1 FROM ib b WHERE b.id = a.id)", 1)
    count = s.sql("SELECT COUNT(*) AS c FROM ib")
    return (UNKNOWN if number(count[0]["c"]) != 5000 else STILL if slow > plain * 5 and slow > 0.5 else REPAIRED), f"plain {plain:.2f} s for 5,000 rows, with NOT EXISTS {slow:.2f} s for 2,500 rows"


@check("INSERT … ON CONFLICT DO NOTHING")
def _(s):
    times = {}
    for size in (10000, 80000):
        t = f"na{size}"
        s.make(f"CREATE TABLE {t} (id INTEGER PRIMARY KEY, n INTEGER)")
        s.rows(t, size, lambda i: {"id": i, "n": i})
        values = lambda first: ", ".join(f"({i}, 0)" for i in range(first, first + 1000))
        times[size] = [seconds(s, q, 1) for q in (
            f"INSERT INTO {t} (id, n) VALUES {values(size + 10000)}", f"INSERT INTO {t} (id, n) VALUES {values(size + 20000)} ON CONFLICT (id) DO NOTHING",
            f"INSERT INTO {t} (id, n) VALUES {values(1)} ON CONFLICT (id) DO NOTHING")]
    s.notes = [n if len(n) < 700 else n[:100] + "… → " + n.rsplit("→", 1)[-1] for n in s.notes]
    slow = any(max(new, old) > max(0.05, plain * 5) for plain, new, old in times.values())
    return (STILL if slow else REPAIRED), "1,000 rows into " + "; ".join(f"{k:,}: plain {a:.3f} s, new keys {b:.3f} s, existing keys {c:.3f} s" for k, (a, b, c) in times.items())


@check("Advisory lock after the PostgreSQL connection closes")
def _(s):
    first = s.psql("SELECT PG_TRY_ADVISORY_LOCK(4711)")
    time.sleep(3)
    second = s.psql("SELECT PG_TRY_ADVISORY_LOCK(4711)")
    if first not in ("t", "true"):
        return UNKNOWN
    return REPAIRED if second in ("t", "true") else STILL


# --------------------------------------------------------------------------- refused, missing or misleading

@check("IN and NOT IN with an empty subquery")
def _(s):
    s.make("CREATE TABLE ea1 (id INTEGER)", "INSERT INTO ea1 (id) VALUES (1), (2)", "CREATE TABLE ea2 (id INTEGER)")
    answers = [column(s.attempt(q), "id") for q in (
        "SELECT id FROM ea1 WHERE NOT (id IN (SELECT id FROM ea2)) ORDER BY id", "SELECT id FROM ea1 WHERE id NOT IN (SELECT id FROM ea2) ORDER BY id",
        "SELECT id FROM ea1 WHERE id IN (SELECT id FROM ea2) ORDER BY id", "SELECT id FROM ea1 WHERE id IN (SELECT id FROM ea2) ORDER BY id")]
    answers.append(s.psql("SELECT id FROM ea1 WHERE id IN (SELECT id FROM ea2)"))
    labels = ("NOT (id IN …)", "id NOT IN …", "id IN …", "id IN … again", "id IN … with psql")
    bad = [l for l, a, r in zip(labels, answers, ([1, 2], [1, 2], [], [], "")) if a != r]
    return (STILL, "wrong: " + ", ".join(bad)) if bad else REPAIRED


@check("UPDATE with EXISTS in the condition")
def _(s):
    s.make("CREATE TABLE ux (id INTEGER, n INTEGER)", "INSERT INTO ux (id, n) VALUES (1, 0), (2, 0)", "CREATE TABLE uy (id INTEGER)", "INSERT INTO uy (id) VALUES (2)")
    s.attempt("UPDATE ux SET n = 1 WHERE EXISTS (SELECT 1 FROM uy WHERE uy.id = ux.id)")
    return judge(column(s.sql("SELECT n FROM ux ORDER BY id"), "n"), [0, 1])


@check("Migration with a semicolon inside a text")
def _(s):
    s.make("CREATE TABLE ms (id INTEGER, t TEXT)")
    s.attempt("CREATE MIGRATION mig_text AS INSERT INTO ms (id, t) VALUES (1, 'a;b')")
    s.attempt("APPLY MIGRATION mig_text")
    return judge(column(s.sql("SELECT t FROM ms"), "t"), ["a;b"])


@check("FROM ANY with a parameter in LIMIT")
def _(s):
    s.make("CREATE TABLE fa (id INTEGER)", "INSERT INTO fa (id) VALUES (1)")
    s.attempt("FROM ANY LIMIT 1", quiet=True)
    answer = s.attempt("FROM ANY LIMIT $1", params=[1])
    return STILL if is_error(answer) else REPAIRED


@check("Edge to nodes that don't exist")
def _(s):
    s.make("CREATE GRAPH eg")
    status, text = s.send("POST", "/collections/eg/edges", {"label": "knows", "from": 99990001, "to": 99990002})
    if status in (404, 405) or "missing" in text and "field" in text:
        return UNKNOWN
    return STILL if status < 300 else REPAIRED


@check("Filters of /hybrid/search")
def _(s):
    s.make("CREATE DOCUMENT hs", 'INSERT INTO hs DOCUMENT VALUES ({"id": 1, "team": "red", "note": "zebra"})', 'INSERT INTO hs DOCUMENT VALUES ({"id": 2, "team": "blue", "note": "zebra"})',
           "CREATE TABLE ht2 (id INTEGER, team TEXT, note TEXT)", "INSERT INTO ht2 (id, team, note) VALUES (1, 'red', 'zebra'), (2, 'blue', 'zebra')")
    found = {}
    for name in ("hs", "ht2"):
        def count(more):
            status, text = s.send("POST", "/hybrid/search", {"collections": [name], "k": 10, "query": "zebra"} | more)
            return len(json.loads(text).get("matches", [])) if status == 200 else f"error {status}"
        found[name] = [count({})] + [count({"filters": [{"field": "team", "op": "eq", "value": team}]}) for team in ("red", "green")]
    # Two rows contain the word. One of them is in the team red, none in the team green.
    right = {name: counts == [2, 1, 0] for name, counts in found.items()}
    return (REPAIRED if all(right.values()) else STILL), f"answers without a filter, with red, with green: documents {found['hs']}, table {found['ht2']}; right: 2, 1, 0"


@check("Views after a restart")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        s.make("CREATE TABLE wt (id INTEGER)", "INSERT INTO wt (id) VALUES (1)", "CREATE VIEW wv AS SELECT id FROM wt")
        s.sql("SELECT id FROM wv")
        s.restart()
        answer = s.attempt("SELECT id FROM wv")
        return judge(column(answer, "id"), [1]) if not is_error(answer) else STILL
    finally:
        s.stop()


@check("SCRUB with a damaged log")
def _(_s):
    results = {}
    for preset in (None, "embedded", "serverless"):
        s = Server(*(("--storage-preset", preset) if preset else ()))
        try:
            s.notes.append(f"-- preset {preset or 'none'}")
            s.make("CREATE TABLE sc (id INTEGER, t TEXT)")
            for i in range(50):
                s.sql(f"INSERT INTO sc (id, t) VALUES ({i}, '{'y' * 200}')", quiet=True)
            if is_error(s.attempt("SCRUB")):
                results[preset or "none"] = "SCRUB refused"
                continue
            logs = sorted((p for p in s.folder.rglob("*") if p.is_file() and "wal" in p.name and p.stat().st_size > 4096), key=lambda p: -p.stat().st_size)
            if not logs:
                results[preset or "none"] = "no log file"
                continue
            with open(logs[0], "r+b") as f:
                f.seek(4000)
                f.write(b"\xa5" * 64)
            s.notes.append(f"-- 64 bytes of {logs[0].name} overwritten")
            answer = json.dumps(s.attempt("SCRUB")).lower()
            results[preset or "none"] = "damage reported" if is_error(json.loads(answer)) or re.search(r"corrupt|damag|mismatch|invalid|fail", answer) else "damage not reported"
        finally:
            s.stop(kill=True)
            _s.notes += s.notes
    values = results.values()
    return (STILL if "damage not reported" in values else REPAIRED if "damage reported" in values else UNKNOWN), json.dumps(results)


@check("REDDB_HTTP_HANDLER_TIMEOUT_MS")
def _(_s):
    codes = {}
    for name, options, env in (("option", ("--http-handler-timeout-ms", "100"), {}), ("variable", (), {"REDDB_HTTP_HANDLER_TIMEOUT_MS": "100"})):
        s = Server(*options, env=env)
        try:
            s.make("CREATE TABLE ht (id INTEGER)", "CREATE TABLE hu (id INTEGER)")
            for table in ("ht", "hu"):
                for first in range(0, 4000, 100):
                    s.sql(f"INSERT INTO {table} (id) VALUES " + ", ".join(f"({i})" for i in range(first, first + 100)), quiet=True)
            begin = time.monotonic()
            codes[name] = s.send("POST", "/query", {"query": "SELECT COUNT(*) AS c FROM ht a WHERE NOT EXISTS (SELECT 1 FROM hu b WHERE b.id = a.id)"})[0]
            s.notes.append(f"-- limit of 100 ms as {name}: {codes[name]} after {time.monotonic() - begin:.1f} s")
        finally:
            s.stop()
        _s.notes += s.notes[-2:]
    return (UNKNOWN if codes["option"] == 200 else REPAIRED if codes["variable"] == codes["option"] else STILL), f"answers {codes}"


@check("SET CONFIG logging.format")
def _(_s):
    s = Server()
    _s.notes = s.notes
    is_json = lambda size: any(l.startswith("{") for l in s.log.read_text(errors="replace")[size:].splitlines())
    try:
        s.make("SET CONFIG logging.format = 'json'")
        s.sql("SHOW CONFIG logging.format")
        size = len(s.log.read_text(errors="replace"))
        s.restart()
        # A query waits until the start is over, and the log has its first lines.
        s.sql("SHOW CONFIG logging.format")
        stored = is_json(size)
        size = len(s.log.read_text(errors="replace"))
        s.restart(options=("--log-format", "json"))
        s.sql("SHOW CONFIG logging.format")
        option = is_json(size)
        return (UNKNOWN if not option else REPAIRED if stored else STILL), f"JSON lines with the stored setting: {stored}, with --log-format json: {option}"
    finally:
        s.stop()


@check("Variables with a wrong name")
def _(_s):
    s = Server(env={"RED_REPLICATION_MODE": "replica", "RED_PRIMARY_ADDR": "http://127.0.0.1:1"})
    _s.notes = s.notes
    try:
        s.notes.append("-- started with RED_REPLICATION_MODE=replica and RED_PRIMARY_ADDR")
        accepted = not is_error(s.attempt("CREATE TABLE iv (id INTEGER)"))
        warned = "RED_REPLICATION_MODE" in s.log.read_text(errors="replace")
        return (STILL if accepted and not warned else REPAIRED), f"accepts writes: {accepted}, warning in the log: {warned}"
    finally:
        s.stop()


@check("Configuration file on the first start")
def _(_s):
    root = pathlib.Path(tempfile.mkdtemp(dir=ROOT))
    file = root / "config.json"
    file.write_text(json.dumps({"backup": {"interval_secs": 1234}}))
    s = Server(env={"REDDB_CONFIG_FILE": str(file)})
    _s.notes = s.notes
    s.notes.append("-- a new database, with REDDB_CONFIG_FILE and backup.interval_secs 1234 in the file")
    try:
        rows = s.sql("SHOW CONFIG backup.interval_secs")
        return REPAIRED if "1234" in json.dumps(rows) else STILL
    finally:
        s.stop()


@check("red status --bind")
def _(s):
    code, text = red("status", "--bind", f"127.0.0.1:{free_ports(1)[0]}")
    s.note("red status --bind (nothing listens there)", f"exit code {code}: {text}")
    return STILL if code == 0 else REPAIRED


@check("red admin cache sweep with options")
def _(s):
    texts = []
    for arguments in (("sweep", "--limit-entries", "10"), ("sweep", "--limit-millis", "10"), ("compare-and-set", "--namespace", "ns", "--key", "k", "--new-version", "1", "--value", "value.txt")):
        code, text = red("admin", "cache", *arguments, "--bind", f"127.0.0.1:{s.http}")
        s.note("red admin cache " + " ".join(arguments) + " --bind …", f"exit code {code}: {text}")
        texts.append(text)
    return STILL if any("unknown flag" in t.lower() for t in texts) else REPAIRED


@check("red auth create-user")
def _(s):
    codes = []
    for arguments in (("create-user", "ana", "--password", PASSWORD, "--role", "read"), ("create-user", "ana", "--password", PASSWORD, "--role", "read", "--json"), ("list-users", "--json")):
        code, text = red("auth", *arguments)
        s.note("red auth " + " ".join(arguments).replace(PASSWORD, "…"), f"exit code {code}: {text}")
        codes.append(code)
    return (STILL if 0 in codes else REPAIRED), f"exit codes {codes}; no server and no file was named"


@check("Size of a small database in one file")
def _(s):
    folder = pathlib.Path(tempfile.mkdtemp(dir=ROOT))
    total = []
    for count in (1, 20):
        for i in range(count):
            red("insert", "users", json.dumps({"name": f"Ana {i}"}), "--path", str(folder / "small.rdb"), folder=folder)
        sizes = {p.name: p.stat().st_size for p in folder.rglob("*") if p.is_file()}
        s.note(f"red insert users … --path small.rdb, {count} times", json.dumps(sizes))
        total.append(sum(sizes.values()))
    e = Server("--storage-preset", "embedded")
    try:
        e.make("CREATE TABLE sm (id INTEGER)", "INSERT INTO sm (id) VALUES (1)")
    finally:
        e.stop()
    sizes = {p.name: p.stat().st_size for p in e.folder.rglob("*") if p.is_file() and p.name != "server.log"}
    s.note("a server with the preset embedded, one row, normal stop", json.dumps(sizes))
    total.append(sum(sizes.values()))
    return (STILL if max(total) > 4_000_000 else REPAIRED), "MB: " + ", ".join(f"{t / 1e6:.1f}" for t in total)


@check("red dump with a graph and a time series")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        s.make("CREATE GRAPH dg", "INSERT INTO dg NODE (label, name) VALUES ('p', 'graph-name')", "CREATE TIMESERIES dt",
               "INSERT INTO dt (metric, value, timestamp) VALUES ('series-name', 1.5, 1704067200000000000)", "CREATE QUEUE dq", "QUEUE PUSH dq 'queue-text'")
        s.stop()
        code, text = red("dump", "--path", str(s.folder / "data.rdb"), "-o", str(s.folder / "all.jsonl"))
        out = s.folder / "all.jsonl"
        dump = out.read_text(errors="replace") if out.exists() else ""
        found = [w for w in ("graph-name", "series-name", "queue-text") if w in dump]
        s.note("red dump --path data.rdb -o all.jsonl", f"exit code {code}: {text}")
        return (REPAIRED if len(found) == 3 else STILL), f"in the dump: {found or 'none of the three'}"
    finally:
        s.stop()


@check("red dump with a password column")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        s.make("CREATE TABLE pw (id INTEGER, word PASSWORD)", "INSERT INTO pw (id, word) VALUES (1, PASSWORD('made-up'))")
        s.stop()
        code, text = red("dump", "--path", str(s.folder / "data.rdb"), "-c", "pw", "-o", str(s.folder / "pw.jsonl"))
        dump = (s.folder / "pw.jsonl").read_text(errors="replace")
        s.note("red dump --path data.rdb -c pw -o pw.jsonl", f"exit code {code}: {text} | file: {dump[-300:]}")
        return (STILL if "***" in dump else REPAIRED), "the dump must not pass *** as a value"
    finally:
        s.stop()


@check("Approximate vector search against exact search")
def _(s):
    import random
    numbers = random.Random(7)
    vector = lambda: [round(numbers.gauss(0, 1), 4) for _ in range(64)]
    s.sql(f"INSERT INTO av VECTOR (dense, content) VALUES ({vector()}, 'first')", quiet=True)
    s.notes.append("INSERT INTO av VECTOR (dense, content) VALUES (…), without CREATE VECTOR")
    for _ in range(20):
        status, text = s.send("POST", "/collections/av/bulk/vectors", {"items": [{"dense": vector(), "content": "c"} for _ in range(1000)]}, quiet=True)
        if status >= 300:
            return UNKNOWN, f"{status} {text[:200]}"
    times = {"": [], " MODE APPROXIMATE": []}
    for _ in range(60):
        v = vector()
        for mode in times:
            begin = time.monotonic()
            s.sql(f"VECTOR SEARCH av SIMILAR TO {v}{mode} LIMIT 10", quiet=True)
            times[mode].append(time.monotonic() - begin)
    exact, near = (sorted(t)[30] * 1000 for t in times.values())
    return (STILL if near > exact * 1.1 else REPAIRED), f"20,000 vectors of 64 numbers, median of 60: exact {exact:.2f} ms, approximate {near:.2f} ms"


# --------------------------------------------------------------------------- folders of an old program

def old_folder(rows):
    """A folder made by the old program, opened with the new one."""
    s = Server(binary=OLD)
    s.notes.append("-- folder made by " + red_version(OLD))
    s.make("CREATE TABLE f (id INTEGER, amount INTEGER, pad TEXT)")
    s.rows("f", rows, lambda i: {"id": i, "amount": i * 7 % (rows + 3), "pad": "x" * 40})
    s.make("CREATE INDEX f_amount ON f (amount) USING BTREE")
    s.send("POST", "/checkpoint", {})
    s.stop()
    return s


def red_version(binary):
    return subprocess.run([binary, "version"], capture_output=True, text=True, env=clean_env(), cwd=ROOT).stdout.strip()


@check("Range on an indexed column in an old folder")
def _(_s):
    if not OLD:
        return UNKNOWN, "needs --old"
    s = old_folder(200000)
    _s.notes = s.notes
    try:
        s.restart(binary=BINARY)
        for i in range(30001, 32001):
            s.sql(f"UPDATE f SET amount = amount + 1 WHERE id = {i}", quiet=True)
        for first in range(1, 20001, 2000):
            s.sql(f"DELETE FROM f WHERE id >= {first} AND id < {first + 2000}", quiet=True)
        s.notes.append("-- opened with the new program, 2,000 rows updated, 20,000 rows deleted")
        half = seconds(s, "SELECT id FROM f WHERE amount >= 1000 AND amount < 1200", 2)
        both = seconds(s, "SELECT id FROM f WHERE amount BETWEEN 1000 AND 1200 AND amount < 1200", 2)
        return (STILL if half > 1 else REPAIRED), f"half-open range {half:.3f} s, with BETWEEN {both:.3f} s"
    finally:
        s.stop()


@check("Vault for an old folder without one")
def _(_s):
    if not OLD:
        return UNKNOWN, "needs --old"
    s = old_folder(10)
    _s.notes = s.notes
    try:
        s.restart(binary=BINARY, options=("--vault", "--require-auth"), env={
            "REDDB_USERNAME": "root", "REDDB_PASSWORD": PASSWORD, "REDDB_BOOTSTRAP_CERT_OUT": str(s.folder / "cert")})
        s.token = login(s, "root")
        rows = s.attempt("SELECT COUNT(*) AS c FROM f")
        return judge(column(rows, "c"), [10])
    except RuntimeError as error:
        s.notes.append(f"-- {error}")
        return STILL, str(error)[:200]
    finally:
        s.stop()


# --------------------------------------------------------------------------- with a login

LOGIN = {}


def login_server():
    """One server with an administrator, shared by the checks below."""
    if "server" not in LOGIN:
        s = Server("--vault", "--require-auth", env={
            "REDDB_USERNAME": "root", "REDDB_PASSWORD": PASSWORD, "REDDB_BOOTSTRAP_PRESET": "production",
            "REDDB_BOOTSTRAP_CERT_OUT": str(pathlib.Path(tempfile.mkdtemp(dir=ROOT)) / "cert")})
        s.token = login(s, "root")
        LOGIN["server"] = s
    LOGIN["server"].notes = []
    return LOGIN["server"]


def login(s, name, password=PASSWORD):
    status, text = s.send("POST", "/auth/login", {"username": name, "password": password}, quiet=True)
    if status != 200:
        raise RuntimeError(f"login of {name}: {status} {text[:200]}")
    return json.loads(text)["token"]


def user(s, name, role):
    status, text = s.send("POST", "/auth/users", {"username": name, "password": PASSWORD, "role": role}, quiet=True)
    if status not in (200, 201):
        raise RuntimeError(f"user {name}: {status} {text[:200]}")
    s.notes.append(f"-- user {name} with the role {role}")
    return login(s, name)


def policy(s, name, actions, resources, to):
    body = {"id": name, "version": 1, "statements": [{"effect": "allow", "actions": actions, "resources": resources}]}
    s.make(f"CREATE POLICY '{name}' AS '{json.dumps(body)}'", f"ATTACH POLICY '{name}' TO USER {to}")


@check("SQL over HTTP with the role read")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE TABLE lr (id INTEGER)", "INSERT INTO lr (id) VALUES (1)")
    token = user(s, "reader_one", "read")
    s.make("GRANT SELECT ON TABLE lr TO reader_one")
    s.notes.append("-- as reader_one:")
    status, _ = s.send("POST", "/query", {"query": "SELECT id FROM lr"}, token)
    return STILL if status in (401, 403) else REPAIRED if status == 200 else UNKNOWN


@check("Own password over HTTP with the role read")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    token = user(s, "reader_two", "read")
    status, text = s.send("POST", "/auth/change-password", {"username": "reader_two", "old_password": PASSWORD, "new_password": PASSWORD + "x"}, token, quiet=True)
    s.note("POST /auth/change-password as reader_two", f"{status} {text}")
    return STILL if status in (401, 403) else REPAIRED if status == 200 else UNKNOWN


@check("WITH for a user with rights on one table")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE TABLE lw (id INTEGER)", "INSERT INTO lw (id) VALUES (1)")
    token = user(s, "writer_one", "write")
    s.make("GRANT SELECT ON TABLE lw TO writer_one")
    s.notes.append("-- as writer_one:")
    control = s.attempt("SELECT id FROM lw", token=token)
    answer = s.attempt("WITH q AS (SELECT id FROM lw) SELECT id FROM q", token=token)
    return UNKNOWN if is_error(control) else STILL if is_error(answer) else REPAIRED


@check("REVOKE INSERT and the right to read")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE TABLE lv (id INTEGER)", "INSERT INTO lv (id) VALUES (1)")
    token = user(s, "writer_two", "write")
    s.make("GRANT SELECT, INSERT ON TABLE lv TO writer_two")
    before = s.attempt("SELECT id FROM lv", token=token)
    s.make("REVOKE INSERT ON TABLE lv FROM writer_two")
    after = s.attempt("SELECT id FROM lv", token=token)
    return UNKNOWN if is_error(before) else STILL if is_error(after) else REPAIRED


@check("Insert over HTTP and gRPC with a GRANT")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE TABLE li (id INTEGER)")
    token = user(s, "writer_three", "write")
    s.make("GRANT INSERT ON TABLE li TO writer_three", "GRANT SELECT ON TABLE li TO writer_three")
    s.notes.append("-- as writer_three:")
    control = s.attempt("INSERT INTO li (id) VALUES (1)", token=token)
    row = s.send("POST", "/collections/li/rows", {"fields": {"id": 2}}, token)[0]
    bulk = s.send("POST", "/collections/li/bulk/rows", {"items": [{"fields": {"id": 3}}]}, token)[0]
    grpc_answer = grpc_try(s, "Query", "INSERT INTO li (id) VALUES (4)", token)
    ok = row < 300 and bulk < 300 and grpc_answer == "OK"
    return (UNKNOWN if is_error(control) else REPAIRED if ok else STILL), f"/rows {row}, /bulk/rows {bulk}, gRPC {grpc_answer}"


@check("Refused EXPLAIN over gRPC")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE TABLE le (id INTEGER)", "CREATE TABLE le2 (id INTEGER)")
    token = user(s, "writer_four", "write")
    policy(s, "explain", ["select"], ["command:client:*"], "writer_four")
    s.make("GRANT SELECT ON TABLE le2 TO writer_four")
    control = grpc_try(s, "ExplainQuery", "SELECT id FROM le2", token)
    codes = [grpc_try(s, "ExplainQuery", "SELECT id FROM le", token), grpc_try(s, "Query", "EXPLAIN SELECT id FROM le", token)]
    if control != "OK" or "OK" in codes:
        return UNKNOWN, f"allowed table {control}, other table {codes}"
    return (REPAIRED if codes == ["PERMISSION_DENIED"] * 2 else STILL), f"allowed table {control}, other table {codes}"


@check("Vault keys named like a keyword")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE VAULT keywords WITH OWN MASTER KEY", "VAULT PUT keywords.select = 'made-up'", "VAULT PUT keywords.plain = 'made-up'")
    text = json.dumps(s.sql("LIST VAULT keywords"))
    return REPAIRED if '"select"' in text else STILL if "SELECT" in text else UNKNOWN


@check("--auth with REDDB_USERNAME and without --require-auth")
def _(_s):
    s = Server("--auth", env={"REDDB_USERNAME": "root", "REDDB_PASSWORD": PASSWORD})
    _s.notes = s.notes
    try:
        status, text = s.send("POST", "/auth/login", {"username": "root", "password": PASSWORD}, quiet=True)
        s.note("POST /auth/login with that name and password", f"{status} {'a token' if 'token' in text else text}")
        log = s.log.read_text(errors="replace")
        told = [l for l in log.splitlines() if "REDDB_USERNAME" in l or "REDDB_PASSWORD" in l]
        s.note("the log about it", told[:3] or "nothing")
        return REPAIRED if status == 200 or told else STILL
    finally:
        s.stop()


@check("MIN and MAX in a JOIN with a masked column")
def _(_s):
    s = login_server()
    _s.notes = s.notes
    s.make("CREATE TABLE ma (id INTEGER, n INTEGER)", "CREATE TABLE mb (id INTEGER)", "ALTER TABLE mb ADD COLUMN email TEXT MASKED WITH EMAIL",
           "INSERT INTO ma (id, n) VALUES (1, 5), (2, 9)", "INSERT INTO mb (id, email) VALUES (1, 'a@example.com'), (2, 'b@example.com')")
    token = user(s, "writer_five", "write")
    s.make("GRANT SELECT ON TABLE ma TO writer_five", "GRANT SELECT ON TABLE mb TO writer_five")
    policy(s, "joins", ["select"], ["database:*"], "writer_five")
    s.notes.append("-- as writer_five:")
    control = s.attempt("SELECT a.n AS n FROM ma a JOIN mb b ON a.id = b.id", token=token)
    answer = s.attempt("SELECT MAX(a.n) AS m FROM ma a JOIN mb b ON a.id = b.id", token=token)
    return UNKNOWN if is_error(control) else STILL if is_error(answer) else judge(column(answer, "m"), [9])


# --------------------------------------------------------------------------- three servers

@check("First INSERT in a cluster into a table that nobody created")
def _(s):
    path = pathlib.Path(__file__).with_name("test-cluster-native.py")
    spec = importlib.util.spec_from_file_location("native", path)
    native = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(native)
    found = {}

    def instead(query):
        for n in range(3):
            table = f"nobody{n}"
            query = lambda sql, port=ports[n]: native.request(port, "/query", sql)
            values = ", ".join(f"({i}, 'v{i}')" for i in range(1, 9))
            query(f"INSERT INTO {table} (id, t) VALUES {values}")
            time.sleep(1)
            found[table] = sorted(r["id"] for r in query(f"SELECT id FROM {table}"))
        raise KeyboardInterrupt

    asked, ports = native.request, []

    def remember(port, path, sql=None):
        if port not in ports:
            ports.append(port)
        return asked(port, path, sql)

    native.request, native.seed = remember, instead
    with tempfile.TemporaryDirectory(dir=ROOT) as folder:
        try:
            native.exercise(BINARY, pathlib.Path(folder))
        except KeyboardInterrupt:
            pass
    s.note("three servers, one table through each: INSERT INTO nobody0 (id, t) VALUES (1, 'v1'), … (8, 'v8'), also nobody1 and nobody2; then SELECT id", json.dumps(found))
    return (REPAIRED if found and all(v == list(range(1, 9)) for v in found.values()) else STILL if found else UNKNOWN), ""


# --------------------------------------------------------------------------- gRPC

GRPC = {}


def grpc_client(s):
    import grpc
    if not GRPC:
        from grpc_tools import protoc
        out = tempfile.mkdtemp(dir=ROOT)
        proto = pathlib.Path(__file__).resolve().parents[1] / "crates/reddb-grpc-proto/proto"
        assert protoc.main(["protoc", f"-I{proto}", f"--python_out={out}", f"--grpc_python_out={out}", str(proto / "reddb.proto")]) == 0
        sys.path.insert(0, out)
        import reddb_pb2
        import reddb_pb2_grpc
        GRPC.update(pb=reddb_pb2, stubs=reddb_pb2_grpc)
    return GRPC["stubs"].RedDbStub(grpc.insecure_channel(f"127.0.0.1:{s.grpc}")), GRPC["pb"]


def grpc_try(s, method, text, token):
    import grpc
    stub, pb = grpc_client(s)
    try:
        getattr(stub, method)(pb.QueryRequest(query=text), metadata=[("authorization", "Bearer " + token)], timeout=30)
        code, detail = "OK", ""
    except grpc.RpcError as error:
        code, detail = error.code().name, error.details()
    s.note(f"gRPC {method}: {text}", f"{code} {detail}")
    return code


@check("Every documented function and type example")
def _(_s):
    s = Server()
    _s.notes = s.notes
    try:
        script = pathlib.Path(__file__).with_name("check-documented-sql.mjs")
        done = subprocess.run(["node", str(script), f"http://127.0.0.1:{s.http}"], capture_output=True, text=True, encoding="utf-8", timeout=300)
        lines = (done.stdout + done.stderr).strip().splitlines()
        s.notes += lines[:-1]
        return (REPAIRED if done.returncode == 0 else STILL if done.returncode == 2 else UNKNOWN), lines[-1] if lines else "no answer"
    finally:
        s.stop()


def main():
    global BINARY, OLD, ROOT
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True, type=pathlib.Path)
    parser.add_argument("--old", type=pathlib.Path, help="an old program, for the checks of old folders")
    parser.add_argument("--only", default="")
    parser.add_argument("--json", type=pathlib.Path)
    options = parser.parse_args()
    BINARY = str(options.binary.resolve(strict=True))
    OLD = str(options.old.resolve(strict=True)) if options.old else None
    ROOT = tempfile.mkdtemp(prefix="red-checks-")
    print(red("version")[1] or red("--version")[1], flush=True)
    results, plain = [], None
    try:
        for title, function in CHECKS:
            if options.only.lower() not in title.lower():
                continue
            if plain is None or plain.process.poll() is not None:
                plain = Server()
            plain.notes = []
            begin = time.monotonic()
            try:
                answer = function(plain)
                verdict, detail = answer if isinstance(answer, tuple) else (answer, "")
            except Exception as error:
                verdict, detail = UNKNOWN, f"{type(error).__name__}: {error}"
            if plain.process.poll() is not None:
                detail += f" | the server stopped: {plain.log.read_text(errors='replace')[-300:]}"
            results.append({"check": title, "result": verdict, "detail": detail, "steps": plain.notes})
            print(f"\n=== {title}\n    {verdict.upper()}  {detail}  ({time.monotonic() - begin:.1f} s)", flush=True)
            for note in plain.notes[-24:]:
                print("    " + note, flush=True)
    finally:
        for server in (plain, LOGIN.get("server")):
            if server:
                server.stop()
        shutil.rmtree(ROOT, ignore_errors=True)
    print("\n\n=== Summary")
    for r in results:
        print(f"{r['result']:12} {r['check']}  {r['detail'][:200]}")
    print({v: sum(r["result"] == v for r in results) for v in (STILL, REPAIRED, UNKNOWN)})
    if options.json:
        options.json.write_text(json.dumps(results, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
