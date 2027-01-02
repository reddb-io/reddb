#!/usr/bin/env python3
import io
import json
import os
import re
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

import sql_ingress as bench


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def respond(self, body, status=200):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        server = self.server
        if self.path == "/health/ready":
            return self.respond(dict(ok=True, role="router", stateless=True, ready=True, node_id=server.node))
        if self.path.split("?")[0] != "/cluster/topology":
            return self.respond({}, 404)
        view = dict(cluster_id=server.cluster, ranges=[dict(collection=t) for t in server.tables],
                    peers=[dict(node_id=n, is_witness=False) for n in ("m1", "m2")])
        if server.router:
            view.update(ok=True, role="router")
        else:
            view.update(node_id=server.node)
        self.respond(view)

    def do_POST(self):
        server = self.server
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path != "/query" or set(request) != {"query"}:
            return self.respond({}, 400)
        if self.headers.get("Authorization") != server.auth:
            return self.respond({"error": self.headers.get("Authorization")}, 401)
        sql = request["query"]
        rows, columns, affected = [], [], 0
        with server.lock:
            server.calls.append(sql)
            create = re.fullmatch(r"CREATE TABLE (\w+) \(id BIGINT PRIMARY KEY, payload TEXT\) PARTITION BY HASH \(id\)", sql)
            insert = re.fullmatch(r"INSERT INTO (\w+) \(id,payload\) VALUES \((\d+),'(ingress-\d+)'\)", sql)
            select = re.fullmatch(r"SELECT id,payload FROM (\w+)(?: WHERE id = (\d+))?", sql)
            if create and create[1] not in server.tables:
                server.tables[create[1]] = {}
                rows, columns = [{"message": "created"}], ["message"]
            elif insert and int(insert[2]) not in server.tables[insert[1]]:
                server.tables[insert[1]][int(insert[2])] = insert[3]
                affected = 1
            elif select:
                columns = ["id", "payload"]
                rows = [dict(id=k, payload=v) for k, v in server.tables[select[1]].items()
                        if select[2] is None or k == int(select[2])]
            else:
                return self.respond({"ok": False, "error": "unexpected SQL"})
        statement = sql.split()[0].lower()
        body = dict(ok=True, statement=statement,
                    result=dict(columns=columns, records=[{"values": row} for row in rows]))
        if server.router:
            body.update(rows=rows, columns=columns, affected=affected, affected_rows=affected)
        else:
            body.update(record_count=len(rows))
            if affected:
                body.update(affected_rows=affected, statement_type=statement)
        server.alter(sql, body)
        self.respond(body)


class IngressTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.servers = []
        for name in ("m1", "m2", "r1", "r2"):
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.name = name
            server.url = f"http://127.0.0.1:{server.server_port}"
            thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
            thread.start()
            cls.servers.append(server)
            cls.addClassCleanup(server.server_close)
            cls.addClassCleanup(server.shutdown)

    def setUp(self):
        stores = {"m": {}, "r": {}}
        lock = threading.Lock()
        for server in self.servers:
            server.node = server.name
            server.router = server.name.startswith("r")
            server.cluster = server.name[0]
            server.tables = stores[server.cluster]
            server.lock, server.calls, server.auth = lock, [], None
            server.alter = lambda sql, body: None
        m1, m2, r1, r2 = self.servers
        self.args = ["--members", m1.url, m2.url, "--routers", r1.url, r2.url,
                     "--workers", "3", "--warmup", "3", "--operations", "7", "--rounds", "2"]

    def run_cli(self, status, *extra):
        output = io.StringIO()
        with redirect_stdout(output):
            code = bench.main([*self.args, *extra])
        report = json.loads(output.getvalue())
        self.assertEqual(code, status, report)
        if status:
            self.assertEqual(report["status"], "invalid")
            self.assertTrue(report["failures"])
            self.assertNotIn("summary", report)
        return report

    def test_balanced_authenticated_work_and_full_verification(self):
        for server in self.servers:
            server.auth = "Bearer only-in-env"
        with patch.dict(os.environ, {"TEST_BEARER": "only-in-env"}):
            report = self.run_cli(0, "--token-env", "TEST_BEARER")
        self.assertNotIn("only-in-env", json.dumps(report))
        self.assertEqual(report["status"], "valid-diagnostic")
        self.assertEqual(report["failures"], [])
        self.assertEqual([s["arm"] for s in report["samples"]], ["members", "routers", "routers", "members"])
        self.assertEqual([s["first_measured_id"] for s in report["samples"]], [4, 4, 14, 14])
        self.assertEqual(len(set(report["tables"].values())), 2)
        for arm in ("members", "routers"):
            self.assertEqual(report["verification"][arm], {"acknowledged": 20, "verified_by_endpoint": [20, 20]})
            for op in ("insert", "select"):
                stats = report["summary"][arm][op]
                self.assertEqual(stats["operations"], 14)
                self.assertAlmostEqual(stats["ops_s"] * stats["seconds"], 14)
                self.assertGreaterEqual(stats["p99_us"], stats["p50_us"])
        for server in self.servers:
            self.assertTrue(any(q.startswith("INSERT") for q in server.calls))
            self.assertTrue(any("WHERE id" in q for q in server.calls))
            self.assertEqual(len(server.tables), 1)
        self.assertEqual(next(iter(self.servers[0].tables.values())), next(iter(self.servers[2].tables.values())))

    def test_ambiguous_stored_write_is_not_retried_or_counted(self):
        def break_ack(sql, body):
            if sql.startswith("INSERT"):
                body["affected_rows"] = True
        self.servers[0].alter = break_ack
        report = self.run_cli(1)
        inserted = next(iter(self.servers[0].tables.values()))
        self.assertLess(report["verification"]["members"]["acknowledged"], len(inserted))
        self.assertEqual(sum(q.startswith("INSERT") for s in self.servers for q in s.calls), len(inserted))

    def test_router_disagrees_with_nested_rows(self):
        def alter(sql, body):
            if "WHERE id" in sql:
                body["rows"] = []
        self.servers[2].alter = alter
        self.assertEqual(self.run_cli(1)["failures"][0]["error"], "inconsistent router result")

    def test_wrong_point_value(self):
        def alter(sql, body):
            if "WHERE id" in sql:
                body["result"]["records"][0]["values"]["payload"] = "wrong"
        self.servers[0].alter = alter
        self.assertIn("wrong ID or payload", self.run_cli(1)["failures"][0]["error"])

    def test_lost_acknowledged_id_on_one_endpoint(self):
        def alter(sql, body):
            if sql.startswith("SELECT") and "WHERE" not in sql:
                body["result"]["records"].pop()
                body["record_count"] -= 1
        self.servers[1].alter = alter
        self.assertEqual(self.run_cli(1)["failures"][0]["error"], "missing 1 acknowledged IDs")

    def test_duplicate_replacing_an_acknowledged_id(self):
        def alter(sql, body):
            if sql.startswith("SELECT") and "WHERE" not in sql:
                records = body["result"]["records"]
                records[-1] = records[0]
        self.servers[0].alter = alter
        self.assertEqual(self.run_cli(1)["failures"][0]["error"], "unexpected or duplicate ID")

    def test_200_error_and_malformed_acknowledgments(self):
        for field, value in (("ok", False), ("error", "uncertain"), ("affected_rows", 0),
                             ("statement_type", "update"), ("record_count", 1), ("result", {})):
            with self.subTest(field=field):
                def alter(sql, body):
                    if sql.startswith("INSERT"):
                        body[field] = value
                self.servers[0].alter = alter
                report = self.run_cli(1)
                self.assertEqual(report["failures"][0]["operation"], "insert")

    def test_nearest_rank_and_total_time(self):
        values = [n * 1000 for n in range(100, 0, -1)]
        stats = bench.metrics(values, 2)
        self.assertEqual((stats["ops_s"], stats["p50_us"], stats["p99_us"]), (50, 50, 99))

    def test_non_200_does_not_echo_bearer(self):
        with patch.dict(os.environ, {"TEST_BEARER": "sensitive"}):
            report = self.run_cli(1, "--token-env", "TEST_BEARER")
        self.assertNotIn("sensitive", json.dumps(report))
        self.assertEqual(report["failures"][0]["error"], "HTTP 401")

    def test_routers_pointing_to_the_member_cluster_are_rejected_before_ddl(self):
        for router in self.servers[2:]:
            router.cluster = self.servers[0].cluster
        report = self.run_cli(1)
        self.assertIn("distinct REDDB_CLUSTER_ID", report["failures"][0]["error"])
        self.assertFalse(any(server.calls for server in self.servers))

    def test_mixed_cluster_rejected_before_ddl(self):
        self.servers[3].cluster = "other"
        self.run_cli(1)
        self.assertFalse(any(s.calls for s in self.servers))

    def test_member_url_in_router_pool_rejected_before_ddl(self):
        self.servers[2].router = False
        self.run_cli(1)
        self.assertFalse(any(s.calls for s in self.servers))

    def test_invalid_inputs_fail_before_traffic(self):
        with patch.dict(os.environ, {"EMPTY_TOKEN": ""}), redirect_stderr(io.StringIO()):
            for extra in (["--rounds", "3"], ["--workers", "0"], ["--warmup", "0"], ["--timeout", "nan"],
                          ["--members", "http://user:password@host"], ["--token-env", "EMPTY_TOKEN"]):
                with self.subTest(extra=extra), self.assertRaises(SystemExit):
                    bench.options(self.args + extra)


if __name__ == "__main__":
    unittest.main()
