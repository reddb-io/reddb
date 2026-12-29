"""CLI regressions against an explicitly built binary.

Run: REDDB_BINARY_PATH=/path/to/red python3 tests/cli_dump_restore.py
"""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.request


class DumpRestore(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="reddb-dump-test-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.binary = os.environ["REDDB_BINARY_PATH"]

    def cli(self, *args, success=True, env=None):
        result = subprocess.run([self.binary, *map(str, args)], capture_output=True,
                                text=True, encoding="utf-8", timeout=60, env=env)
        if success:
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def dump(self, database, name):
        output = self.root / name
        self.cli("dump", "--path", database, "-o", output, env=self.environment(database))
        return output, [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]

    def test_values_survive_dump_restore_and_reopen(self):
        source = self.root / "source.rdb"
        self.cli("query", "--path", source,
                 "CREATE TABLE roundtrip (id INTEGER, payload TEXT, enabled BOOLEAN, absent TEXT)")
        payload = "aspas ' e \"; barra \\n; ação\nlinha"
        self.cli("query", "--path", source,
                 "INSERT INTO roundtrip (id,payload,enabled,absent) VALUES ($1,$2,$3,$4)",
                 "-p", "9223372036854775807", "--param-type", "int",
                 "-p", payload, "--param-type", "text", "-p", "true", "-p", "null")
        dump, records = self.dump(source, "source.jsonl")
        row = next(record["fields"] for record in records if record.get("collection") == "roundtrip")
        self.assertEqual(row, {"id": {"$int": "9223372036854775807"},
                               "payload": payload, "enabled": True, "absent": None})
        self.assertFalse(any(
            (record.get("collection", "").startswith("red.")
             and record.get("collection") != "red.config")
            or record.get("collection", "").startswith("__red_schema_")
            or record.get("collection") == "red"
            for record in records))
        target = self.root / "target.rdb"
        self.cli("restore", "--path", target, "-i", dump)
        _, restored = self.dump(target, "restored.jsonl")
        self.assertEqual([r for r in restored if r.get("collection") == "roundtrip"],
                         [r for r in records if r.get("collection") == "roundtrip"])

    def test_rows_with_generated_columns_come_back(self):
        source, target = self.root / "source.rdb", self.root / "target.rdb"
        for sql in ("CREATE TABLE sums (id INTEGER PRIMARY KEY, n INTEGER, "
                    "twice INTEGER GENERATED ALWAYS AS (n * 2) VIRTUAL, "
                    "triple INTEGER GENERATED ALWAYS AS (n * 3) STORED)",
                    "INSERT INTO sums (id, n) VALUES (1, 5), (2, 6)"):
            self.cli("query", "--path", source, sql)
        dump, records = self.dump(source, "source.jsonl")

        def stored(records):
            rows = [record["fields"] for record in records if record.get("collection") == "sums"]
            return [(row["id"], row["n"], row["triple"]) for row in rows]

        self.assertEqual(stored(records), [(1, 5, 15), (2, 6, 18)])
        self.cli("restore", "--path", target, "-i", dump)
        _, restored = self.dump(target, "restored.jsonl")
        self.assertEqual(stored(restored), stored(records))

    def test_named_values_survive_single_and_bulk_export(self):
        source = self.root / "source.rdb"
        target = self.root / "restored.rdb"
        self.cli("query", "--path", source,
                 "CREATE TABLE batches (id INTEGER, label TEXT, detail TEXT)")
        self.cli("query", "--path", source,
                 "INSERT INTO batches (id, label, detail) VALUES (1, 'single', 'one')")
        self.cli("query", "--path", source,
                 "INSERT INTO batches (id, label, detail) VALUES "
                 "(3, 'same', NULL), (2, 'same', 'two'), (4, 'four', '')")

        # Compare each stage to the input, so identical omissions cannot cancel.
        expected = [
            {"id": 1, "label": "single", "detail": "one"},
            {"id": 2, "label": "same", "detail": "two"},
            {"id": 3, "label": "same", "detail": None},
            {"id": 4, "label": "four", "detail": ""},
        ]

        def check_rows(records):
            rows = [r["fields"] for r in records if r.get("collection") == "batches"]
            self.assertCountEqual(rows, expected)

        dump, exported = self.dump(source, "source.jsonl")
        check_rows(exported)
        self.cli("restore", "--path", target, "-i", dump)
        _, reopened = self.dump(target, "restored.jsonl")
        check_rows(reopened)

    def test_partial_restore_fails_in_text_and_json_modes(self):
        source = self.root / "invalid.jsonl"
        source.write_text('{"collection":"accepted","fields":{"id":1}}\nnot JSON\n', encoding="utf-8")
        for flags in [[], ["--json"]]:
            result = self.cli("restore", "--path", self.root / f"partial{len(flags)}.rdb",
                              "-i", source, *flags, success=False)
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn("line 2", result.stderr)
            if flags:
                self.assertFalse(json.loads(result.stderr.splitlines()[-1])["ok"])

    def test_restore_rejects_identifiers_containing_sql(self):
        source = self.root / "identifiers.jsonl"
        source.write_text(json.dumps({"collection": "rows; DROP TABLE protected",
                                      "fields": {"id": 1}}) + "\n", encoding="utf-8")
        result = self.cli("restore", "--path", self.root / "identifiers.rdb", "-i", source,
                          success=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsupported collection identifier", result.stderr)

    def test_incomplete_legacy_bulk_export_preserves_the_destination(self):
        dump = self.root / "legacy.jsonl"
        rows = [{"id": 1}, {}, {"id": 2}, {}]
        dump.write_text("".join(json.dumps({"collection": "saved", "fields": row}) + "\n"
                                for row in rows), encoding="utf-8")
        for mode, flags in [("text", []), ("json", ["--json"])]:
            for existing in (False, True):
                with self.subTest(mode=mode, existing=existing):
                    dest = self.root / f"{mode}-{existing}.rdb"
                    if existing:
                        self.cli("query", "--path", dest, "INSERT INTO saved (id) VALUES (99)")
                    result = self.cli("restore", "--path", dest, "-i", dump, *flags, success=False)
                    self.assertNotEqual(result.returncode, 0)
                    error = result.stderr
                    if flags:
                        envelope = json.loads(error.splitlines()[-1])
                        self.assertFalse(envelope["ok"])
                        error = envelope["error"]
                    self.assertIn("2 row(s) without fields, first at line 2", error)
                    if existing:
                        _, records = self.dump(dest, f"{mode}-after.jsonl")
                        self.assertEqual([r["fields"] for r in records
                                          if r.get("collection") == "saved"], [{"id": 99}])
                    else:
                        self.assertFalse(dest.exists())

        # A current export has definitions. There, an empty row must not keep
        # the others from coming back.
        source = self.root / "current.rdb"
        self.cli("query", "--path", source, "INSERT INTO saved (id) VALUES (99)")
        dump, records = self.dump(source, "current.jsonl")
        with dump.open("a", encoding="utf-8") as out:
            out.write(json.dumps({"collection": "saved", "fields": {}}) + "\n")
        dest = self.root / "current-restored.rdb"
        result = self.cli("restore", "--path", dest, "-i", dump, success=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"line {len(records) + 1}: invalid fields", result.stderr)
        _, records = self.dump(dest, "current-after.jsonl")
        self.assertEqual([r["fields"] for r in records
                          if r.get("collection") == "saved"], [{"id": 99}])

    def test_restore_exact_number_envelopes(self):
        fields = {"signed": {"$int": "9223372036854775807"},
                  "unsigned": {"$uint": "18446744073709551615"},
                  "amount": {"$decimal": "1234567890.123456789"}}
        source = self.root / "numbers.jsonl"
        source.write_text(json.dumps({"collection": "exact_numbers", "fields": fields}) + "\n", encoding="utf-8")
        target = self.root / "numbers.rdb"
        self.cli("restore", "--path", target, "-i", source)
        _, records = self.dump(target, "numbers-restored.jsonl")
        self.assertEqual([r["fields"] for r in records if r.get("collection") == "exact_numbers"],
                         [fields])

    def test_selected_collection_retains_config_and_override_preserves_it(self):
        source = self.root / "config-source.rdb"
        self.cli("query", "--path", source, "SET CONFIG demo.enabled = true")
        self.cli("query", "--path", source, "SET CONFIG demo.enabled = false")
        self.cli("query", "--path", source, "INSERT INTO original (id) VALUES (1)")
        dump = self.root / "selected.jsonl"
        self.cli("dump", "--path", source, "--collection", "original", "-o", dump)
        records = [json.loads(line) for line in dump.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(records[0]["kind"], "reddb.definitions.v1")
        self.assertEqual({r["collection"] for r in records[1:]}, {"original", "red.config"})
        target = self.root / "config-target.rdb"
        self.cli("restore", "--path", target, "--collection", "renamed", "-i", dump)
        _, restored = self.dump(target, "config-restored.jsonl")
        def custom_config(records):
            return [r for r in records if r.get("collection") == "red.config"
                    and r["fields"].get("key") == "demo.enabled"]
        self.assertEqual(custom_config(restored), custom_config(records))
        query = self.cli("query", "--path", target, "--json",
                         "SELECT $config.demo.enabled AS enabled")
        self.assertFalse(json.loads(query.stdout)["data"]["rows"][0]["enabled"])
        self.assertEqual([r["fields"] for r in restored if r.get("collection") == "renamed"],
                         [{"id": 1}])

    @staticmethod
    def environment(database):
        """With the certificate that `server` stored for this database, if any."""
        certificate = database.with_suffix(".certificate")
        if not certificate.exists():
            return None
        return {**os.environ, "REDDB_CERTIFICATE_FILE": str(certificate)}

    @contextmanager
    def server(self, database, admin):
        """A server that is asked to make `admin` its first administrator."""
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        log = self.root / f"{database.stem}-{admin}.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [self.binary, "server", "--path", str(database),
                 "--http-bind", f"127.0.0.1:{port}", "--require-auth", "--vault",
                 "--bootstrap-preset", "production", "--bootstrap-admin", admin,
                 "--bootstrap-admin-password", f"password-of-{admin}",
                 "--bootstrap-cert-out", str(database.with_suffix(".certificate"))],
                stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                env=self.environment(database))
        try:
            for _ in range(240):
                if self.login(port, admin) != 0:
                    break
                if process.poll() is not None:
                    self.fail(log.read_text(encoding="utf-8", errors="replace"))
                time.sleep(0.25)
            yield port
        finally:
            process.terminate()
            process.wait(60)

    @staticmethod
    def login(port, user):
        body = json.dumps({"username": user, "password": f"password-of-{user}"})
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/auth/login", body.encode(),
            {"content-type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=30) as answer:
                return answer.status
        except urllib.error.HTTPError as error:
            return error.code
        except OSError:
            return 0

    def test_restore_leaves_the_first_administrator_to_the_target(self):
        dump = self.root / "with-users.jsonl"
        dump.write_text("\n".join(json.dumps({"collection": "red.config", "fields": fields})
                                  for fields in [
            {"key": "system.bootstrap.completed", "value": True},
            {"key": "system.bootstrap.preset", "value": "simple"},
            {"key": "system.bootstrap.first_admin_id", "value": "source"},
            {"key": "app.color", "value": "blue"},
        ]) + "\n", encoding="utf-8")

        def bootstrap(database):
            _, records = self.dump(database, "bootstrap.jsonl")
            settings = [r["fields"] for r in records if r.get("collection") == "red.config"]
            self.assertIn("blue", [s["value"] for s in settings if s["key"] == "app.color"])
            return sorted((s["key"], s["value"]) for s in settings
                          if s["key"].startswith("system.bootstrap."))

        fresh = self.root / "fresh.rdb"
        self.cli("restore", "--path", fresh, "-i", dump)
        self.assertEqual(bootstrap(fresh), [])
        with self.server(fresh, "first") as port:
            self.assertEqual(self.login(port, "first"), 200)

        used = self.root / "used.rdb"
        with self.server(used, "owner") as port:
            self.assertEqual(self.login(port, "owner"), 200)
        self.cli("restore", "--path", used, "-i", dump)
        self.assertEqual(bootstrap(used), [
            ("system.bootstrap.completed", True),
            ("system.bootstrap.first_admin_id", "owner"),
            ("system.bootstrap.preset", "production")])
        with self.server(used, "second") as port:
            self.assertEqual(self.login(port, "second"), 401)
            self.assertEqual(self.login(port, "owner"), 200)

    def test_restore_rejects_retired_config_collection(self):
        retired = self.root / "retired-config.jsonl"
        retired.write_text(json.dumps({
            "collection": "red_config",
            "fields": {"key": "legacy.enabled", "value": True},
        }) + "\n", encoding="utf-8")
        result = self.cli("restore", "--path", self.root / "retired-config.rdb",
                          "-i", retired, success=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("red_config", result.stderr)
        self.assertIn("retired", result.stderr)

    def test_restore_normalizes_legacy_keys_in_canonical_config(self):
        legacy = self.root / "legacy-config.jsonl"
        legacy.write_text("\n".join(json.dumps(record) for record in [{
            "collection": "red.config",
            "fields": {"key": "red.config.legacy.enabled", "value": True},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.auth.enabled", "value": False},
        }, {
            "collection": "red.config",
            "fields": {"key": "ai.default.provider", "value": "canonical"},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.ai.default.provider", "value": "legacy-newer"},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.config.queue.timeout", "value": "legacy-older"},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.queue.timeout", "value": "legacy-newer"},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.search.mode", "value": "losing-history"},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.config.search.mode", "value": "winning-history-1"},
        }, {
            "collection": "red.config",
            "fields": {"key": "red.config.search.mode", "value": "winning-history-2"},
        }]) + "\n", encoding="utf-8")
        target = self.root / "legacy-config.rdb"
        self.cli("restore", "--path", target, "-i", legacy)

        _, restored = self.dump(target, "legacy-config-restored.jsonl")
        rows = {r["fields"]["key"]: r["fields"]["value"] for r in restored
                if r.get("collection") == "red.config"
                and r["fields"].get("key") in {
                    "legacy.enabled", "auth.enabled", "ai.default.provider",
                    "queue.timeout", "search.mode"}}
        self.assertEqual(rows, {
            "legacy.enabled": True,
            "auth.enabled": False,
            "ai.default.provider": "canonical",
            "queue.timeout": "legacy-newer",
            "search.mode": "winning-history-2",
        })
        provider_values = [
            r["fields"].get("value") for r in restored
            if r.get("collection") == "red.config"
            and r["fields"].get("key") == "ai.default.provider"]
        self.assertEqual(provider_values.count("canonical"), 1)
        self.assertNotIn("legacy-newer", provider_values)
        search_values = [
            r["fields"].get("value") for r in restored
            if r.get("collection") == "red.config"
            and r["fields"].get("key") == "search.mode"]
        self.assertEqual(search_values, ["winning-history-1", "winning-history-2"])
        self.assertNotIn("losing-history", search_values)
        self.assertFalse(any(r.get("collection") == "red_config" for r in restored))
        self.assertFalse(any(
            r.get("collection") == "red.config"
            and r["fields"].get("key", "").startswith("red.")
            for r in restored))


if __name__ == "__main__":
    unittest.main()
