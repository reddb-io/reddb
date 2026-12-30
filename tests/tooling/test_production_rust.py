"""End-to-end checks for normalized production line counting."""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
SCRIPT = Path(__file__).resolve().parents[2] / "scripts/bench/production_rust.py"
class ProductionRustTests(unittest.TestCase):
    def setUp(self):
        repo = tempfile.TemporaryDirectory()
        self.addCleanup(repo.cleanup)
        self.root = Path(repo.name)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.git("init", "-q")
        self.source = self.root / "crate with spaces" / "lib.rs"
        self.source.parent.mkdir()
    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, env=self.env).decode().strip()
    def tree(self, source):
        self.source.write_text(source, encoding="utf8")
        self.git("add", ".")
        return self.git("write-tree")
    def compare(self, base, candidate):
        return subprocess.run(
            [sys.executable, "-B", SCRIPT, base, candidate], cwd=self.root,
            env=self.env, text=True, capture_output=True,
        )
    def test_changed_module_declaration_excludes_unchanged_external_subtree(self):
        sub = self.source.parent / "checks"
        sub.mkdir()
        (sub / "mod.rs").write_text("mod helper;\n", encoding="utf8")
        (sub / "helper.rs").write_text("const X: u8 = 1;\n", encoding="utf8")
        base = self.tree("mod checks;const A:u8=1;const B:u8=2;")
        candidate = self.tree("""
            // Standalone comments do not count.
            const A: u8 = 1;
            #[cfg(test)]
            mod checks;
            #[cfg(test)]
            mod inline { fn helper() {} }
            #[test]
            #[ignore]
            fn case() {}
            /* Also ignore
               block comments. */
            const B: u8 = 2;
        """)
        self.source.write_text("dirty checkout", encoding="utf8")
        result = self.compare(base, candidate)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), {
            "base": 5, "candidate": 2, "removed": 3, "reduction_pct": 60.0,
        })
        self.assertEqual(self.source.read_text(), "dirty checkout")
    def test_extern_type_without_test_code_is_valid_for_rustfmt(self):
        tree = self.tree('extern "C" { pub type SyncFile; }')
        result = self.compare(tree, tree)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["removed"], 0)
    def test_bench_attribute_alone_is_excluded(self):
        base = self.tree("const A: u8 = 1;")
        candidate = self.tree("const A: u8 = 1;\n#[bench]\nfn measure() {}")
        result = self.compare(base, candidate)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["candidate"], 1)
    def test_invalid_rust_must_not_report_a_reduction(self):
        result = self.compare(self.tree("const X: u8 = 1;"), self.tree("fn broken("))
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
if __name__ == "__main__":
    unittest.main()
