"""Run real, isolated source mutations against the fast Rust regression suite."""

from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from check_coverage import HERE, SOURCES, SRC


# Each edit changes one production expression. Matching exactly once keeps a
# future refactor from silently dropping a check or mutating a test instead.
MUTATIONS = {
    "encoding/base64.rs": [
        ("pairs(URL_SAFE)", "pairs(STANDARD)"),
        ("bits >> 40", "bits >> 39"),
        ("!input.len().is_multiple_of(4)", "false"),
        ("word & unused != 0", "word & (unused & 0xff) != 0"),
        ("if word >> 24 != 0 {", "if word >> 24 == 0 {"),
    ],
    "encoding/hex.rs": [
        ("byte >> 4", "byte >> 3"),
        ("i >= 10", "i > 10"),
        ("high | low == INVALID", "high & low == INVALID"),
        ("2 * i + offset", "i + offset"),
        ("input.len() / 2 != out.len()", "input.len() / 2 == out.len()"),
    ],
    "numeric.rs": [
        ("value < 0", "value <= 0"),
        ("n < 10)", "n <= 10)"),
        ("head >= 10_000", "head > 10_000"),
        ("chunk % 10_000", "chunk / 10_000"),
        ("head >= 100_000_000", "head > 100_000_000"),
    ],
    "text.rs": [
        ("if a == b", "if a != b"),
        ("long.chars().count()", "long.len()"),
        ("a.floor_char_boundary(prefix)", "a.ceil_char_boundary(prefix)"),
        ("x != *y", "x == *y"),
        ("left.min(*above) + 1", "left.min(*above) + 2"),
    ],
    "serde_json.rs": [
        ("buffer.clear();", "buffer.truncate(1);"),
        ("(key, value)) in values.iter().enumerate()", "(key, value)) in values.iter().rev().enumerate()"),
        ("(index, value) in values.iter().enumerate()", "(index, value) in values.iter().rev().enumerate()"),
        ("size > self.limit", "size >= self.limit"),
        ("if valid_number(value)", "if !valid_number(value)"),
        ("if integral && I64_RANGE.contains(value)", "if integral"),
        ("b < 0x20", "b < 0x1f"),
    ],
    "utils/json.rs": [
        ("if duplicate {", "if duplicate && entries.len() > 8 {"),
        ("self.depth >= JSON_MAX_NESTING_DEPTH", "self.depth > JSON_MAX_NESTING_DEPTH"),
        ("0x00..=0x1f", "0x00..0x1f"),
        ("(code - 0xD800) << 10", "(code - 0xD800) << 9"),
        ("significant_digits > 15", "significant_digits > 17"),
        ("power - fraction", "power + fraction"),
        ("n != 0.0 || !nonzero_mantissa(s)", "n == 0.0 || !nonzero_mantissa(s)"),
    ],
}


def run_tests(root):
    # Build the library without cfg(test), exactly as for the coverage gate.
    library = "libprimitive_compat.rlib"
    suite = root / "regressions.exe"
    for args in [
        ["--crate-name", "primitive_compat", "--crate-type", "rlib",
         "scripts/primitive_compat/lib.rs", "-o", library],
        ["--test", HERE / "regressions.rs", "--extern", f"primitive_compat={library}", "-o", suite],
    ]:
        subprocess.run(["rustc", "--edition=2021", *args], cwd=root, check=True, timeout=90)

    result = subprocess.run([suite, "--test-threads=1", "--color=never"], cwd=root,
                            capture_output=True, text=True, encoding="utf-8", timeout=60)
    outcomes = dict(re.findall(r"^test (\S+) \.\.\. (ok|FAILED)$", result.stdout, re.M))
    failed = {name for name, status in outcomes.items() if status == "FAILED"}
    if (not outcomes or result.returncode != (101 if failed else 0)
            or f"{len(outcomes)-len(failed)} passed; {len(failed)} failed; 0 ignored" not in result.stdout):
        raise RuntimeError(f"Incomplete regression run\n{result.stdout}\n{result.stderr}")
    return set(outcomes), failed


def check(root):
    if set(MUTATIONS) != set(SOURCES) or not all(MUTATIONS.values()):
        raise ValueError("Every coverage source must have mutations")
    for path in [HERE / "lib.rs", SRC / "utils/mod.rs", *(SRC / name for name in SOURCES)]:
        dest = root / path.relative_to(HERE.parents[1])
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, dest)

    baseline, failed = run_tests(root)
    if failed:
        raise RuntimeError(f"Unmodified tests failed: {sorted(failed)}")
    survivors = []
    for name, changes in MUTATIONS.items():
        path = root / SRC.relative_to(HERE.parents[1]) / name
        original = path.read_text(encoding="utf-8")
        killed = 0
        for old, new in changes:
            # Production items can follow a test module. The rlib is built
            # without cfg(test), so a test-only edit necessarily survives.
            if old == new or original.count(old) != 1:
                raise ValueError(f"{name}: stale mutation {old!r}")
            path.write_text(original.replace(old, new, 1), encoding="utf-8")
            tests, failed = run_tests(root)
            if tests != baseline:
                raise RuntimeError(f"{name}: regression inventory changed")
            if failed:
                killed += 1
            else:
                survivors.append(f"{name}: {old} -> {new}")
        path.write_text(original, encoding="utf-8")
        print(f"{name}: killed {killed}/{len(changes)}", flush=True)
    if survivors:
        raise SystemExit("Surviving mutations:\n" + "\n".join(survivors))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="reddb-mutants-") as directory:
        check(Path(directory))
