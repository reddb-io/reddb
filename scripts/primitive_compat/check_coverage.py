"""Measure the production sources with the LLVM tools shipped with rustc."""

import json
import os
from pathlib import Path
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
SRC = HERE.parents[1] / "crates/reddb-types/src"
SOURCES = (
    "encoding/base64.rs",
    "encoding/hex.rs",
    "numeric.rs",
    "text.rs",
    "serde_json.rs",
    "utils/json.rs",
)
MINIMUM = {"lines": 98, "regions": 98, "functions": 100}


def output(*command, env=None):
    return subprocess.check_output(command, cwd=HERE, text=True, encoding="utf-8", env=env)


def measure(directory):
    host = next(s.split()[1] for s in output("rustc", "-vV").splitlines() if s.startswith("host:"))
    tools = Path(output("rustc", "--print", "sysroot").strip()) / "lib/rustlib" / host / "bin"
    env = os.environ.copy()
    env.pop("CARGO_ENCODED_RUSTFLAGS", None)
    env["RUSTFLAGS"] = "-C instrument-coverage -C link-dead-code"
    env["LLVM_PROFILE_FILE"] = str(directory / "%m-%p.profraw")

    # The much larger upstream vector suite runs separately without instrumentation.
    build = output(
        "cargo", "test", "--release", "--locked", "--no-run",
        "--test", "base64_tables", "--test", "compat", "--test", "limits", "--test", "regressions",
        "--message-format=json-render-diagnostics", "--target-dir", directory / "target", env=env,
    )
    objects = []
    for message in map(json.loads, build.splitlines()):
        if binary := message.get("executable"):
            subprocess.run([binary, "--quiet"], env=env, cwd=HERE, check=True)
            objects.extend(["-object", binary])

    profile = directory / "merged.profdata"
    subprocess.run(
        [tools / "llvm-profdata", "merge", "-sparse", *directory.glob("*.profraw"), "-o", profile],
        check=True,
    )
    export = output(
        tools / "llvm-cov", "export", "--summary-only", f"-instr-profile={profile}", *objects
    )
    return json.loads(export)["data"][0]["files"]


def check(files):
    results = {Path(f["filename"]).resolve(): f["summary"] for f in files}
    failures = []
    for name in SOURCES:
        summary = results.get(SRC / name)
        if not summary:
            failures.append(f"{name} missing from LLVM report")
            continue
        for metric, minimum in MINIMUM.items():
            covered = summary[metric]["covered"]
            total = summary[metric]["count"]
            percent = covered * 100 / total if total else 0
            print(f"{name:22} {metric:10} {covered:4}/{total:<4} {percent:6.2f}%")
            if not total or covered * 100 < minimum * total:
                failures.append(f"{name} needs at least {minimum}% {metric} coverage")
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(measure(Path(temp)))
