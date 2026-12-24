"""One Linux process per source tree, no retries or timing comparison."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import traceback

root = Path(__file__).resolve().parent
patch = root / "diagnostic.patch"
verifier = root / "verify.py"
test = "runtime::query_exec::prefix_work::prefix_count_work"
arms = {
    "tests": ("7843a0f5d6bda73f956762d0658e093bac9c3279", "4127ea291f6983b1041b18c5b050070f684f1fb7",
              "fafe7344562477c19da5dfc7df18f208578ebda3"),
    "candidate": ("e115ab09395995ca6ee2c2da09e99beecf7fd001", "07799e4e0181b8f6f31391b4c756952c7ac5f25f",
                  "778337a93b0e38d4fa12e75340e099fbba7bfce7"),
}
expected_id = "0f8eb9cc93cc8e92cecd0fd92c3cf12faa19be5b"


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def git(*args, env=None):
    return subprocess.check_output(["git", *args], env=env).decode().strip()


def command(folder, name, args, timeout, env=None):
    print("RUN", folder.name, name, *args, flush=True)
    with (folder / (name + ".stdout")).open("xb") as out, (folder / (name + ".stderr")).open("xb") as err:
        try:
            code = subprocess.run(args, stdout=out, stderr=err, env=env, timeout=timeout).returncode
        except subprocess.TimeoutExpired:
            code = 124
    (folder / (name + ".rc")).write_text(str(code) + "\n")
    print("EXIT", folder.name, name, code, flush=True)
    if code:
        for suffix in ("stdout", "stderr"):
            log = (folder / f"{name}.{suffix}").read_text(errors="replace")
            if log:
                print(log[:3500] if name != "build" else log[-2500:])
    return code


def prepare(side, rev, source, expected):
    folder = root / side
    folder.mkdir()
    actual = git("rev-parse", rev + "^{tree}")
    require(actual == source, (side, "source", actual))
    index = Path(os.environ["RUNNER_TEMP"]) / ("prefix-index-" + side)
    require(not index.exists(), ("index exists", index))
    env = dict(os.environ, GIT_INDEX_FILE=str(index))
    git("read-tree", rev, env=env)
    git("apply", "--cached", "--whitespace=error", str(patch), env=env)
    instrumented = git("write-tree", env=env)
    require(instrumented == expected, (side, "diagnostic tree", instrumented))
    git("diff", "--check", source, instrumented)
    files = git("diff", "--name-only", source, instrumented).splitlines()
    require(len(files) == 7 and all(f.startswith("crates/reddb-server/src/runtime/") and
                                   f.endswith(".rs") for f in files), files)
    save(folder / "identity.json", dict(commit=rev, source=actual, tree=instrumented,
                                       files=files, workflow=os.environ["GITHUB_SHA"]))
    print("SOURCE", side, rev, actual, instrumented)
    return actual, instrumented, files


def production(label, a, b):
    delta = subprocess.check_output(["git", "diff", "--abbrev=9", a, b])
    (root / f"production-{label}.patch").write_bytes(delta)
    pid = subprocess.check_output(["git", "patch-id", "--stable"], input=delta).decode().split()[0]
    require(pid == expected_id, ("production patch", label, pid))
    print("PRODUCTION", label, pid)
    return [line for line in delta.splitlines() if not line.startswith((b"index ", b"@@ "))]


def execute(side, source, tree, files):
    folder = root / side
    git("restore", "--source=" + tree, "--staged", "--worktree", "--", ".")
    require(git("write-tree") == tree, "wrong checkout")
    git("diff", "--exit-code")
    git("diff", "--cached", "--check", source)
    require(not git("ls-files", "--others", "--exclude-standard", "--", "crates/reddb-server/src/runtime"), "unexpected untracked files")
    observations = folder / "observations.jsonl"
    require(not observations.exists(), ("evidence file exists", observations))
    env = dict(os.environ, PREFIX_SOURCE_TREE=source, PREFIX_DIAGNOSTIC_TREE=tree)
    fmt = command(folder, "format", ["rustfmt", "--edition", "2021", "--config",
                                     "skip_children=true", "--check", *files], 180, env)
    git("diff", "--exit-code")
    build = command(folder, "build", ["cargo", "test", "--locked", "-p", "reddb-io-server",
                                      "--lib", "--no-run", "--message-format=json-render-diagnostics"],
                    2100, env)
    require(build == 0, (side, "locked build exit", build))
    binaries = []
    for line in (folder / "build.stdout").read_text().splitlines():
        obj = json.loads(line)
        if (obj["reason"] == "compiler-artifact" and obj.get("executable") and
                obj["target"]["name"] == "reddb_server" and obj["profile"]["test"]):
            binaries.append(Path(obj["executable"]))
    require(len(binaries) == 1, (side, binaries))
    exe = binaries[0]
    digest = sha(exe)
    (folder / "binary.sha256").write_text(digest + "\n")
    print("BINARY", side, digest)
    require(git("write-tree") == tree, (side, "index changed"))
    git("diff", "--exit-code")
    require(not observations.exists(), "output must be unused")
    rc = command(folder, "test", [str(exe), "--ignored", "--exact", test,
                                  "--test-threads=1", "--nocapture"], 900,
                 dict(env, PREFIX_OBSERVATIONS=str(observations)))
    log = (folder / "test.stdout").read_text(errors="replace")
    single = (log.splitlines().count("running 1 test") == 1
              and log.count(f"test {test} ... ") == 1
              and log.count("test result: ok. 1 passed; 0 failed; 0 ignored;") == 1)
    raw = observations.read_bytes().splitlines() if observations.exists() else []
    info = dict(format=fmt, build=build, test=rc, single=single, lines=len(raw),
                binary=digest, after=sha(exe),
                observations=sha(observations) if observations.exists() else None)
    save(folder / "summary.json", info)
    print("OUTCOME", side, info)
    git("diff", "--exit-code")
    return info


def capture_error(tag):
    error = traceback.format_exc()
    (root / f"{tag}-error.log").write_text(error)
    print(error, flush=True)


require(git("rev-parse", "HEAD") == os.environ["GITHUB_SHA"], "wrong validation ref")
require(git("rev-parse", "HEAD^") == arms["candidate"][0], "wrong candidate")
require(git("rev-parse", "HEAD~2") == arms["tests"][0], "wrong tests commit")
require(git("diff", "--name-only", "HEAD^", "HEAD").splitlines() == [
    ".github/prefix-work/diagnostic.patch", ".github/prefix-work/run.py",
    ".github/prefix-work/verify.py", ".github/workflows/ci.yml"], "validation files changed")
require(sha(patch) == "914037f4b88c3b213c03d19983f4c82553b2a456f5389cb2e09ef0603bcbf401", "diagnostic digest")
require(sha(verifier) == "068773395967d749e1717f97b90dfc3893933c02db77328124b6c1485f6425ea", "verifier digest")
versions = {tool: subprocess.check_output([tool, flag]).decode().strip()
            for tool, flag in [("rustc", "-Vv"), ("cargo", "-V"), ("rustfmt", "-V"), ("python3", "-V")]}
save(root / "inputs.json", dict(versions=versions, patch=sha(patch), verifier=sha(verifier),
                                driver=sha(Path(__file__)), arms=arms, head=os.environ["GITHUB_SHA"]))
require(versions["rustfmt"] == "rustfmt 1.9.0-stable (59807616e1 2026-04-14)", versions)
require(versions["rustc"].startswith("rustc 1.95.0 "), versions)
prepared, results = {}, {}
for side, pins in arms.items():
    try:
        prepared[side] = prepare(side, *pins)
    except Exception:
        capture_error(side + "-prepare")
require(len(prepared) == 2, "unverified inputs")
require(production("source", arms["tests"][1], arms["candidate"][1]) ==
        production("instrumented", arms["tests"][2], arms["candidate"][2]), "production hunks differ")
for side in arms:
    try:
        results[side] = execute(side, *prepared[side])
    except Exception:
        capture_error(side)
paths = [root / side / "observations.jsonl" for side in arms]
verified = command(root, "verify", [sys.executable, str(verifier), *map(str, paths)], 180)
output = (root / "verify.stdout").read_text(errors="replace").splitlines()
slots = [line for line in output if line.startswith(("PASS tests ", "PASS candidate "))]
print("VERIFY", verified, len(slots), output[-1:] or "no output")
ok = (len(results) == 2 and len({info["binary"] for info in results.values()}) == 2
      and all(info["format"] == info["build"] == info["test"] == 0 and info["single"]
              and info["lines"] == 28 and info["binary"] == info["after"] for info in results.values())
      and verified == 0 and len(slots) == 56
      and output[-1:] == ["PASS 56 unique observations, both trees and both mode orders"])
save(root / "summary.json", dict(arms=results, verifier_exit=verified, slots=len(slots), passed=ok))
sys.exit(0 if ok else 1)
