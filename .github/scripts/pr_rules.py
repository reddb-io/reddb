"""What a pull request needs, by the files it changes.

usage: pr_rules.py <base> <head>

- A change of the program needs a changeset. Documentation and tests need none.
- A change of the Rust program or of its tests runs the unit and integration tests.
- A change of storage, log, recovery or replication should bring a kill test.
"""
import os
import re
import subprocess
import sys

PROGRAM = re.compile(
    r"^(crates|src|drivers|packages|vendor|docker|charts)/|^Cargo\.(toml|lock)$|^(Dockerfile[^/]*|install\.sh)$"
)
NOT_PROGRAM = re.compile(
    r"(^|/)(tests?|benches|bench|examples?|fixtures|__tests__)/"
    r"|(^|[/_.])tests?\.(rs|py|[cm]?[jt]sx?|go|php)$"
    r"|\.md$|^packages/(docs-site|browser-example)/|^crates/unreliable-libc/"
)
TESTED = re.compile(
    r"^(crates|src|tests|testdata|vendor)/(?!.*\.md$)|^Cargo\.(toml|lock)$|^rust-toolchain\.toml$|^\.(config|cargo)/"
    r"|^scripts/nextest-e2e-shard\.sh$|^\.github/workflows/tests\.yml$|^\.github/scripts/integration_shard\.py$"
)
KILL = re.compile(
    r"^crates/reddb-file/src/"
    r"|^crates/reddb-engine/src/storage/"
    r"|^crates/reddb-server/src/(replication|cluster)/"
    r"|^crates/reddb-server/src/storage/(engine|wal|transaction|unified|compact|encryption|backend)(/|\.rs$)"
    r"|^crates/reddb-server/src/runtime/[^/]*"
    r"(checkpoint|recover|replica|replication|wal|mvcc|snapshot|backup|fork|generation|lease|memory_admission|lifecycle)"
)
KILL_TEST = re.compile(r"^\+.*\bfn \w*(crash|kill|power|torn)\w*\(", re.MULTILINE)
CHANGESET = re.compile(r"^\.changeset/(?!README\.md$)[^/]+\.md$")

HELP = """This pull request changes the program and has no changeset, so a release would not mention it:
  {}
Run `pnpm changeset` and commit the new file: `patch` for a repair, `minor` for something new.
Run `pnpm changeset --empty` instead when nobody who uses RedDB can notice the change."""


def needs(changes):
    """Return undescribed program files, selected checks and the kill test warning."""
    program = [path for _, path in changes if PROGRAM.search(path) and not NOT_PROGRAM.search(path)]
    # A version pull request takes the changesets away.
    described = any(CHANGESET.search(path) for _, path in changes)
    return ([] if described else program, routes(changes),
            any(KILL.search(path) for path in program))


def routes(changes):
    selected = set()
    for _, path in changes:
        if TESTED.search(path):
            selected.update(("compile", "primitives", "tests"))
        elif path.startswith(("docs/", "packages/docs-site/")):
            selected.add("docs")
            if path.endswith((".rs", ".proto", "/Cargo.toml", "/Cargo.lock")):
                selected.update(("compile", "primitives"))
        elif path == "README.md" or path.endswith("/README.md"):
            selected.add("readme")
        elif path == ".github/workflows/quick-checks.yml":
            selected.add("primitives")
        elif not (path.endswith(".md") or path.startswith((
            "bench/", "reports/", ".changeset/", ".red/", ".github/workflows/",
        )) or path in {
            ".github/scripts/pr_rules.py", ".github/scripts/test_pr_rules.py",
            ".github/scripts/test_runner_policy.py", ".github/scripts/quick-check.py",
            "scripts/ci-contract.test.mjs", "scripts/release_tooling_contract.test.mjs",
        }):
            selected.update(("compile", "primitives"))
    return selected


def git(*args):
    return subprocess.check_output(["git", *args], text=True, encoding="utf-8", errors="replace")


def main(base, head):
    fields = git("diff", "--no-renames", "--name-status", "-z", base, head, "--").split("\0")
    changes = list(zip(fields[:-1:2], fields[1::2], strict=True))
    missing, selected, kill = needs(changes)
    event = os.environ.get("GITHUB_EVENT_NAME", "pull_request")
    if event != "pull_request" or os.environ.get("VERSION_PR") == "true":
        selected.discard("tests")
    if event in ("workflow_dispatch", "merge_group") or (
        event == "push" and os.environ.get("PUSH_BASE") != git("rev-parse", base).strip()
    ):
        selected.update(("compile", "primitives", "docs", "readme"))
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as file:
            for check in ("tests", "compile", "primitives", "docs", "readme"):
                print(f"{check}={str(check in selected).lower()}", file=file)
    if event != "pull_request":
        return
    if kill and not KILL_TEST.search(git("diff", base, head, "--", "*.rs")):
        print("::warning::This changes storage, log, recovery or replication and brings no kill test. "
              "Say in the pull request which one covers it.")
    # Dependabot can't write one. Its updates are part of the next version.
    if missing and os.environ.get("PR_AUTHOR") != "dependabot[bot]":
        raise SystemExit(HELP.format("\n  ".join(missing[:10])))


if __name__ == "__main__":
    main(*sys.argv[1:])
