import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import statistics
import subprocess
import sys

label = sys.argv[1]
tmp = Path(os.environ["RUNNER_TEMP"])
root = Path(__file__).resolve().parent
out = tmp / "cost-proof"
out.mkdir(exist_ok=True)
sides = ("base", "candidate")
manifest = json.loads((root / "manifest.json").read_text())
assert manifest["base"]["additions"] == manifest["candidate"]["additions"]
shutil.copyfile(root / "manifest.json", out / "manifest.json")


def git(*args):
    return subprocess.check_output(["git", *args]).decode().strip()


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def binary(side):
    return tmp / ("probe-" + side)


def run(side, suffix, log, **extra):
    names = (out / side / "list.txt").read_text().splitlines()
    selected = [n[:-6] for n in names if n.endswith("::" + suffix + ": test")]
    assert len(selected) == 1, selected
    cmd = [str(binary(side)), "--exact", selected[0], "--nocapture", "--test-threads=1"]
    try:
        test = subprocess.run(cmd, env={**os.environ, **extra}, timeout=120,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        status, raw = test.returncode, test.stdout
    except subprocess.TimeoutExpired as err:
        status, raw = 124, err.output or b""
    log.write_bytes(raw)
    text = raw.decode("utf8", "replace")
    if status or not extra:
        print(side, log.name, status, text)
    assert "running 1 test" in text and "test result:" in text, text
    return status, text


def build(side):
    dest = out / side
    dest.mkdir(exist_ok=True)
    expected = manifest[side]
    revision = expected["commit"]
    assert revision == git("rev-parse", "HEAD~4" if side == "base" else "HEAD^")
    git("restore", "--source=" + revision, "--worktree", "--staged", "--", ".")
    git("diff", "--exit-code")
    tree = git("write-tree")
    blobs = {path: git("rev-parse", ":" + path) for path in expected["blobs"]}
    assert tree == expected["tree"] and blobs == expected["blobs"]
    patch = root / (side + ".patch")
    assert sha(patch) == expected["patch"]
    git("apply", "--index", "--unidiff-zero", "--whitespace=error", str(patch))
    git("diff", "--cached", "--check", revision)
    probed = git("write-tree")
    assert probed == expected["with_probes"], (probed, expected)
    print("CHECKED", side, revision, tree, probed)
    command = ["cargo", "test", "--profile", "release-fast", "--locked", "-p",
               "reddb-io-server", "--lib", "--no-run", "--message-format=json-render-diagnostics"]
    bins = []
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as proc:
        for line in proc.stdout:
            note = json.loads(line)
            if (note.get("reason") == "compiler-artifact" and note.get("executable")
                    and note["target"]["name"] == "reddb_server" and note["profile"]["test"]):
                bins.append(note["executable"])
    assert proc.returncode == 0 and len(bins) == 1, (proc.returncode, bins)
    shutil.copy2(bins[0], binary(side))
    details = dict(commit=revision, tree=tree, blobs=blobs, with_probes=probed,
                   command=command, binary_sha256=sha(binary(side)), ref=os.environ["GITHUB_SHA"],
                   runner=os.environ["RUNNER_OS"], run=os.environ["GITHUB_RUN_ID"],
                   rustc=subprocess.check_output(["rustc", "-Vv"]).decode())
    (dest / "identity.json").write_text(json.dumps(details, indent=2) + "\n")
    (dest / "list.txt").write_bytes(subprocess.check_output([str(binary(side)), "--list"]))
    status, text = run(side, "fanout_strict_recovery_probe", dest / "strict.log")
    (dest / "strict.rc").write_text(str(status) + "\n")
    assert text.count("STRICT_BRANCH mode=Strict caller_held=false backed=true") == 1
    assert "STRICT_ERROR " in text and "injected row publication failure" in text
    assert text.count("STRICT_HANDLE ") == 6 and text.count("STRICT_COLD ") == 2
    if side == "base":
        assert status == 101 and "strict ACK revoked live handles" in text
        assert "STRICT_RESULT retained=0 cold=true" in text
    else:
        assert status == 0 and "STRICT_RESULT retained=4 cold=true" in text
    print("STRICT_EXPECTATION_MET", side, status)


def sample(side, kind, workers, n, trial, position):
    log = out / side / f"{kind}-{workers}-{trial:02}.log"
    status, text = run(side, "fanout_and_generic_success_cost", log,
                       COST_KIND=kind, COST_N=str(n), COST_WORKERS=str(workers))
    found = re.findall(r"COST_RESULT kind=(\w+) workers=(\d+) ops=(\d+) wall_ns=(\d+) "
                       r"cpu_ns=(\d+) syncs=(\d+) verified=true", text)
    assert status == 0 and len(found) == 1, text
    observed, width, ops, wall, cpu, syncs = found[0]
    assert observed == kind and int(width) == workers and int(ops) == n * workers
    assert min(int(wall), int(cpu)) > 0
    result = [trial, position, side, kind, workers, int(ops), int(wall), int(cpu), int(syncs)]
    print("SAMPLE", *result)
    return result


def measure():
    for side in sides:
        assert sha(binary(side)) == json.loads((out / side / "identity.json").read_text())["binary_sha256"]
    (out / "machine.txt").write_bytes(subprocess.check_output(["lscpu"]))
    cases = [("fanout", 1), ("rows", 1), ("fanout", 4), ("rows", 4)]
    failed = set()
    data = {case: [] for case in cases}
    with (out / "samples.tsv").open("w") as file:
        writer = csv.writer(file, delimiter="\t", lineterminator="\n")
        writer.writerow("trial position side kind workers ops wall_ns cpu_ns syncs".split())
        for trial in range(13):
            for index, (kind, workers) in enumerate(cases):
                if (kind, workers) in failed:
                    continue
                order = sides if (trial + index) % 2 else sides[::-1]
                n = (1024 if workers == 1 else 512) if trial else 64
                pair = {}
                for pos, side in enumerate(order, 1):
                    try:
                        result = sample(side, kind, workers, n, trial, pos)
                        writer.writerow(result)
                        file.flush()
                        pair[side] = result
                    except Exception:
                        import traceback
                        traceback.print_exc()
                        failed.add((kind, workers))
                if trial and len(pair) == 2:
                    data[kind, workers].append(pair)
    for case, pairs in data.items():
        if len(pairs) == 12:
            for col, name in ((6, "wall"), (7, "cpu")):
                delta = statistics.median(p["candidate"][col] / p["base"][col] - 1 for p in pairs)
                print("PAIRED", *case, name, f"{delta:+.2%}", "pairs=12")
    assert not failed, failed


if label == "measure":
    measure()
else:
    assert label in sides
    build(label)
