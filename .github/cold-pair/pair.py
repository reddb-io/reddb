"""Build one arm of the comparison, or run all arms on one machine."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time

HERE = Path(__file__).resolve().parent
SPEC = json.loads((HERE / "sources.json").read_text())
WORKSPACE = Path(os.environ["GITHUB_WORKSPACE"])
TMP = Path(os.environ["RUNNER_TEMP"])
UNCHANGED = [".config/nextest.toml", "Cargo.lock", "Cargo.toml", "rust-toolchain.toml",
             "crates/reddb-server/src/storage/unified/store/storage_apocalypse.rs"]


def out(*command):
    return subprocess.check_output(command, cwd=WORKSPACE, text=True).strip()


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(arm):
    """The checkout must already be the detached base."""
    for name, expected in SPEC["sha256"].items():
        assert sha(HERE / name) == expected, name
    assert out("git", "rev-parse", "HEAD") == SPEC["base"]
    for patch in SPEC["arms"][arm]["patches"]:
        subprocess.check_call(["git", "apply", "--index", str(HERE / patch)], cwd=WORKSPACE)
    tree = out("git", "write-tree")
    assert tree == SPEC["arms"][arm]["tree"], tree
    subprocess.check_call(["git", "diff", "--exit-code"], cwd=WORKSPACE)
    subprocess.check_call(["git", "diff", "--cached", "--exit-code", SPEC["base"], "--", *UNCHANGED],
                          cwd=WORKSPACE)
    dest = TMP / "built"
    dest.mkdir()
    archive = dest / f"{arm}.tar.zst"
    subprocess.check_call(["cargo", "nextest", "archive", "--locked", "-p", "reddb-io-server",
                           "--lib", "--archive-file", str(archive)], cwd=WORKSPACE)
    programs = [p for p in (WORKSPACE / "target/debug/deps").glob("reddb_server-*")
                if p.suffix == "" and os.access(p, os.X_OK)]
    assert len(programs) == 1, programs
    info = {"arm": arm, "tree": tree, "archive_sha256": sha(archive),
            "program": programs[0].name, "program_sha256": sha(programs[0]),
            "rustc": out("rustc", "-Vv"), "nextest": out("cargo", "nextest", "--version"),
            "linker": out("ld", "--version").splitlines()[0],
            "flags": {k: v for k, v in sorted(os.environ.items())
                      if k.startswith("CARGO_") or k in ("RUSTFLAGS", "RUSTC_WRAPPER")}}
    (dest / f"{arm}.json").write_text(json.dumps(info, indent=2) + "\n")
    print(json.dumps(info, indent=2))


def counters():
    text = {"pressure_" + k: Path("/proc/pressure", k).read_text() for k in ("cpu", "io", "memory")}
    vm = dict(line.split() for line in Path("/proc/vmstat").read_text().splitlines())
    text["vmstat"] = {k: int(vm[k]) for k in ("pswpin", "pswpout", "oom_kill") if k in vm}
    text["cpu"] = Path("/proc/stat").read_text().splitlines()[0]
    text["disks"] = Path("/proc/diskstats").read_text()
    text["load"] = Path("/proc/loadavg").read_text()
    text["free_bytes"] = os.statvfs(TMP).f_bavail * os.statvfs(TMP).f_frsize
    return text


def watch(path, stop):
    with path.open("w") as stream:
        while not stop.wait(20):
            stream.write(json.dumps({"at": time.time(), **counters()}) + "\n")
            stream.flush()


def invoke(name, arm, test, roots, results):
    capture = results / name
    capture.mkdir()
    scratch = TMP / ("scratch-" + name)
    scratch.mkdir()
    target = roots[arm] / "target"
    command = ["/usr/bin/time", "-v", "-o", str(capture / "time.txt"),
               "cargo", "nextest", "run",
               "--cargo-metadata", str(target / "nextest/cargo-metadata.json"),
               "--binaries-metadata", str(target / "nextest/binaries-metadata.json"),
               "--target-dir-remap", str(target), "--workspace-remap", str(WORKSPACE),
               "--profile", "ci", "--test-threads", "1",
               "-E", f"test(={test})", "--success-output", "immediate"]
    os.sync()
    before = counters()
    stop = threading.Event()
    sampler = threading.Thread(target=watch, args=(capture / "samples.jsonl", stop))
    sampler.start()
    started = time.time()
    try:
        with (capture / "nextest.log").open("wb") as log:
            code = subprocess.call(command, cwd=WORKSPACE, stdout=log, stderr=subprocess.STDOUT,
                                   env={**os.environ, "TMPDIR": str(scratch)})
    finally:
        stop.set()
        sampler.join()
    (capture / "exit").write_text(f"{code}\n")
    (capture / "counters.json").write_text(json.dumps(
        {"command": command, "started": started, "ended": time.time(),
         "before": before, "after": counters()}, indent=2) + "\n")
    print(f"===== {name} exit={code}", flush=True)
    print((capture / "nextest.log").read_text(errors="replace"))
    print((capture / "time.txt").read_text(), flush=True)
    return code


def check_ack(folder):
    log = re.sub(r"\x1b\[[0-9;]*m", "", (folder / "nextest.log").read_text(errors="replace"))
    return {
        "exit": (folder / "exit").read_text().strip() == "0",
        "one_pass": len(re.findall(r"Summary\s+\[[^\]]+\]\s+1 test run: 1 passed\b", log)) == 1,
        "two_kills": len(re.findall(r"KILLED phase=[01] pid=\d+ signal=9", log)) == 2,
        "split": log.count("SPLIT widths=[1, 1, 1]") == 1,
        "live": log.count("LIVE retained=9 retired=3") == 1,
        "fences": len(re.findall(r"FENCED phase=[01] checkpoints_while_writing=0", log)) == 2,
        "final_reopen": len(re.findall(r"FINAL_REOPEN pid=\d+ status=exit status: 0", log)) == 1,
        "replay": log.count("REPLAY_COMPLETE exact=true") == 1,
    }


def compare(built):
    results = TMP / "results"
    results.mkdir()
    assert out("git", "rev-parse", "HEAD") == SPEC["base"]
    (results / "machine.txt").write_text(out("lscpu") + "\n\n" + out("free", "-b") + "\n\n" +
                                         out("df", "-B1", str(TMP)) + "\n\n" + out("uname", "-a") + "\n")
    print((results / "machine.txt").read_text())
    infos, roots = {}, {}
    for arm, source in SPEC["arms"].items():
        info = json.loads((built / f"{arm}.json").read_text())
        archive = built / f"{arm}.tar.zst"
        assert info["arm"] == arm and info["tree"] == source["tree"]
        assert sha(archive) == info["archive_sha256"], arm
        roots[arm] = TMP / ("arm-" + arm)
        roots[arm].mkdir()
        test = SPEC["ack_test" if arm == "C" else "cold_test"]
        found = json.loads(out("cargo", "nextest", "list", "--archive-file", str(archive),
                               "--extract-to", str(roots[arm]), "--workspace-remap", str(WORKSPACE),
                               "--profile", "ci", "--message-format", "json",
                               "-E", f"test(={test})"))
        chosen = [name for suite in found["rust-suites"].values()
                  for name, case in suite.get("testcases", {}).items()
                  if case["filter-match"]["status"] == "matches"]
        assert chosen == [test], chosen
        assert sha(roots[arm] / "target/debug/deps" / info["program"]) == info["program_sha256"], arm
        infos[arm] = info
    (results / "builds.json").write_text(json.dumps(infos, indent=2) + "\n")
    for key in ("rustc", "nextest", "linker", "flags"):
        assert len({json.dumps(info[key], sort_keys=True) for info in infos.values()}) == 1, key

    codes = {name: invoke(name, name[0], SPEC["cold_test"], roots, results)
             for name in SPEC["cold_order"]}
    codes["C"] = invoke("C", "C", SPEC["ack_test"], roots, results)
    review = subprocess.run([sys.executable, str(HERE / "cold_review.py"), str(results)],
                            stdout=subprocess.PIPE, text=True)
    (results / "review.json").write_text(review.stdout)
    ack = check_ack(results / "C")
    (results / "ack.json").write_text(json.dumps(ack, indent=2) + "\n")
    print(review.stdout, "review exit", review.returncode)
    print("exit codes", codes, "ack", ack)
    if review.returncode == 2:
        print("::warning::File sizes differ between the arms. Read review.json.")
    return int(any(codes.values()) or review.returncode not in (0, 2) or not all(ack.values()))


if __name__ == "__main__":
    if sys.argv[1] == "build":
        build(sys.argv[2])
    else:
        raise SystemExit(compare(Path(sys.argv[2])))
