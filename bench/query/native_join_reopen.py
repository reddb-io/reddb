"""Compare release builds on disposable copies of closed RedDB fixtures."""
import argparse
import itertools
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import tempfile


def run(binary, action, case, directory, trace=False):
    env = os.environ.copy()
    env.pop("RUST_LOG", None)
    if trace:
        env["RUST_LOG"] = "reddb::storage::startup=debug,reddb::runtime::join=trace"
    output = subprocess.run(
        [binary, action, *case, directory / "data.rdb"],
        env=env, capture_output=True, text=True, encoding="utf-8",
    )
    if output.returncode:
        raise RuntimeError(output.stderr or output.stdout)
    if action == "measure":
        result = json.loads(output.stdout)
        if trace:
            result["storage"] = next(
                (line for line in output.stderr.splitlines() if line.startswith("storage_ready_ms=")), None
            )
            result["phases"] = [
                line.split("phase=", 1)[1] if " phase=" in line else line.split("join inputs ready", 1)[1].strip()
                for line in output.stderr.splitlines()
                if "database startup phase completed" in line or "join inputs ready" in line
            ]
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path, help="unmodified compact release")
    parser.add_argument("after", type=Path, help="candidate release")
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, default=12)
    parser.add_argument("--embedded-arrays", action="store_true", help="run the two integer array reopen controls")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    builds = {"before": args.before.resolve(), "after": args.after.resolve()}
    cases = list(itertools.product(
        ("embedded", "paged"), ("ROWREF", "DOCREF", "VECTORREF"), ("small", "large"),
    ))
    if args.embedded_arrays:
        cases = [("embedded", "ARRAY", size) for size in ("small", "large")]
    orders = list(itertools.permutations(builds))
    results = {}
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        for case in cases:
            key = "-".join(case)
            results[key] = {"files": {}, "diagnostics": {}, "rounds": []}
            for build, binary in builds.items():
                seed = root / build / key
                seed.mkdir(parents=True)
                run(binary, "prepare", case, seed)
                results[key]["files"][build] = {
                    p.relative_to(seed).as_posix(): p.stat().st_size
                    for p in sorted(seed.rglob("*")) if p.is_file()
                }
                with tempfile.TemporaryDirectory(dir=root) as dst:
                    shutil.copytree(seed, dst, dirs_exist_ok=True)
                    results[key]["diagnostics"][build] = run(binary, "measure", case, Path(dst), True)
        for round_id in range(args.rounds):
            random.Random(round_id).shuffle(cases)
            for case in cases:
                key = "-".join(case)
                sample = {}
                for build in orders[round_id % len(orders)]:
                    seed = root / "before" / key
                    with tempfile.TemporaryDirectory(dir=root) as dst:
                        shutil.copytree(seed, dst, dirs_exist_ok=True)
                        sample[build] = run(builds[build], "measure", case, Path(dst))
                results[key]["rounds"].append(sample)
            args.output.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
            print(f"Round {round_id + 1}/{args.rounds}", flush=True)


if __name__ == "__main__":
    main()
