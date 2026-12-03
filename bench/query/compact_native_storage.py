"""Compare optimized RedDB test executables, using a fresh database per sample."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


def measure(executable, test, args, env):
    return subprocess.run(
        [str(executable), "--exact", test, "--nocapture", "--test-threads=1", *args],
        env={**os.environ, **env},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=True,
    ).stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("tree", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument("--embedded", action="store_true", help="measure the default embedded checkpoint")
    parser.add_argument("--text-control", action="store_true", help="measure equivalent TEXT columns on the candidate")
    workloads = [(kind, 32) for kind in ("ROWREF", "VECTORREF", "DOCREF", "ARRAY")]
    workloads.extend([("DOCREF", 1), ("DOCREF", 4096)])
    parser.add_argument("--case", action="append", choices=[
        f"{kind}/{count}/{size}" for kind, count in workloads for size in ("small", "large")
    ], help="repeat selected SQL cases")
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    args.output.mkdir(parents=True, exist_ok=True)
    for run in range(args.repetitions):
        versions = [("before", args.before), ("after", args.after)]
        if run % 2:
            versions.reverse()
        if args.text_control:
            versions = [("text", args.after)]
        for kind, collections in workloads:
            for high in [0, 1]:
                name = f"{kind}/{collections}/{'large' if high else 'small'}"
                if args.case and name not in args.case:
                    continue
                for label, binary in versions:
                    dest = args.output / f"{run}-{kind}-{collections}-{high}-{label}.json"
                    if dest.exists():
                        continue
                    with tempfile.TemporaryDirectory() as scratch:
                        result = Path(scratch) / "measurement.json"
                        measure(binary.resolve(), "compact_native_storage_benchmark", ["--ignored"], {
                            "BENCH_TYPE": kind, "BENCH_COLLECTIONS": str(collections), "BENCH_HIGH": str(high), "BENCH_OUT": str(result),
                            **({"BENCH_EMBEDDED": "1"} if args.embedded else {}),
                            **({"BENCH_AS_TEXT": "1"} if args.text_control else {}),
                        })
                        sample = json.loads(result.read_text())
                        assert sample["rows"] == 4096 and sample["type"] == kind and sample["collections"] == collections
                        if label != "before":
                            assert sample["column_type"] == ("TEXT" if args.text_control else kind)
                        if args.embedded:
                            assert sample["snapshot_bytes"] > 0
                            if label != "text":
                                assert sample["snapshot_version"] == (15 if label == "after" else 14)
                        elif label == "after" and kind != "ARRAY":
                            assert sample["dictionary_pages"] > 0, "no dictionary pages in SQL file"
                        elif label == "before":
                            assert sample["dictionary_pages"] == 0
                        dest.write_text(json.dumps(sample), encoding="utf-8")
                        print(dest.name, sample["bytes"], flush=True)
        dest = args.output / f"{run}-merge.json"
        if not args.embedded and not args.text_control and not args.case and not dest.exists():
            order = {"REDDB_BENCH_COMPACT_FIRST": "1"} if run % 2 else {}
            stdout = measure(args.tree.resolve(), "reference_dictionary_survives_page_moves_and_reopen", [], order)
            pattern = r"physical_merge compact=(false|true) delete_us=(\d+) pages_freed=(\d+)"
            physical = {k: {"delete_us": int(t), "pages_freed": int(n)}
                        for k, t, n in re.findall(pattern, stdout)}
            assert len(physical) == 2
            lookups = re.findall(r"physical_lookup compact=(false|true) batch_us=(\d+)", stdout)
            assert len(lookups) == 2
            for label, elapsed in lookups:
                physical[label]["lookup_4096_us"] = int(elapsed)
            dest.write_text(json.dumps(physical), encoding="utf-8")


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as failure:
        raise SystemExit(failure.stdout) from failure
