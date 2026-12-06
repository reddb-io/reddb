"""Compare two release builds of group_output_probe.rs. Requires psutil."""

import argparse
import csv
import subprocess
import threading
import time

import psutil


def measure(binary, groups, cpu, revision, run, writer):
    with subprocess.Popen(
        [binary, str(groups)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as child:
        try:
            if child.stdout.readline().strip() != "ready":
                raise RuntimeError("probe failed during fixture setup")
            process = psutil.Process(child.pid)
            process.cpu_affinity([cpu])
            # Measure the cold query's working set externally. The child reports
            # exactly when execute_query returned, before validating or dropping rows.
            baseline = process.memory_info().rss
            samples = []
            stop = threading.Event()

            def sample():
                while not stop.is_set():
                    rss = process.memory_info().rss
                    samples.append((time.time_ns(), rss))
                    time.sleep(0.001)

            sampler = threading.Thread(target=sample)
            sampler.start()
            try:
                for mode in ["rss", "heap", *["time"] * 7]:
                    child.stdin.write(mode + "\n")
                    child.stdin.flush()
                    answer = child.stdout.readline().strip()
                    if not answer:
                        raise RuntimeError(f"{revision}/{groups}: probe exited during {mode}")
                    start, end, ms, heap, calls = answer.split(",")
                    peak = count = ""
                    if mode == "rss":
                        stop.set()
                        sampler.join()
                        window = [v for t, v in samples if int(start) <= t <= int(end)]
                        if not window:
                            raise RuntimeError("no RSS samples inside SQL window")
                        peak, count = max(window), len(window)
                    writer.writerow([revision, groups, run, mode,
                                     ms if mode == "time" else "",
                                     heap if mode == "heap" else "",
                                     calls if mode == "heap" else "",
                                     baseline if mode == "rss" else "", peak, count])
            finally:
                stop.set()
                sampler.join()
        finally:
            child.stdin.close()
        if child.wait():
            raise RuntimeError(f"{revision}/{groups}: probe failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("before", "after", "output"):
        parser.add_argument(arg)
    parser.add_argument("--cpu", type=int, required=True)
    args = parser.parse_args()
    with open(args.output, "w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["revision", "groups", "run", "mode", "ms", "heap_bytes",
                         "allocation_calls", "rss_before", "rss_peak", "rss_samples"])
        for run in range(3):
            groups = [64, 32768, 524288]
            for i, cardinality in enumerate(groups[run:] + groups[:run]):
                cases = [("before", args.before), ("after", args.after)]
                for revision, binary in cases[::(-1 if (run + i) % 2 else 1)]:
                    measure(binary, cardinality, args.cpu, revision, run, writer)
                    out.flush()
                    print(f"{revision} groups={cardinality} run={run + 1}", flush=True)


if __name__ == "__main__":
    main()
