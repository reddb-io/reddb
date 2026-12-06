"""Compare two release builds of group_output_probe.rs. Requires psutil."""

import argparse
from contextlib import ExitStack
import csv
import subprocess
import sys
import threading
import time

import psutil


def paired_times(before, after, cpu, *, rows=524288, pairs=24, warmups=1, reverse=False):
    """Yield adjacent warm SQL timings for two resident fixtures with 64 groups."""
    with ExitStack() as stack:
        children = {}
        builds = [("before", before), ("after", after)]
        if reverse:
            builds.reverse()
        for revision, binary in builds:
            child = stack.enter_context(subprocess.Popen(
                [binary, "64", str(rows)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
            ))
            stack.callback(child.stdin.close)
            if child.stdout.readline().strip() != "ready":
                raise RuntimeError("paired fixture failed")
            psutil.Process(child.pid).cpu_affinity([cpu])
            children[revision] = child
        for iteration in range(1 - warmups, pairs + 1):
            order = ("after", "before") if iteration % 2 else ("before", "after")
            for revision in order:
                child = children[revision]
                child.stdin.write("time\n")
                child.stdin.flush()
                _, _, ms, _, _ = child.stdout.readline().strip().split(",")
                if iteration > 0:
                    yield revision, iteration, ms


def paired_small(before, after, cpu, writer):
    for revision, iteration, ms in paired_times(before, after, cpu):
        writer.writerow([revision, 64, iteration, "paired_time", ms, "", "", "", "", ""])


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
                if (run + i) % 2:
                    cases.reverse()
                for revision, binary in cases:
                    measure(binary, cardinality, args.cpu, revision, run, writer)
                    out.flush()
                    print(f"{revision} groups={cardinality} run={run + 1}", flush=True)
        # Rotation puts the control first in all three largest-cardinality
        # pairs. Check that case once more with the candidate first.
        for revision, binary in [("after", args.after), ("before", args.before)]:
            measure(binary, 524288, args.cpu, revision, 3, writer)
            out.flush()
        paired_small(args.before, args.after, args.cpu, writer)


if __name__ == "__main__":
    if sys.platform == "win32":
        import ctypes

        timer = ctypes.WinDLL("winmm")
        if timer.timeBeginPeriod(1):
            raise RuntimeError("cannot request millisecond RSS sampling")
        try:
            main()
        finally:
            timer.timeEndPeriod(1)
    else:
        main()
