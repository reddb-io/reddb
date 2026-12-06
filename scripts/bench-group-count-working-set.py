"""Measure peak working set of two release binaries over their SQL query windows."""
import csv
import os
import pathlib
import subprocess
import sys
import time

import psutil


def capture(child, process):
    process.cpu_affinity([4])
    before = process.memory_info().rss
    child.stdin.write("\n")
    child.stdin.flush()
    readings = []
    while child.poll() is None:
        try:
            readings.append((time.time_ns(), process.memory_info().rss))
        except psutil.NoSuchProcess:
            break
        time.sleep(0.001)
    if child.wait():
        raise RuntimeError("RSS probe failed")
    tag, start, end = child.stdout.readline().strip().split(",")
    window = [rss for t, rss in readings if int(start) <= t <= int(end)]
    assert tag == "window" and window
    return before, max(window), len(window)


def measure(compact, adaptive, output):
    names = {False: compact, True: adaptive}
    completed = set()
    if output.exists():
        with output.open() as f:
            for r in csv.DictReader(f):
                completed.add((int(r["groups"]), int(r["round"]), r["partitioned"] == "True"))
    with output.open("a", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        if not completed:
            writer.writerow(["groups", "round", "partitioned", "before_bytes", "peak_bytes", "samples"])
        for iteration in range(2):
            for groups in [64, 1024, 8192, 16384, 32768, 131072, 262144, 524288]:
                modes = [False, True]
                if (iteration + groups.bit_length()) % 2:
                    modes.reverse()
                children = {}
                try:
                    for index, mode in enumerate(modes):
                        if (groups, iteration, mode) in completed:
                            continue
                        env = dict(os.environ, REDDB_BENCH_RSS_GROUPS=str(groups))
                        env.pop("REDDB_BENCH_PARTITION_COUNT", None)
                        child = subprocess.Popen([names[mode]], stdin=subprocess.PIPE,
                                                 stdout=subprocess.PIPE, text=True, env=env)
                        process = psutil.Process(child.pid)
                        children[mode] = (child, process)
                        process.cpu_affinity([[0], [8]][index])
                    for child, _ in children.values():
                        if child.stdout.readline().strip() != "ready":
                            raise RuntimeError(f"fixture load failed for {groups} groups")
                    for mode, (child, process) in children.items():
                        writer.writerow([groups, iteration, mode, *capture(child, process)])
                        f.flush()
                finally:
                    for child, _ in children.values():
                        if child.poll() is None:
                            child.kill()
                        child.wait()


if __name__ == "__main__":
    measure(sys.argv[1], sys.argv[2], pathlib.Path(sys.argv[3]))
