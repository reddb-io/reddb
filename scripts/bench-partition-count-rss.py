"""Sample query-window process RSS. Run with Python, psutil and the benchmark executable."""
import csv
import os
import subprocess
import sys
import time

import psutil


def sample(binary, groups, partitioned):
    env = os.environ.copy()
    env["REDDB_BENCH_RSS_GROUPS"] = str(groups)
    env.pop("REDDB_BENCH_PARTITION_COUNT", None)
    if partitioned:
        env["REDDB_BENCH_PARTITION_COUNT"] = "1"
    with subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, env=env) as child:
        process = psutil.Process(child.pid)
        process.cpu_affinity([4])
        assert child.stdout.readline().strip() == "ready"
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
        assert child.wait() == 0
        tag, start, end = child.stdout.readline().strip().split(",")
        assert tag == "window"
        window = [rss for timestamp, rss in readings if int(start) <= timestamp <= int(end)]
        assert window, "sampler missed the query"
        return before, max(window), len(window)


if __name__ == "__main__":
    writer = csv.writer(sys.stdout)
    writer.writerow(["groups", "round", "partitioned", "before_bytes", "peak_bytes", "samples"])
    for groups in [64, 1024, 8192, 32768, 131072, 262144, 524288]:
        for iteration, modes in enumerate([(False, True), (True, False)]):
            for mode in modes:
                writer.writerow([groups, iteration, mode, *sample(sys.argv[1], groups, mode)])
                sys.stdout.flush()
