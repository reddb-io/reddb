"""Compare warmed SQL queries in adjacent blocks on one CPU using REDDB_BENCH_SINGLE binaries."""

import csv
import os
import subprocess
import sys

import psutil


def compare(binaries):
    children = {}
    writer = csv.writer(sys.stdout)
    writer.writerow(["groups", "block", "position", "strategy", "iteration", "ms"])
    env = dict(os.environ, REDDB_BENCH_SINGLE="1")
    reverse = "REDDB_BENCH_REVERSE" in env
    env.pop("REDDB_BENCH_RSS_GROUPS", None)
    groups = [64, 1024, 8192, 16384, 32768, 131072, 262144, 524288]

    if reverse:
        groups.reverse()

    def advance(mode, group, kind, last, keep=(), block=0, position=0):
        child, proc = children[mode]
        proc.resume()
        for line in child.stdout:
            metric, cardinality, iteration, _, value = line.strip().split(",")
            assert int(cardinality) == group, line
            i = int(iteration)
            if metric == kind and i == last:
                # The next call may already be in progress. Its measurement
                # is discarded when this process resumes.
                if group != groups[-1] or kind != "heap":
                    proc.suspend()
            if metric == kind and i in keep:
                writer.writerow([group, block, position, mode, i, value])
                sys.stdout.flush()
            if metric == kind and i == last:
                return
        raise RuntimeError(f"{mode} exited before {kind} {group} {last}")

    try:
        for mode, binary in binaries.items():
            child = subprocess.Popen([binary], stdout=subprocess.PIPE, text=True, env=env)
            proc = psutil.Process(child.pid)
            children[mode] = (child, proc)
            proc.cpu_affinity([4])
            proc.suspend()
        for index, group in enumerate(groups):
            for mode in binaries:
                advance(mode, group, "time", 0)
            for block, (last, keep) in enumerate([(3, (2, 3)), (6, (5, 6)), (8, (8,))]):
                order = list(binaries)
                if (index + block + int(reverse)) % 2:
                    order.reverse()
                for position, mode in enumerate(order):
                    advance(mode, group, "time", last, keep, block, position)
            for mode in binaries:
                advance(mode, group, "heap", 2)
        for child, _ in children.values():
            assert child.wait() == 0
    finally:
        for child, _ in children.values():
            if child.poll() is None:
                child.kill()
            child.wait()


if __name__ == "__main__":
    compare(dict(compact=sys.argv[1], adaptive=sys.argv[2]))
