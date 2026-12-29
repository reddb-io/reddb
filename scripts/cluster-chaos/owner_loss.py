import argparse
import os
from pathlib import Path
import sys

_CHAOS_DIR = str(Path(__file__).resolve().parent)
if _CHAOS_DIR not in sys.path:
    sys.path.insert(0, _CHAOS_DIR)

from harness.client import HOST, ServerError, keys, port, require, wait
from harness.cluster import NODES, TABLE, Cluster
from harness.relay import Forward, Relay
from harness.runner import DEFAULT_LOCK_FILE, FileLock
from scenarios.step01_owner_loss import owner_loss, partition, run_step01_case


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    cases = ("old", "blank", "partition")
    parser.add_argument("--case", choices=cases)
    args = parser.parse_args(argv)
    binary = args.binary.resolve(strict=True)
    args.output.mkdir(parents=True)
    selected = [args.case] if args.case else list(cases)

    def execute():
        for case in selected:
            root = args.output.resolve() / case
            root.mkdir()
            run_step01_case(case, binary, root)
            print("passed", root, flush=True)

    if os.environ.get("REDDB_CHAOS_NO_LOCK") == "1":
        execute()
    else:
        with FileLock(DEFAULT_LOCK_FILE):
            execute()


__all__ = [
    "Cluster",
    "Forward",
    "HOST",
    "NODES",
    "Relay",
    "ServerError",
    "TABLE",
    "keys",
    "main",
    "owner_loss",
    "partition",
    "port",
    "require",
    "wait",
]


if __name__ == "__main__":
    main()
