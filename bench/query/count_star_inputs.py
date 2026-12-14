"""Measure grouped COUNT(*) latency as the number of input rows grows."""

import argparse
import csv

from group_output import paired_times


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before")
    parser.add_argument("after")
    parser.add_argument("output")
    parser.add_argument("--cpu", type=int, required=True)
    args = parser.parse_args()
    sizes = [64, 4096, 65536, 524288]
    with open(args.output, "w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["rows", "groups", "trial", "pair", "revision", "ms"])
        for trial in range(4):
            for rows in sizes[trial:] + sizes[:trial]:
                for revision, pair, ms in paired_times(
                    args.before, args.after, args.cpu, rows=rows, pairs=32,
                    warmups=4, reverse=bool(trial % 2),
                ):
                    writer.writerow([rows, 64, trial + 1, pair, revision, ms])
                out.flush()


if __name__ == "__main__":
    main()
