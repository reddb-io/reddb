"""Measure reference reads using each writer and both readers on legacy files."""
import argparse
import itertools
import json
from pathlib import Path
import random
import shutil
import tempfile

from native_join_reopen import run


def dictionary_leaves(path, page_bytes):
    # Match the persisted B-tree leaf header used by compact_native_storage_benchmark.
    count = 0
    with path.open("rb") as db:
        for page_id, page in enumerate(iter(lambda: db.read(page_bytes), b"")):
            if (len(page) == page_bytes and page[0] == 1
                    and int.from_bytes(page[8:12], "little") == page_id and any(page[16:20])):
                count += 1
    return count


def main():
    cases = list(itertools.product(("bounded",), ("ROWREF", "DOCREF", "VECTORREF"), ("small", "large")))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("legacy", type=Path)
    parser.add_argument("current", type=Path)
    parser.add_argument("output", type=Path, help="raw JSON Lines measurements")
    parser.add_argument("--candidate", type=Path, help="also test a new reader on the current compact files")
    parser.add_argument("--same-compact-file", action="store_true",
                        help="measure all three readers on copies of the current writer's file")
    parser.add_argument("--case", choices=["-".join(case[1:]) for case in cases],
                        help="limit runs to one fixture")
    parser.add_argument("--cycles", type=int, default=1, help="complete six-order repetitions")
    args = parser.parse_args()
    if args.cycles < 1:
        parser.error("--cycles must be positive")
    if args.same_compact_file and not args.candidate:
        parser.error("--same-compact-file requires --candidate")
    builds = {"legacy": args.legacy.resolve(), "current": args.current.resolve()}
    if args.case:
        cases = [case for case in cases if "-".join(case[1:]) == args.case]
    arms = [("legacy", "legacy"), ("current", "legacy"), ("current", "current")]
    if args.candidate:
        builds["candidate"] = args.candidate.resolve()
        arms = [("legacy", "legacy"), ("current", "current"), ("candidate", "current")]
    if args.same_compact_file:
        arms = [(reader, "current") for reader, _ in arms]
    with tempfile.TemporaryDirectory() as temp, args.output.open("w", encoding="utf-8") as out:
        root = Path(temp)
        for writer in dict.fromkeys(writer for _, writer in arms):
            for case in cases:
                seed = root / writer / "-".join(case)
                seed.mkdir(parents=True)
                run(builds[writer], "prepare", case, seed)
        orders = list(itertools.permutations(arms))
        rounds = len(orders) * args.cycles
        for trial in range(1, rounds + 1):
            order = orders[(trial - 1) % len(orders)]
            random.Random(trial).shuffle(cases)
            for case in cases:
                for reader, writer in order:
                    seed = root / writer / "-".join(case)
                    with tempfile.TemporaryDirectory(dir=root) as directory:
                        copy = Path(directory)
                        shutil.copytree(seed, copy, dirs_exist_ok=True)
                        result = run(builds[reader], "measure", case, copy)
                        leaves = dictionary_leaves(seed / "data.rdb", result["page_bytes"])
                        assert (leaves > 0) == (writer == "current")
                        assert leaves == dictionary_leaves(copy / "data.rdb", result["page_bytes"])
                        sizes = {p.relative_to(seed).as_posix(): p.stat().st_size
                                 for p in seed.rglob("*") if p.is_file()}
                        record = dict(trial=trial, kind=case[1], ids=case[2], reader=reader,
                                      writer=writer, dictionary_leaves=leaves, files=sizes, **result)
                        print(json.dumps(record, separators=(",", ":")), file=out, flush=True)
            print(f"Finished round {trial}/{rounds}", flush=True)


if __name__ == "__main__":
    main()
