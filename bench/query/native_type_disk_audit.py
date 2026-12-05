"""Compare closed SQL databases containing the audit fixture and its TEXT spelling."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import ctypes
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

FIXTURES = Path(__file__).with_name("native_type_disk_fixtures.txt")


def allocation(path):
    if os.name != "nt":
        return path.stat().st_blocks * 512
    import msvcrt
    from ctypes import wintypes

    class StandardInfo(ctypes.Structure):
        _fields_ = [("allocated", ctypes.c_int64), ("eof", ctypes.c_int64),
                    ("links", wintypes.DWORD), ("deleting", ctypes.c_byte),
                    ("directory", ctypes.c_byte)]

    get_info = ctypes.WinDLL("kernel32", use_last_error=True).GetFileInformationByHandleEx
    get_info.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD)
    info = StandardInfo()
    with path.open("rb") as handle:
        if not get_info(msvcrt.get_osfhandle(handle.fileno()), 1, ctypes.byref(info), ctypes.sizeof(info)):
            raise ctypes.WinError(ctypes.get_last_error())
    assert info.eof == path.stat().st_size
    return info.allocated


def measure(exe, profile, kind, sample, n, vector_cardinality=None):
    records = {}
    with tempfile.TemporaryDirectory() as tmp:
        for arm in (["native", "text", "phc"] if kind == "PASSWORD" else ["native", "text"]):
            folder = Path(tmp) / arm
            folder.mkdir()
            path = folder / "data.rdb"

            def run(action):
                args = [exe, action, profile, kind, arm, sample, str(n), str(path)]
                if vector_cardinality is not None:
                    args.append(str(vector_cardinality))
                result = subprocess.run(args, capture_output=True, text=True)
                if result.returncode:
                    raise RuntimeError(f"{profile}/{kind}/{arm}/{action}: {result.stderr}")
                return json.loads(result.stdout)

            expected = run("write")
            files = {f.relative_to(folder).as_posix(): {"bytes": f.stat().st_size,
                                                        "allocated": allocation(f)}
                     for f in folder.rglob("*") if f.is_file()}
            assert run("verify") == expected, (profile, kind, arm)
            records[arm] = dict(files=files, **expected)
    record = dict(profile=profile, kind=kind, sample=sample, rows=n, arms=records)
    if vector_cardinality is not None:
        record["vector_cardinality"] = vector_cardinality
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worker", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--case", action="append", help="TYPE or TYPE|sample override")
    parser.add_argument("--profile", choices=("paged", "embedded"), action="append")
    parser.add_argument("--vector-cardinality", type=int,
                        help="permute the first eight distinct coordinates of a VECTOR fixture")
    args = parser.parse_args()
    fixtures = dict(line.split("|", 1) for line in FIXTURES.read_text().splitlines() if line)
    assert len(fixtures) == 54 and args.rows > 0 and args.jobs > 0
    cases = [entry.split("|", 1) if "|" in entry else (entry, fixtures[entry])
             for entry in args.case] if args.case else fixtures.items()
    if args.vector_cardinality is not None and any(kind != "VECTOR" for kind, _ in cases):
        parser.error("--vector-cardinality requires an explicit VECTOR case")
    failed = []
    with args.output.open("x", encoding="utf-8") as out, ThreadPoolExecutor(args.jobs) as pool:
        jobs = [pool.submit(measure, args.worker.resolve(), profile, kind, sample,
                            args.rows, args.vector_cardinality)
                for kind, sample in cases for profile in args.profile or ("paged", "embedded")]
        for job in as_completed(jobs):
            try:
                print(json.dumps(job.result(), separators=(",", ":")), file=out, flush=True)
            except Exception as exc:
                failed.append(str(exc))
                print(exc, file=sys.stderr, flush=True)
    if failed:
        sys.exit(f"{len(failed)} case(s) failed")


if __name__ == "__main__":
    main()
