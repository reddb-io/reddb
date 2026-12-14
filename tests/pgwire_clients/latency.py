"""Measure warm libpq round trips against one or two disposable local servers."""
import argparse
from contextlib import ExitStack, contextmanager
import json
from pathlib import Path
from statistics import median
from time import perf_counter_ns

import psycopg
from psycopg import pq


SELECT = b"SELECT id, title, active, score FROM pg_latency_items "
CASES = {"lookup": SELECT + b"WHERE id = 42", "scan": SELECT + b"ORDER BY id"}


@contextmanager
def fixture(port):
    with psycopg.connect(host="127.0.0.1", port=port, dbname="reddb", user="reddb",
                          sslmode="disable", connect_timeout=10, autocommit=True) as db:
        db.execute("CREATE TABLE pg_latency_items (id INTEGER PRIMARY KEY, title TEXT, "
                   "active BOOLEAN, score INTEGER)")
        try:
            for start in (0, 128):
                rows = [
                    f"({i}, 'ação-{i}', {i % 2 == 0}, {'NULL' if i % 7 == 0 else i - 128})"
                    for i in range(start, start + 128)
                ]
                db.execute("INSERT INTO pg_latency_items (id, title, active, score) VALUES "
                           + ",".join(rows))
            yield db.pgconn
        finally:
            db.execute("DROP TABLE pg_latency_items")


def check(result, status):
    if result.status != status:
        raise RuntimeError(result.error_message.decode() or str(result.status))
    return result


def statement(conn, case, mode):
    sql = CASES[case]
    if mode == "simple":
        return lambda: conn.exec_(sql)
    args, types = [], []
    if case == "lookup":
        sql = sql.replace(b"= 42", b"= $1")
        args, types = [b"42"], [23]
    if mode == "extended":
        return lambda: conn.exec_params(sql, args, types)
    name = (case + mode).encode()
    check(conn.prepare(name, sql, types), pq.ExecStatus.COMMAND_OK)
    return lambda: conn.exec_prepared(name, args, result_format=int(mode == "binary"))


def validate(res, case, binary):
    check(res, pq.ExecStatus.TUPLES_OK)
    assert [res.fname(i) for i in range(res.nfields)] == [b"id", b"title", b"active", b"score"]
    formats = [res.fformat(i) for i in range(res.nfields)]
    oids = [res.ftype(i) for i in range(res.nfields)]
    assert formats == [int(binary)] * 4, (case, binary, formats, oids)
    if binary:
        assert oids == [23, 25, 16, 23], (case, oids)
    ids = [42] if case == "lookup" else range(256)
    assert res.ntuples == len(ids)

    def integer(value, column):
        if binary:
            width = {23: 4, 20: 8}[res.ftype(column)]
            return value.to_bytes(width, "big", signed=True)
        return str(value).encode()

    for row, i in enumerate(ids):
        active = bytes([i % 2 == 0]) if binary else (b"t" if i % 2 == 0 else b"f")
        expected = [integer(i, 0), f"ação-{i}".encode(), active,
                    None if i % 7 == 0 else integer(i - 128, 3)]
        actual = [res.get_value(row, j) for j in range(4)]
        assert actual == expected, (case, row, actual, expected)
    return oids


def measure(connections, case, mode, groups, reverse):
    runs = [statement(conn, case, mode) for conn in connections]
    types = [validate(run(), case, mode == "binary") for run in runs]
    assert types.count(types[0]) == len(runs)
    rows, reps = (1, 96) if case == "lookup" else (256, 20)
    samples = [[] for _ in runs]
    # Two warmup groups. Alternate which server runs first in each pair.
    for group in range(-2, groups):
        for j in range(len(runs)):
            k = (j + group + int(reverse)) % len(runs)
            run = runs[k]
            start = perf_counter_ns()
            for _ in range(reps):
                res = check(run(), pq.ExecStatus.TUPLES_OK)
                assert res.ntuples == rows
                res.clear()
            elapsed = perf_counter_ns() - start
            if group >= 0:
                samples[k].append(elapsed / reps)
    for run in runs:
        validate(run(), case, mode == "binary")
    return dict(reps=reps, ns=samples, oids=types[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ports", type=int, nargs="+")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--groups", type=int, default=32)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--text-only", action="store_true",
                        help="compare with servers that lack binary result support")
    args = parser.parse_args()
    if not __debug__ or len(args.ports) > 2 or not 1 <= args.groups <= 128:
        parser.error("enable assertions and use one or two ports and 1..128 groups")
    cases = {}
    with ExitStack() as stack:
        connections = [stack.enter_context(fixture(port)) for port in args.ports]
        modes = ("simple", "extended", "prepared")
        if not args.text_only:
            modes += ("binary",)
        work = [(case, mode) for case in CASES for mode in modes]
        for case, mode in (reversed(work) if args.reverse else work):
            result = measure(connections, case, mode, args.groups, args.reverse)
            cases[f"{case}_{mode}"] = result
            print(case, mode, "µs", [round(median(v) / 1000, 2) for v in result["ns"]])
    report = dict(ports=args.ports, psycopg=psycopg.__version__, libpq=pq.version(),
                  reverse=args.reverse, cases=cases)
    args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
