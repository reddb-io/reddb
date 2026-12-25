"""Numbers in an answer, embedded and from a server (B-1178)."""

import json
import os
import socket
import subprocess
import time
import urllib.request
from decimal import Decimal
from pathlib import Path

import pytest

import reddb

ROOT = Path(__file__).resolve().parents[3]
CASE = json.loads((ROOT / "testdata/conformance/results/numbers.json").read_text("utf-8"))


def check(db, decimal=Decimal):
    for statement in CASE["setup"]:
        db.query(statement)
    rows = db.query(CASE["select"])["rows"]
    assert len(rows) == len(CASE["rows"])
    for row, expected in zip(rows, CASE["rows"]):
        for name, digits in expected.items():
            value = row[name]
            if digits is None or isinstance(digits, dict):
                assert value == digits, name
                continue
            kind = decimal if name in ("price", "loss") else int
            assert (type(value), str(value)) == (kind, digits), name


def test_numbers_of_an_embedded_database():
    with reddb.connect("memory://") as db:
        check(db)


@pytest.mark.parametrize("scheme", ["grpc", "red", "http"])
def test_numbers_of_a_server(tmp_path, scheme):
    red = os.environ.get("REDDB_BINARY_PATH", str(ROOT / "target/debug/red"))
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        address = "127.0.0.1:%d" % free.getsockname()[1]
    server = subprocess.Popen(
        [red, "server", "--path", str(tmp_path / "data.rdb"), "--bind", address, "--no-auth"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        end = time.monotonic() + 30
        while True:
            try:
                urllib.request.urlopen(f"http://{address}/health", timeout=1).close()
                break
            except OSError:
                assert server.poll() is None and time.monotonic() < end, "no server"
                time.sleep(0.1)
        with reddb.connect(f"{scheme}://{address}") as db:
            # Over gRPC the server writes a decimal as a text like any other text.
            check(db, decimal=str if scheme == "grpc" else Decimal)
    finally:
        server.kill()
        server.wait()
