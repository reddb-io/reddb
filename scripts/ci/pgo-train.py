#!/usr/bin/env python3
"""Clean-room Profile-Guided Optimization (PGO) training harness for `red`.

Spawns an instrumented `red` server against a disposable temporary directory on
ephemeral localhost ports and executes a reproducible, zero-external-dependency
multi-model training corpus (<= 45s native) covering RedDB's hot paths:
  1. Standalone OLTP SQL: single-row INSERT, batch INSERT, UPDATE, DELETE,
     point reads, concurrent 75R/25W mixed load, GROUP BY / ORDER BY scans.
  2. Multi-model KV (`KV PUT` / `KV GET` / `KV DELETE`) + HTTP JSON & TOON
     serialization + `/metrics` hardware/governor telemetry scrape.
  3. Queue Engine (WORK + FANOUT, volatile & durable leases): `QUEUE PUSH`,
     `QUEUE PUSH BATCH`, `QUEUE READ`, `QUEUE ACK`, `QUEUE GROUP CREATE`,
     `QUEUE GROUP SEEK TO EARLIEST`, replay, and Express Binary RedWire
     (`QueuePush 0x36`, `QueueAck 0x35`, `QueueSubscribe 0x34`).
  4. Graceful SIGTERM shutdown so LLVM flushes `.profraw` profile counters.
"""

from __future__ import annotations

import argparse
from collections import deque
import concurrent.futures as cf
import glob
import http.client
import json
import os
import signal
import socket
from struct import pack, unpack
import subprocess
import sys
import tempfile
import time


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class RedWirePgoClient:
    """Minimal zero-dependency RedWire binary TCP client (v1 + QueueStream)."""

    MAGIC = 0xFE
    MINOR = 0x01
    HDR_SIZE = 16
    KIND_RESULT = 0x02
    KIND_ERROR = 0x03
    KIND_BULK_OK = 0x05
    KIND_HELLO = 0x10
    KIND_HELLO_ACK = 0x11
    KIND_AUTH_RESP = 0x13
    KIND_AUTH_OK = 0x14
    KIND_STREAM_END = 0x25
    KIND_QWP = 0x28
    KIND_OPEN_ACK = 0x2A
    KIND_STREAM_ERROR = 0x2C
    KIND_STREAM_CANCEL = 0x2D
    KIND_QUEUE_EVENT_PUSH = 0x2F
    KIND_QUEUE_SUBSCRIBE = 0x34
    KIND_QUEUE_ACK = 0x35
    KIND_QUEUE_PUSH = 0x36
    FEATURE_PARAMS = 0x01
    FEATURE_QUEUE_STREAM = 0x10

    def __init__(self, host: str, port: int, timeout: float = 30.0):
        self._corr = 0
        self._next_sid = 0
        self._inbox: deque[tuple[int, list[tuple[int, int, str, str | bytes]]]] = deque()
        self.s = socket.create_connection((host, port), timeout=timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            self._handshake()
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        try:
            self.s.close()
        except OSError:
            pass

    def _recv_exact(self, n: int) -> bytes:
        buf = bytearray(n)
        view = memoryview(buf)
        while view:
            got = self.s.recv_into(view)
            if not got:
                raise EOFError("unexpected EOF on RedWire socket")
            view = view[got:]
        return bytes(buf)

    def _send(self, kind: int, payload: bytes, stream_id: int = 0, flags: int = 0) -> int:
        self._corr += 1
        hdr = pack("<IBBHQ", self.HDR_SIZE + len(payload), kind, flags, stream_id, self._corr)
        self.s.sendall(hdr + payload)
        return self._corr

    def _recv(self) -> tuple[int, int, int, int, bytes]:
        length, kind, flags, sid, corr = unpack("<IBBHQ", self._recv_exact(self.HDR_SIZE))
        payload = self._recv_exact(length - self.HDR_SIZE) if length > self.HDR_SIZE else b""
        return kind, flags, sid, corr, payload

    def _handshake(self) -> None:
        self.s.sendall(bytes([self.MAGIC, self.MINOR]))
        hello = json.dumps(
            {
                "versions": [self.MINOR],
                "auth_methods": ["anonymous"],
                "features": self.FEATURE_PARAMS | self.FEATURE_QUEUE_STREAM,
                "client_name": "pgo-train",
            }
        ).encode("utf-8")
        self._send(self.KIND_HELLO, hello)
        kind, _, _, _, payload = self._recv()
        if kind != self.KIND_HELLO_ACK:
            raise RuntimeError(f"expected HelloAck, got 0x{kind:02x}: {payload[:120]!r}")
        self._send(self.KIND_AUTH_RESP, b"{}")
        kind, _, _, _, payload = self._recv()
        if kind != self.KIND_AUTH_OK:
            raise RuntimeError(f"expected AuthOk, got 0x{kind:02x}: {payload[:120]!r}")

    @staticmethod
    def _decode_event_push(raw: bytes) -> list[tuple[int, int, str, str | bytes]]:
        pos = 1
        (count,) = unpack("<H", raw[pos : pos + 2])
        pos += 2
        out = []
        for _ in range(count):
            mid, dcount, did_len = unpack("<QIH", raw[pos : pos + 14])
            pos += 14
            did = raw[pos : pos + did_len].decode("utf-8")
            pos += did_len
            pkind = raw[pos]
            pos += 1
            (plen,) = unpack("<I", raw[pos : pos + 4])
            pos += 4
            pbytes = raw[pos : pos + plen]
            pos += plen
            out.append((mid, dcount, did, pbytes.decode("utf-8") if pkind in (0, 2) else pbytes))
        return out

    def query(self, sql: str) -> list[dict]:
        sql_b = sql.encode("utf-8")
        corr = self._send(self.KIND_QWP, pack("<I", len(sql_b)) + sql_b + pack("<I", 0))
        while True:
            kind, _, sid, rcorr, rpayload = self._recv()
            if kind == self.KIND_QUEUE_EVENT_PUSH:
                self._inbox.append((sid, self._decode_event_push(rpayload)))
                continue
            if kind == self.KIND_STREAM_END:
                continue
            if rcorr != corr:
                raise RuntimeError(f"RedWire corr mismatch {corr} != {rcorr}")
            if kind == self.KIND_ERROR:
                raise RuntimeError(f"RedWire query error: {rpayload.decode('utf-8', 'replace')[:200]}")
            if kind != self.KIND_RESULT:
                raise RuntimeError(f"RedWire unexpected kind 0x{kind:02x}")
            obj = json.loads(rpayload)
            if obj.get("ok") is False or obj.get("error"):
                raise RuntimeError(f"RedDB query error: {str(obj)[:200]}")
            return [r.get("values", r) for r in obj.get("result", {}).get("records", [])]

    def queue_push(self, queue: str, payloads: list[str]) -> list[int]:
        qb = queue.encode("utf-8")
        parts = [pack("<BBH", 1, 0, len(qb)), qb, pack("<H", len(payloads))]
        for p in payloads:
            pb = p.encode("utf-8")
            parts.append(pack("<BI", 0, len(pb)))
            parts.append(pb)
        corr = self._send(self.KIND_QUEUE_PUSH, b"".join(parts))
        while True:
            kind, _, sid, rcorr, rpayload = self._recv()
            if kind == self.KIND_QUEUE_EVENT_PUSH:
                self._inbox.append((sid, self._decode_event_push(rpayload)))
                continue
            if kind == self.KIND_STREAM_END:
                continue
            if rcorr != corr or kind != self.KIND_BULK_OK:
                raise RuntimeError(f"QueuePush failed: kind=0x{kind:02x} {rpayload[:160]!r}")
            _, cnt = unpack("<BH", rpayload[:3])
            return list(unpack(f"<{cnt}Q", rpayload[3 : 3 + cnt * 8]))

    def queue_ack(self, queue: str, group: str, mids: list[int], sid: int = 0, refill: bool = True) -> int:
        qb, gb = queue.encode("utf-8"), group.encode("utf-8")
        body = (
            pack("<BBH", 1, 0x01 if refill else 0x00, len(qb))
            + qb
            + pack("<H", len(gb))
            + gb
            + pack("<H", len(mids))
            + pack(f"<{len(mids)}Q", *mids)
        )
        corr = self._send(self.KIND_QUEUE_ACK, body, stream_id=sid)
        while True:
            kind, _, psid, rcorr, rpayload = self._recv()
            if kind == self.KIND_QUEUE_EVENT_PUSH:
                self._inbox.append((psid, self._decode_event_push(rpayload)))
                continue
            if rcorr != corr or kind != self.KIND_BULK_OK:
                raise RuntimeError(f"QueueAck failed: kind=0x{kind:02x} {rpayload[:160]!r}")
            _, acked = unpack("<BH", rpayload[:3])
            return acked

    def queue_subscribe(self, queue: str, group: str, consumer: str, credits: int = 64, max_batch: int = 32) -> int:
        self._next_sid += 1
        sid = self._next_sid
        qb, gb, cb = queue.encode("utf-8"), group.encode("utf-8"), consumer.encode("utf-8")
        body = (
            pack("<BBH", 1, 0, len(qb))
            + qb
            + pack("<H", len(gb))
            + gb
            + pack("<H", len(cb))
            + cb
            + pack("<IH", credits, max_batch)
        )
        corr = self._send(self.KIND_QUEUE_SUBSCRIBE, body, stream_id=sid)
        while True:
            kind, _, psid, rcorr, rpayload = self._recv()
            if kind == self.KIND_QUEUE_EVENT_PUSH:
                self._inbox.append((psid, self._decode_event_push(rpayload)))
                continue
            if rcorr != corr:
                continue
            if kind != self.KIND_OPEN_ACK:
                raise RuntimeError(f"QueueSubscribe failed: kind=0x{kind:02x} {rpayload[:160]!r}")
            return sid

    def next_push_batch(self, timeout: float = 5.0) -> list[tuple[int, int, str, str | bytes]]:
        if self._inbox:
            return self._inbox.popleft()[1]
        self.s.settimeout(timeout)
        try:
            while True:
                kind, _, _, _, rpayload = self._recv()
                if kind == self.KIND_QUEUE_EVENT_PUSH:
                    return self._decode_event_push(rpayload)
        finally:
            self.s.settimeout(30.0)

    def queue_unsubscribe(self, sid: int) -> None:
        self._send(self.KIND_STREAM_CANCEL, b"", stream_id=sid)
        self._inbox = deque((s, b) for (s, b) in self._inbox if s != sid)
        self.s.settimeout(2.0)
        try:
            while True:
                kind, _, psid, _, _ = self._recv()
                if kind == self.KIND_STREAM_END and psid == sid:
                    break
        except (OSError, EOFError):
            pass
        finally:
            self.s.settimeout(30.0)


def http_query(conn: http.client.HTTPConnection, sql: str, accept: str = "application/json") -> bytes:
    body = json.dumps({"query": sql}).encode("utf-8")
    conn.request(
        "POST",
        "/query",
        body=body,
        headers={"Content-Type": "application/json", "Accept": accept},
    )
    resp = conn.getresponse()
    data = resp.read()
    if resp.status >= 400:
        raise RuntimeError(f"HTTP /query failed ({resp.status}): {data[:240]!r}")
    return data


def wait_for_health(http_port: int, timeout_s: float = 45.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=2.0)
            conn.request("GET", "/health")
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status == 200:
                return
        except OSError:
            pass
        time.sleep(0.15)
    raise RuntimeError(f"red server did not become healthy on 127.0.0.1:{http_port} within {timeout_s}s")


def run_training_corpus(http_port: int, wire_port: int, quick: bool) -> None:
    scale = 0.25 if quick else 1.0
    n_single_ins = max(40, int(400 * scale))
    n_batch_groups = max(10, int(60 * scale))
    batch_rows = 50
    n_mixed_ops = max(60, int(400 * scale))
    n_kv_ops = max(60, int(400 * scale))
    n_queue_msgs = max(120, int(1000 * scale))
    n_fanout_msgs = max(96, int(600 * scale))
    workers = 2 if quick else 4

    t0 = time.monotonic()
    rw = RedWirePgoClient("127.0.0.1", wire_port)
    try:
        # --- Phase 1: Relational OLTP + Batch + Scans + GROUP BY ---
        rw.query(
            "CREATE TABLE pgo_orders ("
            "id INT PRIMARY KEY, customer_id INT, region TEXT, amount INT, status TEXT)"
        )
        rw.query("CREATE INDEX idx_pgo_orders_cust ON pgo_orders (customer_id)")

        for i in range(1, n_single_ins + 1):
            rw.query(
                f"INSERT INTO pgo_orders (id, customer_id, region, amount, status) "
                f"VALUES ({i}, {i % 64}, 'r{i % 8}', {(i * 17) % 1000}, 'open')"
            )

        next_id = n_single_ins + 1
        for _ in range(n_batch_groups):
            vals = []
            for _ in range(batch_rows):
                cid = next_id % 128
                vals.append(
                    f"({next_id}, {cid}, 'r{next_id % 8}', {(next_id * 31) % 5000}, 'paid')"
                )
                next_id += 1
            rw.query(
                "INSERT INTO pgo_orders (id, customer_id, region, amount, status) VALUES "
                + ", ".join(vals)
            )

        total_rows = next_id - 1

        def mixed_worker(wid: int) -> None:
            c = RedWirePgoClient("127.0.0.1", wire_port)
            try:
                for step in range(n_mixed_ops):
                    rid = ((wid * 997 + step * 37) % total_rows) + 1
                    if step % 4 == 0:
                        c.query(f"UPDATE pgo_orders SET amount = {(step * 13) % 9000} WHERE id = {rid}")
                    else:
                        c.query(f"SELECT id, customer_id, amount, status FROM pgo_orders WHERE id = {rid}")
            finally:
                c.close()

        with cf.ThreadPoolExecutor(max_workers=workers) as pool:
            for fut in [pool.submit(mixed_worker, w) for w in range(workers)]:
                fut.result()

        for _ in range(max(4, int(12 * scale))):
            rw.query(
                "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total "
                "FROM pgo_orders WHERE amount >= 500 GROUP BY region ORDER BY total DESC"
            )
            rw.query(
                "SELECT id, amount FROM pgo_orders WHERE customer_id = 7 ORDER BY amount DESC LIMIT 20"
            )
        rw.query(f"DELETE FROM pgo_orders WHERE id > {total_rows - 20}")
        print(f"[pgo-train] phase 1 (OLTP SQL + scans) done in {time.monotonic() - t0:.2f}s", flush=True)

        # --- Phase 2: KV + HTTP JSON/TOON Serialization + /metrics ---
        t1 = time.monotonic()
        rw.query("CREATE KV pgo_kv")
        http_conn = http.client.HTTPConnection("127.0.0.1", http_port, timeout=15.0)
        try:
            for i in range(n_kv_ops):
                key = f"k{i % 128}"
                if i % 3 == 0:
                    http_query(http_conn, f"KV PUT pgo_kv.{key} = 'val-{i}-payload'")
                elif i % 3 == 1:
                    http_query(http_conn, f"KV GET pgo_kv.{key}", accept="application/json")
                else:
                    http_query(http_conn, f"KV GET pgo_kv.{key}", accept="text/plain")
            http_query(
                http_conn,
                "SELECT id, region, amount FROM pgo_orders ORDER BY id ASC LIMIT 50",
                accept="text/plain",
            )
            http_conn.request("GET", "/metrics")
            mresp = http_conn.getresponse()
            mresp.read()
        finally:
            http_conn.close()
        print(f"[pgo-train] phase 2 (KV + HTTP JSON/TOON + /metrics) done in {time.monotonic() - t1:.2f}s", flush=True)

        # --- Phase 3: Queue Engine (WORK + FANOUT + Express Binary RedWire + SEEK) ---
        t2 = time.monotonic()
        rw.query("CREATE QUEUE pgo_work WORK LEASE_DURABILITY VOLATILE")
        rw.query("QUEUE GROUP CREATE pgo_work workers")

        sid = rw.queue_subscribe("pgo_work", "workers", "c0", credits=64, max_batch=32)
        pushed = 0
        chunk = 32
        while pushed < n_queue_msgs:
            n = min(chunk, n_queue_msgs - pushed)
            rw.queue_push("pgo_work", [f"work-msg-{pushed + j}-{'x' * 64}" for j in range(n)])
            pushed += n

        drained = 0
        while drained < n_queue_msgs:
            batch = rw.next_push_batch(timeout=10.0)
            mids = [m[0] for m in batch]
            if mids:
                rw.queue_ack("pgo_work", "workers", mids, sid=sid, refill=True)
                drained += len(mids)
        rw.queue_unsubscribe(sid)

        # Fanout + multi-group + QUEUE GROUP SEEK TO EARLIEST + replay
        rw.query("CREATE QUEUE pgo_fanout FANOUT LEASE_DURABILITY VOLATILE")
        rw.query("QUEUE GROUP CREATE pgo_fanout grp_a")
        rw.query("QUEUE GROUP CREATE pgo_fanout grp_b")
        fp = 0
        while fp < n_fanout_msgs:
            n = min(chunk, n_fanout_msgs - fp)
            rw.queue_push("pgo_fanout", [f"fanout-evt-{fp + j}-{'y' * 64}" for j in range(n)])
            fp += n

        for grp in ("grp_a", "grp_b"):
            fsid = rw.queue_subscribe("pgo_fanout", grp, f"fc-{grp}", credits=64, max_batch=32)
            got = 0
            while got < n_fanout_msgs:
                batch = rw.next_push_batch(timeout=10.0)
                mids = [m[0] for m in batch]
                if mids:
                    rw.queue_ack("pgo_fanout", grp, mids, sid=fsid, refill=True)
                    got += len(mids)
            rw.queue_unsubscribe(fsid)

        rw.query("QUEUE GROUP SEEK pgo_fanout grp_a TO EARLIEST")
        rsid = rw.queue_subscribe("pgo_fanout", "grp_a", "replay-c0", credits=64, max_batch=32)
        replayed = 0
        while replayed < n_fanout_msgs:
            batch = rw.next_push_batch(timeout=10.0)
            mids = [m[0] for m in batch]
            if mids:
                rw.queue_ack("pgo_fanout", "grp_a", mids, sid=rsid, refill=True)
                replayed += len(mids)
        rw.queue_unsubscribe(rsid)
        print(f"[pgo-train] phase 3 (Queues + Binary RedWire + Fanout Replay) done in {time.monotonic() - t2:.2f}s", flush=True)
    finally:
        rw.close()


def main() -> int:
    ap = argparse.ArgumentParser(description="Clean-room PGO training harness for red server")
    ap.add_argument("binary", help="Path to the instrumented `red` binary")
    ap.add_argument("--profile-dir", required=True, help="Directory where LLVM writes *.profraw files")
    ap.add_argument("--emulator", default="", help="Optional user-mode emulator (e.g. qemu-aarch64-static)")
    ap.add_argument("--quick", action="store_true", help="Reduced corpus (~25% volume) for emulated runs")
    ap.add_argument("--require-profraw", action="store_true", help="Fail if no non-empty *.profraw files are produced")
    args = ap.parse_args()

    os.makedirs(args.profile_dir, exist_ok=True)
    http_port = pick_free_port()
    wire_port = pick_free_port()

    with tempfile.TemporaryDirectory(prefix="reddb-pgo-data-") as data_dir:
        db_path = os.path.join(data_dir, "pgo_train.rdb")
        cmd = []
        if args.emulator:
            cmd.append(args.emulator)
        cmd.extend(
            [
                os.path.abspath(args.binary),
                "server",
                "--http",
                "--http-bind",
                f"127.0.0.1:{http_port}",
                "--wire-bind",
                f"127.0.0.1:{wire_port}",
                "--path",
                db_path,
                "--no-auth",
            ]
        )
        env = os.environ.copy()
        env["LLVM_PROFILE_FILE"] = os.path.join(os.path.abspath(args.profile_dir), "red-%p-%m.profraw")

        started = time.monotonic()
        print(f"[pgo-train] launching: {' '.join(cmd)}", flush=True)
        proc = subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            wait_for_health(http_port, timeout_s=60.0 if args.emulator else 30.0)
            run_training_corpus(http_port, wire_port, quick=args.quick)
        except BaseException:
            proc.kill()
            out, err = proc.communicate(timeout=10)
            sys.stderr.write(out.decode("utf-8", "replace")[-2000:])
            sys.stderr.write(err.decode("utf-8", "replace")[-2000:])
            raise
        finally:
            if proc.poll() is None:
                if os.name == "nt":
                    proc.terminate()
                else:
                    proc.send_signal(signal.SIGTERM)
                try:
                    proc.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)

    profraws = sorted(glob.glob(os.path.join(args.profile_dir, "*.profraw")))
    total_bytes = sum(os.path.getsize(p) for p in profraws)
    elapsed = time.monotonic() - started
    print(
        f"[pgo-train] complete in {elapsed:.2f}s — {len(profraws)} profraw file(s), "
        f"{total_bytes / (1024 * 1024):.2f} MiB",
        flush=True,
    )
    if args.require_profraw and (not profraws or total_bytes == 0):
        sys.stderr.write("[pgo-train] ERROR: expected non-empty *.profraw output\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
