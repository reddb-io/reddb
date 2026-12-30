"""ADR 0089 Steps 8 & 9 live edge-sync HTTP client, Ed25519 verifier, and device journal."""

from __future__ import annotations

import base64
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import http.client
import json
import os
from pathlib import Path
import struct
import subprocess
import time
from urllib.parse import quote

from blake3 import blake3

from harness.client import HOST, port, require, wait
from harness.relay import Relay

try:
    from cryptography.exceptions import InvalidSignature as _CryptoInvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
except ImportError:
    Ed25519PublicKey = None
    _CryptoInvalidSignature = Exception


EDGE_SYNC_PROTOCOL_VERSION = 1
EDGE_CUSTODY_RECEIPT_SIGNING_DOMAIN = b"REDDB-EDGE-CUSTODY-RECEIPT-V1\x00"
EDGE_JOURNAL_CONTROL_REGION_BYTES = 8192
EDGE_JOURNAL_ALIGNMENT_BYTES = 4096
EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES = 128
EDGE_JOURNAL_RECORD_OVERHEAD_BYTES = 44

# RFC 8032 Ed25519 curve constants.
_ED_P = (1 << 255) - 19
_ED_L = (1 << 252) + 27742317777372353535851937790883648493
_ED_D = (-121665 * pow(121666, _ED_P - 2, _ED_P)) % _ED_P
_ED_I = pow(2, (_ED_P - 1) // 4, _ED_P)


def _ed_recover_x(y: int, sign: int) -> int | None:
    if y >= _ED_P:
        return None
    x2 = ((y * y - 1) * pow(_ED_D * y * y + 1, _ED_P - 2, _ED_P)) % _ED_P
    if x2 == 0:
        return None if sign else 0
    x = pow(x2, (_ED_P + 3) // 8, _ED_P)
    if (x * x - x2) % _ED_P != 0:
        x = (x * _ED_I) % _ED_P
    if (x * x - x2) % _ED_P != 0:
        return None
    if (x & 1) != sign:
        x = _ED_P - x
    return x


def _ed_decode_point(raw: bytes) -> tuple[int, int, int, int] | None:
    if len(raw) != 32:
        return None
    y_int = int.from_bytes(raw, "little")
    sign = (y_int >> 255) & 1
    y = y_int & ((1 << 255) - 1)
    x = _ed_recover_x(y, sign)
    if x is None:
        return None
    return (x, y, 1, (x * y) % _ED_P)


def _ed_point_add(
    p1: tuple[int, int, int, int], p2: tuple[int, int, int, int]
) -> tuple[int, int, int, int]:
    x1, y1, z1, t1 = p1
    x2, y2, z2, t2 = p2
    a = ((y1 - x1) * (y2 - x2)) % _ED_P
    b = ((y1 + x1) * (y2 + x2)) % _ED_P
    c = (2 * _ED_D * t1 * t2) % _ED_P
    d = (2 * z1 * z2) % _ED_P
    e = (b - a) % _ED_P
    f = (d - c) % _ED_P
    g = (d + c) % _ED_P
    h = (b + a) % _ED_P
    return ((e * f) % _ED_P, (g * h) % _ED_P, (f * g) % _ED_P, (e * h) % _ED_P)


def _ed_scalar_mul(scalar: int, point: tuple[int, int, int, int]) -> tuple[int, int, int, int]:
    acc = (0, 1, 1, 0)
    addend = point
    k = scalar
    while k > 0:
        if k & 1:
            acc = _ed_point_add(acc, addend)
        addend = _ed_point_add(addend, addend)
        k >>= 1
    return acc


def _ed_points_equal(p1: tuple[int, int, int, int], p2: tuple[int, int, int, int]) -> bool:
    x1, y1, z1, _ = p1
    x2, y2, z2, _ = p2
    return (x1 * z2 - x2 * z1) % _ED_P == 0 and (y1 * z2 - y2 * z1) % _ED_P == 0


_ED_BY = (4 * pow(5, _ED_P - 2, _ED_P)) % _ED_P
_ED_BX = _ed_recover_x(_ED_BY, 0)
assert _ED_BX is not None
_ED_BASE = (_ED_BX, _ED_BY, 1, (_ED_BX * _ED_BY) % _ED_P)


def verify_ed25519_pure_python(public_key: bytes, message: bytes, signature: bytes) -> bool:
    """Verify an Ed25519 signature using pure-Python RFC 8032 arithmetic (stdlib only)."""
    if len(public_key) != 32 or len(signature) != 64:
        return False
    r_bytes = signature[:32]
    s_scalar = int.from_bytes(signature[32:], "little")
    if s_scalar >= _ED_L:
        return False
    a_point = _ed_decode_point(public_key)
    r_point = _ed_decode_point(r_bytes)
    if a_point is None or r_point is None:
        return False
    digest = hashlib.sha512(r_bytes + public_key + message).digest()
    k_scalar = int.from_bytes(digest, "little") % _ED_L
    lhs = _ed_scalar_mul(s_scalar, _ED_BASE)
    rhs = _ed_point_add(r_point, _ed_scalar_mul(k_scalar, a_point))
    return _ed_points_equal(lhs, rhs)


def verify_ed25519(public_key: bytes, message: bytes, signature: bytes) -> bool:
    """Verify an Ed25519 signature (uses cryptography if available, else pure-Python RFC 8032)."""
    if len(public_key) != 32 or len(signature) != 64:
        return False
    if Ed25519PublicKey is not None:
        try:
            Ed25519PublicKey.from_public_bytes(public_key).verify(signature, message)
            return True
        except (_CryptoInvalidSignature, ValueError):
            return False
    return verify_ed25519_pure_python(public_key, message, signature)


def _write_len_str(out: bytearray, text: str) -> None:
    encoded = text.encode("utf-8")
    out.extend(struct.pack("<I", len(encoded)))
    out.extend(encoded)


def canonical_receipt_signing_bytes(payload: dict) -> bytes:
    """Build byte-exact canonical signing bytes matching crates/reddb-wire/src/edge_sync.rs."""
    protocol_version = int(payload["protocol_version"])
    if protocol_version != EDGE_SYNC_PROTOCOL_VERSION:
        raise ValueError(f"unsupported protocol_version {protocol_version}")
    tier_str = payload["custody_tier"]
    if tier_str == "cloud":
        tier_byte = 1
    elif tier_str == "redundant_gateway":
        tier_byte = 2
    else:
        raise ValueError(f"unknown custody_tier {tier_str!r}")

    stream = payload["stream"]
    out = bytearray(EDGE_CUSTODY_RECEIPT_SIGNING_DOMAIN)
    out.extend(struct.pack("<HB", protocol_version, tier_byte))
    _write_len_str(out, str(payload["authority_id"]))
    _write_len_str(out, str(payload["key_id"]))
    _write_len_str(out, str(stream["tenant"]))
    _write_len_str(out, str(stream["device"]))
    _write_len_str(out, str(stream["stream"]))
    out.extend(struct.pack("<Q", int(stream["generation"])))
    out.extend(struct.pack("<Q", int(payload["contiguous_seq"])))
    out.extend(struct.pack("<H", int(payload["durable_replica_count"])))
    out.extend(struct.pack("<Q", int(payload["issued_at_ms"])))
    return bytes(out)


class EdgeCustodyError(AssertionError):
    """Base error raised when custody receipt verification fails."""


class StreamMismatchError(EdgeCustodyError):
    pass


class StaleGenerationError(EdgeCustodyError):
    pass


class TierNotAuthorizedError(EdgeCustodyError):
    pass


class InvalidReplicaCountError(EdgeCustodyError):
    pass


class UntrustedKeyError(EdgeCustodyError):
    pass


class InvalidSignatureError(EdgeCustodyError):
    pass


class BufferFullError(RuntimeError):
    """Raised when a bounded edge journal is full without overwriting unacked data."""

    def __init__(self, dropped_samples_total: int):
        super().__init__(
            f"bounded device journal full (dropped_samples_total={dropped_samples_total})"
        )
        self.dropped_samples_total = dropped_samples_total


class CustodyTrustPolicy:
    """Tier-separated Ed25519 custody verifier matching Rust CustodyTrustPolicy."""

    def __init__(self, *, allow_gateway_custody: bool = False):
        self.cloud_keys: dict[str, bytes] = {}
        self.gateway_keys: dict[str, bytes] = {}
        self.allow_gateway_custody = bool(allow_gateway_custody)

    def add_cloud_key(self, key_id: str, verifying_key_hex: str) -> CustodyTrustPolicy:
        raw = bytes.fromhex(verifying_key_hex)
        require(len(raw) == 32, "cloud verifying key must be 32 bytes", key_id)
        self.cloud_keys[key_id] = raw
        return self

    def add_gateway_key(self, key_id: str, verifying_key_hex: str) -> CustodyTrustPolicy:
        raw = bytes.fromhex(verifying_key_hex)
        require(len(raw) == 32, "gateway verifying key must be 32 bytes", key_id)
        self.gateway_keys[key_id] = raw
        return self

    def verify_for_eviction(self, receipt: dict, expected_stream: dict) -> None:
        if not isinstance(receipt, dict) or "payload" not in receipt or "signature" not in receipt:
            raise InvalidSignatureError("malformed receipt object")
        payload = receipt["payload"]
        actual_stream = payload["stream"]
        if (
            actual_stream["tenant"] != expected_stream["tenant"]
            or actual_stream["device"] != expected_stream["device"]
            or actual_stream["stream"] != expected_stream["stream"]
        ):
            raise StreamMismatchError(
                f"stream mismatch: expected {expected_stream}, got {actual_stream}"
            )
        if int(actual_stream["generation"]) != int(expected_stream["generation"]):
            raise StaleGenerationError(
                f"stale generation: expected {expected_stream['generation']}, "
                f"got {actual_stream['generation']}"
            )

        tier = payload["custody_tier"]
        if tier == "cloud":
            min_replicas = 1
            allowlist = self.cloud_keys
        elif tier == "redundant_gateway":
            if not self.allow_gateway_custody:
                raise TierNotAuthorizedError(
                    "redundant_gateway custody tier is disabled under current trust policy"
                )
            min_replicas = 2
            allowlist = self.gateway_keys
        else:
            raise TierNotAuthorizedError(f"unsupported custody tier {tier!r}")

        replicas = int(payload["durable_replica_count"])
        if replicas < min_replicas:
            raise InvalidReplicaCountError(
                f"custody tier {tier} requires >= {min_replicas} replicas, got {replicas}"
            )

        key_id = str(payload["key_id"])
        verifying_key = allowlist.get(key_id)
        if verifying_key is None:
            raise UntrustedKeyError(f"untrusted key_id {key_id!r} for tier {tier}")

        sig_bytes = bytes.fromhex(str(receipt["signature"]))
        if len(sig_bytes) != 64:
            raise InvalidSignatureError(f"expected 64-byte signature, got {len(sig_bytes)}")
        signing_bytes = canonical_receipt_signing_bytes(payload)
        if not verify_ed25519(verifying_key, signing_bytes, sig_bytes):
            raise InvalidSignatureError(f"Ed25519 signature invalid for key_id {key_id!r}")

    def verify_negative_controls(self, valid_receipt: dict, expected_stream: dict) -> dict[str, bool]:
        """Prove trust verification rejects tampering, stale gen, wrong tenant, and bad keys."""
        self.verify_for_eviction(valid_receipt, expected_stream)
        controls: dict[str, bool] = {}

        tampered_seq = json.loads(json.dumps(valid_receipt))
        tampered_seq["payload"]["contiguous_seq"] = int(tampered_seq["payload"]["contiguous_seq"]) + 1
        try:
            self.verify_for_eviction(tampered_seq, expected_stream)
        except InvalidSignatureError:
            controls["tampered_contiguous_seq_rejected"] = True
        else:
            raise AssertionError("negative control failed: tampered contiguous_seq accepted")

        stale_stream = dict(expected_stream, generation=int(expected_stream["generation"]) + 1)
        try:
            self.verify_for_eviction(valid_receipt, stale_stream)
        except StaleGenerationError:
            controls["stale_generation_rejected"] = True
        else:
            raise AssertionError("negative control failed: stale generation accepted")

        wrong_tenant = dict(expected_stream, tenant=f"{expected_stream['tenant']}-other")
        try:
            self.verify_for_eviction(valid_receipt, wrong_tenant)
        except StreamMismatchError:
            controls["wrong_tenant_rejected"] = True
        else:
            raise AssertionError("negative control failed: wrong tenant accepted")

        unknown_key = json.loads(json.dumps(valid_receipt))
        unknown_key["payload"]["key_id"] = "rogue-k-deadbeef"
        try:
            self.verify_for_eviction(unknown_key, expected_stream)
        except UntrustedKeyError:
            controls["unknown_key_rejected"] = True
        else:
            raise AssertionError("negative control failed: unknown key accepted")

        return controls


@dataclass(frozen=True)
class JournalLayout:
    total_capacity_bytes: int
    reserved_percent: int
    data_start_offset: int
    segment_size_bytes: int
    segment_count: int
    usable_budget_bytes: int
    reserved_budget_bytes: int


def compute_journal_layout(
    total_capacity_bytes: int,
    *,
    reserved_percent: int = 20,
    segment_size_bytes: int = 65_536,
) -> JournalLayout:
    """Compute exact ADR 0089 layout matching reddb_file::edge_journal::EdgeJournalConfig::layout."""
    require(10 <= reserved_percent <= 50, "reserved_percent must be 10..=50", reserved_percent)
    require(
        segment_size_bytes >= 4096 and segment_size_bytes % 4096 == 0,
        "segment_size_bytes must be a multiple of 4096 >= 4096",
        segment_size_bytes,
    )
    min_reserved = (total_capacity_bytes * reserved_percent + 99) // 100
    aligned_reserved = (
        (max(min_reserved, EDGE_JOURNAL_CONTROL_REGION_BYTES) + EDGE_JOURNAL_ALIGNMENT_BYTES - 1)
        // EDGE_JOURNAL_ALIGNMENT_BYTES
    ) * EDGE_JOURNAL_ALIGNMENT_BYTES
    require(aligned_reserved < total_capacity_bytes, "capacity too small after headroom")
    segment_count = (total_capacity_bytes - aligned_reserved) // segment_size_bytes
    require(segment_count >= 2, "must fit at least 2 ring segments", segment_count)
    usable_budget = segment_count * segment_size_bytes
    reserved_budget = total_capacity_bytes - usable_budget
    require(usable_budget + reserved_budget == total_capacity_bytes)
    require(reserved_budget * 100 >= total_capacity_bytes * reserved_percent)
    require(aligned_reserved + usable_budget <= total_capacity_bytes)
    return JournalLayout(
        total_capacity_bytes=total_capacity_bytes,
        reserved_percent=reserved_percent,
        data_start_offset=aligned_reserved,
        segment_size_bytes=segment_size_bytes,
        segment_count=segment_count,
        usable_budget_bytes=usable_budget,
        reserved_budget_bytes=reserved_budget,
    )


class BoundedDeviceJournal:
    """Crash-safe segmented device ring journal mirroring EdgeJournal semantics on disk."""

    def __init__(self, path: Path, layout: JournalLayout, *, generation: int = 1):
        self.path = Path(path)
        self.layout = layout
        self.generation = int(generation)
        self.next_seq = 1
        self.durable_receipt_seq = 0
        self.receipt_custody_is_gateway = False
        self.dropped_samples_total = 0
        self.segments: list[dict] = []
        if self.path.exists():
            self._load()
        else:
            self._persist()

    @classmethod
    def reopen(cls, path: Path, layout: JournalLayout, *, generation: int = 1) -> BoundedDeviceJournal:
        return cls(path, layout, generation=generation)

    def _persist(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        state = {
            "generation": self.generation,
            "next_seq": self.next_seq,
            "durable_receipt_seq": self.durable_receipt_seq,
            "receipt_custody_is_gateway": self.receipt_custody_is_gateway,
            "dropped_samples_total": self.dropped_samples_total,
            "segments": self.segments,
        }
        data = json.dumps(state, indent=2).encode("utf-8")
        with tmp.open("wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.path)

    def _load(self) -> None:
        state = json.loads(self.path.read_text(encoding="utf-8"))
        self.generation = int(state["generation"])
        self.next_seq = int(state["next_seq"])
        self.durable_receipt_seq = int(state["durable_receipt_seq"])
        self.receipt_custody_is_gateway = bool(state["receipt_custody_is_gateway"])
        self.dropped_samples_total = int(state["dropped_samples_total"])
        self.segments = list(state["segments"])

    def active_segments(self) -> int:
        return len(self.segments)

    def unacked_records(self) -> list[dict]:
        out = []
        for seg in self.segments:
            for rec in seg["records"]:
                if int(rec["sequence"]) > self.durable_receipt_seq:
                    out.append(rec)
        return out

    def append(self, event_time_ns: int, payload: bytes) -> dict:
        record_size = EDGE_JOURNAL_RECORD_OVERHEAD_BYTES + len(payload)
        max_seg_payload = self.layout.segment_size_bytes - EDGE_JOURNAL_SEGMENT_HEADER_REGION_BYTES
        require(record_size <= max_seg_payload, "record exceeds single segment capacity")

        need_new_segment = (
            not self.segments
            or (self.segments[-1]["used_bytes"] + record_size) > max_seg_payload
        )
        if need_new_segment:
            if len(self.segments) >= self.layout.segment_count:
                self.dropped_samples_total += 1
                self._persist()
                raise BufferFullError(self.dropped_samples_total)
            self.segments.append({"used_bytes": 0, "last_seq": 0, "records": []})

        seq = self.next_seq
        self.next_seq += 1
        rec = make_sample_record(seq, event_time_ns, payload)
        seg = self.segments[-1]
        seg["used_bytes"] += record_size
        seg["last_seq"] = seq
        seg["records"].append(rec)
        self._persist()
        return rec

    def read_batch(self, after_seq: int, limit: int) -> list[dict]:
        out = []
        for seg in self.segments:
            for rec in seg["records"]:
                if int(rec["sequence"]) > after_seq:
                    out.append(rec)
                    if len(out) >= limit:
                        return out
        return out

    def phase1_persist_receipt(
        self,
        generation: int,
        contiguous_seq: int,
        *,
        is_gateway: bool = False,
    ) -> None:
        require(generation == self.generation, "receipt generation mismatch")
        if contiguous_seq > self.durable_receipt_seq:
            self.durable_receipt_seq = int(contiguous_seq)
            self.receipt_custody_is_gateway = bool(is_gateway)
        self._persist()

    def phase2_reclaim_covered(self) -> int:
        kept = []
        reclaimed = 0
        for seg in self.segments:
            if int(seg["last_seq"]) <= self.durable_receipt_seq:
                reclaimed += 1
            else:
                kept.append(seg)
        self.segments = kept
        self._persist()
        return reclaimed

    def apply_verified_receipt(
        self,
        receipt: dict,
        stream: dict,
        trust: CustodyTrustPolicy,
        *,
        stop_after_phase1: bool = False,
    ) -> int:
        trust.verify_for_eviction(receipt, stream)
        payload = receipt["payload"]
        is_gateway = payload["custody_tier"] == "redundant_gateway"
        self.phase1_persist_receipt(
            int(payload["stream"]["generation"]),
            int(payload["contiguous_seq"]),
            is_gateway=is_gateway,
        )
        if stop_after_phase1:
            return 0
        return self.phase2_reclaim_covered()


def make_stream(tenant: str, device: str, stream: str, generation: int = 1) -> dict:
    return {
        "tenant": tenant,
        "device": device,
        "stream": stream,
        "generation": int(generation),
    }


def make_sample_record(sequence: int, event_time_ns: int, payload: bytes) -> dict:
    return {
        "sequence": int(sequence),
        "event_time_ns": int(event_time_ns),
        "payload": base64.b64encode(payload).decode("ascii"),
        "payload_blake3": blake3(payload).hexdigest(),
    }


def make_sync_batch(stream: dict, records: list[dict]) -> dict:
    return {
        "protocol_version": EDGE_SYNC_PROTOCOL_VERSION,
        "stream": stream,
        "records": list(records),
    }


def make_relay_envelope(relay_peer_id: str, hop_count: int, batch: dict) -> dict:
    return {
        "relay_peer_id": relay_peer_id,
        "hop_count": int(hop_count),
        "batch": batch,
        "status": "forwarded_only",
    }


def decode_sample_payload(record: dict) -> bytes:
    raw = base64.b64decode(record["payload"])
    require(
        blake3(raw).hexdigest() == record["payload_blake3"],
        "decoded sample payload BLAKE3 mismatch",
        record["sequence"],
    )
    return raw


class EdgeHttpClient:
    """Thin HTTP client for `/v1/edge/...` endpoints with explicit tenant header."""

    def __init__(self, http_port: int, *, host: str = HOST, tenant: str = "default", timeout: float = 5.0):
        self.host = host
        self.http_port = int(http_port)
        self.tenant = tenant
        self.timeout = float(timeout)

    def request(
        self,
        method: str,
        path: str,
        body_obj: dict | None = None,
        *,
        tenant: str | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict]:
        effective_timeout = self.timeout if timeout is None else float(timeout)
        headers = {
            "Connection": "close",
            "X-RedDB-Tenant": self.tenant if tenant is None else tenant,
        }
        body: bytes | None = None
        if body_obj is not None:
            body = json.dumps(body_obj).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(body))

        con = http.client.HTTPConnection(self.host, self.http_port, timeout=effective_timeout)
        try:
            con.request(method, path, body=body, headers=headers)
            response = con.getresponse()
            raw = response.read()
            status = int(response.status)
        finally:
            con.close()

        if not raw:
            return status, {}
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = {"raw": raw.decode("utf-8", errors="replace")}
        return status, parsed

    def health_ready(self) -> bool:
        status, _ = self.request("GET", "/health/ready", timeout=2.0)
        return status == 200

    def custody_key(self) -> tuple[int, dict]:
        return self.request("GET", "/v1/edge/custody-key")

    def stream_status(self, stream: dict) -> tuple[int, dict]:
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        gen = int(stream["generation"])
        return self.request(
            "GET",
            f"/v1/edge/streams/{dev}/{name}/status?generation={gen}",
            tenant=stream["tenant"],
        )

    def stream_samples(self, stream: dict, *, after_seq: int = 0, limit: int = 1000) -> tuple[int, dict]:
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        gen = int(stream["generation"])
        return self.request(
            "GET",
            f"/v1/edge/streams/{dev}/{name}/samples?generation={gen}&after_seq={after_seq}&limit={limit}",
            tenant=stream["tenant"],
        )

    def upload_batch(self, batch: dict, *, timeout: float | None = None) -> tuple[int, dict]:
        stream = batch["stream"]
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        return self.request(
            "POST",
            f"/v1/edge/streams/{dev}/{name}/batches",
            batch,
            tenant=stream["tenant"],
            timeout=timeout,
        )

    def upload_relay(
        self,
        envelope: dict,
        *,
        tenant: str | None = None,
        timeout: float | None = None,
    ) -> tuple[int, dict]:
        stream = envelope["batch"]["stream"]
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        return self.request(
            "POST",
            f"/v1/edge/streams/{dev}/{name}/relay",
            envelope,
            tenant=stream["tenant"] if tenant is None else tenant,
            timeout=timeout,
        )

    def drain_stream(
        self,
        stream: dict,
        *,
        batch_records_max: int = 256,
        timeout: float | None = None,
    ) -> tuple[int, dict]:
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        return self.request(
            "POST",
            f"/v1/edge/streams/{dev}/{name}/drain",
            {"generation": int(stream["generation"]), "batch_records_max": int(batch_records_max)},
            tenant=stream["tenant"],
            timeout=timeout,
        )

    def put_samples(self, stream: dict) -> tuple[int, dict]:
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        return self.request(
            "PUT",
            f"/v1/edge/streams/{dev}/{name}/samples",
            {},
            tenant=stream["tenant"],
        )

    def delete_samples(self, stream: dict) -> tuple[int, dict]:
        dev = quote(stream["device"], safe="")
        name = quote(stream["stream"], safe="")
        return self.request(
            "DELETE",
            f"/v1/edge/streams/{dev}/{name}/samples",
            tenant=stream["tenant"],
        )


class EdgeNodeProcess:
    """Manages one live standalone `red server` process plus a front-end HTTP TCP Relay."""

    def __init__(
        self,
        binary: Path,
        root: Path,
        name: str,
        stack: ExitStack,
        *,
        extra_env: dict[str, str] | None = None,
        workers: int = 2,
    ):
        self.binary = Path(binary)
        self.root = Path(root)
        self.name = name
        self.directory = self.root / name
        self.directory.mkdir(parents=True, exist_ok=True)
        self.workers = int(workers)
        self.extra_env = dict(extra_env or {})
        self.child: subprocess.Popen | None = None

        with ExitStack() as ports:
            self.http_port = port(ports)
            self.grpc_port = port(ports)
            self.wire_port = port(ports)

        self.relay = Relay(self.http_port)
        stack.callback(self.relay.close)
        stack.callback(self.stop)

    @property
    def relay_port(self) -> int:
        return int(self.relay.server_address[1])

    @property
    def direct_url(self) -> str:
        return f"http://{HOST}:{self.http_port}"

    @property
    def relay_url(self) -> str:
        return f"http://{HOST}:{self.relay_port}"

    def direct_client(self, *, tenant: str = "default", timeout: float = 5.0) -> EdgeHttpClient:
        return EdgeHttpClient(self.http_port, tenant=tenant, timeout=timeout)

    def relay_client(self, *, tenant: str = "default", timeout: float = 5.0) -> EdgeHttpClient:
        return EdgeHttpClient(self.relay_port, tenant=tenant, timeout=timeout)

    def start(self, *, env_overrides: dict[str, str] | None = None) -> None:
        require(self.child is None, "process already running", self.name)
        env = {k: v for k, v in os.environ.items() if not k.startswith("REDDB_")}
        env.update(
            REDDB_AUTH="false",
            REDDB_REQUIRE_AUTH="false",
            REDDB_VAULT="false",
            REDDB_BOOTSTRAP_PRESET="simple",
            REDDB_NODE_ID=self.name,
        )
        env.update(self.extra_env)
        if env_overrides:
            env.update(env_overrides)

        args = [
            str(self.binary),
            "server",
            "--no-auth",
            "--role",
            "standalone",
            "--workers",
            str(self.workers),
            "--path",
            str(self.directory / "data.rdb"),
            "--grpc-bind",
            f"{HOST}:{self.grpc_port}",
            "--http-bind",
            f"{HOST}:{self.http_port}",
            "--wire-bind",
            f"{HOST}:{self.wire_port}",
        ]
        log_path = self.root / f"{self.name}.log"
        with log_path.open("ab") as log:
            self.child = subprocess.Popen(
                args,
                cwd=self.directory,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
            )

    def wait_ready(self, *, seconds: float = 30.0) -> None:
        client = self.direct_client(timeout=2.0)

        def _probe():
            require(
                self.child is not None and self.child.poll() is None,
                "edge node exited before ready",
                self.name,
                self.root,
            )
            return client.health_ready()

        wait(f"{self.name} HTTP ready", _probe, seconds=seconds)

    def stop(self, *, require_alive: bool = False) -> int | None:
        child = self.child
        if require_alive:
            require(child is not None and child.poll() is None, "process exited before fault", self.name)
        if child is None:
            return None
        if child.poll() is None:
            child.kill()
        code = child.wait(timeout=40)
        self.child = None
        return code
