"""ADR 0089 Step 8 live chaos qualification: offline edge sync & 3-cut crash matrix."""

from __future__ import annotations

from contextlib import ExitStack
import http.client
from pathlib import Path
import time

from harness.client import require, wait
from harness.edge_client import (
    BoundedDeviceJournal,
    BufferFullError,
    CustodyTrustPolicy,
    EdgeNodeProcess,
    StaleGenerationError,
    compute_journal_layout,
    decode_sample_payload,
    make_sample_record,
    make_stream,
    make_sync_batch,
    verify_ed25519_pure_python,
)
from harness.journal import EvidenceBundle, Journal
from harness.runner import Scenario


ONE_GB_DECIMAL_BYTES = 1_000_000_000


def _verify_one_gb_decimal_sizing(journal: Journal) -> dict:
    layout = compute_journal_layout(
        ONE_GB_DECIMAL_BYTES,
        reserved_percent=20,
        segment_size_bytes=65_536,
    )
    require(layout.total_capacity_bytes == ONE_GB_DECIMAL_BYTES, layout)
    require(layout.usable_budget_bytes <= 800_000_000, layout)
    require(layout.reserved_budget_bytes >= 200_000_000, layout)
    require(
        layout.usable_budget_bytes + layout.reserved_budget_bytes == ONE_GB_DECIMAL_BYTES,
        layout,
    )
    require(layout.data_start_offset % 4096 == 0, layout)
    require(layout.segment_count == 12_206, layout)
    journal.event(
        "one_gb_decimal_sizing_verified",
        usable_budget_bytes=layout.usable_budget_bytes,
        reserved_budget_bytes=layout.reserved_budget_bytes,
        segment_count=layout.segment_count,
    )
    return {
        "total_capacity_bytes": layout.total_capacity_bytes,
        "usable_budget_bytes": layout.usable_budget_bytes,
        "reserved_budget_bytes": layout.reserved_budget_bytes,
        "segment_count": layout.segment_count,
    }


def _fetch_cloud_rows(client, stream: dict) -> list[tuple[int, str]]:
    status, body = client.stream_samples(stream, after_seq=0, limit=1000)
    require(status == 200, "GET cloud samples failed", status, body)
    rows = []
    for item in body["samples"]:
        seq = int(item["sequence"])
        payload_text = decode_sample_payload(item).decode("utf-8")
        rows.append((seq, payload_text))
    return rows


def _upload_and_record(client, journal: Journal, batch: dict) -> dict:
    started = time.monotonic()
    status, body = client.upload_batch(batch)
    latency_ms = (time.monotonic() - started) * 1000.0
    require(status == 200, "cloud batch upload failed", status, body)
    for rec in batch["records"]:
        seq = int(rec["sequence"])
        val = decode_sample_payload(rec).decode("utf-8")
        prior = journal.operations.get(seq)
        if prior is None or prior[1] == "uncertain":
            journal.record(seq, val, "ack", latency_ms=latency_ms, node="cloud")
    return body


def step08_offline_sync_workload(binary: Path, root: Path, stack: ExitStack) -> dict:
    journal = Journal(root / "client.jsonl")
    sizing = _verify_one_gb_decimal_sizing(journal)

    # 1. Start live `red server` cloud receiver behind a fault-injecting TCP Relay.
    cloud = EdgeNodeProcess(
        binary,
        root,
        "cloud",
        stack,
        extra_env={"REDDB_EDGE_CUSTODY_TIER": "cloud", "REDDB_EDGE_AUTHORITY_ID": "cloud-step08"},
    )
    cloud.start()
    cloud.wait_ready()
    direct = cloud.direct_client()
    proxied = cloud.relay_client(timeout=4.0)

    key_status, key_info = direct.custody_key()
    require(key_status == 200, "GET custody-key failed", key_status, key_info)
    require(key_info["custody_tier"] == "cloud", key_info)
    trust = CustodyTrustPolicy(allow_gateway_custody=False).add_cloud_key(
        key_info["key_id"], key_info["verifying_key_hex"]
    )
    journal.event("cloud_started", key_id=key_info["key_id"])

    # 2. Fill a bounded segmented device journal to 100% and verify overflow drop accounting.
    small_layout = compute_journal_layout(32 * 1024, reserved_percent=20, segment_size_bytes=4096)
    require(small_layout.segment_count == 6, small_layout)
    device_journal_path = root / "device_journal.json"
    device = BoundedDeviceJournal(device_journal_path, small_layout, generation=1)
    stream = make_stream("default", "edge-rig-08", "telemetry", generation=1)

    # 1850-byte payloads fit 2 per 4 KiB segment -> 12 samples fill all 6 segments.
    padded = lambda seq: f"s8-seq-{seq:04d}-".encode("utf-8") + (b"x" * 1838)
    for seq in range(1, 13):
        rec = device.append(1_736_000_000_000 + seq * 1000, padded(seq))
        require(rec["sequence"] == seq)
    require(device.active_segments() == 6)

    for expected_drops in range(1, 4):
        try:
            device.append(1_736_000_999_000, padded(99))
        except BufferFullError as err:
            require(err.dropped_samples_total == expected_drops, err)
        else:
            raise AssertionError("full bounded device journal accepted overflow append")
    require(device.dropped_samples_total == 3)
    journal.event("device_buffer_full_verified", dropped_samples_total=device.dropped_samples_total)

    # 3. Out-of-order upload [1, 3] -> gap [2..=2], then gap fill [2, 4] -> contiguous 4.
    r1 = device.read_batch(0, 1)[0]
    r2 = device.read_batch(1, 1)[0]
    r3 = device.read_batch(2, 1)[0]
    r4 = device.read_batch(3, 1)[0]

    ooo_reply = _upload_and_record(proxied, journal, make_sync_batch(stream, [r1, r3]))
    trust.verify_for_eviction(ooo_reply["receipt"], stream)
    require(ooo_reply["receipt"]["payload"]["contiguous_seq"] == 1, ooo_reply)
    require(
        ooo_reply["status"]["known_gaps"] == [{"start_seq": 2, "end_seq_inclusive": 2}],
        ooo_reply,
    )

    fill_reply = _upload_and_record(proxied, journal, make_sync_batch(stream, [r2, r4]))
    trust.verify_for_eviction(fill_reply["receipt"], stream)
    require(fill_reply["receipt"]["payload"]["contiguous_seq"] == 4, fill_reply)
    require(fill_reply["status"]["known_gaps"] == [], fill_reply)
    reclaimed_1 = device.apply_verified_receipt(fill_reply["receipt"], stream, trust)
    require(reclaimed_1 == 2 and device.durable_receipt_seq == 4)

    # Verify pure-Python RFC 8032 verifier explicitly accepts the real server Ed25519 signature.
    from harness.edge_client import canonical_receipt_signing_bytes

    require(
        verify_ed25519_pure_python(
            bytes.fromhex(key_info["verifying_key_hex"]),
            canonical_receipt_signing_bytes(fill_reply["receipt"]["payload"]),
            bytes.fromhex(fill_reply["receipt"]["signature"]),
        ),
        "pure-Python Ed25519 verifier must verify live RedDB cloud receipt",
    )

    # Generation fencing: gen=1 receipt must be rejected when verified against gen=2 stream.
    stream_gen2 = make_stream("default", "edge-rig-08", "telemetry", generation=2)
    try:
        trust.verify_for_eviction(fill_reply["receipt"], stream_gen2)
    except StaleGenerationError:
        journal.event("generation_fencing_verified", old_gen=1, new_gen=2)
    else:
        raise AssertionError("stale generation receipt unexpectedly passed verification")

    # 4. 3-cut crash matrix across live Relay + device journal:
    # Cut 1: Relay drops reply AFTER cloud commits batch [5, 6].
    batch_5_6 = make_sync_batch(stream, device.read_batch(4, 2))
    cloud.relay.set_drop_replies(True)
    try:
        try:
            proxied.upload_batch(batch_5_6, timeout=0.6)
        except (OSError, http.client.HTTPException):
            journal.event("crash_cut1_reply_dropped_after_commit", seqs=[5, 6])
            for rec in batch_5_6["records"]:
                journal.record(
                    int(rec["sequence"]),
                    decode_sample_payload(rec).decode("utf-8"),
                    "uncertain",
                    node="cloud",
                    fault="cut1_reply_lost",
                )
        else:
            raise AssertionError("drop_replies proxy unexpectedly delivered receipt reply")
    finally:
        cloud.relay.heal()

    # Wait until cloud has durably committed seq 6, while device receipt floor stays at 4.
    wait(
        "cloud committed cut1 batch",
        lambda: direct.stream_status(stream)[1].get("last_contiguous_seq") == 6,
        seconds=10,
    )
    require(device.durable_receipt_seq == 4)
    cut1_replay = _upload_and_record(proxied, journal, batch_5_6)
    require(cut1_replay["accepted_count"] == 0 and cut1_replay["deduplicated_count"] == 2)
    device.apply_verified_receipt(cut1_replay["receipt"], stream, trust)
    require(device.durable_receipt_seq == 6)

    # Cut 2: Device crashes AFTER verifying receipt for [7, 8], BEFORE persisting receipt floor.
    batch_7_8 = make_sync_batch(stream, device.read_batch(6, 2))
    cut2_reply = _upload_and_record(proxied, journal, batch_7_8)
    trust.verify_for_eviction(cut2_reply["receipt"], stream)
    journal.event("crash_cut2_before_local_receipt_persist", seqs=[7, 8])
    device = BoundedDeviceJournal.reopen(device_journal_path, small_layout, generation=1)
    require(device.durable_receipt_seq == 6)
    cut2_replay = _upload_and_record(proxied, journal, batch_7_8)
    require(cut2_replay["accepted_count"] == 0 and cut2_replay["deduplicated_count"] == 2)
    device.apply_verified_receipt(cut2_replay["receipt"], stream, trust)
    require(device.durable_receipt_seq == 8)

    # Cut 3: Device crashes AFTER Phase 1 persists receipt floor (seq 10), BEFORE Phase 2 reclaim.
    batch_9_10 = make_sync_batch(stream, device.read_batch(8, 2))
    cut3_reply = _upload_and_record(proxied, journal, batch_9_10)
    device.apply_verified_receipt(cut3_reply["receipt"], stream, trust, stop_after_phase1=True)
    journal.event("crash_cut3_after_phase1_before_reclaim", seqs=[9, 10])
    device = BoundedDeviceJournal.reopen(device_journal_path, small_layout, generation=1)
    require(device.durable_receipt_seq == 10)
    require(device.active_segments() == 2)
    require([r["sequence"] for r in device.unacked_records()] == [11, 12])
    reclaimed_after_cut3 = device.phase2_reclaim_covered()
    require(reclaimed_after_cut3 == 1 and device.active_segments() == 1)

    # Finish catching up [11, 12] -> ring empty (0 active segments), live appends resume!
    batch_11_12 = make_sync_batch(stream, device.read_batch(10, 2))
    reply_11_12 = _upload_and_record(proxied, journal, batch_11_12)
    device.apply_verified_receipt(reply_11_12["receipt"], stream, trust)
    require(device.durable_receipt_seq == 12 and device.active_segments() == 0)

    # 5. Conflict 409 & Cloud write 403.
    tampered_2 = make_sample_record(2, 1_736_000_002_000, b"TAMPERED-PAYLOAD")
    st_conflict, body_conflict = proxied.upload_batch(make_sync_batch(stream, [tampered_2]))
    require(st_conflict == 409, "tampered seq 2 must return 409", st_conflict, body_conflict)
    journal.record(2, "TAMPERED-PAYLOAD", "rejected", kind="update", node="cloud", reason="conflict_409")

    st_put, _ = proxied.put_samples(stream)
    st_del, _ = proxied.delete_samples(stream)
    require(st_put == 403 and st_del == 403, "cloud mutations must fail with 403", st_put, st_del)

    # 6. Hard kill() cloud server & restart on same .rdb -> identical verifying key & full history.
    recovery_started = time.monotonic()
    cloud.stop(require_alive=True)
    journal.event("cloud_hard_killed")
    cloud.start()
    cloud.wait_ready()
    recovery_ms = (time.monotonic() - recovery_started) * 1000.0

    key_status_2, key_info_2 = direct.custody_key()
    require(key_status_2 == 200 and key_info_2 == key_info, "cloud key changed across restart")

    # Append post-restart live sample 13 and sync!
    rec13 = device.append(1_736_000_013_000, b"post-restart-live-13")
    reply_13 = _upload_and_record(proxied, journal, make_sync_batch(stream, [rec13]))
    device.apply_verified_receipt(reply_13["receipt"], stream, trust)
    require(device.durable_receipt_seq == 13 and device.active_segments() == 0)

    cloud_rows = _fetch_cloud_rows(direct, stream)
    require(len(cloud_rows) == 13, "expected 13 intact cloud samples", len(cloud_rows))
    journal.check(cloud_rows)
    journal_controls = journal.verify_negative_controls(cloud_rows)
    trust_controls = trust.verify_negative_controls(reply_13["receipt"], stream)

    return {
        "recovery_ms": recovery_ms,
        "journal": journal,
        "metrics": {
            "one_gb_decimal_sizing": sizing,
            "dropped_samples_total": device.dropped_samples_total,
            "cloud_samples_verified": len(cloud_rows),
            "cloud_key_id": key_info["key_id"],
            "journal_negative_controls": journal_controls,
            "trust_negative_controls": trust_controls,
        },
    }


def run_step08_offline_sync(binary, root, *, seed=None, commit=None):
    scenario_name = "step08.offline_sync"
    topology = {"nodes": ["cloud"], "roles": {"cloud": "cloud"}}
    policy = {
        "custody_tier_default": "cloud",
        "allow_gateway_custody": False,
        "reserved_headroom_percent": 20,
    }
    with ExitStack() as stack:
        try:
            outcome = step08_offline_sync_workload(Path(binary), Path(root), stack)
        except BaseException as exc:
            bundle = EvidenceBundle(
                scenario=scenario_name,
                passed=False,
                topology=topology,
                policy=policy,
                commit=commit or "unknown",
                seed=seed,
                error=str(exc),
            )
            bundle.write(Path(root) / "evidence.json")
            raise
        bundle = EvidenceBundle.from_journal(
            scenario_name,
            outcome["journal"],
            passed=True,
            topology=topology,
            policy=policy,
            commit=commit,
            seed=seed,
            recovery_ms=outcome["recovery_ms"],
            metrics=outcome["metrics"],
        )
        bundle.write(Path(root) / "evidence.json")
        return bundle


SCENARIOS = (
    Scenario(
        name="step08.offline_sync",
        suite="step08",
        case="offline_sync",
        description=(
            "ADR 0089 Step 8 offline edge sync: 1 GB decimal buffer sizing, "
            "3-cut crash matrix, cloud hard-kill restart, gap fill, 409/403, Ed25519 custody"
        ),
        fn=run_step08_offline_sync,
        ci=False,
    ),
)


def register_scenarios():
    return SCENARIOS
