"""ADR 0089 Step 9 live chaos qualification: redundant gateway quorum, kill, drain & peer relay."""

from __future__ import annotations

from contextlib import ExitStack
from pathlib import Path
import time

from harness.client import require
from harness.edge_client import (
    BoundedDeviceJournal,
    CustodyTrustPolicy,
    EdgeNodeProcess,
    TierNotAuthorizedError,
    compute_journal_layout,
    decode_sample_payload,
    make_relay_envelope,
    make_sample_record,
    make_stream,
    make_sync_batch,
)
from harness.journal import EvidenceBundle, Journal
from harness.runner import Scenario


def _fetch_rows(client, stream: dict) -> list[tuple[int, str]]:
    status, body = client.stream_samples(stream, after_seq=0, limit=1000)
    require(status == 200, "GET samples failed", status, body)
    return [
        (int(item["sequence"]), decode_sample_payload(item).decode("utf-8"))
        for item in body["samples"]
    ]


def step09_gateway_relay_workload(binary: Path, root: Path, stack: ExitStack) -> dict:
    journal = Journal(root / "client.jsonl")

    # 1. Start cloud node first so gateways pin its real Ed25519 verifying key.
    cloud = EdgeNodeProcess(
        binary,
        root,
        "cloud",
        stack,
        extra_env={"REDDB_EDGE_CUSTODY_TIER": "replicated_cloud", "REDDB_EDGE_AUTHORITY_ID": "cloud-step09"},
    )
    replica = EdgeNodeProcess(binary, root, "cloud-copy", stack, extra_env={
        "REDDB_EDGE_CUSTODY_TIER": "replicated_cloud",
        "REDDB_EDGE_GATEWAY_PEERS": cloud.relay_url,
    })
    cloud.extra_env["REDDB_EDGE_GATEWAY_PEERS"] = replica.relay_url
    replica.start()
    replica.wait_ready()
    cloud.start()
    cloud.wait_ready()
    cloud_client = cloud.direct_client()
    st_ck, cloud_key = cloud_client.custody_key()
    require(st_ck == 200 and cloud_key["custody_tier"] == "cloud", st_ck, cloud_key)
    cloud_keys_env = f"{cloud_key['key_id']}={cloud_key['verifying_key_hex']}"

    # 2. Construct gw-1, gw-2, and relay-1 behind Relay TCP proxies.
    gw1 = EdgeNodeProcess(binary, root, "gw-1", stack)
    gw2 = EdgeNodeProcess(binary, root, "gw-2", stack)
    relay1 = EdgeNodeProcess(binary, root, "relay-1", stack)

    gw1_env = {
        "REDDB_EDGE_CUSTODY_TIER": "redundant_gateway",
        "REDDB_EDGE_AUTHORITY_ID": "gw-1",
        "REDDB_EDGE_GATEWAY_PEERS": gw2.relay_url,
        "REDDB_EDGE_GATEWAY_MIN_QUORUM": "2",
        "REDDB_EDGE_UPSTREAM_URL": cloud.relay_url,
        "REDDB_EDGE_UPSTREAM_CLOUD_KEYS": cloud_keys_env,
        "REDDB_EDGE_HTTP_TIMEOUT_MS": "2000",
    }
    gw2_env = {
        "REDDB_EDGE_CUSTODY_TIER": "redundant_gateway",
        "REDDB_EDGE_AUTHORITY_ID": "gw-2",
        "REDDB_EDGE_GATEWAY_PEERS": gw1.relay_url,
        "REDDB_EDGE_GATEWAY_MIN_QUORUM": "2",
        "REDDB_EDGE_UPSTREAM_URL": cloud.relay_url,
        "REDDB_EDGE_UPSTREAM_CLOUD_KEYS": cloud_keys_env,
        "REDDB_EDGE_HTTP_TIMEOUT_MS": "2000",
    }
    relay1_env = {
        "REDDB_EDGE_CUSTODY_TIER": "peer_relay",
        "REDDB_EDGE_AUTHORITY_ID": "relay-1",
        "REDDB_EDGE_UPSTREAM_URL": cloud.relay_url,
        "REDDB_EDGE_HTTP_TIMEOUT_MS": "2000",
        "REDDB_EDGE_RELAY_MAX_BUFFERED": "64",
    }

    gw1.extra_env.update(gw1_env)
    gw2.extra_env.update(gw2_env)
    relay1.extra_env.update(relay1_env)
    gw1.start()
    gw2.start()
    relay1.start()
    gw1.wait_ready()
    gw2.wait_ready()
    relay1.wait_ready()

    gw1_client = gw1.relay_client(timeout=6.0)
    gw2_client = gw2.relay_client(timeout=6.0)
    relay_client = relay1.relay_client(timeout=6.0)

    st_k1, gw1_key = gw1_client.custody_key()
    st_k2, gw2_key = gw2_client.custody_key()
    require(st_k1 == 200 and gw1_key["custody_tier"] == "redundant_gateway", st_k1, gw1_key)
    require(st_k2 == 200 and gw2_key["custody_tier"] == "redundant_gateway", st_k2, gw2_key)
    st_kr, _ = relay_client.custody_key()
    require(st_kr == 404, "peer relay must expose no custody key", st_kr)

    cloud_only_trust = CustodyTrustPolicy(allow_gateway_custody=False).add_cloud_key(
        cloud_key["key_id"], cloud_key["verifying_key_hex"]
    )
    device_gw_trust = (
        CustodyTrustPolicy(allow_gateway_custody=True)
        .add_cloud_key(cloud_key["key_id"], cloud_key["verifying_key_hex"])
        .add_gateway_key(gw1_key["key_id"], gw1_key["verifying_key_hex"])
        .add_gateway_key(gw2_key["key_id"], gw2_key["verifying_key_hex"])
    )

    # 3. Gateway quorum ingest [1, 3] -> [2, 4] + device eviction + cloud-only rejection check.
    gw_stream = make_stream("default", "site-device-09", "telemetry", generation=1)
    layout = compute_journal_layout(32 * 1024, reserved_percent=20, segment_size_bytes=4096)
    device = BoundedDeviceJournal(root / "gw_device.json", layout, generation=1)
    recs = [
        device.append(1_736_100_000_000 + seq * 1000, f"gw9-sample-{seq}".encode("utf-8"))
        for seq in range(1, 5)
    ]

    started = time.monotonic()
    st_ooo, body_ooo = gw1_client.upload_batch(make_sync_batch(gw_stream, [recs[0], recs[2]]))
    lat_ooo = (time.monotonic() - started) * 1000.0
    require(st_ooo == 200 and body_ooo["durable_replica_count"] == 2, st_ooo, body_ooo)
    device_gw_trust.verify_for_eviction(body_ooo["receipt"], gw_stream)
    try:
        cloud_only_trust.verify_for_eviction(body_ooo["receipt"], gw_stream)
    except TierNotAuthorizedError:
        journal.event("cloud_only_rejected_gateway_receipt")
    else:
        raise AssertionError("cloud-only policy unexpectedly accepted gateway receipt")
    journal.record(1, "gw9-sample-1", "ack", latency_ms=lat_ooo, node="gw-1")
    journal.record(3, "gw9-sample-3", "ack", latency_ms=lat_ooo, node="gw-1")

    started = time.monotonic()
    st_fill, body_fill = gw1_client.upload_batch(make_sync_batch(gw_stream, [recs[1], recs[3]]))
    lat_fill = (time.monotonic() - started) * 1000.0
    require(st_fill == 200 and body_fill["receipt"]["payload"]["contiguous_seq"] == 4, st_fill, body_fill)
    device.apply_verified_receipt(body_fill["receipt"], gw_stream, device_gw_trust)
    require(device.durable_receipt_seq == 4 and device.active_segments() == 0)
    journal.record(2, "gw9-sample-2", "ack", latency_ms=lat_fill, node="gw-1")
    journal.record(4, "gw9-sample-4", "ack", latency_ms=lat_fill, node="gw-1")

    # 4. Hard kill gw-1 -> surviving gw-2 refuses single-node write with 503, then drains to cloud!
    gw1.stop(require_alive=True)
    journal.event("gw1_hard_killed_after_device_eviction")

    rec5 = make_sample_record(5, 1_736_100_005_000, b"gw9-sample-5")
    st_503, body_503 = gw2_client.upload_batch(make_sync_batch(gw_stream, [rec5]))
    require(st_503 == 503, "degraded gw-2 must fail closed with 503", st_503, body_503)
    require(body_503.get("code") == "EDGE_GATEWAY_QUORUM_UNAVAILABLE", body_503)
    require("receipt" not in body_503, body_503)
    journal.record(5, "gw9-sample-5", "rejected", node="gw-2", reason="quorum_unavailable_503")

    st_drain, body_drain = gw2_client.drain_stream(gw_stream, batch_records_max=2)
    require(st_drain == 200, "surviving gw-2 drain failed", st_drain, body_drain)
    require(body_drain["forwarded_records"] == 4 and body_drain["reclaimed_records"] == 4, body_drain)
    require(body_drain["cloud_acked_seq"] == 4, body_drain)
    require(body_drain["cloud_receipt"]["payload"]["durable_replica_count"] == 2, body_drain)
    cloud_only_trust.verify_for_eviction(body_drain["cloud_receipt"], gw_stream)

    st_gw2_after, gw2_samples = gw2_client.stream_samples(gw_stream)
    require(st_gw2_after == 200 and len(gw2_samples["samples"]) == 0, gw2_samples)

    # 5. Restart gw-1 -> identical persistent key, RDED dedup (200) & tamper (409).
    recovery_started = time.monotonic()
    gw1.start()
    gw1.wait_ready()
    recovery_ms = (time.monotonic() - recovery_started) * 1000.0

    st_k1_after, gw1_key_after = gw1_client.custody_key()
    require(st_k1_after == 200 and gw1_key_after == gw1_key, "gw-1 key changed after restart")

    st_rded_dup, body_rded_dup = gw2_client.upload_batch(make_sync_batch(gw_stream, recs))
    require(
        st_rded_dup == 200
        and body_rded_dup["accepted_count"] == 0
        and body_rded_dup["deduplicated_count"] == 4,
        st_rded_dup,
        body_rded_dup,
    )
    st_rded_409, body_rded_409 = gw2_client.upload_batch(
        make_sync_batch(gw_stream, [make_sample_record(2, 1_736_100_002_000, b"TAMPERED-RDED")])
    )
    require(st_rded_409 == 409, "RDED tamper must return 409", st_rded_409, body_rded_409)

    gw_cloud_rows = _fetch_rows(cloud_client, gw_stream)
    require(len(gw_cloud_rows) == 4, gw_cloud_rows)
    require(_fetch_rows(replica.direct_client(), gw_stream) == gw_cloud_rows, gw_cloud_rows)
    journal.check(gw_cloud_rows)
    cloud.stop(require_alive=True)
    replica.stop(require_alive=True)
    for node in (replica, cloud):
        node.start()
        node.wait_ready()
        require(_fetch_rows(node.direct_client(), gw_stream) == gw_cloud_rows, node.name)
    journal.event("both_cloud_copies_survived_restart")

    # 6. Mesh peer relay: non-evicting 202, offline buffer when cloud link is cut, online drain.
    relay_stream = make_stream("default", "mesh-device-09", "telemetry", generation=1)
    st_no_batch, _ = relay_client.upload_batch(
        make_sync_batch(relay_stream, [make_sample_record(1, 1_736_200_001_000, b"direct-nope")])
    )
    require(st_no_batch == 403, "peer relay must refuse /batches", st_no_batch)

    cloud.relay.cut()
    journal.event("cloud_link_cut_for_peer_relay_buffering")
    env1 = make_relay_envelope(
        "peer-hop-0",
        1,
        make_sync_batch(
            relay_stream,
            [
                make_sample_record(1, 1_736_200_001_000, b"mesh-1"),
                make_sample_record(2, 1_736_200_002_000, b"mesh-2"),
            ],
        ),
    )
    st_rel, body_rel = relay_client.upload_relay(env1)
    require(st_rel == 202, "peer relay must accept offline with 202", st_rel, body_rel)
    require(body_rel["status"] == "forwarded_only", body_rel)
    require(body_rel["authorizes_eviction"] is False, body_rel)
    require(body_rel["forwarded_upstream"] is False, body_rel)
    require(body_rel["buffered_batches"] == 1, body_rel)
    require("receipt" not in body_rel, body_rel)

    st_rel_offline_drain, _ = relay_client.drain_stream(relay_stream)
    require(st_rel_offline_drain == 503, "offline relay drain must return 503", st_rel_offline_drain)

    cloud.relay.heal()
    journal.event("cloud_link_healed_for_peer_relay_drain")
    st_rel_drain, body_rel_drain = relay_client.drain_stream(relay_stream)
    require(st_rel_drain == 200, "online relay drain failed", st_rel_drain, body_rel_drain)
    require(body_rel_drain["authorizes_eviction"] is False, body_rel_drain)
    require(body_rel_drain["forwarded_batches"] == 1, body_rel_drain)
    require(body_rel_drain["remaining_buffered"] == 0, body_rel_drain)
    require("receipt" not in body_rel_drain, body_rel_drain)

    relay_cloud_rows = _fetch_rows(cloud_client, relay_stream)
    require(relay_cloud_rows == [(1, "mesh-1"), (2, "mesh-2")], relay_cloud_rows)

    journal_controls = journal.verify_negative_controls(gw_cloud_rows)
    gw_trust_controls = device_gw_trust.verify_negative_controls(body_fill["receipt"], gw_stream)
    cloud_trust_controls = cloud_only_trust.verify_negative_controls(
        body_drain["cloud_receipt"], gw_stream
    )

    return {
        "recovery_ms": recovery_ms,
        "journal": journal,
        "metrics": {
            "gateway_samples_drained": len(gw_cloud_rows),
            "relay_samples_forwarded": len(relay_cloud_rows),
            "gw1_key_id": gw1_key["key_id"],
            "gw2_key_id": gw2_key["key_id"],
            "cloud_key_id": cloud_key["key_id"],
            "journal_negative_controls": journal_controls,
            "gateway_trust_negative_controls": gw_trust_controls,
            "cloud_trust_negative_controls": cloud_trust_controls,
        },
    }


def run_step09_gateway_relay(binary, root, *, seed=None, commit=None):
    scenario_name = "step09.gateway_relay"
    topology = {
        "nodes": ["cloud", "cloud-copy", "gw-1", "gw-2", "relay-1"],
        "roles": {
            "cloud": "replicated_cloud",
            "cloud-copy": "replicated_cloud",
            "gw-1": "redundant_gateway",
            "gw-2": "redundant_gateway",
            "relay-1": "peer_relay",
        },
    }
    policy = {
        "gateway_min_quorum": 2,
        "cloud_only_reclaim_on_gateway": True,
        "peer_relay_authorizes_eviction": False,
    }
    with ExitStack() as stack:
        try:
            outcome = step09_gateway_relay_workload(Path(binary), Path(root), stack)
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
        name="step09.gateway_relay",
        suite="step09",
        case="gateway_relay",
        description=(
            "ADR 0089 Step 9 live redundant gateway quorum, 1-of-2 kill + 503 refusal, "
            "surviving gateway cloud drain + RDED dedup/409, and non-evicting mesh peer relay"
        ),
        fn=run_step09_gateway_relay,
        ci=False,
    ),
)


def register_scenarios():
    return SCENARIOS
