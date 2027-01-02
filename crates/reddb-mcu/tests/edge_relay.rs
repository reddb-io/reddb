#![cfg(feature = "edge-sync")]

use std::io;

use ed25519_dalek::{Signer, SigningKey};
use reddb_mcu::edge::{
    relay::MAX_RELAY_HOPS, Destination, Progress, Sensor, StreamIdentity, MAX_BATCH_BYTES,
    MAX_BATCH_RECORDS, MAX_REPLY_BYTES,
};
use reddb_mcu::file::{OpenMode, StdVfs, Vfs, VfsFile};
use reddb_wire::edge_sync::{
    decode_relay_envelope_json, decode_sync_batch_json, encode_custody_receipt_json,
    CustodyReceipt, CustodyReceiptPayload, CustodyTier, SampleRecord, SyncBatch,
    EDGE_SYNC_PROTOCOL_VERSION,
};

fn identity(device: &str) -> StreamIdentity {
    StreamIdentity::new("site", device, "temperature", 1).expect("stream")
}

fn sensor(dir: &tempfile::TempDir, device: &str, key: u8) -> Sensor<impl VfsFile> {
    let file = StdVfs
        .open(&dir.path().join(device), OpenMode::create_keep())
        .expect("open file");
    Sensor::open(
        file,
        16384,
        identity(device),
        Destination::Standalone,
        SigningKey::from_bytes(&[key; 32])
            .verifying_key()
            .to_bytes(),
    )
    .expect("open sensor")
}

fn batch(count: usize, bytes: usize) -> SyncBatch {
    let records = (1..=count)
        .map(|seq| SampleRecord::new(seq as u64, 42, vec![7; bytes]).expect("record"))
        .collect();
    SyncBatch::new(identity("origin"), records).expect("batch")
}

#[test]
fn only_the_origin_uses_the_end_to_end_receipt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut origin = sensor(&dir, "origin", 7);
    let mut peer = sensor(&dir, "peer", 9);
    peer.append(1, b"local").expect("peer sample");
    origin.append(2, b"remote").expect("origin sample");
    let payload = CustodyReceiptPayload {
        protocol_version: EDGE_SYNC_PROTOCOL_VERSION,
        custody_tier: CustodyTier::Cloud,
        authority_id: "cloud".into(),
        key_id: "key".into(),
        stream: identity("origin"),
        contiguous_seq: 1,
        durable_replica_count: 1,
        issued_at_ms: 100,
    };
    let signature = SigningKey::from_bytes(&[7; 32])
        .sign(&payload.canonical_signing_bytes().expect("signing bytes"))
        .to_bytes()
        .to_vec();
    let receipt =
        encode_custody_receipt_json(&CustodyReceipt::new(payload, signature).expect("receipt"))
            .expect("encode receipt");
    let mut reply = [0; MAX_REPLY_BYTES];
    let result = origin
        .tick(0, true, &mut reply, |_, request, target| {
            let incoming = decode_sync_batch_json(request).expect("origin batch");
            peer.relay()
                .forward(incoming, 0, target, |path, body, out| {
                    assert_eq!(
                        path,
                        "/v1/edge/streams/origin/temperature/relay?receipt=required&compact=1"
                    );
                    let forwarded = decode_relay_envelope_json(body).expect("relay envelope");
                    assert_eq!(
                        forwarded.batch,
                        decode_sync_batch_json(request).expect("original")
                    );
                    assert_eq!(forwarded.relay_peer_id, "peer");
                    assert_eq!(forwarded.hop_count, 1);
                    assert!(!forwarded.authorizes_eviction());
                    out[..receipt.len()].copy_from_slice(&receipt);
                    Ok((200, receipt.len()))
                })
        })
        .expect("origin tick");
    assert!(matches!(result, Progress::Confirmed(_)));
    assert_eq!(origin.stats().unacked_sample_count, 0);
    assert_eq!(peer.stats().unacked_sample_count, 1);
    assert_eq!(peer.stats().durable_receipt_seq, 0);
}

#[test]
fn rejects_loops_cross_tenant_invalid_and_oversized_batches_before_post() {
    let dir = tempfile::tempdir().expect("tempdir");
    let peer = sensor(&dir, "peer", 7);
    let reject = |batch, hops| {
        let err = peer
            .relay()
            .forward(batch, hops, &mut [0; MAX_REPLY_BYTES], |_, _, _| {
                panic!("unexpected post")
            })
            .expect_err("reject");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    };
    reject(batch(1, 1), MAX_RELAY_HOPS);
    reject(batch(1, 1), u8::MAX);
    reject(batch(MAX_BATCH_RECORDS + 1, 1), 0);
    reject(batch(2, MAX_BATCH_BYTES / 2 + 1), 0);
    let mut invalid = batch(1, 1);
    invalid.records[0].payload[0] ^= 1;
    reject(invalid, 0);
    for (tenant, device, stream) in [
        ("site", "peer", "temperature"),
        ("site", "peer", "humidity"),
        ("elsewhere", "origin", "temperature"),
        ("site", "a/b", "temperature"),
        ("site", "origin", ".."),
    ] {
        let mut invalid = batch(1, 1);
        invalid.stream = StreamIdentity::new(tenant, device, stream, 1).expect("wire identity");
        reject(invalid, 0);
    }
}

#[test]
fn passes_through_raw_replies_and_transport_errors_with_bounded_buffers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let peer = sensor(&dir, "peer", 7);
    let relay = peer.relay();
    let mut reply = [0; MAX_REPLY_BYTES + 1];
    for status in [200, 202, 503] {
        let response = relay
            .forward(
                batch(MAX_BATCH_RECORDS, MAX_BATCH_BYTES / MAX_BATCH_RECORDS),
                MAX_RELAY_HOPS - 1,
                &mut reply,
                |_, body, out| {
                    let envelope = decode_relay_envelope_json(body).expect("relay envelope");
                    assert_eq!(envelope.hop_count, MAX_RELAY_HOPS);
                    assert_eq!(out.len(), MAX_REPLY_BYTES);
                    out.fill(0xaa);
                    Ok((status, out.len()))
                },
            )
            .expect("reply");
        assert_eq!(response, (status, MAX_REPLY_BYTES));
        assert_eq!(&reply[..response.1], &[0xaa; MAX_REPLY_BYTES]);
        assert_eq!(reply[MAX_REPLY_BYTES], 0);
    }
    let err = relay
        .forward(batch(1, 1), 0, &mut reply[..8], |_, _, _| Ok((200, 9)))
        .expect_err("overflow");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    let err = relay
        .forward(batch(1, 1), 0, &mut reply, |_, _, _| {
            Err(io::ErrorKind::TimedOut.into())
        })
        .expect_err("timeout");
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
}

mod routes_tests {
    use reddb_mcu::edge::{
        relay::MAX_RELAY_HOPS,
        routes::{Routes, ROUTE_TTL_MS},
    };
    use reddb_wire::edge_sync::EDGE_ID_LEN_MAX;

    #[test]
    fn advert_loss_cut_failover_and_recovery() {
        assert_eq!(ROUTE_TTL_MS, 15_000);
        let direct = ["exit"].map(str::to_owned);
        let alternate = ["other", "uplink"].map(str::to_owned);
        for loss_percent in [0, 30, 60, 90] {
            let mut routes = Routes::new("local".into());
            let mut last_seen = 0;
            let mut delivered = 0;
            for tick in 0..100 {
                let now = tick * 1_000;
                assert!(routes.observe(now, "other", &alternate, 0));
                if (tick * 7) % 10 < (100 - loss_percent) / 10 {
                    assert!(routes.observe(now, "exit", &direct, 90));
                    last_seen = now;
                    delivered += 1;
                }
                assert_eq!(routes.best(now, "origin"), Some(direct.as_slice()));
            }
            assert_eq!(delivered, 100 - loss_percent);
            let cut = last_seen + ROUTE_TTL_MS;
            assert!(routes.observe(cut - 1, "other", &alternate, 0));
            assert_eq!(routes.best(cut - 1, "origin"), Some(direct.as_slice()));
            assert_eq!(routes.best(cut, "origin"), Some(alternate.as_slice()));
            let offline = cut - 1 + ROUTE_TTL_MS;
            assert_eq!(routes.best(offline, "origin"), None);
            assert!(routes.observe(offline, "exit", &direct, 0));
            assert_eq!(routes.best(offline, "origin"), Some(direct.as_slice()));
        }
    }

    #[test]
    fn stable_ties_load_jitter_and_peer_scoped_withdrawals() {
        let mut routes = Routes::new("local".into());
        let a = ["a", "exit"].map(str::to_owned);
        let b = ["b", "exit"].map(str::to_owned);
        assert!(routes.observe(0, "b", &b, 90));
        assert!(routes.observe(0, "a", &a, 60));
        assert_eq!(routes.best(0, ""), Some(a.as_slice()));
        for load in [60, 59, 61, 59] {
            assert!(routes.observe(1, "b", &b, load));
            assert_eq!(routes.best(1, ""), Some(a.as_slice()));
        }
        assert!(routes.observe(2, "b", &b, 30));
        assert_eq!(routes.best(2, ""), Some(b.as_slice()));
        assert!(routes.observe(3, "a", &a, 0));
        assert_eq!(routes.best(3, ""), Some(a.as_slice()));
        assert!(routes.observe(4, "a", &a, 100));
        assert_eq!(routes.best(4, ""), Some(b.as_slice()));
        assert!(routes.observe(5, "b", &[], 0));
        assert_eq!(routes.best(5, ""), None);
        assert!(routes.observe(6, "a", &a, 99));
        assert_eq!(routes.best(6, ""), Some(a.as_slice()));
    }

    #[test]
    fn failure_survives_adverts_withdrawal_and_path_change() {
        let mut routes = Routes::new("local".into());
        let a = ["a"].map(str::to_owned);
        let changed = ["a", "new-exit"].map(str::to_owned);
        let b = ["b", "via", "exit"].map(str::to_owned);
        assert!(routes.observe(0, "a", &a, 0));
        assert!(routes.observe(0, "b", &b, 30));
        routes.failed(100, "a");
        assert!(routes.observe(101, "a", &a, 0));
        assert_eq!(routes.best(101, ""), Some(b.as_slice()));
        assert!(routes.observe(102, "a", &[], 0));
        assert!(routes.observe(103, "a", &changed, 0));
        assert_eq!(routes.best(5_099, ""), Some(b.as_slice()));
        for origin in ["b", "via", "exit"] {
            assert_eq!(routes.best(5_099, origin), None);
        }
        assert_eq!(routes.best(5_100, ""), Some(changed.as_slice()));
        assert_eq!(routes.best(5_100, "new-exit"), Some(b.as_slice()));
    }

    #[test]
    fn invalid_adverts_neither_replace_nor_refresh_the_peer() {
        let mut routes = Routes::new("local".into());
        let path: Vec<_> = (0..MAX_RELAY_HOPS).map(|i| format!("p{i}")).collect();
        assert!(routes.observe(0, "p0", &path, 30));
        let mut too_long = path.clone();
        too_long.push("extra".into());
        assert!(!routes.observe(1, "p0", &too_long, 0));
        assert!(!routes.observe(1, "p0", &path, 101));
        assert!(!routes.observe(1, "p0", &["p1".into()], 100));
        assert!(!routes.observe(1, "local", &[], 0));
        assert!(!routes.observe(1, "bad/id", &[], 0));
        assert!(!routes.observe(1, "p0", &["p0".into(), "x".repeat(EDGE_ID_LEN_MAX + 1)], 0));
        for bad in ["", ".", "..", "a/b", "x?y", "local", "p0", "via"] {
            let invalid = ["p0", "via", bad, "exit"].map(str::to_owned);
            assert!(!routes.observe(1, "p0", &invalid, 0));
        }
        assert_eq!(routes.best(ROUTE_TTL_MS - 1, ""), Some(path.as_slice()));
        assert_eq!(routes.best(ROUTE_TTL_MS, ""), None);
    }

    #[test]
    fn sixteen_slots_allow_refresh_and_reuse_only_after_withdrawal_or_expiry() {
        let mut routes = Routes::new("local".into());
        for i in 0..16 {
            let peer = format!("p{i}");
            assert!(routes.observe(0, &peer, std::slice::from_ref(&peer), 60));
        }
        let next = ["next"].map(str::to_owned);
        assert!(!routes.observe(1, "next", &next, 0));
        assert!(routes.observe(1, "p1", &["p1".into()], 30));
        assert!(routes.observe(1, "p0", &[], 0));
        assert!(routes.observe(1, "next", &next, 90));
        assert!(!routes.observe(1, "p0", &["p0".into()], 0));
        assert!(routes.observe(ROUTE_TTL_MS, "p0", &["p0".into()], 90));
        assert_eq!(
            routes.best(ROUTE_TTL_MS, "").expect("refreshed peer")[0],
            "p1"
        );
    }
}
