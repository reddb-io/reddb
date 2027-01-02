use super::*;
use crate::RedDBRuntime;
use ed25519_dalek::SigningKey;
use std::io::{Read, Write};
use std::net::TcpListener;

pub(super) fn settings(extra: &[(&str, &str)]) -> Result<Settings, String> {
    let key = hex::encode(SigningKey::from_bytes(&[9; 32]).verifying_key().to_bytes());
    Settings::parse(|key_name| {
        extra
            .iter()
            .copied()
            .chain([
                ("REDDB_SENSOR_DEVICE", "pump"),
                ("REDDB_SENSOR_UPSTREAM_KEY", key.as_str()),
                ("REDDB_SENSOR_CAPACITY_BYTES", "16384"),
                ("REDDB_EDGE_UPSTREAM_URL", "http://127.0.0.1:1"),
            ])
            .find(|(name, _)| *name == key_name)
            .map(|(_, value)| value.to_owned())
    })
}

#[test]
fn sensor_configuration_fails_closed_and_defaults_to_two_copies() {
    let baseline = settings(&[]).unwrap();
    assert_eq!(baseline.destination, Destination::ReplicatedCloud);
    assert_eq!(baseline.config.role, EdgeNodeRole::PeerRelay);
    assert!(!baseline.relay);
    for pair in [
        ("REDDB_SENSOR_RELAY", "maybe"),
        ("REDDB_SENSOR_DESTINATION", "auto"),
        ("REDDB_SENSOR_GENERATION", "0"),
        ("REDDB_SENSOR_UPSTREAM_KEY", "1234"),
        ("REDDB_SENSOR_DEVICE", ""),
        ("REDDB_SENSOR_CAPACITY_BYTES", "1"),
        ("REDDB_EDGE_UPSTREAM_URL", ""),
        ("REDDB_EDGE_CUSTODY_TIER", "cloud"),
    ] {
        assert!(settings(&[pair]).is_err(), "accepted {pair:?}");
    }
    let explicit = settings(&[
        ("REDDB_SENSOR_DESTINATION", "standalone"),
        ("REDDB_SENSOR_RELAY", "true"),
    ])
    .unwrap();
    assert_eq!(explicit.destination, Destination::Standalone);
    assert!(explicit.relay);
}

#[test]
fn sensor_http_capture_is_local_bounded_and_tenant_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.rdb");
    let sensor = SensorServer::start(&path, settings(&[]).unwrap()).unwrap();
    assert!(SensorServer::start(&path, settings(&[]).unwrap()).is_err());
    let runtime = RedDBRuntime::mem();
    let mut server = RedDBServer::new(runtime.clone());
    configure_listener(&mut server, Some(&sensor)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let handle = server.serve_in_background_stoppable_on(listener);
    drop(server);
    let client = HttpEdgeClient::new(3000);
    let url = format!("{base}/v1/edge/streams/pump/telemetry/samples");
    let post = |tenant: &str, data: &[u8]| client.post_json(&url, tenant, None, data).unwrap();
    let body = br#"{"event_time_ns":7,"payload":"YWJj"}"#;
    assert_eq!(
        client
            .get_json(&format!("{base}/v1/edge/custody-key"), "default", None)
            .unwrap()
            .status,
        404
    );
    assert_eq!(post("other", body).status, 404);
    assert_eq!(
        post("default", br#"{"event_time_ns":7,"payload":"***"}"#).status,
        400
    );
    assert_eq!(
        client
            .post_json(&format!("{url}?generation=2"), "default", None, body)
            .unwrap()
            .status,
        404
    );
    runtime.write_gate().set_read_only(true);
    assert_eq!(post("default", body).status, 503);
    runtime.write_gate().set_read_only(false);
    let reply = post("default", body);
    assert_eq!(reply.status, 202);
    let ack: ::serde_json::Value = ::serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(ack["sequence"], 1);
    assert_eq!(ack["authorizes_eviction"], false);
    assert_eq!(client.get_json(&url, "other", None).unwrap().status, 404);
    for _ in 0..20 {
        if matches!(
            sensor.append(8, &[42; 1024]),
            Err(EdgeJournalError::BufferFull { .. })
        ) {
            break;
        }
    }
    let before = sensor.status().unwrap().0;
    assert_eq!(before.durable_receipt_seq, 0);
    let full = ::serde_json::json!({"event_time_ns":9, "payload": reddb_types::encoding::base64::Base64::Standard.encode(&[42; 1024])});
    assert_eq!(post("default", full.to_string().as_bytes()).status, 507);
    assert_eq!(sensor.status().unwrap().0.next_seq, before.next_seq);
    assert_eq!(sensor.pending(0, 10).unwrap()[0].payload, b"abc");
    handle.stop().unwrap();
}

#[test]
fn sensor_does_not_block_capture_while_waiting_for_the_receipt_body() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    upstream.set_nonblocking(true).unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let config = settings(&[
        ("REDDB_EDGE_UPSTREAM_URL", &url),
        ("REDDB_EDGE_HTTP_TIMEOUT_MS", "400"),
    ])
    .unwrap();
    let sensor = SensorServer::start(&dir.path().join("s.rdb"), config).unwrap();
    sensor.append(1, b"first").unwrap();
    let accept = || {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            match upstream.accept() {
                Ok((socket, _)) => return socket,
                Err(err)
                    if err.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < until =>
                {
                    std::thread::sleep(Duration::from_millis(10))
                }
                other => panic!("missing upload attempt: {other:?}"),
            }
        }
    };
    let mut first = accept();
    first.set_nonblocking(false).unwrap();
    first
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert!(first.read(&mut [0; 4096]).unwrap() > 0);
    first
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n{")
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let writer = sensor.clone();
    std::thread::spawn(move || tx.send(writer.append(2, b"second")).unwrap());
    assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap(), 2);
    let _retry = accept();
    assert_eq!(sensor.pending(0, 4).unwrap().len(), 2);
    assert_eq!(sensor.status().unwrap().0.durable_receipt_seq, 0);
}

#[test]
fn mesh_configuration_is_opt_in_and_separates_credentials() {
    let key = "43".repeat(32);
    for pair in [
        ("REDDB_SENSOR_MESH_KEY", "abcd"),
        ("REDDB_SENSOR_MESH_ADDR", "10.0.0.4:80"),
        ("REDDB_SENSOR_MESH_HTTP", "true"),
        ("REDDB_SENSOR_SPOOL_BYTES", "1048576"),
    ] {
        assert!(settings(&[pair]).is_err());
    }
    assert!(settings(&[
        ("REDDB_SENSOR_MESH_KEY", &key),
        ("REDDB_EDGE_UPSTREAM_URL", "")
    ])
    .is_ok());
    assert!(settings(&[
        ("REDDB_SENSOR_MESH_KEY", &key),
        ("REDDB_SENSOR_RELAY", "true")
    ])
    .is_err());
    assert!(settings(&[
        ("REDDB_SENSOR_MESH_KEY", &key),
        ("REDDB_EDGE_PEER_TOKEN", "same"),
        ("REDDB_EDGE_UPSTREAM_TOKEN", "Bearer same")
    ])
    .is_err());
    assert!(settings(&[
        ("REDDB_SENSOR_RELAY", "true"),
        ("REDDB_SENSOR_SPOOL_BYTES", "4096")
    ])
    .is_err());
}

#[test]
fn relay_recovers_between_contacts_and_only_final_receipt_releases_leaf() {
    use crate::edge_sync::RedDbEdgeStore;
    use reddb_mcu::edge::MAX_REPLY_BYTES;

    let dir = tempfile::tempdir().unwrap();
    let db = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
        dir.path().join("cloud.rdb"),
    ))
    .unwrap();
    let authority = RedDbEdgeStore::load_or_init_cloud_authority(&db).unwrap();
    let pin = authority.verifying_key().to_bytes();
    let key = hex::encode(pin);
    let mut cloud = RedDBServer::new(db);
    cloud.set_edge_sync_config(EdgeSyncServerConfig::default());
    let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", upstream.local_addr().unwrap());
    let path = dir.path().join("relay.rdb");
    let start = || {
        let config = settings(&[
            ("REDDB_SENSOR_DEVICE", "relay-1"),
            ("REDDB_SENSOR_UPSTREAM_KEY", &key),
            ("REDDB_EDGE_UPSTREAM_URL", &url),
            ("REDDB_SENSOR_DESTINATION", "standalone"),
            ("REDDB_SENSOR_RELAY", "true"),
            ("REDDB_SENSOR_SPOOL_BYTES", "16384"),
            ("REDDB_EDGE_HTTP_TIMEOUT_MS", "500"),
        ])
        .unwrap();
        let sensor = SensorServer::start(&path, config).unwrap();
        let mut server = RedDBServer::new(RedDBRuntime::mem());
        configure_listener(&mut server, Some(&sensor)).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handle = server.serve_in_background_stoppable_on(listener);
        (sensor, base, handle)
    };
    let file = StdVfs
        .open(&dir.path().join("leaf"), OpenMode::create_keep())
        .unwrap();
    let stream = StreamIdentity::new("default", "leaf-90", "telemetry", 1).unwrap();
    let mut leaf = Sensor::open(file, 16384, stream, Destination::Standalone, pin).unwrap();
    for i in 0..10 {
        leaf.append(i * 10000000, &[i as u8; 32]).unwrap();
    }
    let client = HttpEdgeClient::new(3000);
    let mut send = |now, base: &str| {
        let result = leaf
            .tick(now, true, &mut [0; MAX_REPLY_BYTES], |path, body, reply| {
                let response = client
                    .post_json(&format!("{base}{path}"), "default", None, body)
                    .unwrap();
                reply[..response.body.len()].copy_from_slice(&response.body);
                Ok((response.status, response.body.len()))
            })
            .unwrap();
        (result, leaf.stats().durable_receipt_seq)
    };
    let (relay, base, handle) = start();
    for i in 0..3 {
        assert!(matches!(
            send(i, &base),
            (
                Progress::Retry {
                    reason: reddb_mcu::edge::RetryReason::Http(202),
                    ..
                },
                0
            )
        ));
    }
    assert_eq!(relay.relay_pending(), Some(3));
    handle.stop().unwrap();
    drop(relay);

    let cloud_handle = cloud.serve_in_background_stoppable_on(upstream);
    let (relay, _, handle) = start();
    let until = Instant::now() + Duration::from_secs(10);
    while relay.relay_pending() != Some(0) {
        assert!(Instant::now() < until, "stored relay batch never drained");
        std::thread::sleep(Duration::from_millis(20));
    }
    let samples = client
        .get_json(
            &format!("{url}/v1/edge/streams/leaf-90/telemetry/samples"),
            "default",
            None,
        )
        .unwrap();
    assert_eq!(samples.status, 200);
    let json: serde_json::Value = serde_json::from_slice(&samples.body).unwrap();
    assert_eq!(json["samples"].as_array().unwrap().len(), 10);
    assert_eq!(json["last_contiguous_seq"], 10);
    cloud_handle.stop().unwrap();
    handle.stop().unwrap();
    drop(relay);

    let (relay, base, handle) = start();
    for (i, seq) in [4, 8, 10].into_iter().enumerate() {
        assert!(matches!(send(1000+i as u64,&base),(Progress::Confirmed(_),n) if n==seq));
    }
    assert_eq!(relay.relay_pending(), Some(0));
    handle.stop().unwrap();
}

#[test]
fn a_full_single_slot_relay_can_repair_a_gap_without_discarding_its_batch() {
    use crate::edge_sync::RedDbEdgeStore;
    use reddb_wire::edge_sync::SampleRecord;
    let dir = tempfile::tempdir().unwrap();
    let db = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
        dir.path().join("cloud.rdb"),
    ))
    .unwrap();
    let authority = RedDbEdgeStore::load_or_init_cloud_authority(&db).unwrap();
    let key = hex::encode(authority.verifying_key().to_bytes());
    let mut cloud = RedDBServer::new(db);
    cloud.set_edge_sync_config(EdgeSyncServerConfig::default());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = cloud.serve_in_background_stoppable_on(listener);
    let config = settings(&[
        ("REDDB_SENSOR_DEVICE", "relay-1"),
        ("REDDB_SENSOR_UPSTREAM_KEY", &key),
        ("REDDB_EDGE_UPSTREAM_URL", &url),
        ("REDDB_SENSOR_DESTINATION", "standalone"),
        ("REDDB_SENSOR_RELAY", "true"),
        ("REDDB_SENSOR_SPOOL_BYTES", "8192"),
    ])
    .unwrap();
    let relay = SensorServer::start(&dir.path().join("relay.rdb"), config).unwrap();
    let stream = StreamIdentity::new("default", "pump-2", "rpm", 1).unwrap();
    let batch = |from: u64| {
        SyncBatch::new(
            stream.clone(),
            (from..from + 4)
                .map(|n| SampleRecord::new(n, n as i64, vec![n as u8]).unwrap())
                .collect(),
        )
        .unwrap()
    };
    let mut first = batch(5);
    first.records.truncate(1);
    let send_first = || relay.queue_relay(&first, 0, "").unwrap().unwrap();
    let send = |from| relay.queue_relay(&batch(from), 0, "").unwrap().unwrap();
    let until = Instant::now() + Duration::from_secs(15);
    let wait = |through| loop {
        if let Some(receipt) = send_first() {
            if receipt.payload.contiguous_seq == through {
                break;
            }
        }
        assert!(
            Instant::now() < until,
            "expected signed watermark {through}"
        );
        std::thread::sleep(Duration::from_millis(25));
    };
    assert!(send_first().is_none());
    wait(0);
    let expanded = send(5).expect("expanded retry returns signed gap");
    assert_eq!(expanded.payload.contiguous_seq, 0);
    assert_eq!(relay.relay_pending(), Some(1));
    let confirmed = send(1).expect("repair through a full spool");
    assert!(confirmed.payload.contiguous_seq >= 4);
    wait(8);
    assert_eq!(relay.relay_pending(), Some(0));
    handle.stop().unwrap();
}

#[test]
fn three_relays_return_the_cloud_receipt_to_the_origin() {
    use crate::edge_sync::RedDbEdgeStore;
    use reddb_mcu::edge::MAX_REPLY_BYTES;
    let dir = tempfile::tempdir().unwrap();
    let db = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
        dir.path().join("cloud.rdb"),
    ))
    .unwrap();
    let authority = RedDbEdgeStore::load_or_init_cloud_authority(&db).unwrap();
    let key = hex::encode(authority.verifying_key().to_bytes());
    let mut cloud = RedDBServer::new(db);
    cloud.set_edge_sync_config(EdgeSyncServerConfig::default());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let cloud_handle = cloud.serve_in_background_stoppable_on(listener);
    let mut next = url.clone();
    let mut relays = Vec::new();
    for device in ["s0", "s30", "s60"] {
        let config = settings(&[
            ("REDDB_SENSOR_DEVICE", device),
            ("REDDB_SENSOR_UPSTREAM_KEY", &key),
            ("REDDB_EDGE_UPSTREAM_URL", &next),
            ("REDDB_SENSOR_DESTINATION", "standalone"),
            ("REDDB_SENSOR_RELAY", "true"),
            ("REDDB_SENSOR_SPOOL_BYTES", "8192"),
        ])
        .unwrap();
        let sensor = SensorServer::start(&dir.path().join(device), config).unwrap();
        let mut server = RedDBServer::new(RedDBRuntime::mem());
        configure_listener(&mut server, Some(&sensor)).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        next = format!("http://{}", listener.local_addr().unwrap());
        relays.push((sensor, server.serve_in_background_stoppable_on(listener)));
    }
    let file = StdVfs
        .open(&dir.path().join("s90"), OpenMode::create_keep())
        .unwrap();
    let stream = StreamIdentity::new("default", "s90", "vibration", 1).unwrap();
    let mut leaf = Sensor::open(
        file,
        16384,
        stream,
        Destination::Standalone,
        authority.verifying_key().to_bytes(),
    )
    .unwrap();
    leaf.append(1, b"vibration").unwrap();
    let client = HttpEdgeClient::new(3000);
    let until = Instant::now() + Duration::from_secs(15);
    let mut now = 0;
    loop {
        assert!(Instant::now() < until, "missing receipt after three relays");
        let result = leaf
            .tick(now, true, &mut [0; MAX_REPLY_BYTES], |path, body, reply| {
                let response = client
                    .post_json(&format!("{next}{path}"), "default", None, body)
                    .unwrap();
                assert!(matches!(response.status, 202 | 200));
                reply[..response.body.len()].copy_from_slice(&response.body);
                Ok((response.status, response.body.len()))
            })
            .unwrap();
        if let Progress::Confirmed(_) = result {
            break;
        }
        assert_eq!(leaf.stats().durable_receipt_seq, 0);
        now += 30000;
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(leaf.stats().durable_receipt_seq, 1);
    let response = client
        .get_json(
            &format!("{url}/v1/edge/streams/s90/vibration/samples"),
            "default",
            None,
        )
        .unwrap();
    let samples: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(samples["samples"].as_array().unwrap().len(), 1);
    for (sensor, handle) in relays {
        assert_eq!(sensor.relay_pending(), Some(0));
        handle.stop().unwrap();
    }
    cloud_handle.stop().unwrap();
}
