use super::*;
use crate::RedDBRuntime;
use ed25519_dalek::SigningKey;
use std::io::{Read, Write};
use std::net::TcpListener;

fn settings(extra: &[(&str, &str)]) -> Result<Settings, String> {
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
