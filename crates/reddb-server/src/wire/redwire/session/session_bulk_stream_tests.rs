use super::*;

async fn read_one_frame<R: tokio::io::AsyncRead + Unpin + Send>(r: &mut R) -> Frame {
    read_frame_async(r).await.expect("")
}

async fn authenticate_anonymous(client: &mut tokio::io::DuplexStream) {
    client.write_all(&[1u8]).await.expect("");
    client
        .write_all(&encode_frame(&hello_frame(1, Some("test"))))
        .await
        .expect("");
    assert_eq!(read_one_frame(client).await.kind, MessageKind::HelloAck);
    client
        .write_all(&encode_frame(&anonymous_auth_response_frame(2)))
        .await
        .expect("");
    assert_eq!(read_one_frame(client).await.kind, MessageKind::AuthOk);
}

static BLOCKING_GATE_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct TestBlockingGate {
    correlation_id: u64,
}

impl TestBlockingGate {
    fn install(correlation_id: u64) -> Self {
        use std::sync::atomic::Ordering;

        REDWIRE_TEST_BLOCKING_GATE_ENTERED.store(0, Ordering::Release);
        REDWIRE_TEST_BLOCKING_GATE_CORRELATION.store(correlation_id, Ordering::Release);
        Self { correlation_id }
    }

    fn release(&mut self) {
        use std::sync::atomic::Ordering;

        let _ = REDWIRE_TEST_BLOCKING_GATE_CORRELATION.compare_exchange(
            self.correlation_id,
            0,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

impl Drop for TestBlockingGate {
    fn drop(&mut self) {
        self.release();
    }
}

fn request_frame(correlation_id: u64, kind: MessageKind, payload: Vec<u8>) -> Frame {
    reddb_wire::redwire::build_request_frame(correlation_id, kind, payload).expect("")
}

fn hello_frame(correlation_id: u64, client_name: Option<&str>) -> Frame {
    reddb_wire::redwire::build_client_hello_frame(correlation_id, ["anonymous"], 0, client_name)
        .expect("")
}

fn anonymous_auth_response_frame(correlation_id: u64) -> Frame {
    reddb_wire::redwire::build_auth_response_frame(correlation_id, b"{}".to_vec()).expect("")
}

fn stream_start_payload(coll: &str, cols: &[&str]) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&(coll.len() as u16).to_le_bytes());
    p.extend_from_slice(coll.as_bytes());
    p.extend_from_slice(&(cols.len() as u16).to_le_bytes());
    for c in cols {
        p.extend_from_slice(&(c.len() as u16).to_le_bytes());
        p.extend_from_slice(c.as_bytes());
    }
    p
}

fn stream_rows_payload(rows: &[(i64, &str)]) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    for (id, name) in rows {
        crate::wire::protocol::encode_value(&mut p, &reddb_types::Value::Integer(*id));
        crate::wire::protocol::encode_value(&mut p, &reddb_types::Value::text(name.to_string()));
    }
    p
}

#[tokio::test]
async fn bulk_stream_rows_success_emits_no_response_frame() {
    let runtime = std::sync::Arc::new(RedDBRuntime::in_memory().expect(""));
    runtime.exec("CREATE TABLE target (id INT, name TEXT)");
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);

    let server_task = tokio::spawn(async move {
        let _ = handle_session(server_io, runtime, None, None).await;
    });
    client.write_all(&[1u8]).await.expect("");
    let hello = encode_frame(&hello_frame(1, Some("test")));
    client.write_all(&hello).await.expect("");
    let ack = read_one_frame(&mut client).await;
    assert_eq!(ack.kind, MessageKind::HelloAck);
    let authresp = encode_frame(&anonymous_auth_response_frame(2));
    client.write_all(&authresp).await.expect("");
    let auth_ok = read_one_frame(&mut client).await;
    assert_eq!(auth_ok.kind, MessageKind::AuthOk);
    let start = encode_frame(&request_frame(
        3,
        MessageKind::BulkStreamStart,
        stream_start_payload("target", &["id", "name"]),
    ));
    client.write_all(&start).await.expect("");
    let start_ack = read_one_frame(&mut client).await;
    assert_eq!(start_ack.kind, MessageKind::BulkStreamAck);
    assert_eq!(start_ack.correlation_id, 3);
    let rows = encode_frame(&request_frame(
        4,
        MessageKind::BulkStreamRows,
        stream_rows_payload(&[(1, "a"), (2, "b")]),
    ));
    client.write_all(&rows).await.expect("");
    let commit = encode_frame(&request_frame(5, MessageKind::BulkStreamCommit, vec![]));
    client.write_all(&commit).await.expect("");

    let next = read_one_frame(&mut client).await;
    assert_eq!(next.kind, MessageKind::BulkOk);
    assert_eq!(next.correlation_id, 5);
    let bye = encode_frame(&request_frame(6, MessageKind::Bye, vec![]));
    client.write_all(&bye).await.expect("");
    let _ = read_one_frame(&mut client).await;
    drop(client);
    let _ = server_task.await;
}

#[tokio::test]
async fn bulk_stream_rows_error_still_emits_error_frame() {
    let runtime = std::sync::Arc::new(RedDBRuntime::in_memory().expect(""));
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);

    let server_task = tokio::spawn(async move {
        let _ = handle_session(server_io, runtime, None, None).await;
    });

    client.write_all(&[1u8]).await.unwrap();
    client
        .write_all(&encode_frame(&hello_frame(1, None)))
        .await
        .unwrap();
    let _ack = read_one_frame(&mut client).await;
    client
        .write_all(&encode_frame(&anonymous_auth_response_frame(2)))
        .await
        .unwrap();
    let _auth_ok = read_one_frame(&mut client).await;
    let rows = encode_frame(&request_frame(
        7,
        MessageKind::BulkStreamRows,
        stream_rows_payload(&[(1, "a")]),
    ));
    client.write_all(&rows).await.unwrap();
    let resp = read_one_frame(&mut client).await;
    assert_eq!(resp.kind, MessageKind::Error);
    assert_eq!(resp.correlation_id, 7);

    drop(client);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_session_cancels_blocking_query_and_releases_execution_permit() {
    use std::sync::atomic::Ordering;

    const CORRELATION_ID: u64 = u64::MAX - 41;
    let _serial = BLOCKING_GATE_SERIAL.lock().await;

    let runtime = std::sync::Arc::new(RedDBRuntime::in_memory().expect(""));
    runtime.configure_execution_admission(1, 0, 1_000);
    let admission = runtime.execution_admission();
    let server_runtime = std::sync::Arc::clone(&runtime);
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);
    let server_task =
        tokio::spawn(async move { handle_session(server_io, server_runtime, None, None).await });

    authenticate_anonymous(&mut client).await;
    let mut gate = TestBlockingGate::install(CORRELATION_ID);
    let query =
        reddb_wire::redwire::build_query_frame(CORRELATION_ID, "SELECT 1 AS healthy").expect("");
    client.write_all(&encode_frame(&query)).await.expect("");

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while REDWIRE_TEST_BLOCKING_GATE_ENTERED.load(Ordering::Acquire) != CORRELATION_ID {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("");
    assert_eq!(admission.active(), 1);
    drop(client);

    let mut server_task = server_task;
    let disconnected =
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut server_task).await;
    gate.release();
    if disconnected.is_err() {
        tokio::time::timeout(std::time::Duration::from_secs(1), server_task)
            .await
            .expect("")
            .expect("")
            .expect("");
        panic!();
    }
    disconnected.expect("").expect("").expect("");
    assert_eq!(admission.active(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_read_wait_longer_than_execution_deadline_keeps_readiness() {
    const DEADLINE_MS: u64 = 1_000;
    const WAIT_MS: u64 = 2 * DEADLINE_MS;

    let runtime = std::sync::Arc::new(RedDBRuntime::in_memory().expect(""));
    runtime.configure_execution_admission(4, 4, DEADLINE_MS);
    runtime.exec("CREATE QUEUE idle_jobs");
    let server_runtime = std::sync::Arc::clone(&runtime);
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);
    let server_task =
        tokio::spawn(async move { handle_session(server_io, server_runtime, None, None).await });
    authenticate_anonymous(&mut client).await;

    let query = reddb_wire::redwire::build_query_frame(
        10,
        &format!("QUEUE READ idle_jobs CONSUMER w1 WAIT {WAIT_MS}ms"),
    )
    .expect("");
    let started = std::time::Instant::now();
    client.write_all(&encode_frame(&query)).await.expect("");

    let response = {
        let read = read_one_frame(&mut client);
        tokio::pin!(read);
        loop {
            tokio::select! {
                frame = &mut read => break frame,
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                    assert!(
                        runtime.execution_watchdog().is_ready(),
                        "{:?}",
                        started.elapsed()
                    );
                }
            }
        }
    };
    assert_eq!(response.kind, MessageKind::Result);
    assert!(started.elapsed() >= std::time::Duration::from_millis(WAIT_MS));
    assert!(runtime.execution_watchdog().parked_checks() > 0);
    assert!(runtime.execution_watchdog().is_ready());

    drop(client);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_redwire_execution_still_degrades_readiness_after_deadline() {
    use std::sync::atomic::Ordering;

    const CORRELATION_ID: u64 = u64::MAX - 42;
    const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(30);
    let _serial = BLOCKING_GATE_SERIAL.lock().await;

    let runtime = std::sync::Arc::new(RedDBRuntime::in_memory().expect(""));
    runtime.configure_execution_admission(4, 4, 100);
    let server_runtime = std::sync::Arc::clone(&runtime);
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);
    let server_task =
        tokio::spawn(async move { handle_session(server_io, server_runtime, None, None).await });
    authenticate_anonymous(&mut client).await;

    let mut gate = TestBlockingGate::install(CORRELATION_ID);
    let query =
        reddb_wire::redwire::build_query_frame(CORRELATION_ID, "SELECT 1 AS stuck").expect("");
    client.write_all(&encode_frame(&query)).await.expect("");
    tokio::time::timeout(HANG_GUARD, async {
        while REDWIRE_TEST_BLOCKING_GATE_ENTERED.load(Ordering::Acquire) != CORRELATION_ID {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("");

    tokio::time::timeout(HANG_GUARD, async {
        while runtime.execution_watchdog().is_ready() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("");

    gate.release();
    let response = tokio::time::timeout(HANG_GUARD, read_one_frame(&mut client))
        .await
        .expect("");
    assert_eq!(response.kind, MessageKind::Result);
    assert!(runtime.execution_watchdog().is_ready());

    drop(client);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_queue_wait_times_out_on_schedule_beside_a_ticketed_sql_wait() {
    const LIVE_WAIT_MS: u64 = 300;

    let runtime = std::sync::Arc::new(RedDBRuntime::in_memory().expect(""));
    runtime.configure_execution_admission(4, 4, 100);
    runtime.exec("CREATE QUEUE shared_jobs");
    let server_runtime = std::sync::Arc::clone(&runtime);
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);
    let server_task =
        tokio::spawn(async move { handle_session(server_io, server_runtime, None, None).await });
    authenticate_anonymous(&mut client).await;
    let sql_wait = reddb_wire::redwire::build_query_frame(
        11,
        "QUEUE READ shared_jobs CONSUMER sql_worker WAIT 1500ms",
    )
    .expect("");
    client.write_all(&encode_frame(&sql_wait)).await.expect("");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let started = std::time::Instant::now();
    let outcome = runtime
        .redwire_queue_wait_json(
            "shared_jobs",
            None,
            "live_worker",
            1,
            LIVE_WAIT_MS,
            crate::runtime::QueueCaller::default(),
        )
        .await
        .expect("");
    let elapsed = started.elapsed();
    assert!(matches!(
        outcome,
        crate::runtime::RedwireWaitOutcome::TimedOut
    ));
    assert!(
        elapsed >= std::time::Duration::from_millis(LIVE_WAIT_MS)
            && elapsed < std::time::Duration::from_millis(LIVE_WAIT_MS + 400)
    );

    let response = read_one_frame(&mut client).await;
    assert_eq!(response.kind, MessageKind::Result);
    assert!(runtime.execution_watchdog().is_ready());
    drop(client);
    let _ = server_task.await;
}
