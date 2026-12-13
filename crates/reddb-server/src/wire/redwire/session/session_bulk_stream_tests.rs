use super::*;

async fn read_one_frame<R: tokio::io::AsyncRead + Unpin + Send>(r: &mut R) -> Frame {
    read_frame_async(r).await.expect("read frame")
}

async fn write_frame(client: &mut tokio::io::DuplexStream, frame: &Frame) {
    client
        .write_all(&encode_frame(frame))
        .await
        .expect("write frame");
}

async fn spawn_anon_session(
    runtime: Arc<RedDBRuntime>,
    client_name: Option<&str>,
) -> (
    tokio::task::JoinHandle<io::Result<()>>,
    tokio::io::DuplexStream,
) {
    let (server_io, mut client) = tokio::io::duplex(64 * 1024);
    let server_task =
        tokio::spawn(async move { handle_session(server_io, runtime, None, None).await });
    client.write_all(&[1u8]).await.expect("write minor");
    write_frame(&mut client, &hello_frame(1, client_name)).await;
    assert_eq!(
        read_one_frame(&mut client).await.kind,
        MessageKind::HelloAck
    );
    write_frame(&mut client, &anonymous_auth_response_frame(2)).await;
    assert_eq!(read_one_frame(&mut client).await.kind, MessageKind::AuthOk);
    (server_task, client)
}

async fn wait_for_gate(correlation_id: u64) {
    use std::sync::atomic::Ordering;
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while REDWIRE_TEST_BLOCKING_GATE_ENTERED.load(Ordering::Acquire) != correlation_id {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("query entered deterministic blocking gate");
}

/// The deterministic blocking gate is process-global; tests that arm it must
/// not interleave or one test's install clobbers the other's correlation id.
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
    reddb_wire::redwire::build_request_frame(correlation_id, kind, payload)
        .expect("build request frame")
}

fn hello_frame(correlation_id: u64, client_name: Option<&str>) -> Frame {
    reddb_wire::redwire::build_client_hello_frame(correlation_id, ["anonymous"], 0, client_name)
        .expect("build hello frame")
}

fn anonymous_auth_response_frame(correlation_id: u64) -> Frame {
    reddb_wire::redwire::build_auth_response_frame(correlation_id, b"{}".to_vec())
        .expect("build auth response frame")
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

/// Regression for #75: BulkStreamRows success must NOT emit a response frame.
#[tokio::test]
async fn bulk_stream_rows_success_emits_no_response_frame() {
    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    runtime
        .execute_query("CREATE TABLE target (id INT, name TEXT)")
        .expect("create table");
    let (server_task, mut client) = spawn_anon_session(runtime, Some("test")).await;

    write_frame(
        &mut client,
        &request_frame(
            3,
            MessageKind::BulkStreamStart,
            stream_start_payload("target", &["id", "name"]),
        ),
    )
    .await;
    let start_ack = read_one_frame(&mut client).await;
    assert_eq!(start_ack.kind, MessageKind::BulkStreamAck);
    assert_eq!(start_ack.correlation_id, 3);

    write_frame(
        &mut client,
        &request_frame(
            4,
            MessageKind::BulkStreamRows,
            stream_rows_payload(&[(1, "a"), (2, "b")]),
        ),
    )
    .await;
    write_frame(
        &mut client,
        &request_frame(5, MessageKind::BulkStreamCommit, vec![]),
    )
    .await;

    let next = read_one_frame(&mut client).await;
    assert_eq!(
        next.kind,
        MessageKind::BulkOk,
        "BulkStreamRows leaked an ack frame: {:?}",
        next.kind
    );
    assert_eq!(
        next.correlation_id, 5,
        "commit response must carry the commit's correlation id"
    );

    write_frame(&mut client, &request_frame(6, MessageKind::Bye, vec![])).await;
    let _ = read_one_frame(&mut client).await;
    drop(client);
    let _ = server_task.await;
}

/// The error path for BulkStreamRows still has to produce a terminal frame.
#[tokio::test]
async fn bulk_stream_rows_error_still_emits_error_frame() {
    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    let (server_task, mut client) = spawn_anon_session(runtime, None).await;

    write_frame(
        &mut client,
        &request_frame(
            7,
            MessageKind::BulkStreamRows,
            stream_rows_payload(&[(1, "a")]),
        ),
    )
    .await;
    let resp = read_one_frame(&mut client).await;
    assert_eq!(resp.kind, MessageKind::Error);
    assert_eq!(resp.correlation_id, 7);

    drop(client);
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_session_cancels_blocking_query_and_releases_execution_permit() {
    const CORRELATION_ID: u64 = u64::MAX - 41;
    let _serial = BLOCKING_GATE_SERIAL.lock().await;

    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    runtime.configure_execution_admission(1, 0, 1_000);
    let admission = runtime.execution_admission();
    let (mut server_task, mut client) =
        spawn_anon_session(Arc::clone(&runtime), Some("test")).await;

    let mut gate = TestBlockingGate::install(CORRELATION_ID);
    let query = reddb_wire::redwire::build_query_frame(CORRELATION_ID, "SELECT 1 AS healthy")
        .expect("query");
    write_frame(&mut client, &query).await;
    wait_for_gate(CORRELATION_ID).await;
    assert_eq!(
        admission.active(),
        1,
        "blocked query must retain the execution permit before disconnect"
    );
    drop(client);

    let disconnected =
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut server_task).await;
    gate.release();
    if disconnected.is_err() {
        tokio::time::timeout(std::time::Duration::from_secs(1), server_task)
            .await
            .expect("released test gate must let the session finish")
            .expect("session task")
            .expect("clean disconnect after test cleanup");
        panic!("disconnected session left the blocking query and its permit running");
    }
    disconnected
        .expect("checked above")
        .expect("session task")
        .expect("clean disconnect");
    assert_eq!(
        admission.active(),
        0,
        "disconnect must return the shared execution permit"
    );
}

/// Staging incident 2026-11-19: time spent parked in QUEUE READ WAIT must not
/// count toward the execution watchdog deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_read_wait_longer_than_execution_deadline_keeps_readiness() {
    const DEADLINE_MS: u64 = 100;
    const WAIT_MS: u64 = 600;

    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    runtime.configure_execution_admission(4, 4, DEADLINE_MS);
    runtime
        .execute_query("CREATE QUEUE idle_jobs")
        .expect("create queue");
    let (server_task, mut client) = spawn_anon_session(Arc::clone(&runtime), Some("test")).await;

    let query = reddb_wire::redwire::build_query_frame(
        10,
        &format!("QUEUE READ idle_jobs CONSUMER w1 WAIT {WAIT_MS}ms"),
    )
    .expect("build queue read");
    let started = std::time::Instant::now();
    write_frame(&mut client, &query).await;

    let response = {
        let read = read_one_frame(&mut client);
        tokio::pin!(read);
        loop {
            tokio::select! {
                frame = &mut read => break frame,
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {
                    assert!(
                        runtime.execution_watchdog().is_ready(),
                        "parked QUEUE READ WAIT degraded readiness after {:?}",
                        started.elapsed()
                    );
                }
            }
        }
    };
    assert_eq!(
        response.kind,
        MessageKind::Result,
        "empty WAIT times out cleanly"
    );
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(WAIT_MS),
        "the read must have parked past the {DEADLINE_MS}ms execution deadline"
    );
    assert!(runtime.execution_watchdog().is_ready());

    drop(client);
    let _ = server_task.await;
}

/// An execution genuinely stuck in engine work still degrades readiness once it
/// overruns the deadline, and recovers only when that worker finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_redwire_execution_still_degrades_readiness_after_deadline() {
    const CORRELATION_ID: u64 = u64::MAX - 42;
    let _serial = BLOCKING_GATE_SERIAL.lock().await;

    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    runtime.configure_execution_admission(4, 4, 100);
    let (server_task, mut client) = spawn_anon_session(Arc::clone(&runtime), Some("test")).await;

    let mut gate = TestBlockingGate::install(CORRELATION_ID);
    let query =
        reddb_wire::redwire::build_query_frame(CORRELATION_ID, "SELECT 1 AS stuck").expect("query");
    write_frame(&mut client, &query).await;
    wait_for_gate(CORRELATION_ID).await;

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while runtime.execution_watchdog().is_ready() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a wedged execution must degrade readiness after the deadline");

    gate.release();
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        read_one_frame(&mut client),
    )
    .await
    .expect("released query replies");
    assert_eq!(response.kind, MessageKind::Result);
    assert!(
        runtime.execution_watchdog().is_ready(),
        "readiness recovers once the stuck worker completes"
    );

    drop(client);
    let _ = server_task.await;
}

/// Incident follow-up: async live wait times out on its own schedule while a
/// ticketed SQL QUEUE READ WAIT on the same queue is parked past the deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_queue_wait_times_out_on_schedule_beside_a_ticketed_sql_wait() {
    const LIVE_WAIT_MS: u64 = 300;

    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    runtime.configure_execution_admission(4, 4, 100);
    runtime
        .execute_query("CREATE QUEUE shared_jobs")
        .expect("create queue");
    let (server_task, mut client) = spawn_anon_session(Arc::clone(&runtime), Some("test")).await;
    let sql_wait = reddb_wire::redwire::build_query_frame(
        11,
        "QUEUE READ shared_jobs CONSUMER sql_worker WAIT 1500ms",
    )
    .expect("build queue read");
    write_frame(&mut client, &sql_wait).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let started = std::time::Instant::now();
    let outcome = runtime
        .redwire_queue_wait_json(
            "shared_jobs",
            None,
            "live_worker",
            1,
            LIVE_WAIT_MS,
            None,
            None,
            None,
        )
        .await
        .expect("live wait");
    let elapsed = started.elapsed();
    assert!(matches!(
        outcome,
        crate::runtime::RedwireWaitOutcome::TimedOut
    ));
    assert!(
        elapsed >= std::time::Duration::from_millis(LIVE_WAIT_MS)
            && elapsed < std::time::Duration::from_millis(LIVE_WAIT_MS + 400),
        "live wait resolved late: {elapsed:?}"
    );

    assert_eq!(read_one_frame(&mut client).await.kind, MessageKind::Result);
    assert!(runtime.execution_watchdog().is_ready());
    drop(client);
    let _ = server_task.await;
}
